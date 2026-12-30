package org.jgroups.protocols.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.jgroups.raft.testfwk.RaftTestUtils.eventually;

import org.jgroups.Global;
import org.jgroups.View;
import org.jgroups.protocols.raft.AsyncSnapshotTransferTest.AsyncCounterStateMachine;
import org.jgroups.protocols.raft.internal.snapshot.messages.SnapshotChunkResponse;
import org.jgroups.raft.StateMachine;
import org.jgroups.raft.testfwk.BlockingMessageInterceptor;
import org.jgroups.raft.testfwk.RaftCluster;
import org.jgroups.raft.testfwk.RaftNode;
import org.jgroups.raft.tests.harness.BaseRaftClusterTest;
import org.jgroups.raft.util.CounterStateMachine;
import org.jgroups.stack.Protocol;
import org.jgroups.util.Bits;
import org.jgroups.util.ByteArrayDataOutputStream;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Verifies that a snapshot says which entries it covers, so a node applies every committed command once.
 *
 * <p>
 * A and B use working logs. To simulate a crash, C joins with a log that fails the storage operation where the process
 * would die. C is then restarted on a working log over the same files, as a real restart would find them.
 * </p>
 */
@Test(groups = Global.FUNCTIONAL, singleThreaded = true)
public class SnapshotRecoveryTest extends BaseRaftClusterTest<RaftCluster> {

    private static final int TERM = 5;

    private Supplier<StateMachine> stateMachineFactory;
    // The log of the next node created.
    private Class<? extends Log> logClass;

    {
        clusterSize = 3;
        recreatePerMethod = true;
        createManually = true;
    }

    /**
     * Provides the two ways a state machine can take a snapshot.
     *
     * @return pairs of a name for the report and a factory of state machines.
     */
    @DataProvider
    static Object[][] stateMachines() {
        Supplier<StateMachine> synchronous = CounterStateMachine::new;
        Supplier<StateMachine> asynchronous = AsyncCounterStateMachine::new;
        return new Object[][] {
                {"synchronous", synchronous},
                {"asynchronous", asynchronous},
        };
    }

    /**
     * Provides the state machine that transfers its snapshot in chunks.
     *
     * @return a name for the report and a factory of state machines.
     */
    @DataProvider
    static Object[][] chunkedStateMachine() {
        Supplier<StateMachine> asynchronous = AsyncCounterStateMachine::new;
        return new Object[][] {
                {"asynchronous", asynchronous},
        };
    }

    @Override
    @SuppressWarnings("unchecked")
    protected void passDataProviderParameters(Object[] args) {
        // A test without the data provider uses the synchronous state machine.
        stateMachineFactory = args.length > 1 ? (Supplier<StateMachine>) args[1] : CounterStateMachine::new;
    }

    @Override
    protected RaftCluster createNewMockCluster() {
        return new RaftCluster();
    }

    @Override
    protected void amendRAFTConfiguration(RAFT raft) {
        raft.stateMachine(stateMachineFactory.get())
                .synchronous(true)
                .resendInterval(600_000);
        // A chunked snapshot takes several requests, one chunk each.
        raft.snapshot_chunk_size = 16;
        raft.snapshot_batch_size = 1;
    }

    @Override
    protected String getRaftLogClass() {
        // Binary name, so a nested class can be loaded by name.
        return logClass.getName();
    }

    @Override
    protected Protocol[] baseProtocolStackForNode(String name) throws Exception {
        return new Protocol[] {
                createNewRaft(name),
                createRedirect()
        };
    }

    /**
     * Creates A and B on working logs, with A as leader.
     *
     * @throws Exception if the cluster cannot be created.
     */
    @BeforeMethod
    protected void init() throws Exception {
        logClass = FileBasedLog.class;
        createCluster(2);

        View view = createView(1, 0, 1);
        cluster.handleView(view);

        raft(0).setLeaderAndTerm(address(0), TERM);
        raft(1).setLeaderAndTerm(address(0), TERM);
    }

    /**
     * Stops the nodes and deletes their logs.
     *
     * @throws Exception if the cluster cannot be destroyed.
     */
    @AfterMethod(alwaysRun = true)
    protected void destroy() throws Exception {
        destroyCluster();
    }

    /**
     * A crash after the snapshot is stored and before the log is truncated must not apply a command twice on restart.
     *
     * <p>
     * The snapshot already contains the effect of every committed command. Replaying the entries still in the log on
     * top of it would apply them again.
     * </p>
     *
     * @param kind how the state machine takes snapshots, shown in the report.
     * @param factory creates the state machine of each node.
     * @throws Exception if the cluster fails outside the simulated crash.
     */
    @Test(dataProvider = "stateMachines")
    public void testRestartAfterFailedTruncate(@SuppressWarnings("unused") String kind,
                                               @SuppressWarnings("unused") Supplier<StateMachine> factory)
            throws Exception {
        RAFT raftC = addMemberC(TruncateFailingLog.class);
        add(1);
        add(2);
        add(3);
        // A follower learns about the last commit only with the next request.
        assertThat(counter(2)).isEqualTo(3);
        long firstAppended = raftC.log().firstAppended();

        // failsWithin also passes on a timeout.
        // The exception type catches a snapshot that never finishes.
        assertThat(raftC.snapshotAsync())
                .as("The snapshot reports the failed truncation")
                .failsWithin(10, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class);
        assertThat(raftC.log().firstAppended())
                .as("The crash happens before the log drops the entries the snapshot covers")
                .isEqualTo(firstAppended);

        restartWithWorkingLog(2);

        assertThat(counter(2))
                .as("Each committed command is applied once")
                .isEqualTo(3);
    }

    /**
     * A crash after an installed snapshot is stored and before the log is replaced must not apply a command twice on
     * restart.
     *
     * <p>
     * The follower's old log still holds entries the installed snapshot covers. Replaying them on top of the snapshot
     * would apply them again.
     * </p>
     *
     * @param kind how the state machine takes snapshots, shown in the report.
     * @param factory creates the state machine of each node.
     * @throws Exception if the cluster fails outside the simulated crash.
     */
    @Test(dataProvider = "stateMachines")
    public void testRestartAfterFailedInstall(@SuppressWarnings("unused") String kind,
                                              @SuppressWarnings("unused") Supplier<StateMachine> factory)
            throws Exception {
        RAFT raftA = raft(0);
        RAFT raftC = addMemberC(ReinitializeFailingLog.class);
        add(1);
        add(2);
        add(3);
        long firstAppended = raftC.log().firstAppended();

        // C misses the next commands.
        // A then drops them from its log with a snapshot.
        cluster.dropTrafficTo(address(2));
        add(4);
        add(5);
        add(6);
        raftA.snapshot();
        cluster.clearDroppedTraffic();

        awaitFailedInstall(raftA, raftC);
        assertThat(raftC.log().firstAppended())
                .as("C's log still holds the entries the snapshot covers")
                .isEqualTo(firstAppended);

        restartWithWorkingLog(2);

        assertThat(raftC.canHandleRequests())
                .as("A restart recovers the degraded node")
                .isTrue();
        assertThat(counter(2))
                .as("Each committed command is applied once")
                .isEqualTo(21);
    }

    /**
     * A node restarting after a failed install must not apply again the entries the snapshot covers, when a leader
     * sends them instead of the snapshot.
     *
     * <p>
     * The failed install leaves the node's log behind its restored state. A leader that never truncated its log sends
     * the missing entries, and applying them would repeat commands the snapshot already contains.
     * </p>
     *
     * @param kind how the state machine takes snapshots, shown in the report.
     * @param factory creates the state machine of each node.
     * @throws Exception if the cluster fails outside the simulated crash.
     */
    @Test(dataProvider = "stateMachines")
    public void testRestartAfterFailedInstallThenEntries(@SuppressWarnings("unused") String kind,
                                                         @SuppressWarnings("unused") Supplier<StateMachine> factory)
            throws Exception {
        RAFT raftA = raft(0);
        RAFT raftB = raft(1);
        RAFT raftC = addMemberC(ReinitializeFailingLog.class);
        add(raftA, 1);
        add(raftA, 2);
        add(raftA, 3);

        // C misses the next commands.
        // A then drops them from its log with a snapshot, B keeps them.
        cluster.dropTrafficTo(address(2));
        add(raftA, 4);
        add(raftA, 5);
        add(raftA, 6);
        raftA.snapshot();
        cluster.clearDroppedTraffic();

        awaitFailedInstall(raftA, raftC);
        restartWithWorkingLog(2);

        // B becomes leader and still holds the entries the snapshot covers.
        for (RAFT raft : new RAFT[] {raftA, raftB, raftC})
            raft.setLeaderAndTerm(address(1), TERM + 1);
        add(raftB, 7);

        assertThat(eventually(() -> {
            raftB.flushCommitTable(address(2));
            return raftC.commitIndex() >= 7;
        }, 10, TimeUnit.SECONDS))
                .as("C commits the entry B added, its commit index is %d", raftC.commitIndex())
                .isTrue();
        assertThat(counter(2))
                .as("Each committed command is applied once")
                .isEqualTo(28);
    }

    /**
     * A follower whose state machine fails to restore an installed snapshot must degrade.
     *
     * <p>
     * The state machine may be cleared or partially restored after the failure. A follower that kept applying commits
     * on top of it would diverge from the cluster.
     * </p>
     *
     * @throws Exception if the cluster fails outside the simulated restore failure.
     */
    public void testFailedRestoreDegrades() throws Exception {
        RAFT raftA = raft(0);
        // Only C, created next, fails to restore a snapshot.
        stateMachineFactory = () -> new CounterStateMachine() {
            @Override
            public void readContentFrom(DataInput in) {
                throw new IllegalStateException("Simulated failure while restoring the snapshot");
            }
        };
        RAFT raftC = addMemberC(FileBasedLog.class);
        add(1);
        add(2);
        add(3);

        // C misses the next commands.
        // A then drops them from its log with a snapshot.
        cluster.dropTrafficTo(address(2));
        add(4);
        add(5);
        add(6);
        raftA.snapshot();
        cluster.clearDroppedTraffic();

        awaitFailedInstall(raftA, raftC);
        int counter = counter(2);

        add(7);
        raftA.flushCommitTable(address(2));
        assertThat(counter(2))
                .as("C applies nothing after the failed restore")
                .isEqualTo(counter);
    }

    /**
     * A degraded follower must not restore a snapshot the leader sends.
     *
     * <p>
     * A node degraded by a storage failure cannot store the snapshot or move its commit index. Restoring the snapshot
     * would still replace its state machine, leaving it ahead of everything else the node holds.
     * </p>
     *
     * @throws Exception if the cluster fails outside the simulated storage failure.
     */
    public void testDegradedNodeIgnoresInstall() throws Exception {
        RAFT raftA = raft(0);
        RAFT raftC = addMemberC(TruncateFailingLog.class);
        add(1);
        add(2);
        add(3);

        // C degrades when the truncation after its own snapshot fails.
        assertThat(raftC.snapshotAsync()).failsWithin(10, TimeUnit.SECONDS);
        assertThat(raftC.canHandleRequests()).isFalse();
        int counter = counter(2);

        // C misses the next commands.
        // A then drops them from its log with a snapshot.
        cluster.dropTrafficTo(address(2));
        add(4);
        add(5);
        add(6);
        raftA.snapshot();
        cluster.clearDroppedTraffic();

        // A has only the snapshot for the entries C misses.
        // A few rounds are enough for A to send it, as in the tests where C installs it.
        for (int i = 0; i < 5; i++)
            flush(raftA, raftC);

        assertThat(counter(2))
                .as("The degraded C keeps its own state")
                .isEqualTo(counter);
    }

    /**
     * A state machine set after the node started must degrade the node when it fails to rebuild from the log.
     *
     * <p>
     * The node is already running, so it cannot refuse to start. Continuing with a state machine that misses
     * committed commands would serve wrong reads.
     * </p>
     *
     * @throws Exception if the cluster fails outside the simulated replay failure.
     */
    public void testLateStateMachineReplayFailureDegrades() throws Exception {
        RAFT raftB = raft(1);
        add(1);
        add(2);
        add(3);

        // B restarts without a state machine.
        stopForRestart(1, null).start();

        // The state machine set now replays the committed entries and fails on the first one.
        raftB.stateMachine(new CounterStateMachine() {
            @Override
            public byte[] apply(byte[] data, int offset, int length, boolean serializeResponse) {
                throw new IllegalStateException("Simulated failure while replaying the log");
            }
        });

        assertThat(raftB.canHandleRequests())
                .as("B degrades when its state machine cannot rebuild from the log")
                .isFalse();
    }

    /**
     * A node whose log misses a committed entry must refuse to start.
     *
     * <p>
     * The node cannot rebuild its state machine without the entry. Starting anyway would serve a state that misses
     * committed commands.
     * </p>
     *
     * @throws Exception if the cluster fails outside the simulated lost entries.
     */
    public void testStartFailsWhenReplayMissesEntry() throws Exception {
        RAFT raftB = raft(1);
        add(1);
        add(2);
        add(3);

        // A crash with fsync disabled can keep the commit index and lose the last entries.
        // A commit index past the last entry leaves the same state on disk.
        raftB.log().commitIndex(raftB.lastAppended() + 2);

        RaftNode node = stopForRestart(1, stateMachineFactory.get());

        assertThatThrownBy(node::start)
                .as("B cannot rebuild its state machine without the missing entries")
                .isInstanceOf(IllegalStateException.class);
    }

    /**
     * A node upgraded from 1.x must restart from the snapshot that 1.x stored.
     *
     * <p>
     * A 1.x snapshot holds the Raft state followed by the state machine content, with nothing before them. 1.x stored
     * it and then truncated the log at the commit index.
     * </p>
     *
     * @param kind how the state machine takes snapshots, shown in the report.
     * @param factory creates the state machine of each node.
     * @throws Exception if the cluster fails.
     */
    @Test(dataProvider = "stateMachines")
    public void testRestartFromLegacySnapshot(@SuppressWarnings("unused") String kind,
                                              @SuppressWarnings("unused") Supplier<StateMachine> factory)
            throws Exception {
        RAFT raftB = raft(1);
        add(1);
        add(2);
        add(3);
        // A follower learns about the last commit only with the next request.
        assertThat(counter(1)).isEqualTo(3);
        List<String> members = raftB.members();

        // B stores a snapshot the way 1.x did.
        PersistentState state = new PersistentState();
        state.setMembers(members);
        ByteArrayDataOutputStream out = new ByteArrayDataOutputStream(64, true);
        state.writeTo(out);
        raftB.stateMachine().writeContentTo(out);
        raftB.log().setSnapshot(new ByteArrayInputStream(out.buffer(), 0, out.position()));
        raftB.log().truncate(raftB.commitIndex());

        restartWithWorkingLog(1);

        assertThat(raftB.members())
                .as("The members are restored from the snapshot")
                .containsExactlyInAnyOrderElementsOf(members);
        assertThat(counter(1))
                .as("Each committed command is applied once")
                .isEqualTo(3);
    }

    /**
     * A follower installing a snapshot must keep the entries it already acknowledged past the snapshot.
     *
     * <p>
     * The leader may count those acknowledgements to commit an entry. A follower that drops the entry leaves fewer
     * members than a majority holding it.
     * </p>
     *
     * @param kind how the state machine takes snapshots, shown in the report.
     * @param factory creates the state machine of each node.
     * @throws Exception if the cluster fails.
     */
    @Test(dataProvider = "stateMachines")
    public void testInstallKeepsAcknowledgedEntries(@SuppressWarnings("unused") String kind,
                                                    @SuppressWarnings("unused") Supplier<StateMachine> factory)
            throws Exception {
        RAFT raftA = raft(0);
        RAFT raftC = addMemberC(FileBasedLog.class);
        add(1);
        add(2);
        add(3);

        // The followers' acknowledgements reach A only when released.
        // C still pulls snapshot chunks, which are not acknowledgements.
        BlockingMessageInterceptor acks = cluster.addDeferringInterceptor(m ->
                !address(0).equals(m.src()) && m.getHeader(raftA.getId()) instanceof AppendEntriesResponse);

        // A sends entries 4 to 7 before committing any of them.
        // Every request carries commit index 3, so B and C append the entries and stay at commit index 3.
        submit(raftA, 4);
        submit(raftA, 5);
        submit(raftA, 6);
        CompletableFuture<byte[]> seven = submit(raftA, 7);

        // B acknowledges up to 6, and A commits 6 with it and takes a snapshot there.
        // A still sees C at index 3, so it does not tell C about the commit.
        for (int i = 0; i < 3; i++)
            acks.releaseNext(m -> address(1).equals(m.src()));
        assertThat(raftA.commitIndex()).isEqualTo(6);
        raftA.snapshot();

        // A thinks C is behind its snapshot and sends it.
        // C is still at commit index 3, so it installs it.
        raftA.flushCommitTable(address(2));
        assertThat(eventually(() -> raftC.log().firstAppended() == 6, 10, TimeUnit.SECONDS))
                .as("C installs A's snapshot")
                .isTrue();

        // The remaining acknowledgements arrive, and A commits entry 7.
        acks.releaseAll();
        seven.get(10, TimeUnit.SECONDS);

        assertThat(raftC.lastAppended())
                .as("C keeps the entry it acknowledged")
                .isGreaterThanOrEqualTo(7);
    }

    /**
     * A follower that already committed past a snapshot must not install it.
     *
     * <p>
     * Restoring it would roll the state machine back to the snapshot. The commit index stays ahead, so the entries in
     * between would never be applied again.
     * </p>
     *
     * @throws Exception if the cluster fails.
     */
    public void testStaleSnapshotIgnored() throws Exception {
        RAFT raftA = raft(0);
        RAFT raftC = addMemberC(FileBasedLog.class);
        add(1);
        add(2);
        add(3);

        // C's acknowledgements reach A only later.
        cluster.addDeferringInterceptor(m ->
                address(2).equals(m.src()) && m.getHeader(raftC.getId()) instanceof AppendEntriesResponse);

        // A and B commit the next commands, and A takes a snapshot at index 6.
        // A still sees C at index 3.
        add(4);
        add(5);
        add(6);
        raftA.snapshot();

        // C learns about each commit with the next request, so it applies up to 7.
        add(7);
        add(8);
        assertThat(raftC.commitIndex()).isEqualTo(7);
        assertThat(counter(2)).isEqualTo(28);

        // A thinks C is behind its snapshot and sends it.
        raftA.flushCommitTable(address(2));

        assertThat(counter(2))
                .as("C keeps the state it already applied")
                .isEqualTo(28);
    }

    /**
     * A follower installing a snapshot must receive the term of the last entry the snapshot covers.
     *
     * <p>
     * The leader commits more entries in a newer term after the snapshot. A snapshot labelled with the newer term
     * leaves the follower's log with a different term than the leader's at the snapshot index. Raft requires two logs to
     * agree at every index they both hold.
     * </p>
     *
     * @param kind how the state machine takes snapshots, shown in the report.
     * @param factory creates the state machine of each node.
     * @throws Exception if the cluster fails.
     */
    @Test(dataProvider = "stateMachines")
    public void testSnapshotSentWithItsTerm(@SuppressWarnings("unused") String kind,
                                           @SuppressWarnings("unused") Supplier<StateMachine> factory)
            throws Exception {
        RAFT raftA = raft(0);
        RAFT raftC = addMemberC(FileBasedLog.class);
        add(1);
        add(2);
        add(3);

        // C misses the next commands.
        // A then drops them from its log with a snapshot at index 6, term 5.
        cluster.dropTrafficTo(address(2));
        add(4);
        add(5);
        add(6);
        raftA.snapshot();

        // A commits one more command in a newer term.
        raftA.setLeaderAndTerm(address(0), TERM + 1);
        raft(1).setLeaderAndTerm(address(0), TERM + 1);
        add(7);
        cluster.clearDroppedTraffic();

        // C needs the snapshot and then entry 7.
        assertThat(eventually(() -> {
            raftA.flushCommitTable(address(2));
            return counter(2) == 28;
        }, 10, TimeUnit.SECONDS))
                .as("C catches up past the snapshot, it has %d", counter(2))
                .isTrue();
        assertThat(raftC.entryTerm(6))
                .as("C's log agrees with A's at the snapshot index")
                .isEqualTo(raftA.entryTerm(6));
    }

    /**
     * A follower pulling a snapshot that the leader replaces must not install a mix of both snapshots.
     *
     * <p>
     * Leadership then moves, after the install, to a node that never took a snapshot. That node sends entries instead of
     * a snapshot, so nothing repairs a mixed state afterward.
     * </p>
     *
     * @param kind how the state machine takes snapshots, shown in the report.
     * @param factory creates the state machine of each node.
     * @throws Exception if the cluster fails.
     */
    @Test(dataProvider = "chunkedStateMachine")
    public void testReplacedSnapshotNotMixed(@SuppressWarnings("unused") String kind,
                                            @SuppressWarnings("unused") Supplier<StateMachine> factory)
            throws Exception {
        RAFT raftA = raft(0);
        RAFT raftB = raft(1);
        RAFT raftC = addMemberC(FileBasedLog.class);

        // C misses the first commands, and A covers them with a snapshot at index 5.
        cluster.dropTrafficTo(address(2));
        for (int i = 1; i <= 5; i++)
            add(i);
        raftA.snapshot();
        cluster.clearDroppedTraffic();

        // A's chunks reach C only when released.
        BlockingMessageInterceptor chunks = cluster.addDeferringInterceptor(m ->
                address(0).equals(m.src()) && m.getHeader(raftA.getId()) instanceof SnapshotChunkResponse);

        // C pulls the first chunk, and A already read the second one from the same snapshot.
        raftA.flushCommitTable(address(2));
        assertThat(eventually(() -> chunks.numberOfBlockedMessages() == 1, 10, TimeUnit.SECONDS)).isTrue();
        chunks.releaseNext();
        assertThat(eventually(() -> chunks.numberOfBlockedMessages() == 1, 10, TimeUnit.SECONDS)).isTrue();

        // A commits more commands without C, and replaces its snapshot with one at index 8.
        cluster.dropTrafficTo(address(2));
        for (int i = 6; i <= 8; i++)
            add(i);
        raftA.snapshot();
        cluster.clearDroppedTraffic();

        // C's acknowledgements never reach A, so A cannot resend its new snapshot to C.
        // The other messages flow, so C keeps pulling from A until it installs a snapshot.
        cluster.addDeferringInterceptor(m -> address(2).equals(m.src()) && address(0).equals(m.dest())
                && m.getHeader(raftC.getId()) instanceof AppendEntriesResponse);
        chunks.releaseAll();
        assertThat(eventually(() -> raftC.log().firstAppended() >= 5, 10, TimeUnit.SECONDS))
                .as("C installs a snapshot")
                .isTrue();

        // B becomes leader.
        // B never took a snapshot, so it catches C up with entries.
        raftA.setLeaderAndTerm(address(1), TERM + 1);
        raftB.setLeaderAndTerm(address(1), TERM + 1);
        raftC.setLeaderAndTerm(address(1), TERM + 1);

        // B commits a command that changes nothing, and catches C up.
        add(raftB, 0);
        assertThat(eventually(() -> {
            raftB.flushCommitTable(address(2));
            return raftC.commitIndex() == raftB.commitIndex();
        }, 10, TimeUnit.SECONDS))
                .as("C catches up with B")
                .isTrue();

        assertThat(counter(2))
                .as("C holds the same state as the leader")
                .isEqualTo(counter(1));
    }

    /**
     * Adds C to the cluster with the given log.
     *
     * @param log the log class of C.
     * @return the protocol of C.
     * @throws Exception if C cannot be created.
     */
    private RAFT addMemberC(Class<? extends Log> log) throws Exception {
        logClass = log;
        createCluster();
        cluster.handleView(createView(2, 0, 1, 2));
        return raft(2);
    }

    /**
     * Lets the leader catch the follower up until the follower fails to install the leader's snapshot and degrades.
     *
     * <p>
     * The leader must hold only the snapshot for the entries the follower misses. The install must fail on the
     * follower, for example with {@link ReinitializeFailingLog} or a state machine that fails to restore.
     * </p>
     *
     * @param leader the leader sending the snapshot.
     * @param follower the follower installing it.
     */
    private void awaitFailedInstall(RAFT leader, RAFT follower) {
        // The number of rounds depends on how the follower answered while it was cut off.
        assertThat(eventually(() -> {
            // An asynchronous install may have failed the follower's log after the previous round.
            flush(leader, follower);
            return !follower.canHandleRequests();
        }, 10, TimeUnit.SECONDS))
                .as("%s fails to install the snapshot and degrades", follower.raftId())
                .isTrue();
    }

    /**
     * Restarts a node on a regular file log over the files the failing log left behind.
     *
     * <p>
     * The node starts with a new, empty state machine and rebuilds it from its snapshot and log.
     * </p>
     *
     * @param index the index of the node to restart.
     * @throws Exception if the node cannot be started again.
     */
    private void restartWithWorkingLog(int index) throws Exception {
        stopForRestart(index, stateMachineFactory.get()).start();
    }

    /**
     * Stops a node so that its next start opens a regular file log over its files and rebuilds the state machine.
     *
     * @param index the index of the node to stop.
     * @param stateMachine the state machine the node starts with, or {@code null} to start without one.
     * @return the stopped node, to start by the caller.
     */
    private RaftNode stopForRestart(int index, StateMachine stateMachine) {
        RaftNode node = node(index);
        node.stop();
        raft(index).stateMachine(stateMachine)
                .stateMachineLoaded(false)
                .logClass(FileBasedLog.class.getName())
                // A null log makes the node open the log again from the log class.
                .log(null);
        return node;
    }

    /**
     * Runs one replication round from the leader to a follower whose log may have failed.
     *
     * @param leader the leader.
     * @param follower the follower.
     */
    private static void flush(RAFT leader, RAFT follower) {
        try {
            leader.flushCommitTable(follower.getAddress());
        } catch (RaftLogException e) {
            // The cluster delivers to the follower on this thread.
            // A follower whose log failed rethrows that failure here.
        }
    }

    /**
     * Submits an addition to A, the leader unless a test changes it, and waits for it to commit.
     *
     * @param delta the value to add to the counter.
     * @throws Exception if the addition does not commit.
     */
    private void add(int delta) throws Exception {
        add(raft(0), delta);
    }

    /**
     * Submits an addition to a leader and waits for it to commit.
     *
     * @param leader the current leader.
     * @param delta the value to add to the counter.
     * @throws Exception if the addition does not commit.
     */
    private static void add(RAFT leader, int delta) throws Exception {
        submit(leader, delta).get(10, TimeUnit.SECONDS);
    }

    /**
     * Submits an addition to a leader without waiting for it to commit.
     *
     * @param leader the current leader.
     * @param delta the value to add to the counter.
     * @return the future that completes when the addition commits.
     * @throws Exception if the leader rejects the addition.
     */
    private static CompletableFuture<byte[]> submit(RAFT leader, int delta) throws Exception {
        byte[] buf = new byte[Integer.BYTES];
        Bits.writeInt(delta, buf, 0);
        return leader.setAsync(buf, 0, buf.length);
    }

    /**
     * Returns the counter of a node's state machine.
     *
     * @param index the index of the node.
     * @return the current value of the counter.
     */
    private int counter(int index) {
        // Both state machines count the same way and differ only in how they take snapshots.
        StateMachine sm = raft(index).stateMachine();
        if (sm instanceof AsyncCounterStateMachine async)
            return async.counter();
        return ((CounterStateMachine) sm).counter();
    }

    /**
     * A file log whose truncation always fails, as if the process died right before it.
     */
    public static final class TruncateFailingLog extends FileBasedLog {

        /**
         * Always fails, leaving the log as it was.
         *
         * @param indexExclusive ignored.
         * @throws IOException always.
         */
        @Override
        public void truncate(long indexExclusive) throws IOException {
            throw new IOException("Simulated crash before truncating the log");
        }
    }

    /**
     * A file log that always fails to replace its entries after a snapshot install, as if the process died right
     * before it.
     */
    public static final class ReinitializeFailingLog extends FileBasedLog {

        /**
         * Always fails, leaving the log as it was.
         *
         * @param index ignored.
         * @param entry ignored.
         * @throws IOException always.
         */
        @Override
        public void reinitializeTo(long index, LogEntry entry) throws IOException {
            throw new IOException("Simulated crash before replacing the log");
        }
    }
}
