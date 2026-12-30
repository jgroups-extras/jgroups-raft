package org.jgroups.protocols.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.jgroups.raft.testfwk.RaftTestUtils.eventually;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.Message;
import org.jgroups.ObjectMessage;
import org.jgroups.View;
import org.jgroups.raft.Options;
import org.jgroups.raft.testfwk.BlockingMessageInterceptor;
import org.jgroups.raft.testfwk.RaftCluster;
import org.jgroups.raft.testfwk.RaftNode;
import org.jgroups.raft.testfwk.RaftTestUtils;
import org.jgroups.raft.tests.harness.BaseRaftClusterTest;
import org.jgroups.raft.util.CommitTable;
import org.jgroups.raft.util.CounterStateMachine;
import org.jgroups.stack.Protocol;
import org.jgroups.util.Bits;
import org.jgroups.util.Util;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.assertj.core.api.SoftAssertions;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Same as {@link RaftTest}, but only a single thread is used to run the tests (no asynchronous processing).
 * This allows for simple stepping-through in a debugger, without a thread handing off the processing to another
 * thread. Simplifies observing changes to the state machines represented by leaders and followers.
 * @author Bela Ban
 * @since  1.0.5
 */
@Test(groups=Global.FUNCTIONAL,singleThreaded=true,dataProvider="logProvider")
public class SynchronousTests extends BaseRaftClusterTest<RaftCluster> {
    protected View                view;
    protected static final int    TERM=5;
    private Class<? extends Log> logClass;

    {
        clusterSize = 3;
        recreatePerMethod = true;
        createManually = true;
    }

    @Override
    @SuppressWarnings("unchecked")
    protected void passDataProviderParameters(Object[] args) {
        logClass = (Class<? extends Log>) args[0];
    }

    @Override
    protected void amendRAFTConfiguration(RAFT raft) {
        raft.stateMachine(new CounterStateMachine())
                .synchronous(true)
                .resendInterval(600_00);
    }

    @Override
    protected String getRaftLogClass() {
        return logClass.getCanonicalName();
    }

    @Override
    protected Protocol[] baseProtocolStackForNode(String name) throws Exception {
        return new Protocol[] {
                createNewRaft(name),
                createRedirect()
        };
    }

    @DataProvider
    static Object[][] logProvider() {
        return new Object[][] {
                {FileBasedLog.class}
        };
    }

    @BeforeMethod
    protected void init() throws Exception {
        createCluster(2);

        view = createView(1, 0, 1);
        cluster.handleView(view);

        raft(0).setLeaderAndTerm(address(0), TERM);
        raft(1).setLeaderAndTerm(address(0), TERM);
    }

    @AfterMethod(alwaysRun = true)
    protected void destroy() throws Exception {
        destroyCluster();
    }


    public void testSimpleAppend(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        int prev_value=add(1);
        assertThat(prev_value).isEqualTo(0);
        assertThat(stateMachine(0).counter()).isEqualTo(1);
        assertThat(stateMachine(1).counter()).isEqualTo(0); // not yet committed

        prev_value=add(1);
        assertThat(prev_value).isEqualTo(1);
        assertThat(stateMachine(0).counter()).isEqualTo(2);
        assertThat(stateMachine(1).counter()).isEqualTo(1); // not yet committed
    }


    public void testRegularAppend(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        int prev_value=add(1);
        expect(0, prev_value);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        assertThat(sma.counter()).isEqualTo(1);
        assertThat(smb.counter()).isEqualTo(0); // resend_interval is big, so the commit index on B won't get updated

        RAFT raft_a = raft(0);
        RAFT raft_b = raft(1);
        assertIndices(1, 1, TERM, raft(0));
        assertIndices(1, 0, TERM, raft(1));
        assertCommitTableIndeces(address(1), raft_a, 0, 1, 2);

        prev_value=add(2);
        assertThat(prev_value).isEqualTo(1);
        assertThat(sma.counter()).isEqualTo(3);
        assertThat(smb.counter()).isEqualTo(1); // previous value; B is always lagging one commit behind
        assertCommitTableIndeces(address(1), raft_a, 1, 2, 3);

        prev_value=add(3);
        assertThat(prev_value).isEqualTo(3);
        assertThat(sma.counter()).isEqualTo(6);
        assertThat(smb.counter()).isEqualTo(3); // previous value; B is always lagging one commit behind
        assertIndices(3, 3, TERM, raft_a);
        assertIndices(3, 2, TERM, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 2, 3, 4);

        prev_value=add(-3);
        assertThat(prev_value).isEqualTo(6);
        assertThat(sma.counter()).isEqualTo(3);
        assertThat(smb.counter()).isEqualTo(6); // previous value; B is always lagging one commit behind
        assertIndices(4, 4, TERM, raft_a);
        assertIndices(4, 3, TERM, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 3, 4, 5);

        for(int i=1,prev=3; i <= 1000; i++) {
            prev_value=add(5);
            assertThat(prev_value).isEqualTo(prev);
            prev+=5;
        }
        assertThat(sma.counter()).isEqualTo(5000 + 3);
        assertThat(smb.counter()).isEqualTo(sma.counter() - 5);

        assertIndices(1004, 1004, TERM, raft_a);
        assertIndices(1004, 1003, TERM, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 1003, 1004, 1005);

        long current_term=raft_a.currentTerm(), expected_term;
        raft_a.setLeaderAndTerm(address(0), expected_term=current_term + 10);

        for(int i=1; i <= 7; i++)
            add(1);

        assertThat(sma.counter()).isEqualTo(5010);
        assertThat(smb.counter()).isEqualTo(sma.counter() - 1);

        assertIndices(1011, 1011, expected_term, raft_a);
        assertIndices(1011, 1010, expected_term, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 1010, 1011, 1012);
    }


    public void testAppendSameElementTwice(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);

        RAFT raft_b = raft(1);

        for(int i=1; i <= 5; i++)
            add(1);
        assertIndices(5, 5, 20, raft_a);
        assertIndices(5, 4, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        expect(5, sma.counter());
        expect(4, smb.counter());

        // B already has entry 4, so nothing is appended. The request only proves that B's log matches A's up to
        // index 4, so B commits at most up to 4, even though A's commit index is 5 (Figure 2, AppendEntries rule 5).
        // B answers with index 4, which moves next-index back to 5: the next resend sends entry 5 again.
        sendAppendEntriesRequest(raft_a, 3, 20, 20, 5);
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 5);
        assertIndices(5, 5, 20, raft_a);
        assertIndices(5, 4, 20, raft_b);
        assertThat(sma.counter()).isEqualTo(5);
        assertThat(smb.counter()).isEqualTo(4);
    }

    public void testAppendBeyondLast(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 22);
        for(int i=1; i <= 5; i++)
            add(1);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        assertThat(sma.counter()).isEqualTo(5);
        assertThat(smb.counter()).isEqualTo(4); // resend_interval is big, so the commit index on B won't get updated
        assertIndices(5, 5, 22, raft_a);
        assertIndices(5, 4, 22, raft(1));
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);

        // now append beyond the end:
        sendAppendEntriesRequest(raft_a, 9, 22, 22, 0);
        // nothing changed, as request was rejected
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);
    }

    /** Tests appding with correct prev_index, but incorrect term */
    public void testAppendWrongTerm(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 22);

        RAFT raft_b = raft(1);

        for(int i=1; i <= 15; i++) {
            if(i % 5 == 0)
                raft_a.setLeaderAndTerm(address(0), raft_a.currentTerm()+1);
            add(1);
        }
        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        expect(15, sma.counter());
        expect(14, smb.counter()); // resend_interval is big, so the commit index on B won't get updated
        assertIndices(15, 15, 25, raft_a);
        assertIndices(15, 14, 25, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 14, 15, 16);

        // now append entries 16,17 and 18 (all with term=25), but *don't* advance the commit index
        for(int i=16; i <= 18; i++)
            sendAppendEntriesRequest(raft_a, i-1, 25, 25, 14);
        Util.waitUntil(5000, 100, () -> raft_b.lastAppended() == 18);
        assertThat(sma.counter()).isEqualTo(15);
        assertThat(smb.counter()).isEqualTo(14); // resend_interval is big, so the commit index on B won't get updated
        assertIndices(15, 15, 25, raft_a);
        assertIndices(18, 14, 25, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 14, 18, 19);

        // send a correct index, but incorrect prev_term:
        int incorrect_prev_term=24;
        long commit_index=raft_a.commitIndex(), prev_index=18;

        raft_a.setLeaderAndTerm(address(0), 30);
        sendAppendEntriesRequest(raft_a, prev_index, incorrect_prev_term, 30, commit_index);
        assertCommitTableIndeces(address(1), raft_a, 14, 14, 15);

        // now apply the updates on the leader
        for(int i=16; i <= 18; i++)
            addAsync(raft_a,1, Options.create(false));
        raft_a.flushCommitTable(address(1)); // first time: get correct last_appended (18)
        raft_a.flushCommitTable(address(1)); // second time: send missing messages up to and including last_appended (18)
        // assertCommitTableIndeces(b, raft_a, 17, 18, 19);
        raft_a.flushCommitTable();
        assertCommitTableIndeces(address(1), raft_a, 18, 18, 19);

        // compare the log entries from 1-18
        for(int i=0; i <= raft_a.lastAppended(); i++) {
            LogEntry la=raft_a.log().get(i), lb=raft_b.log().get(i);
            if(i == 0) {
                assertThat(la).isNull();
                assertThat(lb).isNull();
            } else {
                LOGGER.info("{}: A={}, B={}", i, la, lb);
                assertThat(la.term()).isEqualTo(lb.term());
            }
        }
    }


    /** Tests appends where we change prev_term, so that we'll get an AppendResult with success=false */
    public void testIncorrectAppend(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        int prev_value=add(1);
        assertThat(prev_value).isEqualTo(0);
        assertThat(sma.counter()).isEqualTo(1);
        assertThat(smb.counter()).isEqualTo(0); // resend_interval is big, so the commit index on B won't get updated

        RAFT raft_a = raft(0);
        RAFT raft_b = raft(1);
        assertIndices(1, 1, 5, raft_a);
        assertIndices(1, 0, 5, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 0, 1, 2);

        raft_a.setLeaderAndTerm(address(0), 7);
        prev_value=add(1);
        assertThat(prev_value).isEqualTo(1);
        prev_value=add(1);
        assertThat(prev_value).isEqualTo(2);
        assertThat(sma.counter()).isEqualTo(3);
        assertThat(smb.counter()).isEqualTo(2); // previous value; B is always lagging one commit behind
        assertCommitTableIndeces(address(1), raft_a, 2, 3, 4);

        raft_a.setLeaderAndTerm(address(0), 9);
        for(int i=1; i <= 3; i++)
            add(1);

        long last_correct_append_index=raft_a.lastAppended(); // 6
        long index=last_correct_append_index+1;

        // add some incorrect entries with term=5 to B:
        RaftImpl impl=raft_b.impl();
        byte[] val=new byte[Integer.BYTES];
        Bits.writeInt(1, val, 0);

        // 7
        LogEntries entries=createLogEntries(10, val);
        AppendResult result=impl.handleAppendEntriesRequest(entries, address(0), 10, index - 1, 9, 10, 1);
        assertThat(result.success()).isTrue();
        raft_b.currentTerm(10);
        index++;

        // 8
        result=impl.handleAppendEntriesRequest(entries, address(0), 10, index-1, 10, 10, 1);
        assertThat(result.success()).isTrue();
        assertIndices(8, 5, 10, raft_b);

        raft_a.setLeaderAndTerm(address(0), 11);
        for(int i=1; i <= 2; i++)
            add(-1);

        // last_appended indices 7 and 8 need to be replaced with term=7
        assertThat(sma.counter()).isEqualTo(4);
        assertThat(smb.counter()).isEqualTo(5); // resend_interval is big, so the commit index on B won't get updated
        assertIndices(8, 8, 11, raft_a);
        assertIndices(8, 7, 11, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 7, 8, 9);
    }


    /** Tests appending with correct prev_index, but incorrect term */
    public void testAppendWrongTermOnlyOneTerm(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 22);
        for(int i=1; i <= 5; i++)
            add(1);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        expect(5, sma.counter());
        expect(4, smb.counter()); // resend_interval is big, so the commit index on B won't get updated
        assertIndices(5, 5, 22, raft_a);
        assertIndices(5, 4, 22, raft(1));
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);

        // now append beyond the end
        byte[] val=new byte[Integer.BYTES];
        Bits.writeInt(1, val, 0);

        // send a correct index, but incorrect prev_term: does this ever happen? probably not, as the commit index
        // can never decrease!
        LogEntries entries=createLogEntries(25, val);
        Message msg=new ObjectMessage(null, entries)
          .putHeader(raft_a.getId(), new AppendEntriesRequest(raft_a.getAddress(), 22,
                                                              5, 23, 25, 0))
          .setFlag(Message.TransientFlag.DONT_LOOPBACK); // don't receive my own request
        raft_a.getDownProtocol().down(msg);
        raft_a.flushCommitTable(address(1));
        expect(5, sma.counter());
        expect(5, smb.counter()); // resend_interval is big, so the commit index on B won't get updated
        assertIndices(5, 5, 22, raft_a);
        assertIndices(5, 5, 22, raft(1));
        assertCommitTableIndeces(address(1), raft_a, 5, 5, 6);
    }

    public void testSnapshot(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_b = raft(1);
        raft_b.maxLogSize(100);
        for(int i=1; i <= 100; i++) {
            add(i);
            if(raft_b.numSnapshots() > 0)
                break;
        }

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        expect(325, sma.counter());
        expect(300, smb.counter());

        RaftNode node_b = node(1);
        node_b.stop();
        ((CounterStateMachine)raft_b.stateMachine()).reset();
        raft_b.stateMachineLoaded(false);
        raft_b.log(null); // log needs to be null, or else it on't get re-initialized
        node_b.start(); // reads snapshot and log

        expect(325, sma.counter());
        expect(300, smb.counter());
        raft(0).flushCommitTable(address(1));
        expect(325, sma.counter());
        expect(325, smb.counter());
    }

    /** Tests adding C to cluster A,B, transfer of state from A to C */
    public void testAddThirdMember(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);

        RAFT raft_b = raft(1);
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        expect(15, sma.counter());
        expect(10, smb.counter());
        assertIndices(5, 5, 20, raft_a);
        assertIndices(5, 4, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);

        addMemberC();
        raft_a.flushCommitTable(address(1));
        raft_a.flushCommitTable(address(2)); // sets C's next-index to 1
        raft_a.flushCommitTable(address(2)); // sends single append, next-index = 2
        raft_a.flushCommitTable(address(2)); // sends messages/commit 2-5
        expect(15, stateMachine(2).counter());
    }


    /** Members A,B,C: A and B have commit-index=10, B still has 5. A now snapshots its log at 10, but needs to
     * resend messages missed by C and cannot find them; therefore a snapshot is sent from A -> C
     */
    public void testSnapshotOnLeader(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        CounterStateMachine smc = stateMachine(2);
        expect(15, sma.counter());
        expect(10, smb.counter());
        expect(10, smc.counter());
        assertIndices(5, 5, 20, raft_a);

        RAFT raft_b = raft(1);
        RAFT raft_c = raft(2);
        assertIndices(5, 4, 20, raft_b);
        assertIndices(5, 4, 20, raft_c);
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);
        assertCommitTableIndeces(address(2), raft_a, 4, 5, 6);

        cluster.dropTrafficTo(address(2));
        for(int i=6; i <= 10; i++)
            add(i);
        expect(55, sma.counter());
        expect(45, smb.counter());
        expect(10, smc.counter());
        assertIndices(10, 10, 20, raft_a);
        assertIndices(10, 9, 20, raft_b);
        assertIndices(5, 4, 20, raft_c);
        assertCommitTableIndeces(address(1), raft_a, 9, 10, 11);
        assertCommitTableIndeces(address(2), raft_a, 4, 5, 6);

        // now snapshot the leader at 10, and resume traffic
        raft_a.snapshot();
        cluster.clearDroppedTraffic();

        raft_a.flushCommitTable();
        raft_a.flushCommitTable(address(2));
        expect(55, sma.counter());
        expect(55, smb.counter());
        expect(55, smc.counter());
        assertIndices(10, 10, 20, raft_a);
        assertIndices(10, 10, 20, raft_b);
        assertIndices(10, 10, 20, raft_c);
        assertCommitTableIndeces(address(1), raft_a, 10, 10, 11);
        assertCommitTableIndeces(address(2), raft_a, 10, 10, 11);
    }


    public void testSnapshotOnFollower(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        expect(15, sma.counter());
        expect(10, smb.counter());
        assertIndices(5, 5, 20, raft_a);

        RAFT raft_b = raft(1);
        assertIndices(5, 4, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);

        raft_b.snapshot();
        assertIndices(5, 4, 20, raft_b);

        raft_b.stop();
        raft_b.log(null); // required to re-initialize the log
        ((CounterStateMachine)raft_b.stateMachine()).reset();
        raft_b.stateMachineLoaded(false);
        raft_b.start();
        expect(10, smb.counter());
        assertIndices(5, 5, 20, raft_a);
        assertIndices(5, 4, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);

        for(int i=6; i <= 10; i++)
            add(i);
        expect(55, sma.counter());
        expect(45, smb.counter());
        assertIndices(10, 10, 20, raft_a);
        assertIndices(10, 9, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 9, 10, 11);

        raft_a.flushCommitTable(address(1));
        expect(55, smb.counter());
        assertIndices(10, 10, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 10, 10, 11);
    }

    /**
     * A follower learns the commit index only with the next append, so its first entry can exceed the log size limit
     * while nothing is committed yet. The snapshot it takes then must not stop it from accepting the next writes.
     */
    public void testFollowerSnapshotBeforeFirstCommitKeepsAccepting(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftB = raft(1);
        raftB.maxLogSize(1);

        add(1);
        assertThat(raftB.numSnapshots()).isEqualTo(1);
        assertThat(raftB.commitIndex()).isZero();

        add(2);
        add(3);
        expect(6, stateMachine(0).counter());
        assertIndices(3, 3, TERM, raft(0));
        assertIndices(3, 2, TERM, raftB);
    }

    public void testSnapshotSentToFollower(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        expect(15, sma.counter());
        expect(10, smb.counter());
        assertIndices(5, 5, 20, raft_a);

        RAFT raft_b = raft(1);
        assertIndices(5, 4, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 4, 5, 6);

        RaftNode node_b = node(1);
        raft_b.stop();
        RaftTestUtils.deleteRaftLog(raft_b);
        raft_b.log(null); // required to re-initialize the log
        ((CounterStateMachine)raft_b.stateMachine()).reset();
        raft_b.stateMachineLoaded(false);

        raft_a.snapshot();
        assertIndices(5, 5, 20, raft_a);

        view=createView(view.getViewId().getId()+1, 0);
        cluster.handleView(view);

        cluster.add(raft_b.getAddress(), node_b);
        raft_b.start();
        view=createView(view.getViewId().getId()+1, 0, 1);
        cluster.handleView(view);

        raft_a.flushCommitTable(address(1)); // first flush will set next-index to 1
        raft_a.flushCommitTable(address(1)); // this flush will send the snapshot from A to B
        expect(15, sma.counter());
        expect(15, smb.counter());
        assertIndices(5, 5, 20, raft_a);
        assertIndices(5, 5, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 5, 5, 6);

        for(int i=6; i <= 10; i++)
            add(i);
        expect(55, sma.counter());
        expect(45, smb.counter());
        assertIndices(10, 10, 20, raft_a);
        assertIndices(10, 9, 20, raft_b);
        assertCommitTableIndeces(address(1), raft_a, 9, 10, 11);
    }

    @Test(dataProvider = "logProvider")
    public void testSnapshotSentWhenLaggingFollowerNextIndexEqualsFirstAppended(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        CounterStateMachine smc = stateMachine(2);
        expect(15, sma.counter());
        expect(10, smb.counter());
        expect(10, smc.counter());
        assertIndices(5, 5, 20, raft_a);

        RAFT raft_c = raft(2);
        assertIndices(5, 4, 20, raft_c);
        // Flush so C receives commit for index 5, updating C's match_index to 5 and next_index to 6
        raft_a.flushCommitTable(address(2));
        expect(15, smc.counter());
        assertIndices(5, 5, 20, raft_c);
        assertCommitTableIndeces(address(2), raft_a, 5, 5, 6);

        // Drop traffic to C so C misses entry 6
        cluster.dropTrafficTo(address(2));
        add(6);
        expect(21, sma.counter());
        assertIndices(6, 6, 20, raft_a);
        assertIndices(5, 5, 20, raft_c);
        assertCommitTableIndeces(address(2), raft_a, 5, 5, 6);

        // Leader snapshots at index 6. Truncation deletes entries 1..5.
        raft_a.snapshot();
        assertThat(raft_a.log().firstAppended()).isEqualTo(6);
        assertThat(raft_a.log().get(5)).as("Predecessor entry 5 should be truncated").isNull();

        // Resume traffic to C
        cluster.clearDroppedTraffic();

        // C's next_index is 6, which equals leader's firstAppended (6).
        // Calling flushCommitTable must send a snapshot to C, bringing C's counter up to 21.
        raft_a.flushCommitTable(address(2));
        expect(21, smc.counter());
        assertIndices(6, 6, 20, raft_c);
        assertCommitTableIndeces(address(2), raft_a, 6, 6, 7);
    }

    /**
     * A lagging follower catches up while the leader keeps receiving writes, without waiting for a resend round.
     * The other follower keeps committing in the meantime.
     */
    public void testLaggingFollowerCatchesUpUnderWrites(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        CounterStateMachine smc = stateMachine(2);
        RAFT raft_b = raft(1);
        RAFT raft_c = raft(2);

        // C misses entries 6..8; A and B still form a majority and commit them
        cluster.dropTrafficTo(address(2));
        for(int i=6; i <= 8; i++)
            add(i);
        cluster.clearDroppedTraffic();
        assertIndices(5, 4, 20, raft_c);

        // Only writes from now on: resend_interval is too large for a resend round to happen during the test.
        // C rejects the multicast of entry 9, the leader must reply with the missing entries straight away,
        // so that C accepts the multicast of entry 10.
        add(9);
        add(10);

        expect(55, sma.counter());
        assertIndices(10, 10, 20, raft_a);

        // Followers learn about commit index 9 with entry 10, so both lag one commit behind the leader
        expect(45, smb.counter());
        expect(45, smc.counter());
        assertIndices(10, 9, 20, raft_b, raft_c);
        assertCommitTableIndeces(address(1), raft_a, 9, 10, 11);
        assertCommitTableIndeces(address(2), raft_a, 9, 10, 11);
    }

    /**
     * A follower that catches up with entries from an older term restarts with its current term and vote.
     *
     * <p>
     * A node that forgets its term after a restart could vote a second time in a term it already voted in.
     * </p>
     *
     * @param logClass the log implementation of the nodes, shown in the report.
     * @throws Exception if the cluster fails.
     */
    public void testFollowerKeepsTermAfterRestart(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        raftA.setLeaderAndTerm(address(0), 20);
        addMemberC();
        RAFT raftC = raft(2);

        // C misses the entries of term 20, which A and B commit.
        cluster.dropTrafficTo(address(2));
        for (int i = 1; i <= 3; i++)
            add(i);
        cluster.clearDroppedTraffic();

        // Every node moves to term 25 with A as leader, and C votes for A.
        for (int i = 0; i < 3; i++)
            raft(i).setLeaderAndTerm(address(0), 25);
        raftC.voteFor(address(0), 25);

        // A catches C up with the entries of term 20.
        assertThat(eventually(() -> {
            raftA.flushCommitTable(address(2));
            return raftC.lastAppended() == 3;
        }, 10, TimeUnit.SECONDS))
                .as("C catches up with A")
                .isTrue();

        raftC.stop();
        raftC.log(null); // required to re-initialize the log
        ((CounterStateMachine) raftC.stateMachine()).reset();
        raftC.stateMachineLoaded(false);
        raftC.start();

        assertThat(raftC.currentTerm())
                .as("C restarts in the term it reached")
                .isEqualTo(25);
        assertThat(raftC.votedFor())
                .as("C restarts with its vote in that term")
                .isEqualTo(address(0));
    }

    /**
     * A lagging follower that rejects several multicasts before the leader handles the first rejection receives the
     * missing entries once, not once per rejection.
     */
    public void testLaggingFollowerReceivesOneCatchUpPerRound(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine smc = stateMachine(2);
        RAFT raft_c = raft(2);

        // C misses entries 6..8; A and B still form a majority and commit them
        cluster.dropTrafficTo(address(2));
        for(int i=6; i <= 8; i++)
            add(i);
        cluster.clearDroppedTraffic();
        assertIndices(5, 4, 20, raft_c);

        // C rejects the multicasts of 9, 10 and 11, but its responses reach A only later.
        // This is what happens under load: the rejections are in flight while the leader keeps multicasting.
        BlockingMessageInterceptor interceptor=cluster.addDeferringInterceptor(
              m -> address(2).equals(m.src()) && address(0).equals(m.dest()));
        for(int i=9; i <= 11; i++)
            add(i);
        interceptor.assertNumberOfBlockedMessages(3);
        assertIndices(5, 4, 20, raft_c);

        // Deliver C's responses in order. The responses C sends to the catch-up batch are deferred too, so the loop
        // delivers them after the 2nd and 3rd rejections. The batch is in flight while A handles those rejections,
        // so they must not trigger another batch.
        int resendsBefore=raft_a.num_resends;
        while(interceptor.numberOfBlockedMessages() > 0)
            interceptor.releaseNext();
        assertThat(raft_a.num_resends - resendsBefore).as("catch-up batches sent to C").isEqualTo(1);

        expect(66, smc.counter());
        assertIndices(11, 11, 20, raft_c);
        assertCommitTableIndeces(address(2), raft_a, 11, 11, 12);
    }

    /**
     * The catch-up a leader sends a lagging follower can be lost. The follower then rejects every request after it,
     * and under constant writes the leader is never idle long enough for a resend round. The first rejection of a
     * request sent after the catch-up shows it was lost, and the leader sends it again.
     */
    public void testLaggingFollowerCatchesUpWhenCatchUpIsLost(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        raftA.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for (int i = 1; i <= 5; i++)
            add(i);
        RAFT raftC = raft(2);

        // C misses entries 6..8. A and B commit them.
        cluster.dropTrafficTo(address(2));
        for (int i = 6; i <= 8; i++)
            add(i);
        cluster.clearDroppedTraffic();
        assertIndices(5, 4, 20, raftC);

        // The first catch-up A sends to C is lost: the interceptor holds it and never releases it.
        AtomicBoolean lost = new AtomicBoolean();
        BlockingMessageInterceptor interceptor = cluster.addDeferringInterceptor(
              m -> address(2).equals(m.dest()) && m instanceof ObjectMessage om && om.getObject() instanceof LogEntries
                    && lost.compareAndSet(false, true));

        // C rejects the request for entry 9, and A sends the catch-up [6..9], which never arrives.
        add(9);
        interceptor.assertNumberOfBlockedMessages(1);
        assertIndices(5, 4, 20, raftC);

        // Only writes from now on: resend_interval is too large for a resend round to happen during the test.
        // C rejects the request for entry 10, which A sent after the catch-up, so A sends the catch-up again.
        add(10);

        // C accepts entry 11 and learns from it that 10 is committed.
        add(11);
        expect(55, stateMachine(2).counter());
        assertIndices(11, 10, 20, raftC);
    }

    /**
     * The leader resends missing entries to a follower, which might not receive them. Resending the entries again
     * before the follower answers only adds traffic to a follower that might be unreachable, and the entries to resend
     * grow with every write. The leader waits for an answer before sending more entries, and the follower still catches
     * up once it is reachable again.
     */
    public void testUnansweredFollowerReceivesNoEntriesUntilItAnswers(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        raftA.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for (int i = 1; i <= 5; i++)
            add(i);
        RAFT raftC = raft(2);

        // C is unreachable and misses entries 6..8. A and B commit them.
        cluster.dropTrafficTo(address(2));
        for (int i = 6; i <= 8; i++)
            add(i);

        // Count the entries A sends to C from now on. The interceptor never holds a message.
        AtomicInteger entriesToC = new AtomicInteger();
        cluster.addCommandInterceptor(m -> {
            if (address(2).equals(m.dest()) && m instanceof ObjectMessage om && om.getObject() instanceof LogEntries entries)
                entriesToC.addAndGet(entries.size());
            return false;
        });

        // The first resend round sends the missing entries, C never receives them.
        raftA.flushCommitTable(address(2));
        assertThat(entriesToC.get()).as("entries resent to C").isEqualTo(3);

        // C did not answer, so the next rounds send no entries.
        raftA.flushCommitTable(address(2));
        raftA.flushCommitTable(address(2));
        assertThat(entriesToC.get()).as("entries resent to C without an answer").isEqualTo(3);

        // C is reachable again. A single resend round reaches C, and its answer is enough to catch up.
        cluster.clearDroppedTraffic();
        raftA.flushCommitTable(address(2));
        expect(36, stateMachine(2).counter());
        assertIndices(8, 8, 20, raftC);
    }

    /**
     * A lagging follower that also holds uncommitted entries from an older leader ends up with exactly the leader's
     * log, and never applies the older leader's entries.
     */
    public void testLaggingFollowerWithStaleEntriesConvergesToLeaderLog(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for(int i=1; i <= 5; i++)
            add(i);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smc = stateMachine(2);
        RAFT raft_b = raft(1);
        RAFT raft_c = raft(2);

        // All members have committed entries 1..5
        raft_a.flushCommitTable(address(2));
        expect(15, smc.counter());
        assertIndices(5, 5, 20, raft_c);

        // B acts as the leader of term 21 and replicates entries 6 and 7 only to C, then it is gone.
        // The entries are never committed, and A never sees them.
        cluster.dropTrafficTo(address(0));
        sendAppendEntriesRequest(raft_b, 5, 20, 21, 5);
        sendAppendEntriesRequest(raft_b, 6, 21, 21, 5);
        cluster.clearDroppedTraffic();
        assertIndices(7, 5, 21, raft_c);
        expect(15, smc.counter());

        // A is the leader of term 25. C misses entries 6..9, which A and B commit.
        raft_a.setLeaderAndTerm(address(0), 25);
        cluster.dropTrafficTo(address(2));
        for(int i=6; i <= 9; i++)
            add(i);
        cluster.clearDroppedTraffic();

        // C rejects the multicasts: it lacks entries, and the entries it has at 6 and 7 conflict with A's log
        add(10);
        add(11);
        // Delivers the latest commit index to C
        raft_a.flushCommitTable(address(2));

        expect(66, sma.counter());
        // C applied only A's entries: applying B's entries 6 and 7 (+1 each) would give a different counter
        expect(66, smc.counter());
        assertIndices(11, 11, 25, raft_a, raft_c);
        for(long i=1; i <= 11; i++)
            assertThat(raft_c.log().get(i).term()).as("term of entry %d on C", i).isEqualTo(raft_a.log().get(i).term());
        assertCommitTableIndeces(address(2), raft_a, 11, 11, 12);
    }

    /**
     * A follower holding uncommitted entries from an older leader does not apply them when the current leader
     * advertises a higher commit index without sending entries (e.g. for a linearizable read).
     */
    public void testFollowerDoesNotApplyEntriesMissingFromLeaderLog(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        prepareFollowerWithStaleEntries();
        RAFT raft_a = raft(0);
        RAFT raft_c = raft(2);
        CounterStateMachine smc = stateMachine(2);

        // A and B commit A's entries 6..9 while C is unreachable
        cluster.dropTrafficTo(address(2));
        for(int i=6; i <= 9; i++)
            add(i);
        cluster.clearDroppedTraffic();

        // A read sends an AppendEntries without entries, carrying A's commit index 9
        raft_a.getAsync(num(0), 0, Integer.BYTES, null).get(10, TimeUnit.SECONDS);

        // State machine safety: every entry C applied must be the entry A has at that index
        for(long i=1; i <= raft_c.commitIndex(); i++)
            assertThat(raft_c.log().get(i).term()).as("term of applied entry %d on C", i).isEqualTo(raft_a.log().get(i).term());
        // C has none of A's entries after 5, so it can only have applied entries 1..5
        expect(15, smc.counter());
    }

    /**
     * The leader does not count a follower towards the commit of entries the follower does not have, when the
     * follower answers an AppendEntries without entries (e.g. for a linearizable read).
     */
    public void testLeaderDoesNotCountFollowerWithoutItsEntries(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        prepareFollowerWithStaleEntries();
        RAFT raft_a = raft(0);
        CounterStateMachine sma = stateMachine(0);

        // A appends entries 6 and 7 of term 25, but neither B nor C receives them
        cluster.dropTrafficTo(address(1)).dropTrafficTo(address(2));
        CompletableFuture<byte[]> f6=addAsync(raft_a, 6, Options.create(false));
        CompletableFuture<byte[]> f7=addAsync(raft_a, 7, Options.create(false));
        cluster.clearDroppedTrafficTo(address(2));

        // C, holding B's entries 6 and 7 of term 21, answers the AppendEntries without entries of a read
        raft_a.getAsync(num(0), 0, Integer.BYTES, null);

        // Only A has its entries 6 and 7: they are not committed
        assertThat(raft_a.commitIndex()).as("commit index of A").isEqualTo(5);
        assertThat(f6).as("write of entry 6").isNotDone();
        assertThat(f7).as("write of entry 7").isNotDone();
        expect(15, sma.counter());
    }

    /**
     * A leader does not commit an entry from a previous term by counting the members that store it, only by committing
     * an entry of its own term after it (Raft paper, §5.4.2 and Figure 8). Otherwise, a later leader holding a
     * different entry at the same index replaces it, and two members apply different entries at the same index.
     */
    public void testLeaderDoesNotCommitEntriesFromPreviousTermsByCounting(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for(int i=1; i <= 5; i++)
            add(i);

        RAFT raft_b = raft(1);
        RAFT raft_c = raft(2);
        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smc = stateMachine(2);

        // All members have committed entries 1..5
        raft_a.flushCommitTable(address(1));
        raft_a.flushCommitTable(address(2));
        assertIndices(5, 5, 20, raft_a, raft_b, raft_c);

        // A, leader of term 21, appends entry 6 (+6) and nobody else receives it
        raft_a.setLeaderAndTerm(address(0), 21);
        cluster.dropTrafficTo(address(1)).dropTrafficTo(address(2));
        addAsync(raft_a, 6, Options.create(false));
        cluster.clearDroppedTraffic();

        // B, leader of term 22 with C's vote, appends entry 6 (+7) and nobody else receives it
        raft_a.setLeaderAndTerm(address(1), 22);
        raft_b.setLeaderAndTerm(address(1), 22);
        cluster.dropTrafficTo(address(0)).dropTrafficTo(address(2));
        addAsync(raft_b, 7, Options.create(false));
        cluster.clearDroppedTraffic();
        assertThat(raft_a.log().get(6).term()).as("term of entry 6 on A").isEqualTo(21);
        assertThat(raft_b.log().get(6).term()).as("term of entry 6 on B").isEqualTo(22);

        // A, leader of term 23 with C's vote, appends its no-op entry 7, which nobody receives. Then it replicates only
        // its entry 6 of term 21 to C while B is unreachable: A and C now form a majority storing it, but it is from a
        // previous term.
        cluster.dropTrafficTo(address(1)).dropTrafficTo(address(2));
        raft_b.setLeaderAndTerm(address(0), 23);
        raft_a.setLeaderAndTerm(address(0), 23);
        cluster.clearDroppedTrafficTo(address(2));
        sendAppendEntriesRequest(raft_a, 5, 20, 23, 21, 5);
        cluster.clearDroppedTraffic();
        assertThat(raft_c.log().get(6).term()).as("term of entry 6 on C").isEqualTo(21);

        // B, leader of term 24 with C's vote (B's last entry has a higher term than C's), while A is unreachable.
        // B replaces entry 6 on C with its own and commits it together with its no-op entry 7 and entry 8 (+8).
        cluster.dropTrafficTo(address(0));
        raft_b.setLeaderAndTerm(address(1), 24);
        raft_b.flushCommitTable(address(2));
        addAsync(raft_b, 8, Options.create(false)).get(10, TimeUnit.SECONDS);
        raft_b.flushCommitTable(address(2));
        cluster.clearDroppedTraffic();
        assertIndices(8, 8, 24, raft_b, raft_c);
        expect(30, smc.counter());

        // State machine safety: A and C apply the same entry at every index both have applied
        for(long i=1; i <= Math.min(raft_a.commitIndex(), raft_c.commitIndex()); i++)
            assertThat(raft_a.log().get(i).term()).as("term of applied entry %d on A", i).isEqualTo(raft_c.log().get(i).term());
        // A never committed its entry 6 of term 21
        expect(15, sma.counter());
    }

    /**
     * A new leader serves a linearizable read only after it knows which entries are committed. B has entry 1 from A,
     * but A acknowledges the write before B learns it is committed. B becomes leader, and a read on B must return the
     * value written through A.
     * <p>
     * The leader learns which entries are committed by committing an entry of its own term (Raft paper, §8). Before
     * that, it must not answer read-only requests (Raft dissertation, §6.4, step 1).
     * </p>
     */
    public void testNewLeaderReadSeesEntriesCommittedInPreviousTerm(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        RAFT raftB = raft(1);

        // A commits entry 1 (+1) with B, and the write returns. B has the entry but not the commit.
        expect(0, add(1));
        expect(1, stateMachine(0).counter());
        assertIndices(1, 0, TERM, raftB);

        // B becomes leader of the next term. Its no-op entry 2 does not reach A, so B does not know entry 1 is committed.
        cluster.dropTrafficTo(address(0));
        raftA.setLeaderAndTerm(address(1), TERM + 1);
        raftB.setLeaderAndTerm(address(1), TERM + 1);
        cluster.clearDroppedTraffic();
        assertIndices(2, 0, TERM + 1, raftB);

        // The read starts after the write returned, so it must see the write
        byte[] rsp = raftB.getAsync(num(0), 0, Integer.BYTES, null).get(10, TimeUnit.SECONDS);
        expect(1, Bits.readInt(rsp, 0));
    }

    /**
     * A leader confirms a linearizable read only with responses to messages it sent after the read arrived. A response
     * sent earlier shows the member followed the leader at that time, not that the leader is still the leader when the
     * read arrives. Meanwhile, the members can elect another leader, which commits writes the old leader does not have.
     * <p>
     * A read on the new leader returns the new value, and a later read on the old leader must not return the value
     * before it. The leader sends a new round of heartbeats and waits for a majority to acknowledge them (Raft
     * dissertation, §6.4, step 3).
     * </p>
     */
    public void testReadNotConfirmedByResponseSentBeforeIt(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        raftA.setLeaderAndTerm(address(0), 20);
        addMemberC();
        RAFT raftB = raft(1);
        RAFT raftC = raft(2);

        // A commits entry 1 (+1) with B and C
        add(1);
        raftA.flushCommitTable(address(1));
        raftA.flushCommitTable(address(2));
        assertIndices(1, 1, 20, raftA, raftB, raftC);

        // A commits entry 2 (+2) with B. C appends it, but its response to A is delayed in the network.
        BlockingMessageInterceptor interceptor=cluster.addDeferringInterceptor(
              m -> address(2).equals(m.src()) && address(0).equals(m.dest()));
        add(2);
        interceptor.assertNumberOfBlockedMessages(1);
        expect(3, stateMachine(0).counter());

        // A is unreachable.
        // B becomes leader of term 21 with C's vote, commits its no-op entry 3 and entry 4 (+10) with C, and the write returns.
        cluster.dropTrafficTo(address(0));
        raftC.setLeaderAndTerm(address(1), 21);
        raftB.setLeaderAndTerm(address(1), 21);
        addAsync(raftB, 10, Options.create(false)).get(10, TimeUnit.SECONDS);
        assertIndices(4, 4, 21, raftB);

        // A read on B, still with A unreachable, returns the value with B's write
        byte[] rsp = raftB.getAsync(num(0), 0, Integer.BYTES, null).get(10, TimeUnit.SECONDS);
        expect(13, Bits.readInt(rsp, 0));
        cluster.clearDroppedTraffic();

        // A, still leader of term 20, receives a read after the read on B returned, and cannot reach B or C
        cluster.dropTrafficTo(address(1)).dropTrafficTo(address(2));
        CompletableFuture<byte[]> readOnA = raftA.getAsync(num(0), 0, Integer.BYTES, null);
        assertThat(readOnA).as("read on A without a majority").isNotDone();

        // C's response to entry 2 finally reaches A.
        // C sent it in term 20, before the read and before it voted for B.
        interceptor.releaseNext();

        // A learns about term 21 and steps down
        cluster.clearDroppedTraffic();
        raftB.flushCommitTable(address(0));
        assertThat(raftA.isLeader()).as("A is leader").isFalse();

        // A does not have B's write, so the read on A either fails or returns 13. It never returns 3, the value before
        // the write the read on B already returned.
        assertThat(readOnA)
              .as("read on A, submitted after the read on B returned 13")
              .satisfiesAnyOf(
                    f -> assertThat(f).isCompletedExceptionally(),
                    f -> assertThat(f).isCompletedWithValueMatching(v -> Bits.readInt(v, 0) == 13, "value 13"));
    }

    /**
     * A follower whose log is behind rejects the AppendEntries sent for a read, and the rejection still confirms the
     * read. The follower answers only after accepting the leader of the current term, which is what the leader needs
     * to know before serving the read (Raft dissertation, §6.4, step 3).
     */
    public void testFollowerRejectionConfirmsRead(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        raftA.setLeaderAndTerm(address(0), 20);
        addMemberC();
        RAFT raftC = raft(2);

        // A commits entry 1 (+1) with B. C does not receive it.
        cluster.dropTrafficTo(address(2));
        add(1);
        cluster.clearDroppedTrafficTo(address(2));
        assertThat(raftC.lastAppended()).as("last appended of C").isLessThan(raftA.lastAppended());

        // B is unreachable, so only C can confirm the read.
        // C misses entry 1 and rejects the AppendEntries of the read. The entries A sends to catch C up confirm nothing.
        cluster.dropTrafficTo(address(1));
        CompletableFuture<byte[]> read = raftA.getAsync(num(0), 0, Integer.BYTES, null);

        assertThat(read)
              .as("read on A, confirmed by the rejection from C")
              .isCompletedWithValueMatching(v -> Bits.readInt(v, 0) == 1, "value 1");
    }

    /**
     * The request a leader sends to confirm a read can be lost. The leader retries it with its next message to the
     * follower, even when the follower already has every entry and commit, so the read does not wait for a later read
     * or write. Raft recovers lost requests by retrying them instead of relying on the transport to retransmit.
     */
    public void testFlushConfirmsReadWithLostRequest(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        RAFT raftB = raft(1);

        // A commits entry 1 (+1) with B, and B learns about the commit.
        // B is up to date: A has nothing else to replicate to it.
        add(1);
        raftA.flushCommitTable(address(1));
        assertIndices(1, 1, TERM, raftA, raftB);

        // The request A sends for the read never reaches B.
        cluster.dropTrafficTo(address(1));
        CompletableFuture<byte[]> read = raftA.getAsync(num(0), 0, Integer.BYTES, null);
        cluster.clearDroppedTrafficTo(address(1));
        assertThat(read).as("read on A, request lost").isNotDone();

        // The resend round reaches B, which confirms the read.
        raftA.flushCommitTable(address(1));
        assertThat(read)
              .as("read on A, confirmed after the flush")
              .isCompletedWithValueMatching(v -> Bits.readInt(v, 0) == 1, "value 1");
    }

    /**
     * The requests a leader sends for a write and a read are both lost. The entries the leader resends to the follower
     * also retry the confirmation of the read, so both complete once the follower is reachable.
     */
    public void testResendConfirmsReadWithLostRequest(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raftA = raft(0);
        RAFT raftB = raft(1);

        // A commits entry 1 (+1) with B, and B learns about the commit.
        add(1);
        raftA.flushCommitTable(address(1));
        assertIndices(1, 1, TERM, raftA, raftB);

        // The requests A sends for entry 2 (+2) and for the read never reach B.
        cluster.dropTrafficTo(address(1));
        CompletableFuture<byte[]> write = addAsync(raftA, 2, Options.create(false));
        CompletableFuture<byte[]> read = raftA.getAsync(num(0), 0, Integer.BYTES, null);
        cluster.clearDroppedTrafficTo(address(1));
        assertThat(write).as("write on A, request lost").isNotDone();
        assertThat(read).as("read on A, request lost").isNotDone();

        // The resend of entry 2 reaches B, which commits the write and confirms the read.
        raftA.flushCommitTable(address(1));
        assertThat(write).as("write on A, committed after the resend").isCompleted();

        // The write is concurrent with the read, so the read returns the value before or after it.
        assertThat(read)
              .as("read on A, confirmed after the resend")
              .isCompletedWithValueMatching(v -> Bits.readInt(v, 0) == 1 || Bits.readInt(v, 0) == 3, "value 1 or 3");
    }

    /**
     * All members commit entries 1..5 in term 20. B then acts as the leader of term 21 and replicates entries 6 and 7
     * only to C before it is gone: these entries are never committed and A never sees them. A becomes the leader of
     * term 25.
     * <p>
     * In a real cluster this needs 5 members, e.g. the leader of term 21 reaches only C before a partition, and the
     * leader of term 25 is elected by the other 3 members.
     * </p>
     */
    private void prepareFollowerWithStaleEntries() throws Exception {
        RAFT raft_a = raft(0);
        raft_a.setLeaderAndTerm(address(0), 20);
        addMemberC();
        for(int i=1; i <= 5; i++)
            add(i);
        raft_a.flushCommitTable(address(2));
        assertIndices(5, 5, 20, raft(2));

        cluster.dropTrafficTo(address(0));
        sendAppendEntriesRequest(raft(1), 5, 20, 21, 5);
        sendAppendEntriesRequest(raft(1), 6, 21, 21, 5);
        cluster.clearDroppedTraffic();
        assertIndices(7, 5, 21, raft(2));
        expect(15, stateMachine(2).counter());

        raft_a.setLeaderAndTerm(address(0), 25);
    }

    public void testIgnoreResponse(@SuppressWarnings("unused") Class<?> logClass) throws Exception {
        RAFT raft_a = raft(0);
        CompletableFuture<byte[]> f=addAsync(raft_a, 5, Options.create(false));
        assertThat(f).isNotNull();
        int prev_value=Bits.readInt(f.get(), 0);
        assertThat(prev_value).isEqualTo(0);

        CounterStateMachine sma = stateMachine(0);
        CounterStateMachine smb = stateMachine(1);
        assertThat(sma.counter()).isEqualTo(5);
        assertThat(smb.counter()).isEqualTo(0);

        f=addAsync(raft_a, 5, Options.create(false));
        byte[] rsp=f.get();
        prev_value=Bits.readInt(rsp, 0);
        assertThat(prev_value).isEqualTo(5);
        assertThat(sma.counter()).isEqualTo(10);
        assertThat(smb.counter()).isEqualTo(5);

        f=addAsync(raft_a, 5, Options.create(true));
        assertThat(f).isNotNull();
        rsp=f.get();
        assertThat(rsp).isNull();
        assertThat(sma.counter()).isEqualTo(15);
        assertThat(smb.counter()).isEqualTo(10);
    }

    @Override
    protected RaftCluster createNewMockCluster() {
        return new RaftCluster();
    }

    protected static byte[] num(int n) {
        byte[] buf=new byte[Integer.BYTES];
        Bits.writeInt(n, buf, 0);
        return buf;
    }

    protected int add(int delta) throws Exception {
        byte[] buf=num(delta);
        CompletableFuture<byte[]> f=raft(0).setAsync(buf, 0, buf.length);
        byte[] retval=f.get(10, TimeUnit.SECONDS);
        return Bits.readInt(retval, 0);
    }

    protected static CompletableFuture<byte[]> addAsync(RAFT r, int delta, Options opts) throws Exception {
        byte[] buf=num(delta);
        return r.setAsync(buf, 0, buf.length, opts);
    }

    protected static void sendAppendEntriesRequest(RAFT r, long prev_index, long prev_term, long curr_term, long commit_index) {
        sendAppendEntriesRequest(r, prev_index, prev_term, curr_term, curr_term, commit_index);
    }

    /** Sends an entry of term {@code entryTerm}, e.g. a leader replicating an entry it received in a previous term */
    protected static void sendAppendEntriesRequest(RAFT r, long prev_index, long prev_term, long curr_term, long entryTerm,
                                                   long commit_index) {
        byte[] val=new byte[Integer.BYTES];
        Bits.writeInt(1, val, 0);

        LogEntries entries=createLogEntries(entryTerm, val);
        Message msg=new ObjectMessage(null, entries)
          .putHeader(r.getId(), new AppendEntriesRequest(r.getAddress(), curr_term,
                                                         prev_index, prev_term, entryTerm, commit_index))
          .setFlag(Message.TransientFlag.DONT_LOOPBACK); // don't receive my own request
        r.getDownProtocol().down(msg);
    }

    protected static void assertIndices(long expected_last, long expected_commit, long expected_term, RAFT... rafts) {
        SoftAssertions.assertSoftly(softly -> {
            for(RAFT r: rafts) {
                softly.assertThat(r.lastAppended()).as("RAFT.last_appended").isEqualTo(expected_last);
                softly.assertThat(r.log().lastAppended()).as("RAFT.log.last_appended").isEqualTo(expected_last);
                softly.assertThat(r.commitIndex()).as("RAFT.commit").isEqualTo(expected_commit);
                softly.assertThat(r.log().commitIndex()).as("RAFT.log.commit").isEqualTo(expected_commit);
                softly.assertThat(r.currentTerm()).as("RAFT.term").isEqualTo(expected_term);
                softly.assertThat(r.log().currentTerm()).as("RAFT.log.term").isEqualTo(expected_term);
            }
        });
    }

    protected static LogEntries createLogEntries(long curr_term, byte[] buf) {
        return new LogEntries().add(new LogEntry(curr_term, buf));
    }

    protected static void assertCommitTableIndeces(Address member, RAFT r, int commit_index, int match_index, int next_index) {
        CommitTable table=r.commitTable();
        assertThat(table).as("CommitTable").isNotNull();
        CommitTable.Entry e=table.get(member);
        assertThat(e).as("Entry for member %s", member).isNotNull();

        Util.waitUntilTrue(2000, 100,
                () -> e.commitIndex() == commit_index && e.matchIndex() == match_index && e.nextIndex() == next_index);

        SoftAssertions.assertSoftly(softly -> {
            softly.assertThat(e.commitIndex()).as("entry.commitIndex").isEqualTo(commit_index);
            softly.assertThat(e.matchIndex()).as("entry.matchIndex").isEqualTo(match_index);
            softly.assertThat(e.nextIndex()).as("entry.nextIndex").isEqualTo(next_index);
        });
    }

    protected static void expect(int expected_value, int actual_value) {
        assertThat(actual_value).isEqualTo(expected_value);
    }

    protected void addMemberC() throws Exception {
        createCluster();
        view = createView(2, 0, 1, 2);
        cluster.handleView(view);
    }

    private CounterStateMachine stateMachine(int index) {
        RAFT r = raft(index);
        assertThat(r).isNotNull();
        return (CounterStateMachine) r.stateMachine();
    }
}
