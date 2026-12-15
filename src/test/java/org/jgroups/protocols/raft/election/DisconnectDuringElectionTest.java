package org.jgroups.protocols.raft.election;

import org.jgroups.Event;
import org.jgroups.Global;
import org.jgroups.protocols.raft.RAFT;
import org.jgroups.raft.testfwk.BlockingMessageInterceptor;
import org.jgroups.raft.testfwk.RaftCluster;
import org.jgroups.raft.tests.harness.BaseRaftElectionTest;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.jgroups.raft.testfwk.RaftTestUtils.eventually;
import static org.jgroups.raft.tests.harness.BaseRaftElectionTest.ALL_ELECTION_CLASSES_PROVIDER;

/**
 * A coordinator that disconnects while announcing a leader must not start another voting round.
 *
 * <p>
 * Another round runs in a higher term, and its vote requests make the announced leader step down. The remaining
 * members then have no leader and no view change to start a new election.
 * </p>
 */
@Test(groups = Global.FUNCTIONAL, singleThreaded = true, dataProvider = ALL_ELECTION_CLASSES_PROVIDER)
public class DisconnectDuringElectionTest extends BaseRaftElectionTest.ClusterBased<RaftCluster> {

    {
        createManually = true;
    }

    @AfterMethod
    protected void destroy() throws Exception {
        destroyCluster();
    }

    public void testDisconnectWhileAnnouncingLeader(Class<?> ignore) throws Exception {
        withClusterSize(3);
        createCluster();

        // Hold the voting thread while it sends the first announcement.
        // The leader is already installed locally at this point.
        AtomicReference<Thread> votingThread = new AtomicReference<>();
        BlockingMessageInterceptor announcement = cluster.addCommandInterceptor(m ->
                Objects.equals(m.src(), address(0))
                        && m.getHeader(election(0).getId()) instanceof LeaderElected
                        && votingThread.compareAndSet(null, Thread.currentThread()));

        cluster.handleView(createView(0, 0, 1, 2));
        assertThat(eventually(() -> announcement.numberOfBlockedMessages() == 1, 10, TimeUnit.SECONDS))
                .as("announcement should be held")
                .isTrue();
        long term = raft(0).currentTerm();

        // The coordinator leaves before the voting thread verifies the leader is installed.
        election(0).down(new Event(Event.DISCONNECT));
        announcement.releaseNext();

        // Waits for the voting thread to end, including any round it starts after the announcement.
        votingThread.get().join(TimeUnit.SECONDS.toMillis(10));
        assertThat(votingThread.get().isAlive())
                .as("voting thread should end in A")
                .isFalse();

        // A round in a higher term would make the announced leader step down.
        for (int i = 1; i < 3; i++) {
            RAFT r = raft(i);
            assertThat(r.currentTerm())
                    .as(this::dumpLeaderAndTerms)
                    .isEqualTo(term);
        }
    }

    @Override
    protected RaftCluster createNewMockCluster() {
        return new RaftCluster();
    }
}
