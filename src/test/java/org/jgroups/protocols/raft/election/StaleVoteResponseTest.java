package org.jgroups.protocols.raft.election;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.Header;
import org.jgroups.Message;
import org.jgroups.protocols.raft.RAFT;
import org.jgroups.raft.testfwk.BlockingMessageInterceptor;
import org.jgroups.raft.testfwk.RaftCluster;
import org.jgroups.raft.tests.harness.BaseRaftElectionTest;

import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.jgroups.raft.testfwk.RaftTestUtils.eventually;
import static org.jgroups.raft.tests.harness.BaseRaftElectionTest.ALL_ELECTION_CLASSES_PROVIDER;

/**
 * A vote response from a previous voting round must not count toward the majority of the current round.
 * <p>
 * Reproduces the CI failure of {@link ElectionsTest#testElectionFollowersHigherTerm(Class)}. A response from the
 * first election arrives after the coordinator started a new round, while the followers already moved to a higher
 * term. Counted, it gives the coordinator a majority in a term lower than the followers', so the coordinator installs
 * itself as leader and the followers reject the announcement.
 * </p>
 */
@Test(groups = Global.FUNCTIONAL, singleThreaded = true, dataProvider = ALL_ELECTION_CLASSES_PROVIDER)
public class StaleVoteResponseTest extends BaseRaftElectionTest.ClusterBased<RaftCluster> {

    {
        createManually = true;
    }

    @AfterMethod
    protected void destroy() throws Exception {
        destroyCluster();
    }

    public void testStaleVoteResponseDoesNotCountTowardMajority(Class<?> ignore) throws Exception {
        withClusterSize(3);
        createCluster();

        // Hold C's vote response of the first election.
        // A still wins that election with its own vote and B's.
        BlockingMessageInterceptor staleResponses = cluster.addDeferringInterceptor(m ->
                Objects.equals(m.src(), address(2)) && hasHeader(m, VoteResponse.class));

        cluster.handleView(createView(0, 0, 1, 2));
        waitUntilLeaderElected(10_000, 0, 1, 2);
        waitUntilVotingThreadStops(10_000, 0, 1, 2);
        assertThat(raft(0).leader()).isEqualTo(address(0));
        staleResponses.assertNumberOfBlockedMessages(1);

        // The followers move to a higher term than the coordinator's next round, as ElectionsTest does.
        // Two terms ahead keeps the scenario to one failing round once stale responses are dropped.
        long followersTerm = raft(0).currentTerm() + 2;
        raft(1).setLeaderAndTerm(null, followersTerm);
        raft(2).setLeaderAndTerm(null, followersTerm);

        // Hold the vote request of the next round only.
        // The coordinator resets its votes before sending the request, so a held request means the new round began.
        AtomicBoolean firstRequest = new AtomicBoolean(true);
        BlockingMessageInterceptor roundStarted = cluster.addDeferringInterceptor(m ->
                hasHeader(m, VoteRequest.class) && firstRequest.compareAndSet(true, false));

        // A long timeout keeps the round open while the test thread delivers the held messages.
        election(0).voteTimeout(2_000);
        election(0).startVotingThread();
        assertThat(eventually(() -> roundStarted.numberOfBlockedMessages() == 1, 10, TimeUnit.SECONDS)).isTrue();

        // Deliver the stale response inside the new round, then the request.
        // The followers drop the request because of their higher term, so only the coordinator votes for itself.
        staleResponses.releaseNext();
        roundStarted.releaseNext();

        // Every member must agree on the leader and the term.
        // Counting the stale response elects the coordinator in a term the followers reject, leaving them leaderless.
        BooleanSupplier agreed = () -> {
            RAFT[] rafts = rafts();
            Address leader = rafts[0].leader();
            long term = rafts[0].currentTerm();
            return leader != null && Arrays.stream(rafts)
                    .allMatch(r -> leader.equals(r.leader()) && r.currentTerm() == term);
        };
        assertThat(eventually(agreed, 10, TimeUnit.SECONDS))
                .withFailMessage(this::dumpLeaderAndTerms)
                .isTrue();
    }

    private static boolean hasHeader(Message m, Class<? extends Header> type) {
        for (Header h : m.getHeaders().values()) {
            if (type.isInstance(h))
                return true;
        }
        return false;
    }

    @Override
    protected RaftCluster createNewMockCluster() {
        return new RaftCluster();
    }
}
