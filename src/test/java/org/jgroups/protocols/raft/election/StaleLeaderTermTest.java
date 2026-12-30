package org.jgroups.protocols.raft.election;

import static org.assertj.core.api.Assertions.assertThat;
import static org.jgroups.raft.tests.harness.BaseRaftElectionTest.ALL_ELECTION_CLASSES_PROVIDER;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.protocols.raft.RAFT;
import org.jgroups.raft.testfwk.PartitionedRaftCluster;
import org.jgroups.raft.testfwk.RaftTestUtils;
import org.jgroups.raft.tests.harness.BaseRaftElectionTest;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.testng.annotations.Test;

/**
 * A leader with a stale term must not keep a connected majority from electing a leader and committing.
 *
 * <p>
 * Voters A, B and C, and learner D. A misses every view after it is elected, so it never sees itself lose the
 * majority. B, C and D elect B in a higher term, then C and D lose the majority. When the cluster heals, A still
 * leads in the old term and C and D know the higher term.
 * </p>
 */
@Test(groups = Global.FUNCTIONAL, singleThreaded = true, dataProvider = ALL_ELECTION_CLASSES_PROVIDER)
public class StaleLeaderTermTest extends BaseRaftElectionTest.ClusterBased<PartitionedRaftCluster> {

    private static final byte[] BUF = { 0x1 };

    {
        clusterSize = 4;

        // Since it uses a data provider, it needs to execute per method to inject the values.
        recreatePerMethod = true;
    }

    @Override
    protected PartitionedRaftCluster createNewMockCluster() {
        return new PartitionedRaftCluster();
    }

    @Override
    protected void amendRAFTConfiguration(RAFT raft) {
        raft.members(List.of("A", "B", "C"));
        raft.synchronous(true);
    }

    /**
     * After the heal, the cluster elects a leader above every member's term and commits writes.
     *
     * @param ignore The election protocol of the run, used by the data provider.
     * @throws Exception If the cluster fails.
     */
    public void testHigherTermElectsNewLeader(Class<?> ignore) throws Exception {
        withClusterSize(4);
        createCluster();
        long id = 0;

        // A leads every member in the first term.
        cluster.handleView(createView(id++, 0, 1, 2, 3));
        waitUntilLeaderElected(10_000, 0, 1, 2);
        assertThat(raft(0).isLeader()).isTrue();
        long staleTerm = raft(0).currentTerm();

        // A misses every view from here on.
        // B, C and D elect a leader in a higher term without A.
        cluster.handleView(createView(id++, 1, 2, 3));
        waitUntilLeaderElected(10_000, 1, 2);
        assertThat(RaftTestUtils.eventually(() -> raft(3).currentTerm() > staleTerm, 10, TimeUnit.SECONDS))
                .as("learner D follows the higher term")
                .isTrue();
        long higherTerm = raft(2).currentTerm();

        // C and D lose the majority and the leader.
        cluster.handleView(createView(id++, 2, 3));
        assertThat(RaftTestUtils.eventually(() -> raft(2).leader() == null && raft(3).leader() == null,
                10, TimeUnit.SECONDS))
                .as("C and D lose the leader")
                .isTrue();

        // The cluster heals under A, which still leads in the stale term.
        cluster.handleView(createView(id++, 0, 2, 3));

        assertThat(RaftTestUtils.eventually(() -> {
            Address leader = raft(0).leader();
            return leader != null
                    && Objects.equals(leader, raft(2).leader())
                    && Objects.equals(leader, raft(3).leader())
                    && raft(0).currentTerm() > higherTerm;
        }, 10, TimeUnit.SECONDS))
                .as(() -> "A, C and D agree on a leader above every term\n" + dumpLeaderAndTerms())
                .isTrue();
        assertThat(raft(0).currentTerm()).isEqualTo(raft(2).currentTerm()).isEqualTo(raft(3).currentTerm());

        // A write through the new leader commits on the voters A and C.
        RAFT leader = raft(0).isLeader() ? raft(0) : raft(2);
        assertThat(leader.isLeader()).as("the leader is a voter in the view").isTrue();
        leader.set(BUF, 0, BUF.length, 10, TimeUnit.SECONDS);
        assertThat(leader.commitIndex()).as("the write commits").isEqualTo(leader.lastAppended());
    }
}
