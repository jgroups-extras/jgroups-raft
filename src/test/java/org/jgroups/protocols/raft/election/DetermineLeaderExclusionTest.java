package org.jgroups.protocols.raft.election;

import static org.assertj.core.api.Assertions.assertThat;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.View;
import org.jgroups.protocols.raft.ELECTION;
import org.jgroups.util.UUID;

import java.util.HashMap;
import java.util.Map;

import org.testng.annotations.Test;

/**
 * Tests for {@link BaseElection#determineLeader(Map, Address)} exclusion logic.
 *
 * <p>
 * Uses a standalone {@link ELECTION} instance with a manually configured view and votes
 * to verify the runner-up selection when the highest node is excluded.
 * </p>
 */
@Test(groups = Global.FUNCTIONAL, singleThreaded = true)
public class DetermineLeaderExclusionTest {

    private final Address a = UUID.randomUUID();
    private final Address b = UUID.randomUUID();
    private final Address c = UUID.randomUUID();

    /**
     * No exclusion -- returns the highest node (first in view on tie).
     */
    public void testNoExclusion() {
        ELECTION election = createElection(a, b, c);

        Address leader = election.determineLeader(sameVotes(1, 10, a, b, c), null);
        // All tie, first in view wins.
        assertThat(leader).isEqualTo(a);
    }

    /**
     * Excluded node ties with others -- returns runner-up.
     */
    public void testExcludedNodeTiesReturnsRunnerUp() {
        ELECTION election = createElection(a, b, c);

        // Exclude A (first in view, would normally win the tie).
        Address leader = election.determineLeader(sameVotes(1, 10, a, b, c), a);
        assertThat(leader).isEqualTo(b);
    }

    /**
     * Excluded node is strictly ahead -- returns null to signal retry.
     */
    public void testExcludedNodeStrictlyAheadReturnsNull() {
        ELECTION election = createElection(a, b, c);

        // A has a longer log than B and C.
        Map<Address, VoteResponse> votes = Map.of(
                a, new VoteResponse(1, 1, 20),
                b, new VoteResponse(1, 1, 10),
                c, new VoteResponse(1, 1, 10));

        Address leader = election.determineLeader(votes, a);
        assertThat(leader).isNull();
    }

    /**
     * Excluded node is NOT the highest -- exclusion is irrelevant, returns the actual highest.
     */
    public void testExcludedNodeNotHighest() {
        ELECTION election = createElection(a, b, c);

        // C has the highest log.
        Map<Address, VoteResponse> votes = Map.of(
                a, new VoteResponse(1, 1, 5),
                b, new VoteResponse(1, 1, 5),
                c, new VoteResponse(1, 1, 20));

        // Exclude A, but C is highest -- A exclusion is irrelevant.
        Address leader = election.determineLeader(votes, a);
        assertThat(leader).isEqualTo(c);
    }

    /**
     * Excluded node has higher term -- returns null even if others have higher index.
     */
    public void testExcludedNodeHigherTermReturnsNull() {
        ELECTION election = createElection(a, b, c);

        // A has higher term but lower index.
        Map<Address, VoteResponse> votes = Map.of(
                a, new VoteResponse(1, 2, 5),
                b, new VoteResponse(1, 1, 100),
                c, new VoteResponse(1, 1, 100));

        Address leader = election.determineLeader(votes, a);
        assertThat(leader).isNull();
    }

    /**
     * Only two nodes, excluded ties with the other -- returns the other.
     */
    public void testTwoNodesExcludedTies() {
        ELECTION election = createElection(a, b);

        Address leader = election.determineLeader(sameVotes(1, 10, a, b), a);
        assertThat(leader).isEqualTo(b);
    }

    /**
     * Missing vote from a node -- only nodes with responses are considered.
     */
    public void testMissingVote() {
        ELECTION election = createElection(a, b, c);

        // C did not respond.
        Address leader = election.determineLeader(sameVotes(1, 10, a, b), a);
        assertThat(leader).isEqualTo(b);
    }

    /**
     * Creates an election whose view holds the members, in order.
     *
     * @param members The view members, the first one as coordinator.
     * @return The election.
     */
    private static ELECTION createElection(Address... members) {
        ELECTION election = new ELECTION();
        election.view = View.create(members[0], 1, members);
        return election;
    }

    /**
     * Creates the votes of members with identical logs.
     *
     * @param lastLogTerm The term of every voter's last log entry.
     * @param lastLogIndex The index of every voter's last log entry.
     * @param voters The members that voted.
     * @return The votes, by voter.
     */
    private static Map<Address, VoteResponse> sameVotes(long lastLogTerm, long lastLogIndex, Address... voters) {
        Map<Address, VoteResponse> votes = new HashMap<>();
        for (Address voter : voters)
            votes.put(voter, new VoteResponse(1, lastLogTerm, lastLogIndex));
        return votes;
    }
}
