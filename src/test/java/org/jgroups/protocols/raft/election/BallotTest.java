package org.jgroups.protocols.raft.election;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.util.UUID;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.jgroups.raft.testfwk.RaftTestUtils.eventually;

/**
 * Tests which votes a ballot collects for a term, and when a round may begin.
 */
@Test(groups = Global.FUNCTIONAL, singleThreaded = true)
public class BallotTest {

    private static final long TERM = 2;

    // Bounds the rounds where some voter never answers.
    private static final long SHORT_TIMEOUT_MS = 50;

    private final Address a = UUID.randomUUID();
    private final Address b = UUID.randomUUID();
    private final Address c = UUID.randomUUID();
    private final List<Address> electorate = List.of(a, b, c);

    // The votes cast when the ballot asks for votes.
    private final Map<Address, VoteResponse> votes = new LinkedHashMap<>();
    private final List<Long> askedTerms = new ArrayList<>();
    private Runnable onAsk;
    private long timeoutMs;
    private Ballot ballot;

    @BeforeMethod
    protected void setUp() {
        votes.clear();
        askedTerms.clear();
        onAsk = () -> { };
        timeoutMs = SHORT_TIMEOUT_MS;
        ballot = new Ballot(this::castVotes, () -> timeoutMs);
    }

    public void testCollectsRoundVotes() {
        votes.put(a, vote(TERM));
        votes.put(b, vote(TERM));

        assertThat(ballot.collect(TERM, electorate)).containsOnlyKeys(a, b);
        assertThat(askedTerms).as("asks once, in the round's term").containsExactly(TERM);
    }

    @Test(timeOut = 10_000)
    public void testReturnsWhenAllVoted() {
        timeoutMs = TimeUnit.MINUTES.toMillis(1);
        for (Address voter : electorate)
            votes.put(voter, vote(TERM));

        assertThat(ballot.collect(TERM, electorate)).containsOnlyKeys(a, b, c);
    }

    public void testIgnoresOtherTerms() {
        votes.put(a, vote(TERM));
        // A vote from the previous round arrives late.
        votes.put(b, vote(TERM - 1));
        // A vote for a term the round never asked for.
        votes.put(c, vote(TERM + 1));

        assertThat(ballot.collect(TERM, electorate)).containsOnlyKeys(a);
    }

    public void testIgnoresNonVoters() {
        Address d = UUID.randomUUID();
        votes.put(a, vote(TERM));
        votes.put(d, vote(TERM));

        assertThat(ballot.collect(TERM, electorate)).containsOnlyKeys(a);
    }

    public void testRejectsUsedTerm() {
        ballot.collect(TERM, electorate);

        assertThatThrownBy(() -> ballot.collect(TERM, electorate)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ballot.collect(TERM - 1, electorate)).isInstanceOf(IllegalArgumentException.class);
        assertThat(askedTerms).as("rejected rounds never ask for votes").containsExactly(TERM);
    }

    public void testRejectsConcurrentRound() {
        votes.put(a, vote(TERM));
        votes.put(b, vote(TERM));

        // The round is in progress while it asks for votes.
        onAsk = () -> assertThatThrownBy(() -> ballot.collect(TERM + 1, electorate))
                .isInstanceOf(IllegalStateException.class);

        assertThat(ballot.collect(TERM, electorate))
                .as("the rejected round leaves the round in progress intact")
                .containsOnlyKeys(a, b);
        assertThat(askedTerms).containsExactly(TERM);
    }

    public void testCancelEndsRound() throws Exception {
        // Nobody answers, so the round waits for the whole timeout.
        timeoutMs = TimeUnit.MINUTES.toMillis(1);
        AtomicReference<Map<Address, VoteResponse>> collected = new AtomicReference<>();
        Thread voting = new Thread(() -> collected.set(ballot.collect(TERM, electorate)), "voting");
        voting.setDaemon(true);
        voting.start();
        assertThat(eventually(() -> voting.getState() == Thread.State.TIMED_WAITING, 10, TimeUnit.SECONDS))
                .as("the round waits for votes")
                .isTrue();

        ballot.cancel();

        voting.join(TimeUnit.SECONDS.toMillis(10));
        assertThat(voting.isAlive()).as("cancelling ends the round").isFalse();
        assertThat(collected.get()).isEmpty();
        assertThatThrownBy(() -> ballot.collect(TERM, electorate))
                .as("a cancelled round still uses its term")
                .isInstanceOf(IllegalArgumentException.class);
    }

    public void testCancelWithoutRound() {
        ballot.cancel();
        votes.put(a, vote(TERM));
        votes.put(b, vote(TERM));

        assertThat(ballot.collect(TERM, electorate)).containsOnlyKeys(a, b);
    }

    /**
     * Answers the ballot's request with the configured votes.
     *
     * @param term The term the ballot asks votes for.
     */
    private void castVotes(long term) {
        askedTerms.add(term);
        onAsk.run();
        votes.forEach(ballot::add);
    }

    /**
     * Creates a vote with the same log for every voter.
     *
     * @param term The term the vote was cast for.
     * @return The vote.
     */
    private static VoteResponse vote(long term) {
        return new VoteResponse(term, 1, 10);
    }
}
