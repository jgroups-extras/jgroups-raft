package org.jgroups.protocols.raft.election;

import org.jgroups.Address;
import org.jgroups.util.ResponseCollector;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/**
 * Collects the votes of an election round.
 *
 * <p>
 * Each round collects the votes cast in its term by the members of its electorate. Votes for any other term belong to
 * another round, e.g., one delivered after its round ended, and never count. Terms identify rounds, so every round
 * needs a higher term than the one before.
 * </p>
 *
 * <p>
 * <b>Thread-safe</b>: Votes arrive on any thread while the round is in progress, and any thread may cancel it. Only one
 * round is in progress at a time.
 * </p>
 *
 * @author José Bolina
 * @since 2.0
 */
final class Ballot {

    private final LongConsumer openBallot;
    private final LongSupplier ballotTimeout;

    // A transition replaces the state, and a state never changes after creation.
    // Only the votes of an open round with a thread-safe collector.
    private final AtomicReference<State> state = new AtomicReference<>(new State.Close(0));

    /**
     * Creates a ballot without any round.
     *
     * @param openBallot    Asks the electorate to vote in the given term. Votes may arrive before it returns.
     * @param ballotTimeout Supplies how long a round waits for votes, in milliseconds.
     */
    Ballot(LongConsumer openBallot, LongSupplier ballotTimeout) {
        this.openBallot = openBallot;
        this.ballotTimeout = ballotTimeout;
    }

    /**
     * Runs a round in the term and returns its votes.
     *
     * <p>
     * Asks for votes once, on the calling thread, after the round accepts votes for the term. Then blocks until every
     * voter answered, the timeout elapses, or the round is cancelled. Votes arriving after this method returns are
     * dropped.
     * </p>
     *
     * @param term The term of the round, higher than the term of any previous round.
     * @param electorate The members whose votes count.
     * @return The votes cast in the term by members of the electorate, or an empty map if the round was cancelled. The
     *         map is immutable.
     * @throws IllegalStateException If another round is in progress.
     * @throws IllegalArgumentException If the term is not higher than the term of the previous round.
     */
    public Map<Address, VoteResponse> collect(long term, Collection<Address> electorate) {
        State.Open round = begin(term, electorate);
        try {
            openBallot.accept(term);
            round.votes().waitForAllResponses(ballotTimeout.getAsLong());
            Map<Address, VoteResponse> votes = round.snapshot();

            // If a ballot was cancelled concurrently, this update will return false.
            boolean completed = state.compareAndSet(round, new State.Close(term));
            return completed ? votes : Map.of();
        } finally {
            // Ends the round when asking for votes fail.
            state.compareAndSet(round, new State.Close(term));
        }
    }

    /**
     * Counts the vote toward the round in progress.
     *
     * <p>
     * The vote is dropped when no round is in progress, when it was cast in another term, or when the voter is not
     * part of the round's electorate. A later vote from the same voter replaces the earlier one.
     * </p>
     *
     * @param voter The member that cast the vote.
     * @param vote The vote.
     */
    public void add(Address voter, VoteResponse vote) {
        if (state.get() instanceof State.Open round && round.term() == vote.currTerm())
            round.votes().add(voter, vote);
    }

    /**
     * Cancels the round in progress.
     *
     * <p>
     * The round's {@link #collect(long, Collection)} returns at once without votes. The cancelled round's term still
     * counts as used. Cancelling without a round in progress has no effect.
     * </p>
     */
    public void cancel() {
        State previous = state.getAndUpdate(s -> s instanceof State.Open r ? new State.Close(r.term()) : s);

        // Resetting the collector wakes the waiting thread.
        if (previous instanceof State.Open round)
            round.votes().reset();
    }

    @Override
    public String toString() {
        return state.get().toString();
    }

    /**
     * Begins a round in the term.
     *
     * @param term The term of the round.
     * @param electorate The members whose votes count.
     * @return The round, now accepting votes.
     * @throws IllegalStateException If another round is in progress.
     * @throws IllegalArgumentException If the term is not higher than the term of the previous round.
     */
    private State.Open begin(long term, Collection<Address> electorate) {
        State current = state.get();
        if (current instanceof State.Open)
            throw new IllegalStateException(String.format("Round in term %d still in progress", current.term()));

        if (term <= current.term())
            throw new IllegalArgumentException(String.format("Term %d not higher than %d", term, current.term()));

        List<Address> voters = List.copyOf(electorate);
        State.Open round = new State.Open(term, voters, new ResponseCollector<>(voters));

        // Handle if a ballot was started concurrently.
        // We should *never* accept or initiate ballots concurrently, they should always be one after the other.
        if (!state.compareAndSet(current, round))
            throw new IllegalStateException(String.format("Concurrent round while beginning term %d", term));

        return round;
    }

    /**
     * The state of the ballot.
     */
    private sealed interface State {

        /**
         * The term of the current or last round.
         *
         * @return The term, or <code>0</code> before the first round.
         */
        long term();

        /**
         * No round in progress.
         *
         * @param term The term of the last round.
         */
        record Close(long term) implements State { }

        /**
         * A round in progress.
         *
         * @param term The term of the round.
         * @param voters The members whose votes count.
         * @param votes The votes collected so far.
         */
        record Open(long term, List<Address> voters, ResponseCollector<VoteResponse> votes) implements State {

            /**
             * Copies the votes collected so far.
             *
             * @return The voters that answered, with their votes.
             */
            public Map<Address, VoteResponse> snapshot() {
                // Reads each voter instead of iterating, so a concurrent cancel cannot break the copy.
                Map<Address, VoteResponse> collected = new HashMap<>();
                Map<Address, VoteResponse> results = votes.getResults();
                for (Address voter : voters) {
                    VoteResponse vote = results.get(voter);
                    if (vote != null)
                        collected.put(voter, vote);
                }
                return collected;
            }

            @Override
            public String toString() {
                return "term=" + term + ", votes=" + votes.getValidResults();
            }
        }
    }
}
