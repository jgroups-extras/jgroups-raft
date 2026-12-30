package org.jgroups.protocols.raft.state;

import org.jgroups.Address;
import org.jgroups.logging.LogFactory;
import org.jgroups.protocols.raft.Log;
import org.jgroups.protocols.raft.RAFT;
import org.jgroups.util.Tuple;

import java.util.Objects;

import net.jcip.annotations.ThreadSafe;

/**
 * Keep track of part of the algorithm state. The state here is tightly synchronized and needs to be updated atomically.
 * <p>
 * Throughout the RAFT execution, the node updates the values for term, leader, and the election vote. The values need
 * to be updated atomically, following the term transition. This synchronization is necessary for clients to perceive
 * the same leaders and terms.
 * <p>
 * Utilizing both Ongaro's dissertation<sup>1</sup> and the original RAFT<sup>2</sup> article as the base. The relation
 * of all these variables in the state may not be clear. Starting with the assertion that a term only starts through a
 * new election. In other words, when updating the term, the leader is unknown. The term increases monotonically, and
 * some nodes might skip it due to connectivity issues.
 * <p>
 * All messages carry the sender's current term. On receiving a message, nodes verify and update. Messages with older
 * terms are discarded. A higher term causes the node to advance its term, set both the leader and vote to null, and
 * proceed with the message processing.
 * <p>
 * The leader value only updates to the elected leader (null -> new leader) or to step down (leader -> null). Updating
 * the leader directly to another throws an exception. The election vote follows the same logic.
 * <p>
 * In summary, the logic follows that updating to a received higher term sets the leader and vote to null. Later, when
 * the leader is known, the update within the same term is accepted since the current term leader is still null.
 *
 * @author José Bolina
 * @since 1.0.12
 * @see <a href="https://github.com/ongardie/dissertation">1: Ongaro's dissertation</a>
 * @see <a href="https://www.usenix.org/node/184041.">2: RAFT paper</a>
 */
@ThreadSafe
public class RaftState {

    private static final org.jgroups.logging.Log LOG = LogFactory.getLog(RAFT.class);

    private final RaftStateMutator mutator;
    private Address leader;
    private long term;
    private Address votedFor;

    public RaftState(RaftStateMutator mutator) {
        this.mutator = mutator;
    }

    public synchronized Address leader() {
        return leader;
    }

    public synchronized long currentTerm() {
        return term;
    }

    public synchronized Address votedFor() {
        return votedFor;
    }

    /**
     * Returns the leader and the current term read together.
     *
     * <p>
     * Reading them separately could pair a leader with a term it does not lead.
     * </p>
     *
     * @return the leader, or {@code null} if none is known, and the current term.
     */
    public synchronized Tuple<Address, Long> leaderAndTerm() {
        return new Tuple<>(leader, term);
    }

    /**
     * Advances the term for leader election.
     * <p>
     * This automatically sets the {@link #leader} and {@link #votedFor} to null.
     * </p>
     *
     * @return The new term.
     * @see #tryAdvanceTerm(long)
     */
    public long advanceTermForElection() {
        while (true) {
            long current = currentTerm();
            if (tryAdvanceTerm(current + 1) == 1) {
                return currentTerm();
            }
        }
    }

    /**
     * Try advancing the term, and if succeeding, the leader is null.
     *
     * @param newTerm The term to advance to.
     * @return Has the same result as <code>Long.compare(newTerm, currentTerm());</code>.
     * @see #tryAdvanceTermAndLeader(long, Address)
     */
    public int tryAdvanceTerm(long newTerm) {
        return tryAdvanceTermAndLeader(newTerm, null);
    }

    /**
     * Try to advance the current term and set the leader.
     * <p>
     * A lower term has no effect. A higher term updates the node's current term to {@param newTerm}, and the leader to
     * {@param newLeader} and vote to <code>null</code>. The term and vote are written to disk.
     *
     * @param newTerm New term to update to.
     * @param newLeader The leader to update in case the term advances.
     * @return Has the same result as <code>Long.compare(newTerm, currentTerm());</code>. That is, -1 if the
     *         {@code newTerm < currentTerm()}, 0 if both are equal, and 1 if {@code currentTerm()} is higher.
     */
    public int tryAdvanceTermAndLeader(long newTerm, Address newLeader) {
        boolean saveVote = false;
        boolean saveTerm = false;
        synchronized (this) {
            // Step down uses the term `0`. It does not update the term, only the leader to null.
            if (newTerm > 0 && newTerm < term) return -1;
            if (newTerm == term && newLeader == null) return 0;
            if (newTerm > term) {
                LOG.trace("changed term from %d -> %d", term, newTerm);

                term = newTerm;
                saveTerm = true;
                saveVote = votedFor != null;
                votedFor = null;
                // To not invoke the leader change listener twice.
                this.leader = null;
            }
            setLeader(newLeader);
        }

        if (saveTerm) mutator.currentTerm(currentTerm());
        if (saveVote) mutator.votedFor(votedFor());

        return saveTerm ? 1 : 0;
    }

    /**
     * Update the leader in the current term.
     * <p>
     * A leader can not change within the same term. The update only happens when a new leader is elected
     * (null -> new leader) or when the leader steps down (current leader -> null).
     *
     * @param newLeader The new leader to update to.
     * @throws IllegalStateException If trying to update between different leaders in the same term.
     */
    public synchronized void setLeader(Address newLeader) {
        if (this.leader != null && newLeader != null && !Objects.equals(this.leader, newLeader))
            throw new IllegalStateException(String.format("Changing leader %s to %s illegally", this.leader, newLeader));

        boolean updated = newLeader == null || this.leader == null;
        Address previous = this.leader;
        this.leader = newLeader;

        // We only should invoke the listener when a new leader is set/step down.
        if (updated) {
            LOG.trace("change leader from %s -> %s", previous, newLeader);
            mutator.onLeaderUpdate(this.leader);
        }
    }

    /**
     * Votes for the candidate in the term.
     *
     * <p>
     * The node votes only when the term is its current term and it has not voted for another member in that term.
     * The check and the vote are one atomic step against concurrent votes and term changes. A new vote is written to
     * disk before the method returns.
     * </p>
     *
     * @param candidate The member asking for the vote.
     * @param term The term of the vote request.
     * @return <code>true</code> if the node votes for the candidate in the term, <code>false</code> otherwise.
     * @throws NullPointerException If the candidate is <code>null</code>.
     */
    public boolean voteFor(Address candidate, long term) {
        Objects.requireNonNull(candidate, "Candidate must not be null");
        synchronized (this) {
            if (term != this.term) return false;
            // A repeat vote for the same candidate needs no new write.
            if (votedFor != null) return Objects.equals(votedFor, candidate);
            votedFor = candidate;
        }

        if (LOG.isTraceEnabled())
            LOG.trace("voted for %s in term %d", candidate, term);

        // Reads the vote again because a concurrent term advance may have cleared it.
        mutator.votedFor(votedFor());
        return true;
    }

    /**
     * Read the state information from the {@link RAFT}'s log.
     */
    public void reload(Log log) {
        if (log != null) {
            synchronized (this) {
                term = log.currentTerm();
                votedFor = log.votedFor();
                // A leader learned before the log was loaded might belong to a different term than the loaded one.
                setLeader(null);
            }
        }
    }

    @Override
    public String toString() {
        return "[leader=" + leader + ", term=" + term + ", voted=" + votedFor + "]";
    }

    public interface RaftStateMutator {

        void votedFor(Address member);

        void currentTerm(long term);

        void onLeaderUpdate(Address member);
    }
}
