package org.jgroups.protocols.raft.election;

import static org.jgroups.Message.Flag.OOB;
import static org.jgroups.Message.TransientFlag.DONT_LOOPBACK;

import org.jgroups.Address;
import org.jgroups.EmptyMessage;
import org.jgroups.Event;
import org.jgroups.Message;
import org.jgroups.View;
import org.jgroups.annotations.ManagedAttribute;
import org.jgroups.annotations.ManagedOperation;
import org.jgroups.annotations.Property;
import org.jgroups.conf.AttributeType;
import org.jgroups.protocols.raft.Log;
import org.jgroups.protocols.raft.RAFT;
import org.jgroups.protocols.raft.RaftHeader;
import org.jgroups.raft.internal.metrics.ElectionProtocolMetrics;
import org.jgroups.raft.metrics.LatencyMetrics;
import org.jgroups.raft.util.RaftClassConfigurator;
import org.jgroups.raft.util.TimeService;
import org.jgroups.raft.util.Utils;
import org.jgroups.stack.Protocol;
import org.jgroups.util.MessageBatch;
import org.jgroups.util.Tuple;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Abstract leader election algorithm functionalities.
 * <p>
 * This abstraction includes the voting mechanism and handles messages and events from the stack. All the election
 * algorithms extend this class. For more information, see the concrete implementations.
 *
 * @author Bela Ban
 * @see org.jgroups.protocols.raft.ELECTION
 * @see org.jgroups.protocols.raft.ELECTION2
 */
public abstract class BaseElection extends Protocol {

    public static final short VOTE_REQ = 3000;
    public static final short VOTE_RSP = 3001;
    public static final short LEADER_ELECTED = 3005;
    public static final short PRE_VOTE_REQ = 3006;
    public static final short PRE_VOTE_RSP = 3007;
    public static final short RETRIEVE_LEADER_ELECTED = 3008;

    static {
        RaftClassConfigurator.initialize();
    }

    @Property(description = "Max time (ms) to wait for vote responses", type = AttributeType.TIME)
    protected long vote_timeout = 600;

    protected RAFT raft;

    private final Object lock = new Object();
    private final ElectionRunner voting_thread = new ElectionRunner("voting-thread", this::runVotingProcess);
    private final Ballot ballot = new Ballot(this::sendVoteRequest, () -> vote_timeout);
    private volatile boolean stopVoting;

    private ElectionProtocolMetrics metrics;
    private volatile long electionStartNanos;
    private volatile Instant electionStart;
    private volatile Instant electionEnd;

    @ManagedAttribute(description = "Number of voting rounds initiated by the coordinator")
    protected int num_voting_rounds;

    protected volatile View view;

    public long voteTimeout() {
        return vote_timeout;
    }

    /**
     * Defines the default timeout in milliseconds to utilize during any election operation.
     *
     * @param timeoutMs Timeout value in milliseconds.
     * @return This election instance.
     * @throws IllegalArgumentException In case timeout is less than or equal to 0.
     */
    public BaseElection voteTimeout(long timeoutMs) {
        if (timeoutMs <= 0) throw new IllegalArgumentException("Timeout should be greater than 0.");

        this.vote_timeout = timeoutMs;
        return this;
    }

    public RAFT raft() {
        return raft;
    }

    public BaseElection raft(RAFT r) {
        raft = r;
        return this;
    }

    @ManagedAttribute(description = "Is the voting thread (only on the coordinator) running?")
    public boolean isVotingThreadRunning() {
        synchronized (lock) {
            return voting_thread.isRunning();
        }
    }

    @ManagedOperation(description = "Trigger the voting process (only on the coordinator)")
    public boolean runVotingThread() {
        if (isViewCoordinator()) {
            startVotingThread();
            return isVotingThreadRunning();
        }
        return false;
    }

    @ManagedAttribute(description = "Instant a new election started", type = AttributeType.TIME)
    public Instant electionStart() {
        return electionStart;
    }

    @ManagedAttribute(description = "Instant a new election ended", type = AttributeType.TIME)
    public Instant electionEnd() {
        return electionEnd;
    }

    @ManagedAttribute(description = "Time in milliseconds since the last election ended", type = AttributeType.TIME)
    public long timeSinceLastElection() {
        if (electionEnd == null)
            return -1;

        return Duration.between(electionEnd, raft.timeService().now()).toMillis();
    }

    @ManagedAttribute(description = "Mean latency for leader election in nanoseconds", type = AttributeType.TIME, unit = TimeUnit.NANOSECONDS)
    public double electionMeanLatency() {
        if (metrics == null)
            return -1;

        return metrics.election().getAvgLatency();
    }

    protected abstract void handleView(View v);

    @Override
    public void resetStats() {
        super.resetStats();
        num_voting_rounds = 0;
        metrics = (raft != null && raft.statsEnabled()) || statsEnabled() ? new ElectionProtocolMetrics() : null;
    }

    @Override
    public void init() throws Exception {
        super.init();
        raft = RAFT.findProtocol(RAFT.class, this, false);
    }

    @Override
    public void start() throws Exception {
        super.start();
        if ((raft != null && raft.statsEnabled()) || statsEnabled())
            metrics = new ElectionProtocolMetrics();
    }

    @Override
    public void stop() {
        stopVotingThreadInternal();
        // The voting thread may be waiting for votes.
        // Cancelling ends its round without a leader.
        ballot.cancel();
        if (raft != null)
            raft.setLeaderAndTerm(null);
        this.view = null;
    }

    @Override
    public Object down(Event evt) {
        switch (evt.getType()) {
            case Event.DISCONNECT:
                // A leaving member must not run voting rounds.
                // Otherwise, its voting thread sees the leader cleared and starts a round in a higher term.
                // That round's vote requests demote the leader.
                stopVotingThreadInternal();
                ballot.cancel();
                raft.setLeaderAndTerm(null);
                break;
            case Event.VIEW_CHANGE:
                handleView(evt.getArg());
                break;
            default:
                break;
        }
        return down_prot.down(evt);
    }

    @Override
    public Object up(Event evt) {
        if (evt.getType() == Event.VIEW_CHANGE)
            handleView(evt.getArg());
        return up_prot.up(evt);
    }

    @Override
    public Object up(Message msg) {
        RaftHeader hdr = msg.getHeader(id);
        if (hdr != null) {
            handleMessage(msg, hdr);
            return null;
        }
        return up_prot.up(msg);
    }

    @Override
    public void up(MessageBatch batch) {
        for (Iterator<Message> it = batch.iterator(); it.hasNext(); ) {
            Message msg = it.next();
            RaftHeader hdr = msg.getHeader(id);
            if (hdr != null) {
                it.remove();
                handleMessage(msg, hdr);
            }
        }
        if (!batch.isEmpty())
            up_prot.up(batch);
    }

    /**
     * @return election latency metrics, or disabled metrics if stats are off.
     */
    public LatencyMetrics electionLatency() {
        return metrics != null ? metrics.election() : LatencyMetrics.disabled();
    }

    protected void handleMessage(Message msg, RaftHeader hdr) {
        if (hdr instanceof LeaderElected) {
            handleLeaderElected(msg, (LeaderElected) hdr);
            return;
        }

        if (hdr instanceof RetrieveLeaderElected rle) {
            handleRetrieveLeaderElected(msg.src(), rle.currTerm());
            return;
        }

        if (hdr instanceof VoteRequest) {
            handleVoteRequest(msg, (VoteRequest) hdr);
            return;
        }

        if (hdr instanceof VoteResponse) {
            handleVoteResponse(msg, (VoteResponse) hdr);
        }
    }

    protected boolean isViewCoordinator() {
        return Objects.equals(this.view.getCoord(), local_addr);
    }

    private void handleLeaderElected(Message msg, LeaderElected hdr) {
        long term = hdr.currTerm();
        Address leader = hdr.leader();
        View v = this.view;
        // Only receive messages with null view when running tests with mock cluster.
        // Otherwise, need to make sure the leader is the current view and there's still a majority.
        // The view could change between the leader is decided and the message arrives.
        if (v == null || (isLeaderInView(leader, v) && isMajorityAvailable(v, raft))) {
            // Tries to install the new leader.
            // We only ever stop the voting thread in case the installation goes through.
            // This is necessary to handle partitioning cases with coordinator changes in the view.
            // See: https://github.com/jgroups-extras/jgroups-raft/issues/306
            int res = raft.trySetLeaderAndTerm(leader, term); // possibly changes the role
            log.trace("%s <- %s: %s (%d)", local_addr, msg.src(), hdr, res);
            if (res >= 0) {
                stopVotingThread(); // only on the coord

                // Non-coordinator members do not initiate the voting process, so we only track the instant it ended.
                // A node without a view is not the coordinator, and on a FORK stack, RAFT may not be started yet.
                if (v != null && Objects.equals(v.getCoord(), local_addr)) {
                    electionEnd = raft.timeService().now();
                }
            }
        } else {
            log.trace("%s <- %s: %s after leader left (%s)", local_addr, msg.src(), hdr, v);
        }
    }

    /**
     * Handles a member asking the coordinator for the leader and its term.
     *
     * <p>
     * A sender in a higher term shows that the known leader is stale. The node then moves to that term, forgets the
     * leader and, as coordinator, elects a new one above it. Otherwise, the coordinator replies with the known leader,
     * or forgets a leader that is asking, because that leader restarted its stack.
     * </p>
     *
     * @param sender The member asking for the leader.
     * @param senderTerm The current term of the sender.
     */
    private void handleRetrieveLeaderElected(Address sender, long senderTerm) {
        // Advancing the term drops the stale leader, which steps down if it is this node.
        // Term = 0 means to step down the current leader, so let's add a check and avoid that.
        if (senderTerm > 0 && raft.currentTerm(senderTerm) > 0) {
            log.debug("%s: %s is in a higher term %d, starting new election", local_addr, sender, senderTerm);
            if (isViewCoordinator())
                startVotingThread();
            return;
        }

        Tuple<Address, Long> entry = raft.leaderAndTerm();
        Address leader = entry.val1();
        if (leader == null)
            return;

        if (Objects.equals(leader, sender)) {
            // The leader restarted its stack without leaving the view, no there was no view change revealing it.
            // This could happen when running with FORK, and stopping only the raft part, and the underlying channel still runs.
            // Handle it as a lost leader, forget it and elect a new one in a higher term.
            if (isViewCoordinator()) {
                log.debug("%s: leader %s restarted its stack, starting a new election", local_addr, sender);
                raft.setLeaderAndTerm(null);
                startVotingThread();
            }
            return;
        }

        sendLeaderElectedMessageUntracked(sender, leader, entry.val2());
    }

    /**
     * Handle a received VoteRequest sent by the coordinator; send back the last log term and index. Restricts execution
     * to a single process per term. Do not reply the request if voted for another process in the same term.
     *
     * @param msg The received message.
     * @param hdr The received header.
     */
    private void handleVoteRequest(Message msg, VoteRequest hdr) {
        Address sender = msg.src();
        long new_term = hdr.currTerm();
        if (log.isTraceEnabled())
            log.trace("%s <- %s: VoteRequest(term=%d)", local_addr, sender, new_term);

        if (!raft.canHandleRequests()) {
            log.trace("%s: node is degraded, not voting for %s in term %d", local_addr, sender, new_term);
            return;
        }

        int result = raft.currentTerm(new_term);
        switch (result) {
            case -1: // new_term < current_term
                log.trace("%s: received vote request from %s with term=%d (current_term=%d); dropping vote response",
                        local_addr, sender, new_term, raft.currentTerm());
                return;
            case 1: // new_term > current_term
                log.trace("%s: received vote request from %s with higher term %d; accepting request",
                        local_addr, sender, new_term);
                break;
            case 0:
                log.trace("%s: received vote request from %s at same term %d", local_addr, sender, new_term);
                break;
            default:
                throw new IllegalStateException("Unknown term result: " + result);
        }

        if (!raft.members().contains(raft.raftId())) {
            log.trace("%s: is a learner, it does not vote; dropping request from %s",
                    local_addr, sender);
            return;
        }

        Log log_impl = raft.log();
        if (log_impl == null)
            return;

        // Checking and recording the vote is one step so concurrent requests in the term cast a single vote.
        if (!raft.voteFor(sender, new_term)) {
            log.trace("%s: did not vote for %s in term %d (voted for %s, current term %d); dropping vote request",
                    local_addr, sender, new_term, raft.votedFor(), raft.currentTerm());
            return;
        }
        long my_last_index = raft.lastAppended();
        long my_last_term = raft.entryTerm(my_last_index);
        sendVoteResponse(sender, new_term, my_last_term, my_last_index);
    }

    private void handleVoteResponse(Message msg, VoteResponse hdr) {
        ballot.add(msg.src(), hdr);
    }

    /**
     * Picks the leader among the view members that voted.
     *
     * <p>
     * The leader is the voter with the most up-to-date log. Among equally up-to-date voters, the first in the view
     * wins. When the excluded member is the most up-to-date, an equally up-to-date voter is picked instead.
     * </p>
     *
     * @param votes The votes of the round, by voter.
     * @param exclude A member to avoid electing, or <code>null</code>.
     * @return The leader, or <code>null</code> when no view member voted or the excluded member is strictly more
     *         up-to-date than every other voter.
     */
    protected Address determineLeader(Map<Address, VoteResponse> votes, Address exclude) {
        Address leader = null;
        VoteResponse highest = null;
        for (Address mbr : view.getMembersRaw()) {
            VoteResponse rsp = votes.get(mbr);
            if (rsp == null)
                continue;
            if (highest == null || rsp.compareTo(highest) > 0) {
                leader = mbr;
                highest = rsp;
            }
        }

        // Excluded node is the highest, find a runner-up with the same term/index.
        // Equal term and index means equally up-to-date, safe to elect.
        // No runner-up means the excluded node is strictly ahead, return null to signal retry.
        if (Objects.equals(leader, exclude) && highest != null) {
            for (Address mbr : view.getMembersRaw()) {
                if (Objects.equals(mbr, exclude))
                    continue;
                VoteResponse rsp = votes.get(mbr);
                if (rsp != null && rsp.compareTo(highest) == 0)
                    return mbr;
            }
            return null;
        }

        return leader;
    }

    /**
     * The mechanism for deciding a new leader.
     *
     * <p>
     * Increases its term and queries all participants about their term and log index information. The thread blocks
     * (with a timeout) waiting for responses. If the majority replies, the process with the highest term and index is elected.
     * The process keeps running until a leader is elected or the majority is lost.
     * </p>
     *
     * @param exclude address to exclude from leader candidacy, or {@code null} for no exclusion.
     * @param result  future to complete with the elected leader's address, or exceptionally on failure.
     *                If cancelled by the caller, the voting thread stops.
     */
    private void runVotingProcess(Address exclude, CompletableFuture<Address> result) {
        // If the thread is interrupted, means the voting thread was already stopped.
        // We place this here just as a shortcut to not increase the term in RAFT.
        if (Thread.interrupted()) {
            stopVotingThreadInternal();
            result.completeExceptionally(new InterruptedException("Election voting thread interrupted"));
            return;
        }

        // The caller cancelled the future, stop the voting thread.
        if (result.isCancelled() || result.isCompletedExceptionally()) {
            stopVotingThreadInternal();
            return;
        }

        // If externally put to stop, verify if is possible to stop.
        if (stopVoting && (!isMajorityAvailable() || raft.leader() != null)) {
            // Only stop in case there is no majority or the leader is already null.
            // Otherwise, keep running.
            stopVotingThreadInternal();

            // A leader may have been set externally, just to be on the safe side.
            Address leader = raft.leader();
            if (leader != null) {
                result.complete(leader);
            } else {
                result.completeExceptionally(new IllegalStateException("Election stopped without electing a leader"));
            }
            return;
        }

        // Hold the lock so a concurrent view change either sees the voting thread stopped or is still in this block.
        // Otherwise, a voter joining between the check and the stop would leave no election running.
        Collection<Address> electorate;
        synchronized (lock) {
            View electionView = this.view;
            electorate = filterToRaftMembers(electionView.getMembersRaw());

            // Without a majority in the view, no round can succeed.
            // Stop before creating a new term.
            // Otherwise, every attempt creates a term that will never succeed.
            if (electorate.size() < raft.majority()) {
                if (log.isDebugEnabled())
                    log.debug("%s: only %d voters in view %s (majority=%d), stopping voting thread",
                            local_addr, electorate.size(), electionView, raft.majority());

                stopVotingThreadInternal();
                result.completeExceptionally(new IllegalStateException("No majority of voters in the view"));
                return;
            }
        }

        long new_term = raft.createNewTerm();
        num_voting_rounds++;

        TimeService time = raft.timeService();
        long start = time.nanos();

        // wait for responses from all members or for vote_timeout ms, whichever happens first:
        Map<Address, VoteResponse> votes = ballot.collect(new_term, electorate);
        long duration = TimeUnit.NANOSECONDS.toMillis(time.interval(start));

        int majority = raft.majority();
        if (votes.size() >= majority) {
            Address leader = determineLeader(votes, exclude);

            // The excluded node has the highest term/index.
            // Do not elect a less up-to-date node, instead we retry the round.
            // In a healthy cluster, followers will have caught up and a non-excluded node will tie for highest on a future round.
            if (leader == null && exclude != null) {
                log.trace("%s: excluded node %s is strictly ahead, retrying", local_addr, exclude);
                stopVoting = false;
                return;
            }

            log.trace("%s: collected votes from %s in %d ms (majority=%d) -> leader is %s (new_term=%d)",
                    local_addr, votes, duration, majority, leader, new_term);

            // Set as leader locally before sending the message.
            // This should avoid any concurrent joiners. See: https://github.com/jgroups-extras/jgroups-raft/issues/253
            raft.setLeaderAndTerm(leader, new_term);
            sendLeaderElectedMessage(leader, new_term); // send to all - self

            // Hold intrinsic lock while verifying.
            // If a view updates while this verification happens, it could lead to liveness issue where the
            // voting thread does not continue to run, keeping a leader that left the cluster.
            synchronized (lock) {
                // Check whether majority still in place between the collection of all votes to determining the leader.
                // We must stop the voting thread and set the leader as null.
                if (!isMajorityAvailable()) {
                    log.trace("%s: majority lost (%s) before elected (%s)", local_addr, view, leader);
                    stopVotingThreadInternal();
                    raft.setLeaderAndTerm(null);
                    result.completeExceptionally(new IllegalStateException("Majority lost during election"));
                    return;
                }

                // The elected leader must still be in the view and still be installed locally.
                // It may have stepped down while the announcement was in flight, e.g., removing itself while election runs.
                // Check while holding the lock.
                if (isLeaderInView(leader, view) && Objects.equals(leader, raft.leader())) {
                    stopVotingThreadInternal();
                    result.complete(leader);
                    return;
                }
            }

            if (log.isTraceEnabled())
                log.trace("%s: leader (%s) not in view anymore, retrying", local_addr, leader);

            stopVoting = false;
        } else if (log.isTraceEnabled())
            log.trace("%s: collected votes from %s in %d ms (majority=%d); starting another voting round",
                    local_addr, votes, duration, majority);
    }

    private Collection<Address> filterToRaftMembers(Address... allMembers) {
        Collection<String> raftMembers = raft.members();
        return Arrays.stream(allMembers)
                .filter(address -> raftMembers.contains(Utils.extractRaftId(address)))
                .collect(Collectors.toList());
    }

    private static boolean isLeaderInView(Address leader, View view) {
        return view.containsMember(leader);
    }

    protected final boolean isMajorityAvailable() {
        return isMajorityAvailable(view, raft);
    }

    private static boolean isMajorityAvailable(View view, RAFT raft) {
        if (view == null) return false;

        Collection<String> members = raft.members();
        long voting = Stream.of(view.getMembersRaw())
                .filter(a -> members.contains(Utils.extractRaftId(a)))
                .count();
        return voting >= raft.majority();
    }

    /**
     * Starts a forced leader election, excluding the given address from candidacy.
     *
     * <p>
     * Must be called on the view coordinator. The excluded address still participates in quorum
     * (votes are collected from it), but it is skipped when determining the leader.
     * </p>
     *
     * @param exclude the address to exclude from leader candidacy, or {@code null} for no exclusion.
     * @return a stage that completes with the newly elected leader's address.
     */
    public CompletionStage<Address> startForcedElection(Address exclude) {
        synchronized (lock) {
            if (!isViewCoordinator())
                return CompletableFuture.failedFuture(
                        new IllegalStateException("forceLeaderElection() must be called on the view coordinator"));

            // Only update the fields if the thread is not running.
            // Calling start will not initiate a second round, it will return the existent future for the running mechanism.
            if (!isVotingThreadRunning()) {
                log.debug("%s: starting forced election (exclude=%s)", local_addr, exclude);
                TimeService time = raft.timeService();
                electionStart = time.now();
                electionStartNanos = time.nanos();
                stopVoting = false;
            }
            return voting_thread.start(exclude);
        }
    }

    public BaseElection startVotingThread() {
        synchronized (lock) {
            if (!isVotingThreadRunning()) {
                log.debug("%s: starting the voting thread", local_addr);
                TimeService time = raft.timeService();
                electionStart = time.now();
                electionStartNanos = time.nanos();
                stopVoting = false;
                voting_thread.start();
            }
            return this;
        }
    }

    protected void sendVoteRequest(long new_term) {
        VoteRequest req = new VoteRequest(new_term);
        log.trace("%s -> all: %s", local_addr, req);
        Message vote_req = new EmptyMessage(null).putHeader(id, req).setFlag(OOB);
        down_prot.down(vote_req);
    }

    // sent reliably, so if a newly joined member drops it, it will get retransmitted
    private void sendLeaderElectedMessageUntracked(Address reply, Address leader, long term) {
        RaftHeader hdr = new LeaderElected(leader).currTerm(term);
        Message msg = new EmptyMessage(reply).putHeader(id, hdr).setFlag(DONT_LOOPBACK);
        if (log.isTraceEnabled())
            log.trace("%s -> %s: %s", local_addr, reply == null ? "all  (-self)" : reply, hdr);
        down_prot.down(msg);
    }

    protected void sendLeaderElectedMessage(Address leader, long term) {
        sendLeaderElectedMessageUntracked(null, leader, term);

        // Record election latency.
        if (electionStart != null) {
            TimeService time = raft.timeService();
            electionEnd = time.now();
            if (metrics != null) {
                metrics.recordElectionLatency(time.interval(electionStartNanos));
            }
        }
    }

    /**
     * Asks the view coordinator for the elected leader when this node joined the view or does not know the leader.
     * <p>
     * Only the coordinator starts elections, and it does not know what the other members have seen. A member that
     * installs its Raft stack after joining, e.g., on a fork channel, misses the leader's announcement. After a
     * partition heals, the coordinator may still trust a leader that stepped down in a minority it never saw. Asking
     * covers both: the coordinator answers with the leader it knows, or starts a new election if the member asking
     * is that leader.
     * </p>
     *
     * @param joiners the members in the current view that were not in the previous one.
     */
    protected final void askLeaderIfUnknown(Collection<Address> joiners) {
        if (isViewCoordinator())
            return;

        // A joiner may hold a leader from an older term.
        // The answer brings it to the current one.
        boolean joining = joiners != null && joiners.contains(local_addr);
        if (!joining && raft.leader() != null)
            return;

        Address coordinator = view.getCoord();
        // The term tells the coordinator when this node reached a term it has not seen.
        RetrieveLeaderElected req = new RetrieveLeaderElected();
        req.currTerm(raft.currentTerm());
        Message msg = new EmptyMessage(coordinator).putHeader(id, req);
        log.trace("%s -> %s: who's leader and term (term=%d)", local_addr, coordinator, req.currTerm());
        down_prot.down(msg);
    }

    protected void sendVoteResponse(Address dest, long term, long last_log_term, long last_log_index) {
        VoteResponse rsp = new VoteResponse(term, last_log_term, last_log_index);
        Message vote_rsp = new EmptyMessage(dest).putHeader(id, rsp).setFlag(OOB);
        log.trace("%s -> %s: %s", local_addr, dest, rsp);
        down_prot.down(vote_rsp);
    }

    public BaseElection stopVotingThread() {
        synchronized (lock) {
            if (isVotingThreadRunning()) {
                log.debug("%s: mark the voting thread to stop", local_addr);
                stopVoting = true;
            }
            return this;
        }
    }

    private void stopVotingThreadInternal() {
        log.debug("%s: stopping the voting thread", local_addr);
        voting_thread.stop();
    }
}
