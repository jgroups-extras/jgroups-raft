package org.jgroups.protocols.raft;

import org.jgroups.Address;
import org.jgroups.EmptyMessage;
import org.jgroups.Event;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.ObjectMessage;
import org.jgroups.View;
import org.jgroups.annotations.MBean;
import org.jgroups.annotations.ManagedAttribute;
import org.jgroups.annotations.ManagedOperation;
import org.jgroups.annotations.Property;
import org.jgroups.conf.AttributeType;
import org.jgroups.protocols.raft.election.BaseElection;
import org.jgroups.protocols.raft.internal.RaftEventLoop;
import org.jgroups.protocols.raft.internal.request.BaseRequest;
import org.jgroups.protocols.raft.internal.request.CallableDownRequest;
import org.jgroups.protocols.raft.internal.request.DownRequest;
import org.jgroups.protocols.raft.internal.request.RequestFactory;
import org.jgroups.protocols.raft.internal.request.UpRequest;
import org.jgroups.protocols.raft.internal.snapshot.SnapshotManager;
import org.jgroups.protocols.raft.internal.snapshot.SnapshotPreamble;
import org.jgroups.protocols.raft.internal.snapshot.messages.SnapshotChunkRequest;
import org.jgroups.protocols.raft.internal.snapshot.messages.SnapshotChunkResponse;
import org.jgroups.protocols.raft.internal.snapshot.messages.SnapshotMetadataRequest;
import org.jgroups.protocols.raft.state.RaftState;
import org.jgroups.raft.Options;
import org.jgroups.raft.Settable;
import org.jgroups.raft.StateMachine;
import org.jgroups.raft.internal.metrics.RaftProtocolMetrics;
import org.jgroups.raft.metrics.LatencyMetrics;
import org.jgroups.raft.util.CommitTable;
import org.jgroups.raft.util.LogCache;
import org.jgroups.raft.util.RaftClassConfigurator;
import org.jgroups.raft.util.ReadOnlyRequestRepository;
import org.jgroups.raft.util.RequestTable;
import org.jgroups.raft.util.TimeService;
import org.jgroups.raft.util.Utils;
import org.jgroups.stack.Protocol;
import org.jgroups.util.AverageMinMax;
import org.jgroups.util.DefaultThreadFactory;
import org.jgroups.util.ExtendedUUID;
import org.jgroups.util.MessageBatch;
import org.jgroups.util.Runner;
import org.jgroups.util.ThreadFactory;
import org.jgroups.util.Tuple;
import org.jgroups.util.Util;

import java.io.File;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.function.ObjLongConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;


/**
 * Implementation of the <a href="https://github.com/ongardie/dissertation">RAFT consensus protocol</a> in JGroups
 * <p>
 * The implementation uses a queue to which the following types of requests are added: down-requests (invocations of
 * {@link #setAsync(byte[], int, int)})
 * and up-requests (requests or responses received in {@link #up(Message)} or {@link #up(MessageBatch)}).
 * </p>
 * <p>
 * Leaders handle down-requests (resulting in sending AppendEntriesRequests) and up-requests (responses).
 * Followers handle only up-requests (AppendEntriesRequests) and send responses. Note that the periodic sending of
 * AppendEntriesRequests (if needed) is also done by the queue handling thread.
 * </p>
 * The use of the queue makes the RAFT protocol effectively <em>single-threaded</em>; i.e. only 1 thread ever changes
 * state, so synchronization can be removed altogether. The only exception to this is invocation of
 * {@link #changeRole(Role)}, called by {@link ELECTION}: this still needs to be changed (probably by adding it as an
 * event to the queue, too).
 *
 * @author Bela Ban
 * @since  0.1
 * @see <a href="https://github.com/ongardie/dissertation">RAFT Consensus Protocol</a>
 */
@MBean(description="Implementation of the RAFT consensus protocol")
public class RAFT extends Protocol implements Settable, DynamicMembership {
    private static final byte[] raft_id_key         = Util.stringToBytes("raft-id");
    public static final short  RAFT_ID              = 521;
    public static final short  APPEND_ENTRIES_REQ   = 2000;
    public static final short  APPEND_ENTRIES_RSP   = 2001;
    public static final short  APPEND_RESULT        = 2002;
    public static final short  INSTALL_SNAPSHOT_REQ = 2003;
    public static final short  LOG_ENTRIES          = 2004;

    public static final Function<ExtendedUUID,String> print_function=uuid -> {
        byte[] val=uuid.get(raft_id_key);
        return val != null? Util.bytesToString(val) : uuid.print();
    };

    static {
        RaftClassConfigurator.initialize();
    }

    @Property(description="The identifier of this node. Needs to be unique and an element of members. Must not be null",
              writable=false)
    protected String                    raft_id;

    protected final PersistentState     internal_state=new PersistentState();
    private final RaftState             raft_state = new RaftState(new RaftState.RaftStateMutator() {
        @Override
        public void votedFor(Address member) {
            if (log_impl != null)
                log_impl.votedFor(member);
        }

        @Override
        public void currentTerm(long term) {
            if (log_impl != null)
                log_impl.currentTerm(term);
        }

        @Override
        public void onLeaderUpdate(Address member) {
            leaderUpdated(member);
        }
    });

    @ManagedAttribute(description="Majority needed to achieve consensus; computed from members)")
    protected int                       majority=-1;

    @Property(description="If true, we can change 'members' at runtime")
    protected boolean                   dynamic_view_changes=true;

    @Property(description="The fully qualified name of the class implementing Log")
    protected String                    log_class="org.jgroups.protocols.raft.FileBasedLog";

    @Property(description="Arguments to the log impl, e.g. k1=v1,k2=v2. These will be passed to init()")
    protected String                    log_args;

    @Property(description="The directory in which the log and snapshots are stored. Defaults to the temp dir")
    protected String                    log_dir=Util.checkForMac()?
      File.separator + "tmp" : System.getProperty("java.io.tmpdir", File.separator + "tmp");

    @Property(description="The prefix of the log and snapshot. If null, the logical name of the channel is used as prefix")
    protected String                    log_prefix;

    @ManagedAttribute(description="The name of the log")
    protected String                    log_name;

    @Property(description="Interval (ms) at which AppendEntries messages are resent to members with missing log entries",
      type=AttributeType.TIME)
    protected long                      resend_interval=1000;

    @Property(description="Send commit message to followers immediately after leader commits (majority has consensus). " +
      "Caution : it may generate more traffic than expected")
    protected boolean                   send_commits_immediately;

    @Property(description="Max number of bytes a log can have until a snapshot is created",type=AttributeType.BYTES)
    protected long                      max_log_size=1_000_000;

    protected int                       _max_log_cache_size=1024;

    protected boolean                   _log_use_fsync;

    @ManagedAttribute(description="The current size of the log in bytes",type=AttributeType.BYTES)
    protected long                      curr_log_size; // keeps counts of the bytes added to the log

    @ManagedAttribute(description="Number of successful AppendEntriesRequests")
    protected int                       num_successful_append_requests;

    @ManagedAttribute(description="Average AppendEntries batch size")
    protected AverageMinMax             avg_append_entries_batch_size=new AverageMinMax();

    @ManagedAttribute(description="Number of failed AppendEntriesRequests because the entry wasn't found in the log")
    protected int                       num_failed_append_requests_not_found;

    @ManagedAttribute(description="Number of failed AppendEntriesRequests because the prev entry's term didn't match")
    protected int                       num_failed_append_requests_wrong_term;

    @ManagedAttribute(description = "Size of the chunk transferred in async snapshot")
    protected int snapshot_chunk_size = 2 << 18;

    @ManagedAttribute(description = "Batch size utilized during async snapshot")
    protected int snapshot_batch_size = 16;

    protected StateMachine              state_machine;

    protected boolean                   state_machine_loaded;

    RaftLogAdapter              log_impl;

    protected RequestTable<String>      request_table;
    protected CommitTable               commit_table;
    protected ReadOnlyRequestRepository<DownRequest> readOnlyRequests;

    // Listeners are added and removed by application thread while RAFT notifies from the event loop thread.
    protected final List<RoleChange>    role_change_listeners=new CopyOnWriteArrayList<>();

    // Set to true during an addServer()/removeServer() op until the change has been committed
    // protected final AtomicBoolean       members_being_changed = new AtomicBoolean(false);

    /** The current role (follower, candidate or leader). Every node starts out as a follower */
    protected volatile RaftImpl         impl=new Follower(this);
    protected volatile View             view;

    @ManagedAttribute(description="Index of the highest log entry appended to the log",type=AttributeType.SCALAR)
    protected long                      last_appended;

    @ManagedAttribute(description="Index of the last committed log entry",type=AttributeType.SCALAR)
    protected long                      commit_index;

    @ManagedAttribute(description="The number of times AppendEntriesRequests were resent")
    protected int                       num_resends;

    @Property(description="Max size in items the processing queue can have",type=AttributeType.SCALAR)
    protected int                       processing_queue_max_size=9182;


    /** All requests are added to this queue; a single thread processes this queue - hence no synchronization issues */
    protected BlockingQueue<BaseRequest>    processing_queue;

    protected final List<BaseRequest>       remove_queue=new ArrayList<>();

    protected Runner                    runner; // the single thread processing the request queue

    protected boolean                   synchronous; // used by the synchronous execution framework (only for testing)

    // used to add/remove servers one-by-one
    protected CompletableFuture<byte[]> add_server_future=CompletableFuture.completedFuture(null);

    // Identify whether the start method was executed.
    private boolean protocolStarted;

    private ExecutorService executor;
    private RaftEventLoop raftEventLoop;

    private TimeService timeService = null;
    private RequestFactory requestFactory = null;
    private RaftProtocolMetrics metrics = null;
    private SnapshotManager snapshotManager = null;

    private volatile boolean canHandleRequests = true;

    /* ============================== EXPERIMENTAL - most of these metrics will be removed again ================== */

    @ManagedAttribute(description="Size of remove-queue")
    public int removeQueueSize() {
        return remove_queue.size();
    }

    @ManagedAttribute(description="Size of processing queue")
    public int processingQueueSize() {
        return processing_queue.size();
    }

    @ManagedAttribute
    final LongAdder     drained_total=new LongAdder();

    @ManagedAttribute
    final AverageMinMax drained_avg=new AverageMinMax();

    @ManagedAttribute
    final LongAdder     drained_down=new LongAdder(), drained_up=new LongAdder();

    @ManagedAttribute  public String drainRatio() {
        double down=(double)drained_down.sum() / drained_total.sum();
        double up=(double)drained_up.sum() / drained_total.sum();
        return String.format("down=%.2f up=%.2f", down, up);
    }
    /* ============================================================================================================ */

    @ManagedAttribute(description = "Whether this node can handle Raft requests. " +
            "Set to false when degraded due to failures.")
    public boolean canHandleRequests() {
        return canHandleRequests;
    }

    /**
     * @return end-to-end operation latency metrics, or disabled metrics if stats are off.
     */
    public LatencyMetrics totalLatencyMetrics() {
        return metrics != null ? metrics.total() : LatencyMetrics.disabled();
    }

    /**
     * @return consensus processing latency metrics, or disabled metrics if stats are off.
     */
    public LatencyMetrics processingLatency() {
        return metrics != null ? metrics.processing() : LatencyMetrics.disabled();
    }

    public String       raftId()                      {return raft_id;}
    public RAFT         raftId(String id)             {if(id != null) this.raft_id=id; return this;}
    public RaftImpl     impl()                        {return impl;}
    public int          majority()                    {return majority;}
    public String       logClass()                    {return log_class;}
    public RAFT         logClass(String clazz)        {log_class=clazz; return this;}
    public String       logArgs()                     {return log_args;}
    public RAFT         logArgs(String args)          {log_args=args; return this;}
    public String       logPrefix()                   {return log_prefix;}
    public RAFT         logPrefix(String name)        {log_prefix=name; return this;}
    public String       logName()                     {return log_name;}
    public long         resendInterval()              {return resend_interval;}
    public RAFT         resendInterval(long val)      {resend_interval=val; return this;}
    public boolean      sendCommitsImmediately()      {return send_commits_immediately;}
    public RAFT         sendCommitsImmediately(boolean v) {send_commits_immediately=v; return this;}
    public long         maxLogSize()                  {return max_log_size;}
    public RAFT         maxLogSize(long val)           {max_log_size=val; return this;}
    public long         currentLogSize()              {return curr_log_size;}
    @ManagedAttribute(description="Number of pending requests")
    public int          requestTableSize()            {return request_table != null? request_table.size() : 0;}

    @ManagedAttribute(description="The number of snapshots performed")
    public int numSnapshots() {
        return snapshotManager != null
                ? snapshotManager.metrics().numSnapshots()
                : 0;
    }

    @ManagedAttribute(description="Number of snapshot messages received (by a follower)")
    public int numSnapshotReceived() {
        return snapshotManager != null
                ? snapshotManager.metrics().numSnapshotsReceived()
                : 0;
    }

    @ManagedAttribute(description="The number of failure when taking a snapshot")
    public int numSnapshotsCreateFailed() {
        return snapshotManager != null
                ? snapshotManager.metrics().numFailedSnapshotsTaken()
                : 0;
    }

    @ManagedAttribute(description="The number of failed snapshots installations")
    public int numSnapshotInstallFailed() {
        return snapshotManager != null
                ? snapshotManager.metrics().numFailedSnapshotsInstalled()
                : 0;
    }

    @ManagedAttribute(description = "Total snapshot chunks received across all chunked transfers")
    public int numChunksReceived() {
        return snapshotManager != null ? snapshotManager.metrics().numChunksReceived() : 0;
    }

    @ManagedAttribute(description = "Total snapshot bytes received across all chunked transfers", type = AttributeType.BYTES)
    public long numBytesReceived() {
        return snapshotManager != null ? snapshotManager.metrics().numBytesReceived() : 0;
    }

    @ManagedAttribute(description = "Chunked transfers that started but failed before completion")
    public int numFailedChunkTransfers() {
        return snapshotManager != null ? snapshotManager.metrics().numFailedChunkTransfers() : 0;
    }

    @ManagedAttribute(description = "Average interval between consecutive chunk arrivals in nanoseconds")
    public long avgChunkIntervalNanos() {
        return snapshotManager != null ? snapshotManager.metrics().avgChunkIntervalNanos() : 0;
    }

    @ManagedAttribute(description = "Duration of the last completed chunked transfer in nanoseconds")
    public long lastTransferDurationNanos() {
        return snapshotManager != null ? snapshotManager.metrics().lastTransferDurationNanos() : 0;
    }

    @ManagedAttribute(description = "Total chunks expected in the active chunked transfer")
    public int activeTransferTotalChunks() {
        return snapshotManager != null ? snapshotManager.metrics().activeTransferTotalChunks() : 0;
    }

    @ManagedAttribute(description = "Chunks received so far in the active chunked transfer")
    public int activeTransferChunksReceived() {
        return snapshotManager != null ? snapshotManager.metrics().activeTransferChunksReceived() : 0;
    }

    @ManagedAttribute(description = "Chunks requested but not yet received in the active transfer")
    public int activeTransferChunksInFlight() {
        return snapshotManager != null ? snapshotManager.metrics().activeTransferChunksInFlight() : 0;
    }

    @ManagedAttribute(description = "Highest chunk index requested in the active transfer")
    public int activeTransferHighestRequested() {
        return snapshotManager != null ? snapshotManager.metrics().activeTransferHighestRequested() : 0;
    }

    @ManagedAttribute(description = "Indices of chunks requested but not yet received in the active transfer")
    public int[] activeTransferMissingChunks() {
        return snapshotManager != null ? snapshotManager.metrics().activeTransferMissingChunks() : new int[0];
    }

    SnapshotManager snapshotManager() {
        return snapshotManager;
    }

    @ManagedAttribute(description="The current leader (can be null if there is currently no leader) ")
    public Address      leader()                      {return raft_state.leader();}
    public String       leaderRaftId()                {
        Address leader=leader();
        return leader != null? Util.bytesToString(((ExtendedUUID)leader).get(raft_id_key)) : null;
    }
    public RAFT         leader(Address new_leader)    {this.raft_state.setLeader(new_leader); return this;}

    /**
     * Returns the current leader and term as a consistent pair.
     *
     * @return the leader, or {@code null} if none is known, and the current term.
     */
    public Tuple<Address, Long> leaderAndTerm() {
        return raft_state.leaderAndTerm();
    }

    public boolean isLeader() {
        Address l = leader();
        return l != null && Objects.equals(l, local_addr);
    }

    public int snapshotChunkSize() {
        return snapshot_chunk_size;
    }

    public int snapshotBatchSize() {
        return snapshot_batch_size;
    }

    /**
     * Sets the state machine that committed entries are applied to.
     *
     * <p>
     * When the protocol is already running and no state machine was loaded yet, the new state machine is rebuilt
     * from the stored snapshot and the committed log entries before this method returns. If that fails, the node
     * enters the degraded state, because a state machine missing committed commands must not serve requests.
     * </p>
     *
     * @param sm the state machine, or {@code null} to remove it.
     * @return this protocol.
     */
    public RAFT stateMachine(StateMachine sm) {
        boolean load = state_machine == null && !state_machine_loaded;
        this.state_machine = sm;
        // The snapshot manager restores the state machine, so it must exist before the restore below.
        if (protocolStarted && sm != null)
            this.snapshotManager = SnapshotManager.create(this, internal_state, raftEventLoop);

        if (load && protocolStarted) {
           try {
              initStateMachineFromLog();
           } catch (Throwable t) {
               // The node is already running and cannot refuse to start.
               // The state machine may miss committed commands, so the node must not server them.
              enterDegradedState(t);
           }
        }
        return this;
    }

    public StateMachine stateMachine()                {return state_machine;}
    public CommitTable  commitTable()                 {return commit_table;}

    @ManagedAttribute(description="The current term. Incremented on leader change, or when a higher term is seen")
    public long         currentTerm()                 {return raft_state.currentTerm();}

    @ManagedAttribute(description="The member this member voted for in the current term")
    public Address      votedFor()                    {return raft_state.votedFor();}

    public long lastAppended() {
        return log_impl != null ? log_impl.lastAppended() : last_appended;
    }

    public long         commitIndex()                 {return commit_index;}
    public Log          log()                         {return log_impl;}

    public RAFT log(Log new_log) {
        if (new_log == null) {
            this.log_impl = null;
        } else {
            this.log_impl = new RaftLogAdapter(new_log, this::enterDegradedState);
        }
        return this;
    }


    public RAFT         addRoleListener(RoleChange c) {this.role_change_listeners.add(c); return this;}
    public RAFT         remRoleListener(RoleChange c) {this.role_change_listeners.remove(c); return this;}
    public RAFT         stateMachineLoaded(boolean b) {this.state_machine_loaded=b; return this;}
    public boolean      synchronous()                 {return synchronous;}
    public RAFT         synchronous(boolean b)        {synchronous=b; return this;}

    public long lastTerm() {
        return entryTerm(lastAppended());
    }

    public long entryTerm(long index) {
        if (log_impl == null)
            return 0;

        LogEntry entry = log_impl.get(index);
        return entry == null ? 0 : entry.term();
    }

    public RAFT timeService(TimeService timeService) {
        this.timeService = timeService;
        return this;
    }

    public static String extractRaftId(Address address) {
        if (!(address instanceof ExtendedUUID uuid))
            throw new IllegalStateException("Address is not ExtendedUUID");

        return Util.bytesToString(extractRaftId(uuid));
    }

    public static ExtendedUUID createRaftAddress(String raftId) {
        return createRaftAddress(raftId, raftId);
    }

    public static ExtendedUUID createRaftAddress(String name, String raftId) {
        ExtendedUUID.setPrintFunction(print_function);
        return ExtendedUUID.randomUUID(name).put(raft_id_key, Util.stringToBytes(raftId));
    }

    public static byte[] extractRaftId(ExtendedUUID uuid) {
        return uuid.get(raft_id_key);
    }

    public TimeService timeService() {
        return timeService;
    }

    public RAFT logDir(String logDir) {
        this.log_dir = logDir;
        return this;
    }

    public String logDir() {
        return log_dir;
    }

    public void resetStats() {
        super.resetStats();
        num_resends=num_successful_append_requests=num_failed_append_requests_not_found
          =num_failed_append_requests_wrong_term=0;
        if (log_impl != null) {
            LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
            if(lcc != null)
                lcc.resetStats();
        }
        drained_total.reset(); drained_avg.clear(); drained_down.reset(); drained_up.reset();
        avg_append_entries_batch_size.clear();
        metrics = stats ? new RaftProtocolMetrics() : null;

        // Recreate timeService and requestFactory so they pick up the new metrics state.
        // This is necessary when stats are enabled after the protocol has already started.
        if (timeService != null) {
            timeService = TimeService.create(metrics != null);
            requestFactory = new RequestFactory(timeService, metrics);
        }

        if (snapshotManager != null) {
            snapshotManager.metrics().reset();
        }
    }

    @Property(description="Max size of the log cache (0 disables the log cache)",type=AttributeType.BYTES)
    public int maxLogCacheSize() {
        return _max_log_cache_size;
    }

    @Property
    public RAFT maxLogCacheSize(int size) {
        _max_log_cache_size=size;
        if(log_impl == null) // initial configuration
            return this;
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        if(lcc != null)
            lcc.maxSize(size);
        else {
            if(size <= 0)
                disableLogCache();
            else
                enableLogCache();
        }
        return this;
    }

    @Property(description="If true, a change is guaranteed to be written to disk when the call returns")
    public RAFT    logUseFsync(boolean b) {_log_use_fsync=b; if(log_impl != null) log_impl.useFsync(b); return this;}
    @Property
    public boolean logUseFsync()          {return log_impl.useFsync();}

    @ManagedAttribute(description="Number of times the log cache has been trimmed",type=AttributeType.SCALAR)
    public int logCacheNumTrims() {
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        return lcc != null ? lcc.numTrims() : 0;
    }

    @ManagedAttribute(description="Number of times the cache has been accessed",type=AttributeType.SCALAR)
    public int logCacheNumAccesses() {
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        return lcc != null ? lcc.numAccesses() : 0;
    }

    @ManagedAttribute(description="Hit ratio of the cache")
    public double logCacheHitRatio() {
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        return lcc != null ? lcc.hitRatio() : 0;
    }

    @ManagedAttribute(description = "Mean latency of replication in nanoseconds", type = AttributeType.TIME, unit = TimeUnit.NANOSECONDS)
    public double replicationMeanLatency() {
        if (metrics == null) return -1;
        return metrics.processing().getAvgLatency();
    }

    @ManagedAttribute(description = "Mean latency of user operations in nanoseconds", type = AttributeType.TIME, unit = TimeUnit.NANOSECONDS)
    public double userOperationMeanLatency() {
        if (metrics == null) return -1;
        return metrics.total().getAvgLatency();
    }

    @Property(description="List of members (logical names); majority is computed from it")
    public void setMembers(String list) {
        members(Util.parseCommaDelimitedStrings(list));
    }

    public RAFT members(Collection<String> list) {
        internal_state.setMembers(list);
        computeMajority();
        return this;
    }

    @ManagedAttribute(description = "The current list of members")
    public List<String> members() {
        return internal_state.getMembers();
    }

    /**
     * Sets current_term if new_term is bigger
     * @param new_term The new term
     * @return -1 if new_term is smaller, 0 if equal and 1 if new_term is bigger
     */
    public int currentTerm(final long new_term)  {
        return raft_state.tryAdvanceTerm(new_term);
    }

    /**
     * Votes for the candidate in the term.
     *
     * <p>
     * The node votes only when the term is its current term and it has not voted for another member in that term.
     * A new vote is written to disk before the method returns.
     * </p>
     *
     * @param candidate The member asking for the vote.
     * @param term The term of the vote request.
     * @return <code>true</code> if the node votes for the candidate in the term, <code>false</code> otherwise.
     */
    public boolean voteFor(Address candidate, long term) {
        return raft_state.voteFor(candidate, term);
    }

    @ManagedAttribute(description="The current role")
    public String role()            {return impl.getClass().getSimpleName();}

    @ManagedOperation(description="Dumps the commit table")
    public String dumpCommitTable() {return commit_table != null? "\n" + commit_table : "n/a";}

    @ManagedAttribute(description="Number of log entries in the log")
    public long logSize()           {return log_impl.size();}

    @ManagedAttribute(description="Describes the log")
    public String logDescription() {
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        if(lcc != null) {
            return lcc.description();

        }
        return log_impl.getClass().getSimpleName();
    }


    /** This is a managed operation because it should invoked sparingly (costly) */
    @ManagedOperation(description="Number of bytes in the log")
    public long logSizeInBytes() {
        return log_impl.sizeInBytes();
    }

    @ManagedOperation(description="Dumps the last N log entries")
    public String dumpLog(long last_n) {
        final StringBuilder sb=new StringBuilder();
        long to=last_appended, from=Math.max(1, to-last_n);
        log_impl.forEach((entry,index) ->
                           sb.append("index=").append(index).append(", term=").append(entry.term()).append(" (")
                             .append(entry.command().length).append(" bytes)\n"),
                         from, to);
        return sb.toString();
    }

    @ManagedOperation(description="Dumps all log entries")
    public String dumpLog() {return dumpLog(last_appended - 1);}

    @ManagedOperation(description="Enabled the log cache")
    public void enableLogCache() {
        if(_max_log_cache_size <= 0) {
            log.error("cannot enable log cache as max_log_cache_size is 0");
            return;
        }

        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        if(lcc != null) {
            lcc.enable(_max_log_cache_size);
        }
    }

    @ManagedOperation(description="Disables the log cache")
    public void disableLogCache() {
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        if(lcc != null) {
            lcc.disable();
        }
    }

    @ManagedOperation(description="Clears the log cache")
    public RAFT clearLogCache() {
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        if(lcc != null)
            lcc.clear();
        return this;
    }

    @ManagedOperation(description="Trims the log cache to max_log_cache_size")
    public RAFT trimLogCache() {
        LogCacheControl lcc = log_impl.findCapability(LogCacheControl.class);
        if(lcc != null)
            lcc.trim();
        return this;
    }

    public void logEntries(ObjLongConsumer<LogEntry> func) {
        log_impl.forEach(func);
    }

    public long createNewTerm() {
        return raft_state.advanceTermForElection();
    }

    @SuppressWarnings("unchecked")
    public static <T> T findProtocol(Class<T> clazz, final Protocol start, boolean down) {
        Protocol prot=start;
        while(prot != null && clazz != null) {
            if(clazz.isAssignableFrom(prot.getClass()))
                return (T)prot;
            prot=down? prot.getDownProtocol() : prot.getUpProtocol();
        }
        return null;
    }

    @ManagedOperation(description="Adds a new server to members. Prevents duplicates")
    public CompletableFuture<byte[]> addServer(String name) throws Exception {
        return changeMembers(name, InternalCommand.Type.addServer);
    }

    @ManagedOperation(description="Removes a new server from members")
    public CompletableFuture<byte[]> removeServer(String name) throws Exception {
        return changeMembers(name, InternalCommand.Type.removeServer);
    }

    /** Creates a snapshot and truncates the log. See https://github.com/jgroups-extras/jgroups-raft/issues/7 for details */
    @ManagedOperation(description="Creates a new snapshot and truncates the log")
    public void snapshot() throws Exception {
        snapshotAsync().get();
    }

    public CompletableFuture<Void> snapshotAsync() {
        return raftEventLoop.submit(this::takeSnapshot)
                .thenCompose(Function.identity())
                .toCompletableFuture();
    }

    /** Loads the log entries from [first .. commit_index] into the state machine */
    @ManagedOperation(description="Reads the snapshot (if present) and loads log entries from [first .. commit_index] " +
      "into the state machine")
    public void initStateMachineFromLog() throws Exception {
        if(state_machine == null || state_machine_loaded)
            return;

        SnapshotPreamble sp = snapshotManager.restore();
        // A snapshot ahead of the commit index was installed, but the node stopped before replacing its log.
        // Finishing the install makes the log continue after the snapshot.
        if (sp.index() > commit_index) {
            log_impl.reinitializeTo(sp.index(), new LogEntry(sp.term(), null));
            // The log may keep entries past the snapshot.
            commit_index = log_impl.commitIndex();
            last_appended = log_impl.lastAppended();
        }
        // Entries up to the snapshot's index are already part of the restored state.
        long from = sp.index() + 1;
        long to = commit_index;
        long count = 0;
        for(long i=from; i <= to; i++) {
            LogEntry log_entry=log_impl.get(i);
            if (log_entry == null) {
                log.error("%s: log entry for index %d not found in log", local_addr, i);
                String message = String.format("%s: log entry %s is missing, but the commit index is %d. " +
                        "The state machine cannot be rebuilt. Restore the log directory from a backup, or delete it so " +
                        "the nodes transfer the state from the leader", local_addr, i, to);
                throw new IllegalStateException(message);
            }
            if(log_entry.command != null) {
                if(log_entry.internal)
                    executeInternalCommand(null, log_entry.command, log_entry.offset, log_entry.length);
                else {
                    state_machine.apply(log_entry.command, log_entry.offset, log_entry.length, true);
                    count++;
                }
            }
        }
        state_machine_loaded=true;
        if(count > 0)
            log.debug("%s: applied %d entries from the log (%d - %d) to the state machine", local_addr, count, from, to);
    }

    @Override public void init() throws Exception {
        super.init();
        // we can only add/remove 1 member at a time (section 4.1 of [1])
        Set<String> tmp=new HashSet<>(internal_state.getMembers());
        if(tmp.size() != internal_state.getMembers().size()) {
            log.error("members (%s) contains duplicates; removing them and setting members to %s", internal_state.getMembers(), tmp);
            internal_state.setMembers(new ArrayList<>(tmp));
        }
        computeMajority();
        if(raft_id == null)
            raft_id=InetAddress.getLocalHost().getHostName();

        // Set an AddressGenerator in channel which generates ExtendedUUIDs and adds the raft_id to the hashmap
        JChannel ch=stack != null? stack.getChannel() : null;
        if(ch != null) {
            ch.addAddressGenerator(() -> createRaftAddress(ch.getName(), raft_id));
        }
        processing_queue=new ArrayBlockingQueue<>(processing_queue_max_size);
        ThreadFactory tf = getThreadFactory();
        if (tf == null)
            tf = new DefaultThreadFactory("runner", true, true);
        runner=new Runner(tf, "runner", this::processQueue, null);
        executor = Executors.newSingleThreadExecutor(tf);
        raftEventLoop = new RaftEventLoop() {
            @Override
            public <T> CompletionStage<T> submit(Callable<T> callable) {
                CompletableFuture<T> cf = new CompletableFuture<>();
                offer(requestFactory.createCallableRequest(callable, cf));
                return cf;
            }

            @Override
            public Executor executor() {
                return executor;
            }
        };
    }

    @Override
    public void start() throws Exception {
        super.start();

        Log userConfigured = log_impl;
        if(userConfigured == null) {
            if(log_class == null)
                throw new IllegalStateException("log_class has to be defined");
            Class<?> clazz=Util.loadClass(log_class, getClass());
            userConfigured=(Log)clazz.getDeclaredConstructor().newInstance();
            Map<String,String> args;
            if(log_args != null && !log_args.isEmpty())
                args=parseCommaDelimitedProps(log_args);
            else
                args=new HashMap<>();

            if(log_prefix == null)
                log_prefix=raft_id;
            log_name=createLogName(log_prefix, "log");
            userConfigured.init(log_name, args);
        }

        if (stats && metrics == null)
            metrics = new RaftProtocolMetrics();
        if (timeService == null)
            timeService = TimeService.create(metrics != null);
        requestFactory = new RequestFactory(timeService, metrics);

        if(!(local_addr instanceof ExtendedUUID))
            throw new IllegalStateException("local address must be an ExtendedUUID but is a " + local_addr.getClass().getSimpleName());

        LogCache lc = new LogCache(userConfigured, Math.max(_max_log_cache_size, 1));
        if(_max_log_cache_size <= 0)  // the log cache is disabled
            lc.disable();
        log_impl = new RaftLogAdapter(lc, this::enterDegradedState);

        // A restart recovers a degraded node.
        // A reused log that already failed keeps the node degraded.
        canHandleRequests = !(userConfigured instanceof RaftLogAdapter previous && previous.isPoisoned());

        last_appended=log_impl.lastAppended();
        commit_index=log_impl.commitIndex();
        raft_state.reload(log_impl);
        log.trace("%s: set last_appended=%d, commit_index=%d, current_state=%s", local_addr, last_appended, commit_index, raft_state);

        // Only define the snapshot manager if there is a state machine to snapshot from/into.
        // Otherwise, it'll be created when state machine is set.
        // It restores the state machine, so it must exist before the restore below.
        if (state_machine != null)
            this.snapshotManager = SnapshotManager.create(this, internal_state, raftEventLoop);

        initStateMachineFromLog();
        if(!internal_state.getMembers().contains(raft_id))
            changeRole(Role.Learner);

        curr_log_size=logSizeInBytes();
        log_impl.useFsync(_log_use_fsync);

        runner.start();
        protocolStarted = true;
    }


    @Override public void stop() {
        super.stop();
        add_server_future.complete(null);
        runner.stop();
        executor.shutdownNow();
        impl.destroy();
        Util.close(log_impl);
    }


    public Object down(Event evt) {
        if(evt.getType() == Event.VIEW_CHANGE)
            handleView(evt.getArg());
        return down_prot.down(evt);
    }


    public Object up(Event evt) {
        if(evt.getType() == Event.VIEW_CHANGE)
            handleView(evt.getArg());
        return up_prot.up(evt);
    }

    public Object up(Message msg) {
        RaftHeader hdr=msg.getHeader(id);
        if(hdr != null) {
            if(synchronous)
                handleUpRequest(msg, hdr);
            else
                add(requestFactory.createUpRequest(msg, hdr));
            return null;
        }
        return up_prot.up(msg);
    }

    public void up(MessageBatch batch) {
        for(Iterator<Message> it = batch.iterator(); it.hasNext();) {
            Message msg=it.next();
            RaftHeader hdr=msg.getHeader(id);
            if(hdr != null) {
                it.remove();
                if(synchronous)
                    handleUpRequest(msg, hdr);
                else
                    add(requestFactory.createUpRequest(msg, hdr));
            }
        }
        if(!batch.isEmpty())
            up_prot.up(batch);
    }

    @ManagedOperation(description="Sends all pending AppendEntriesRequests")
    public void flushCommitTable() {
        if(commit_table != null)
            commit_table.forEach((member, ignore) -> sendAppendEntriesMessage(member));
    }

    /**
     * Triggers a flush of the entries to the given member.
     *
     * @param member The not-null member address to send the entries.
     * @throws IllegalStateException Thrown in case the current node is <b>not</b> the leader.
     * @throws NullPointerException Thrown in case the {@param member} is null.
     */
    public void flushCommitTable(Address member) {
        if (!isLeader()) throw new IllegalStateException("Currently not the leader, should be " + leader());
        if(commit_table.get(Objects.requireNonNull(member)) != null)
            sendAppendEntriesMessage(member);
    }


    /**
     * Called by a building block to apply a change to all state machines in a cluster. This starts the consensus
     * protocol to get a majority to commit this change.
     * <p>
     * This call is non-blocking and returns a future as soon as the AppendEntries message has been sent.
     * Only applicable on the leader
     * </p>
     *
     * @param buf The command
     * @param offset The offset into the buffer
     * @param length The length of the buffer
     * @return A {@link CompletableFuture}. Can be used to wait for the result (sync). A blocking caller could call
     *         set(), then call future.get() to block for the result.
     */
    public CompletableFuture<byte[]> setAsync(byte[] buf, int offset, int length, Options options) {
        return setAsync(buf, offset, length, false, options);
    }

    @Override
    public CompletableFuture<byte[]> getAsync(byte[] buf, int offset, int length, Options options) throws Exception {
        return submit(buf, offset, length, options, false, true);
    }

    public CompletableFuture<byte[]> setAsync(byte[] buf, int offset, int length, boolean internal, Options options) {
        return submit(buf, offset, length, options, internal, false);
    }

    private CompletableFuture<byte[]> submit(byte[] buf, int offset, int length, Options options, boolean internal, boolean readOnly) {
        if (!canHandleRequests)
            throw new DegradedStateException("Node " + local_addr + " with id " + raft_id + " is in degraded state");

        Address leader = leader();
        if(leader == null || (local_addr != null && !leader.equals(local_addr)))
            throw notCurrentLeader();
        if(buf == null)
            throw new IllegalArgumentException("buffer must not be null");
        CompletableFuture<byte[]> retval=new CompletableFuture<>();
        RequestTable<String> reqtab=request_table;
        if(reqtab == null) {
            retval.completeExceptionally(new IllegalStateException("request table was null on " + impl.getClass().getSimpleName()));
            return retval;
        }
        if(synchronous) // set only for testing purposes
            handleDownRequest(retval, buf, offset, length, internal, options, readOnly);
        else {
            offer(requestFactory.createDownRequest(retval, buf, offset, length, internal, options, readOnly)); // will call handleDownRequest()
        }
        return retval; // 4. Return CompletableFuture
    }

    public String toString() {
        return String.format("%s %s: commit=%d last-appended=%d curr-state=%s",
                             RAFT.class.getSimpleName(), local_addr, commit_index, last_appended, raft_state);
    }

    protected void add(BaseRequest r) {
        try {
            processing_queue.put(r);
        }
        catch(InterruptedException ex) {
            log.error("%s: failed adding %s to processing queue: %s", local_addr, r, ex);
            r.failed(ex);
        }
    }

    protected void offer(BaseRequest r) {
        r.startTotal();
        if (!processing_queue.offer(r)) {
            r.failed(new IllegalStateException("processing queue is full"));
        }
    }

    /** This method is always called by a single thread only, and does therefore not need to be reentrant */
    protected void handleDownRequest(CompletableFuture<byte[]> f, byte[] buf, int offset, int length,
                                     boolean internal, Options opts, boolean readOnly) {
        Address leader = leader();
        if(leader == null || !Objects.equals(leader,local_addr))
            throw notCurrentLeader();

        RequestTable<String> reqtab=request_table;

        // 1. Append to the log
        long prev_index=last_appended;
        long current_term=currentTerm();
        LogEntry entry=log_impl.get(prev_index);
        long prev_term=entry != null? entry.term : 0;
        DownRequest dr = (DownRequest) requestFactory.createDownRequest(f, buf, offset, length, internal, opts, readOnly);

        if (readOnly) {
            long round = readOnlyRequests.register(commit_index, List.of(dr), raft_id);
            if (majority > 1) {
                Message msg=new ObjectMessage(null, new LogEntries())
                        .putHeader(id, new AppendEntriesRequest(this.local_addr, current_term, prev_index, prev_term,
                                current_term, commit_index).round(round))
                        // don't receive my own request
                        .setFlag(Message.TransientFlag.DONT_LOOPBACK)
                        // Raft retries the round with the next requests.
                        .setFlag(Message.Flag.NO_FC, Message.Flag.NO_RELIABILITY);

                down_prot.down(msg);
            }
            return;
        }

        long curr_index=++last_appended;
        LogEntries entries=new LogEntries().add(new LogEntry(current_term, buf, offset, length, internal));
        last_appended=log_impl.append(curr_index, entries);
        num_successful_append_requests+=entries.size();

        // 2. Add the request to the client table, so we can return results to clients when done
        reqtab.create(curr_index, raft_id, dr, this::majority, dr.options());

        // 3. Multicast an AppendEntries message (exclude self)
        // A follower that misses it answers the next request with a failure, and the leader resends (paper, §5.3).
        // Flow control would block the leader on a follower that stopped answering, even with a reachable majority.
        Message msg=new ObjectMessage(null, entries)
                .putHeader(id, new AppendEntriesRequest(this.local_addr, current_term, prev_index, prev_term,
                                                  current_term, commit_index))
                // don't receive my own request
                .setFlag(Message.TransientFlag.DONT_LOOPBACK)
                .setFlag(Message.Flag.NO_FC, Message.Flag.NO_RELIABILITY);
        down_prot.down(msg);

        snapshotIfNeeded(length);

        // see if we can already commit some entries
        long highest_committed=prev_index+1;
        while(reqtab.isCommitted(highest_committed))
            highest_committed++;
        if(highest_committed > prev_index+1)
            commitLogTo(highest_committed - 1, true);
    }

    public void handleUpRequest(Message msg, RaftHeader hdr) {
        // if hdr.term < current_term -> drop message
        // if hdr.term > current_term -> set current_term and become Follower, accept message
        // if hdr.term == current_term -> accept message
        int rc=currentTerm(hdr.curr_term);
        if(rc < 0)
            return;

        // same term (rc == 0)
        RaftImpl ri=impl;
        if(ri == null)
            return;

        if (hdr instanceof AppendEntriesRequest r) {
            long current_term = currentTerm();
            ObjectMessage om=(ObjectMessage)msg;
            log.trace("%s: from %s, %s header %s", local_addr, msg.src(), om, r);
            AppendResult res=ri.handleAppendEntriesRequest(om.getObject(), r.leader, hdr.curr_term,
                    r.prev_log_index, r.prev_log_term, r.entry_term,
                    r.leader_commit);
            if (res == null)
                return;

            res.commitIndex(commit_index);
            Message rsp=new EmptyMessage(msg.src()).putHeader(id, new AppendEntriesResponse(current_term, res).round(r.round()));
            down_prot.down(rsp);
            return;
        }

        if (hdr instanceof AppendEntriesResponse rsp) {
            log.trace("%s: from %s res %s", local_addr, msg.src(), rsp);
            ri.handleAppendEntriesResponse(msg.src(), rsp.curr_term, rsp.round(), rsp.result);
            return;
        }

        if (hdr instanceof InstallSnapshotRequest req) {
            ri.handleInstallSnapshotRequest(msg, req, req.leader());
            return;
        }

        if (hdr instanceof SnapshotMetadataRequest smr) {
            ri.handleInstallSnapshotRequest(msg, smr, smr.leader());
            return;
        }

        if (hdr instanceof SnapshotChunkResponse scr) {
            ri.handleInstallSnapshotRequest(msg, scr, msg.src());
            return;
        }

        if (hdr instanceof SnapshotChunkRequest scr) {
            if (snapshotManager == null) {
                log.warn("Could not handle request %s because snapshot manager is unavailable", scr);
                return;
            }

            try {
                snapshotManager.transferTo(msg, scr, msg.src());
            } catch (Exception e) {
                log.error("%s: Failed serving snapshot chunks to %s", local_addr, msg.src(), e);
            }
            return;
        }

        log.warn("%s: invalid header %s",local_addr,hdr.getClass().getCanonicalName());
    }

    protected void processQueue() {
        BaseRequest first_req;
        try {
            first_req=processing_queue.poll(resend_interval, TimeUnit.MILLISECONDS);
            if(first_req == null) { // poll() timed out
                if(commit_table != null)
                    commit_table.forEach((member, ignore) -> sendAppendEntriesMessage(member));
                return;
            }
            for(;;) {
                remove_queue.clear();
                if(first_req != null) {
                    remove_queue.add(first_req);
                    first_req=null;
                }
                processing_queue.drainTo(remove_queue);
                int num=remove_queue.size();
                if(num > 0) {
                    drained_total.add(num);
                    drained_avg.add(num);

                    final AtomicInteger down_r=new AtomicInteger(), up_r=new AtomicInteger();
                    remove_queue.forEach(r -> {
                        if(r instanceof DownRequest)
                            down_r.incrementAndGet();
                        else if(r instanceof UpRequest)
                            up_r.incrementAndGet();
                    });
                    drained_down.add(down_r.get());
                    drained_up.add(up_r.get());
                }
                if(remove_queue.isEmpty())
                    return;
                else
                    process(remove_queue);
            }
        }
        catch(InterruptedException ignored) {
        }
    }

    protected void process(List<BaseRequest> q) {
        LogEntries           entries=new LogEntries();
        long                 index=last_appended+1;
        int                  length=0;
        long                 current_term = currentTerm();
        Address              leader = leader();
        boolean              hasOperations = false;

        // We create the read list lazily when a read operation is identified.
        List<DownRequest> reads = null;

        for(BaseRequest r: q) {
            try {
                r.startProcessing();
                if (r instanceof UpRequest up) {
                    handleUpRequest(up.message(), up.header());
                } else if (r instanceof DownRequest dr) {
                    // Complete the request exceptionally.
                    // The request could either be lost in the reqtab reference or fail with an NPE below.
                    // It would only complete in case a timeout is associated.
                    if (!isLeader()) {
                        dr.failed(notCurrentLeader());
                        continue;
                    }
                    hasOperations = true;
                    if (dr.isReadOnly() && !dr.isInternal()) {
                        if (reads == null)
                            reads = new ArrayList<>(q.size());
                        reads.add(dr);
                        continue;
                    }

                    // Only write to log and broadcast write operations.
                    entries.add(new LogEntry(current_term, dr.buffer(), dr.offset(), dr.length(), dr.isInternal()));

                    // Add the request to the client table, so we can return results to clients when done
                    request_table.create(index++, raft_id, dr, this::majority, dr.options());
                    length+=dr.length();
                } else if (r instanceof CallableDownRequest<?> cr) {
                    cr.complete();
                }
            } catch(Throwable ex) {
                log.error("%s: failed handling request %s: %s", local_addr, r, ex);
                r.failed(ex);
            }
        }

        // The reads share the round carried by the multicast below.
        // If this member stepped down during the batch, the repository is destroyed and fails the reads.
        long round = reads != null
                ? readOnlyRequests.register(commit_index, reads, raft_id)
                : 0;

        if(!hasOperations)
            return;

        // handle down requests
        if(leader == null || !Objects.equals(leader,local_addr))
            throw notCurrentLeader();

        // Append to the log
        long prev_index=last_appended;
        long curr_index=last_appended+1;
        LogEntry entry=log_impl.get(prev_index);
        long prev_term=entry != null? entry.term : 0;

        // Multicast an AppendEntries message (exclude self)
        Message msg=new ObjectMessage(null, entries)
                .putHeader(id, new AppendEntriesRequest(this.local_addr, current_term, prev_index, prev_term,
                                                  current_term, commit_index).round(round))
                // don't receive my own request
                .setFlag(Message.TransientFlag.DONT_LOOPBACK)
                // Raft retries lost requests automatically.
                .setFlag(Message.Flag.NO_FC, Message.Flag.NO_RELIABILITY);
        down_prot.down(msg);

        if (entries.size() != 0) {
            // Appends entries to my own log
            last_appended=log_impl.append(curr_index, entries);
            int batch_size=entries.size();
            num_successful_append_requests+=batch_size;
            avg_append_entries_batch_size.add(batch_size);
        }

        // see if we can already commit some entries
        long highest_committed=prev_index+1;
        while(request_table.isCommitted(highest_committed))
            highest_committed++;
        if(highest_committed > prev_index+1)
            commitLogTo(highest_committed - 1, true);
        snapshotIfNeeded(length);
    }

    RuntimeException notCurrentLeader() {
        return new RaftLeaderException("I'm not the leader (local_addr=" + local_addr + ", leader=" + leader() + ")");
    }

    /** Populate with non-committed entries (from log) (https://github.com/jgroups-extras/jgroups-raft/issues/31) */
    protected void createRequestTable() {
        request_table=new RequestTable<>();
        for(long i=this.commit_index+1; i <= this.last_appended; i++)
            request_table.create(i, raft_id, null, this::majority);
    }

    protected void createCommitTable() {
        List<Address> jg_mbrs=view != null? view.getMembers() : new ArrayList<>();
        List<Address> mbrs=new ArrayList<>(jg_mbrs);
        mbrs.remove(local_addr);
        commit_table=new CommitTable(mbrs, log_impl);
    }

    void createReadOnlyRequestRepository() {
        this.readOnlyRequests = ReadOnlyRequestRepository.<DownRequest>builder(this::majority)
                .withCommitter(this::applyReadOnlyRequests)
                .withDestroyer(this::failReadOnlyRequests)
                // Called from Leader.init, before the new leader appends the no-op after election.
                .withMinimumIndex(last_appended)
                .build();
    }

    protected void _addServer(String name) {
        if(name == null) return;
        List<String> current= internal_state.getMembers();
        if(!current.contains(name)) {
            current.add(name);
            internal_state.setMembers(current);
            computeMajority();

            // If the local node just became a Raft member it was learner and was promoted now.
            if (name.equals(raft_id)) {
                changeRole(Role.Follower);
            }
        }
    }

    protected void _removeServer(String name) {
        if(name == null) return;
        List<String> current= internal_state.getMembers();
        if(current.remove(name)) {
            internal_state.setMembers(current);
            computeMajority();

            // The local node was removed as a Raft member.
            // The follow-up behavior might change depending on the current role.
            if (name.equals(raft_id)) {
                // If it is the leader, it should step down and trigger a new election.
                if (isLeader()) {
                    log.trace("%s: leader stepping down and starting election", local_addr);
                    BaseElection be = findProtocol(BaseElection.class, this, true);
                    setLeaderAndTerm(null);
                    if (be != null)
                        be.startVotingThread();
                }

                // Then, it will become a learner node.
                changeRole(Role.Learner);
            }
        }
    }

    /**
     * Returns the newest read round still waiting for confirmation, or 0 if none.
     *
     * <p>
     * Every request to a follower carries it, since the request the round was first sent with may be lost.
     * </p>
     *
     * @return the newest read round still waiting confirmation, or 0 if none.
     */
    private long pendingReadRound() {
        // Only a leader has the repository, and some tests drive resends on a member that never became leader.
        ReadOnlyRequestRepository<?> rorr = readOnlyRequests;
        return rorr != null ? rorr.pendingRound() : 0;
    }

    /**
     * Runs a resend round for the member.
     *
     * <p>
     * Raft retries what a member did not acknowledge (paper, §5.3), and the round also retries the confirmation of
     * pending reads, as the request sent for them may have been lost.
     * </p>
     */
    protected void sendAppendEntriesMessage(Address member) {
        CommitTable.Send next = commit_table.resend(member);
        // A pending read retries its round with every request, as the one it was sent with may have been lost.
        if (next instanceof CommitTable.Send.Nothing && pendingReadRound() > 0)
            next = new CommitTable.Send.Heartbeat(last_appended);

        send(member, next);
    }

    /**
     * Sends the member what the commit table decided.
     */
    void send(Address member, CommitTable.Send send) {
        if (send instanceof CommitTable.Send.Entries entries) {
            if (log.isTraceEnabled())
                log.trace("%s: resending [%d..%d] to %s", local_addr, entries.from(), entries.to(), member);
            resend(member, entries.from(), entries.to());
            return;
        }

        if (send instanceof CommitTable.Send.Heartbeat heartbeat) {
            sendHeartbeat(member, heartbeat.prevIndex());
            return;
        }

        if (send instanceof CommitTable.Send.Snapshot) {
            try {
                sendSnapshotTo(member);
            } catch (Exception e) {
                log.error("%s: failed sending snapshot to %s: first_appended=%d", local_addr, member, log().firstAppended());
            }
        }
    }

    /**
     * Sends the member an AppendEntries without entries, checked against the leader's entry at the given index.
     *
     * <p>
     * Not the periodic heartbeat from the Raft paper (§5.2): leadership and elections do not depend on it. JGroups failure
     * detection and view changes take that role, see {@link ELECTION}. The leader sends it only when it has something to
     * tell the member without sending entries:
     * </p>
     * <ul>
     *     <li>a commit the member can apply (paper, Fig. 2, AppendEntries RPC rule #5);</li>
     *     <li>a round confirming pending reads (dissertation, §6.4, step 3);</li>
     *     <li>a probe to a member that did not answer, whose rejection tells the leader where its log ends.</li>
     * </ul>
     *
     * @param member    The member to send it to.
     * @param prevIndex The leader's entry the member checks. The member commits at most up to it, and deletes it if its
     *                  own entry there has another term, so the message carries the term of this entry.
     */
    private void sendHeartbeat(Address member, long prevIndex) {
        long currentTerm = currentTerm();
        // The term of the entry the member checks, not of the leader's last entry.
        // They differ after a term change, and a wrong term makes the member delete entries it acknowledged.
        LogEntry prev = log_impl.get(prevIndex);
        long prevTerm = prev != null ? prev.term() : 0;
        AppendEntriesRequest hdr = new AppendEntriesRequest(this.local_addr, currentTerm, prevIndex, prevTerm, currentTerm, this.commit_index)
                .round(pendingReadRound());
        Message msg = new ObjectMessage(member, null).putHeader(id, hdr);
        down_prot.down(msg);
    }

    protected CompletableFuture<byte[]> changeMembers(String name, InternalCommand.Type type) throws Exception {
        if(!dynamic_view_changes)
            throw new Exception("dynamic view changes are not allowed; set dynamic_view_changes to true to enable it");

        Address leader = leader();
        if(leader == null || !Objects.equals(leader, local_addr))
            throw notCurrentLeader();

        InternalCommand cmd=new InternalCommand(type, name);
        byte[] buf=Util.streamableToByteBuffer(cmd);

        // only add/remove one server at a time (https://github.com/jgroups-extras/jgroups-raft/issues/175)
        return add_server_future=add_server_future
                // Use handle, so we can execute even if the previous execution failed.
                .handle((ignore, t) -> setAsync(buf, 0, buf.length, true, null))
                // Chain the new setAsync invocation.
                .thenCompose(Function.identity());
    }

    /** Resends all entries in range [from .. to] to target */
    protected void resend(Address target, long from, long to) {
        LogEntries entries=new LogEntries();
        long entry_term=0; // term of first entry to resend
        for(long i=from; i <= to; i++) {
            LogEntry e=log_impl.get(i);
            if(e == null) {
                log.error("%s: resending of %d failed; entry not found", local_addr, i);
                break;
            }
            if(entry_term <= 0)
                entry_term=e.term();
            entries.add(e);
        }

        LogEntry prev=log_impl.get(from-1);
        if (from - 1 > 0 && prev == null) {
            log.debug("%s: predecessor %d not found in log to resend [%d..%d] to %s; sending snapshot",
                    local_addr, from - 1, from, to, target);
            try {
                sendSnapshotTo(target);
            } catch (Exception e) {
                log.error("%s: failed sending snapshot to %s", local_addr, target);
            }
            return;
        }
        long prev_term=prev != null? prev.term : 0;
        Message msg=new ObjectMessage(target, entries)
                .putHeader(id, new AppendEntriesRequest(this.local_addr, currentTerm(), from - 1, prev_term,
                                                  entry_term, commit_index).round(pendingReadRound()))
                // A lost resend is retried by the next resend round or the follower's next failure response.
                .setFlag(Message.Flag.NO_FC, Message.Flag.NO_RELIABILITY);
        down_prot.down(msg);
        num_resends++;
    }


    protected void sendSnapshotTo(Address dest) throws Exception {
        if (snapshotManager == null)
            throw new IllegalStateException("Snapshot not available");

        if (log_impl.snapshotSize() == 0) {
            log.debug("Snapshot unavailable to send now to %s. Taking snapshot now", dest);
            takeSnapshot();
            return;
        }

        snapshotManager.transferTo(null, null, dest);
    }

    /**
     * Tries to move commit_index up to index_inclusive, apply the entries in [commit_index+1 .. index_inclusive]
     * to the state machine and notify the clients for each entry. There is no need to check if an entry is committed
     * in RequestTable, as this was done before calling this method.
     * @param index_inclusive The index to which to move commit_index
     * @param serialize_response When true, the response of applying a change to the state machine needs to be serialized
     *                           into a byte[] array, otherwise null can be returned (reducing serialization cost)
     */
    protected RAFT commitLogTo(long index_inclusive, boolean serialize_response) {
        long to=Math.min(last_appended, index_inclusive);
        long last_successful_apply=applyCommits(to, serialize_response);
        commit_index=Math.max(commit_index, last_successful_apply);
        log_impl.commitIndex(commit_index);
        if (readOnlyRequests != null) readOnlyRequests.advance(commit_index);
        return this;
    }

    private void applyReadOnlyRequests(Collection<DownRequest> requests) {
        // Apply all read-only operations less than commit index to the state machine.
        for (DownRequest dr : requests) {
            log.trace("%s: completing read-only request %s", local_addr, dr);
            Options opts = dr.options();
            boolean serializeResponse = opts == null || !opts.ignoreReturnValue();
            dr.completeProcessing();

            try {
                byte[] resp = state_machine.apply(dr.buffer(), dr.offset(), dr.length(), serializeResponse);
                dr.complete(resp);
            } catch (Throwable t) {
                // A read does not change the state machine, so a failure doesn't diverge the state.
                // Only the request fails, so use a broader catch for these operations.
                dr.failed(t);
            }
        }
    }

    private void failReadOnlyRequests(Collection<DownRequest> requests) {
        for (DownRequest request : requests) {
            request.failed(notCurrentLeader());
        }
    }


    /** Appends to the log and returns true if added or false if not (e.g. because the entry already existed */
    protected boolean append(long index, LogEntries entries) {
        if(index <= last_appended)
            return false;
        last_appended=log_impl.append(index, entries);
        snapshotIfNeeded((int)entries.totalSize());
        return true;
    }

    protected void deleteAllLogEntriesStartingFrom(long index) {
        log_impl.deleteAllEntriesStartingFrom(index);
        last_appended=log_impl.lastAppended();
        commit_index=log_impl.commitIndex();
    }

    protected void snapshotIfNeeded(int bytes_added) {
        curr_log_size+=bytes_added;
        // A degraded node may hold changes from the command that failed.
        // A snapshot would save them as applied and truncate the log, so a restart would apply the command again.
        if (!canHandleRequests)
            return;

        if(curr_log_size >= max_log_size) {
            try {
                this.log.debug("%s: current log size is %d, exceeding max_log_size of %d: creating snapshot",
                               local_addr, curr_log_size, max_log_size);
                takeSnapshot();
            }
            catch(Exception ex) {
                log.error("%s: failed snapshotting log: %s", local_addr, ex);
            }
        }
    }

    protected CompletionStage<Void> takeSnapshot() throws Exception {
        if(state_machine == null)
            throw new IllegalStateException("state machine is null");

        if (snapshotManager == null)
            throw new IllegalStateException("Snapshot not available");

        if (!canHandleRequests)
            throw new DegradedStateException("Node " + local_addr + " with id " + raft_id + " is in degraded state, cannot snapshot");

        return snapshotManager.create(commitIndex(), capturedIndex -> {
            log_impl.truncate(capturedIndex);
            // curr_log_size=logSizeInBytes();
            // this is faster than calling logSizeInBytes(), but may not be accurate: if commit-index is way
            // behind last-appended, then this may perform the next truncation later than it should
            curr_log_size=0;
        });
    }

    /**
     * Applies log entries [commit_index+1 .. to_inclusive] to the state machine and notifies clients in RequestTable.
     * @param to_inclusive The end index (inclusive) of the log entries to apply
     * @param serialize_response Whether or not {@link StateMachine#apply(byte[], int, int, boolean)} needs to return a serialized
     *                           response
     * @return The last index of the range of log entries that was successfuly applied (normally this is to_inclusive)
     */
    protected long applyCommits(long to_inclusive, boolean serialize_response) {
        // A degraded node does not apply anything.
        // The entry that failed, or the ones after it, would build on a state that maybe have diverged.
        long last_successful_apply=commit_index;
        for(long i=commit_index+1; i <= to_inclusive && canHandleRequests; i++) {
            try {
                applyCommit(i, serialize_response);
            } catch(Throwable t) {
                log.error("%s: failed moving commit_index to %d: %s", local_addr, to_inclusive, t);
                return last_successful_apply;
            }

            // Apply the commit degrades the node when the state machines fails without throwing explicitly.
            // The failed entry was not applied, so the commit index stays before it.
            if (!canHandleRequests)
                break;
            last_successful_apply = i;
        }
        return last_successful_apply;
    }

    /** Applies the commit at index */
    protected void applyCommit(long index, boolean serialize_response) throws Exception {
        // Apply the modifications to the state machine
        LogEntry log_entry=log_impl.get(index);
        if(log_entry == null)
            throw new IllegalStateException(local_addr + ": log entry for index " + index + " not found in log");

        log.trace("%s: Applying commit at index %d", local_addr, index);
        byte[] rsp=null;
        RequestTable.Entry<String> entry=request_table != null? request_table.remove(index) : null;
        if(log_entry.internal) {
            try {
                InternalCommand cmd=Util.streamableFromByteBuffer(InternalCommand.class, log_entry.command,
                                                                  log_entry.offset, log_entry.length);
                cmd.execute(this);
            }
            catch(Throwable t) {
                notify(entry, t);
            }
        }
        else {
            Options opts=entry != null? entry.options() : null;
            if(opts != null && opts.ignoreReturnValue())
                serialize_response=false;
            try {
                if (state_machine != null)
                    rsp=state_machine.apply(log_entry.command, log_entry.offset, log_entry.length, serialize_response);
            } catch(Throwable t) {
                enterDegradedState(t);
                notify(entry, t);
                return;
            }
        }
        notify(entry, rsp);
    }

    void enterDegradedState(Throwable t) {
        canHandleRequests = false;
        log.error("%s: node entering into degraded mode", local_addr, t);
        setLeaderAndTerm(null);
    }

    public void handleView(View view) {
        boolean check_view=this.view != null && this.view.size() < view.size();
        this.view=view;
        if(commit_table != null) {
            List<Address> mbrs=new ArrayList<>(view.getMembers());
            mbrs.remove(local_addr);
            commit_table.adjust(mbrs);
        }

        // if we're the leader, check if the view contains no duplicate raft-ids
        if(check_view && duplicatesInView(view))
            log.error("view contains duplicate raft-ids: %s", view);
    }

    public RAFT setLeaderAndTerm(Address new_leader) {
        return setLeaderAndTerm(new_leader, 0);
    }

    /** Sets the new leader and term */
    public RAFT setLeaderAndTerm(Address new_leader, long new_term) {
        raft_state.tryAdvanceTermAndLeader(new_term, new_leader);
        return this;
    }

    public int trySetLeaderAndTerm(Address newLeader, long newTerm) {
        return raft_state.tryAdvanceTermAndLeader(newTerm, newLeader);
    }

    private void leaderUpdated(Address new_leader) {
        if (Objects.equals(local_addr, new_leader)) {
            boolean wasLeader = impl instanceof Leader;
            if (!isLeader())
                log.debug("%s: becoming Leader", local_addr);
            changeRole(Role.Leader);   // no-op if already a leader
            if (!wasLeader)
                appendNoOpIfNeeded();
        } else {
            Role r = Utils.isRaftMember(raft_id, members())
                    ? Role.Follower
                    : Role.Learner;
            changeRole(r); // no-op if already a follower
        }
    }

    /**
     * Appends a no-op entry of the current term when this new leader has entries it does not know to be committed.
     *
     * <p>
     * A leader commits an entry from a previous term only together with a later entry of its own term (Raft paper,
     * §5.4.2). Without new requests, those entries would stay uncommitted, including membership changes. The no-op
     * entry commits them, so the leader learns which entries are committed at the start of its term (§8).
     * </p>
     */
    private void appendNoOpIfNeeded() {
        if (commit_index >= last_appended) {
            // Every entry in our log is committed and the log holds all committed entries (§5.4)
            return;
        }

        try {
            byte[] buf = Util.streamableToByteBuffer(new InternalCommand(InternalCommand.Type.noop, null));
            setAsync(buf, 0, buf.length, true, null);
        } catch (Exception e) {
            log.warn("%s: failed appending a no-op entry; entries from previous terms will be committed with " +
                    "the next request: %s", local_addr, e);
        }
    }

    protected static <T> void notify(RequestTable.Entry<T> e, byte[] rsp) {
        if(e != null)
            e.notify(rsp);
    }

    protected static <T> void notify(RequestTable.Entry<T> e, Throwable t) {
        if(e != null)
            e.notify(t);
    }

    protected RAFT changeRole(Role new_role) {
        RaftImpl new_impl = createRaftInstance(new_role);
        RaftImpl old_impl=impl;
        if(old_impl == null || !old_impl.getClass().equals(new_impl.getClass())) {
            if(old_impl != null)
                old_impl.destroy();
            new_impl.init();
            impl=new_impl;
            log.trace("%s: changed role from %s -> %s", local_addr, old_impl == null? "null" :
              old_impl.getClass().getSimpleName(), new_impl.getClass().getSimpleName());
            notifyRoleChangeListeners(new_role);
        }
        return this;
    }

    private RaftImpl createRaftInstance(Role role) {
        switch (role) {
            case Leader:
                return new Leader(this);

            case Follower:
                return new Follower(this);

            case Learner:
                return new Learner(this);

            default:
                throw new IllegalArgumentException("Unknown raft role: " + role);
        }
    }

    /** If cmd is not null, execute it. Else parse buf into InternalCommand then call cmd.execute() */
    protected void executeInternalCommand(InternalCommand cmd, byte[] buf, int offset, int length) {
        if(cmd == null) {
            try {
                cmd=Util.streamableFromByteBuffer(InternalCommand.class, buf, offset, length);
            }
            catch(Exception ex) {
                log.error("%s: failed unmarshalling internal command: %s", local_addr, ex);
                return;
            }
        }

        try {
            cmd.execute(this);
        }
        catch(Exception ex) {
            log.error("%s: failed executing internal command %s: %s", local_addr, cmd, ex);
        }
    }

    protected String createLogName(String name, String suffix) {
        if(!suffix.startsWith("."))
            suffix="." + suffix;
        boolean needs_suffix=!name.endsWith(suffix);
        String retval=name;
        if(!new File(name).isAbsolute()) {
            retval=log_dir + File.separator + name;
        }
        return needs_suffix? retval + suffix : retval;
    }

    protected void notifyRoleChangeListeners(Role role) {
        for(RoleChange ch: role_change_listeners) {
            try {
                ch.roleChanged(role);
            }
            catch(Throwable ignored) {}
        }
    }

    /** Checks if a given view contains duplicate raft-ids. Uses key raft-id in ExtendedUUID to compare */
    protected boolean duplicatesInView(View view) {
        Set<String> mbrs=new HashSet<>();
        for(Address addr : view) {
            if(!(addr instanceof ExtendedUUID))
                log.warn("address %s is not an ExtendedUUID but a %s", addr, addr.getClass().getSimpleName());
            else {
                ExtendedUUID uuid=(ExtendedUUID)addr;
                String m=Utils.extractRaftId(uuid);
                if(m == null)
                    log.error("address %s doesn't have a raft-id", addr);
                else if(!mbrs.add(m))
                    return true;
            }
        }
        return false;
    }

    protected static Map<String,String> parseCommaDelimitedProps(String s) {
        if (s == null)
            return null;
        Map<String,String> props=new HashMap<>();
        Pattern p=Pattern.compile("\\s*([^=\\s]+)\\s*=\\s*([^=\\s,]+)\\s*,?"); //Pattern.compile("\\s*([^=\\s]+)\\s*=\\s([^=\\s]+)\\s*,?");
        Matcher matcher=p.matcher(s);
        while(matcher.find()) {
            props.put(matcher.group(1), matcher.group(2));
        }
        return props;
    }


    public interface RoleChange {
        void roleChanged(Role role);
    }

    protected void computeMajority() {
        majority=(internal_state.getMembers().size() / 2) + 1;
    }
}
