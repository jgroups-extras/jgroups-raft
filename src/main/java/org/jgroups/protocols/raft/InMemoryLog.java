package org.jgroups.protocols.raft;

import org.jgroups.Address;
import org.jgroups.raft.util.ArrayRingBuffer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ObjLongConsumer;

/**
 * An in-memory {@link Log} implementation without any persistence.
 * <p>
 * The actual {@link LogEntry} are stored with a {@link ArrayRingBuffer}, resizing as necessary. The entries
 * are only freed from memory on a {@link Log#truncate(long)} operation, so it needs a proper
 * configuration to avoid OOM.
 * <p>
 * <b>Warning:</b> This implementation does <b>not</b> tolerate restarts, meaning all internal states
 * <b>will be lost</b>. If data must survive restarts, use another implementation.
 *
 * @author Bela Ban
 * @see Log
 * @since 0.2
 */
public class InMemoryLog implements Log {
    // keeps all logs, keyed by name
    public static final Map<String, Log> logs = new ConcurrentHashMap<>();
    protected String name; // the name of this log
    protected volatile Address voted_for;
    protected volatile ByteBuffer snapshot;
    private boolean fsync;
    private long current_term;
    private long first_appended;
    private long last_appended;
    private long commit_index;
    private ArrayRingBuffer<LogEntry> entries;

    public InMemoryLog() { }

    @Override
    public void init(String log_name, Map<String, String> args) throws Exception {
        name = log_name;
        InMemoryLog existing = (InMemoryLog) logs.put(name, this);
        if (existing != null) {
            voted_for = existing.voted_for;
            this.current_term = existing.current_term;
            this.first_appended = existing.first_appended;
            this.last_appended = existing.last_appended;
            this.commit_index = existing.commit_index;
            this.entries = existing.entries;
            this.snapshot = existing.snapshot;
        } else {
            voted_for = null;
            this.entries = new ArrayRingBuffer<>(16, 1);
            this.current_term = 0;
            this.first_appended = 0;
            this.last_appended = 0;
            this.commit_index = 0;
        }
    }

    public Log useFsync(boolean f) {
        this.fsync = f;
        return this;
    }

    public boolean useFsync() {
        return fsync;
    }

    @Override
    public void close() {
    }

    @Override
    public long currentTerm() {
        return current_term;
    }

    @Override
    public Log currentTerm(long new_term) {
        current_term = new_term;
        return this;
    }

    @Override
    public Address votedFor() {
        return voted_for;
    }

    @Override
    public Log votedFor(Address member) {
        voted_for = member;
        return this;
    }

    @Override
    public long commitIndex() {
        return commit_index;
    }

    @Override
    public Log commitIndex(long new_index) {
        commit_index = new_index;
        return this;
    }

    @Override
    public long firstAppended() {
        return first_appended;
    }

    @Override
    public long lastAppended() {
        return last_appended;
    }

    @Override
    public InputStream getSnapshot() {
        return snapshot != null
                ? new ByteArrayInputStream(snapshot.array(), snapshot.position(), snapshot.remaining())
                : null;
    }

    @Override
    public void setSnapshot(InputStream input) throws IOException {
        this.snapshot = input != null
                ? ByteBuffer.wrap(input.readAllBytes())
                : null;
    }

    @Override
    public long snapshotSize() {
        return snapshot != null ? snapshot.remaining() : 0;
    }

    @Override
    public int readSnapshotRegion(long offset, byte[] dst, int dstOffset, int length) {
        if (snapshot == null)
            return -1;

        int o = (int) (offset & 0xFFFFFFFFL);
        snapshot.get(o, dst, dstOffset, length);
        return length;
    }

    @Override
    public long append(long index, LogEntries entries) {
        long candidate_term = entries.entries.get(entries.size() - 1).term;
        long candidate_last = index + entries.size() - 1;
        for (LogEntry entry : entries) {
            this.entries.add(entry);
        }
        last_appended = Math.max(last_appended, candidate_last);
        current_term = Math.max(current_term, candidate_term);
        return last_appended;
    }


    @Override
    public LogEntry get(long index) {
        // Ring positions match Raft indexes, so the ring's own bounds are the log's bounds.
        // Index 0 and anything truncated or not yet appended fall outside bounds.
        return entries.contains(index) ? entries.get(index) : null;
    }

    @Override
    public void truncate(long index_exclusive) {
        long actual_index = Math.min(index_exclusive, commit_index);
        entries.dropHeadUntil(actual_index);
        first_appended = actual_index;
        if (last_appended < actual_index) {
            last_appended = actual_index;
        }
    }

    @Override
    public void reinitializeTo(long index, LogEntry entry) {
        LogEntry existing = get(index);
        if (existing != null && existing.term() == entry.term()) {
            // The same index and term means the same entries up to here (Raft paper, Log Matching).
            // Truncation stops at the commit index, so the commit index moves first.
            commit_index = Math.max(commit_index, index);
            truncate(index);
            return;
        }

        current_term = entry.term();
        // Start a new ring at the snapshot index so ring positions keep matching Raft indexes, whatever it was before.
        // The new ring should also allow the previous instance to be garbage collected.
        entries = new ArrayRingBuffer<>(16, index);
        entries.add(entry);
        first_appended = commit_index = last_appended = index;
    }

    @Override
    public void deleteAllEntriesStartingFrom(long start_index) {
        int idx = (int) (start_index - first_appended);
        if (idx < 0 || idx > entries.size())
            return;

        assert start_index > commit_index; // the commit index cannot go back!

        entries.dropTailTo(start_index);
        LogEntry last = get(start_index - 1);
        current_term = last != null ? last.term : 0;
        last_appended = start_index - 1;
        if (commit_index > last_appended)
            commit_index = last_appended;
    }

    @Override
    public void forEach(ObjLongConsumer<LogEntry> function, long start_index, long end_index) {
        long start = Math.max(start_index, entries.getHeadSequence());
        long end = Math.min(end_index, entries.getTailSequence() - 1);

        for (long i = start; i <= end; i++) {
            LogEntry entry = entries.get(i);
            function.accept(entry, i);
        }
    }

    @Override
    public void forEach(ObjLongConsumer<LogEntry> function) {
        forEach(function, Math.max(1, entries.getHeadSequence()), entries.getTailSequence() - 1);
    }

    public long sizeInBytes() {
        AtomicLong size = new AtomicLong(0);
        entries.forEach((entry, ignore) -> size.addAndGet(entry.length));
        return size.longValue();
    }

    @Override
    public String toString() {
        return "first_appended=" + first_appended
                + ", last_appended=" + last_appended
                + ", commit_index=" + commit_index
                + ", current_term=" + current_term;
    }
}
