package org.jgroups.protocols.raft.internal.snapshot;

import org.jgroups.protocols.raft.Log;
import org.jgroups.protocols.raft.LogEntry;
import org.jgroups.protocols.raft.PersistentState;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * The start of every snapshot, before the state machine content.
 *
 * <p>
 * It records the last log entry the snapshot covers, together with the Raft state. A node knows from it which entries
 * the snapshot replaces, whatever its log still holds.
 * </p>
 *
 * @param index the index of the last log entry the snapshot covers, or 0 when it covers none.
 * @param term the term of that entry, or 0 when it covers none.
 * @since 2.0
 * @author José Bolina
 */
public record SnapshotPreamble(long index, long term) {

    /**
     * Creates the preamble of a snapshot that covers the log up to an index.
     *
     * @param log the log the snapshot is taken from.
     * @param index the index of the last entry the snapshot covers.
     * @return the preamble for that index.
     * @throws IOException if the log cannot read the entry at the index.
     */
    static SnapshotPreamble covering(Log log, long index) throws IOException {
        LogEntry entry = log.get(index);
        // A snapshot taken before anything was committed covers index 0, which has no entry.
        return new SnapshotPreamble(index, entry == null ? 0 : entry.term());
    }

    /**
     * Writes the preamble and the Raft state at the start of a snapshot.
     *
     * <p>
     * The state machine content must follow in the same output.
     * </p>
     *
     * @param out the snapshot being written, positioned at its start.
     * @param state the Raft state stored with the snapshot.
     * @throws IOException if the output fails.
     */
    void writeTo(DataOutput out, PersistentState state) throws IOException {
        out.writeLong(index);
        out.writeLong(term);
        state.writeTo(out);
    }

    /**
     * Reads only the preamble from the start of a snapshot.
     *
     * @param in the snapshot, positioned at its start. Afterwards it is positioned at the Raft state.
     * @return the preamble read.
     * @throws IOException if the input fails or ends before the preamble does.
     */
    static SnapshotPreamble readFrom(DataInput in) throws IOException {
        long index = in.readLong();
        long term = in.readLong();
        return new SnapshotPreamble(index, term);
    }

    /**
     * Reads the preamble from the start of a snapshot and restores the Raft state stored in it.
     *
     * @param in the snapshot, positioned at its start. Afterwards it is positioned at the state machine content.
     * @param state the Raft state to overwrite with the stored one.
     * @return the preamble read.
     * @throws IOException if the input fails or ends before the preamble does.
     */
    public static SnapshotPreamble readFrom(DataInput in, PersistentState state) throws IOException {
        SnapshotPreamble preamble = readFrom(in);
        state.readFrom(in);
        return preamble;
    }
}
