package org.jgroups.protocols.raft.internal.snapshot;

import org.jgroups.protocols.raft.Log;
import org.jgroups.protocols.raft.LogEntry;
import org.jgroups.protocols.raft.PersistentState;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The start of every snapshot, before the state machine content.
 *
 * <p>
 * It records the last log entry the snapshot covers, together with the Raft state. A node knows from it which entries
 * the snapshot replaces, whatever its log still holds.
 * </p>
 *
 * <p>
 * Snapshots written by 1.x have no preamble and start with the Raft state. They are still read, and the entries they
 * cover are then taken from the log, as 1.x did.
 * </p>
 *
 * @param index the index of the last log entry the snapshot covers, or 0 when it covers none.
 * @param term the term of that entry, or 0 when it covers none.
 * @since 2.0
 * @author José Bolina
 */
public record SnapshotPreamble(long index, long term) {

    // Starts every snapshot that has a preamble.
    // A 1.x snapshot starts with its member count instead, which is never negative.
    private static final int MARKER = 0xFFFF_0001;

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
        out.writeInt(MARKER);
        out.writeLong(index);
        out.writeLong(term);
        state.writeTo(out);
    }

    /**
     * Reads only the preamble from the start of a snapshot.
     *
     * @param in the snapshot, positioned at its start. Afterwards its position is unspecified.
     * @param log the log holding the snapshot, which tells what a 1.x snapshot covers.
     * @return the preamble read, or the one derived from the log for a 1.x snapshot.
     * @throws IOException if the input fails, ends early or starts with an unknown format.
     */
    static SnapshotPreamble readFrom(DataInput in, Log log) throws IOException {
        return hasPreamble(in.readInt()) ? readBounds(in) : legacy(log);
    }

    /**
     * Reads the preamble from the start of a snapshot and restores the Raft state stored in it.
     *
     * @param in the snapshot, positioned at its start. Afterwards it is positioned at the state machine content.
     * @param state the Raft state to overwrite with the stored one.
     * @param log the log holding the snapshot, which tells what a 1.x snapshot covers.
     * @return the preamble read, or the one derived from the log for a 1.x snapshot.
     * @throws IOException if the input fails, ends early or starts with an unknown format.
     */
    public static SnapshotPreamble readFrom(DataInput in, PersistentState state, Log log) throws IOException {
        int first = in.readInt();
        if (hasPreamble(first)) {
            SnapshotPreamble preamble = readBounds(in);
            state.readFrom(in);
            return preamble;
        }

        // A 1.x snapshot starts with the Raft state, and the int already read is its member count.
        state.setMembers(readLegacyMembers(in, first));
        return legacy(log);
    }

    /**
     * Tells a snapshot with a preamble from a 1.x snapshot by its first int.
     *
     * @param first the first int of the snapshot.
     * @return {@code true} if a preamble follows, {@code false} for a 1.x snapshot.
     * @throws IOException if the snapshot starts with an unknown format.
     */
    private static boolean hasPreamble(int first) throws IOException {
        if (first == MARKER)
            return true;
        if (first < 0)
            throw new IOException(String.format("Unknown snapshot format: starts with 0x%08x", first));
        return false;
    }

    /**
     * Reads the index and term that follow the marker.
     *
     * @param in the snapshot, positioned after the marker.
     * @return the preamble read.
     * @throws IOException if the input fails or ends early.
     */
    private static SnapshotPreamble readBounds(DataInput in) throws IOException {
        long index = in.readLong();
        long term = in.readLong();
        return new SnapshotPreamble(index, term);
    }

    /**
     * Reads the members of a 1.x snapshot, whose count was already read.
     *
     * @param in the snapshot, positioned after the member count.
     * @param count the number of members.
     * @return the members.
     * @throws IOException if the input fails or ends early.
     */
    private static List<String> readLegacyMembers(DataInput in, int count) throws IOException {
        // 1.x wrote each member as a UTF string after the count.
        // This layout is frozen, so it does not follow later changes to PersistentState.
        List<String> members = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            members.add(in.readUTF());
        return members;
    }

    /**
     * Derives the preamble of a 1.x snapshot from the log that holds it.
     *
     * @param log the log holding the snapshot.
     * @return the preamble of the first entry in the log.
     * @throws IOException if the log cannot read that entry.
     */
    private static SnapshotPreamble legacy(Log log) throws IOException {
        // A 1.x snapshot does not record what it covers.
        // 1.x truncated the log at the snapshot's index, so the first entry is that index.
        long index = log.firstAppended();
        LogEntry entry = log.get(index);
        return new SnapshotPreamble(index, entry == null ? 0 : entry.term());
    }
}
