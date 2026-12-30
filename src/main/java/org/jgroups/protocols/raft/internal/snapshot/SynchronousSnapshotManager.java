package org.jgroups.protocols.raft.internal.snapshot;

import org.jgroups.Address;
import org.jgroups.Message;
import org.jgroups.logging.LogFactory;
import org.jgroups.protocols.raft.InstallSnapshotRequest;
import org.jgroups.protocols.raft.Log;
import org.jgroups.protocols.raft.LogEntry;
import org.jgroups.protocols.raft.PersistentState;
import org.jgroups.protocols.raft.RaftHeader;
import org.jgroups.raft.StateMachine;
import org.jgroups.util.ByteArrayDataInputStream;
import org.jgroups.util.ByteArrayDataOutputStream;
import org.jgroups.util.CompletableFutures;
import org.jgroups.util.Util;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletionStage;

/**
 * Synchronous snapshot manager that blocks the calling thread for the entire duration of each operation.
 *
 * <p>
 * Snapshot creation serializes the persistent state and state machine inline, so the RAFT event loop is stalled until the
 * write completes. Installation and transfer follow the same blocking model. Suitable for state machines that do not implement
 * {@link org.jgroups.raft.AsyncSnapshot}.
 * </p>
 *
 * @since 2.0
 * @author José Bolina
 * @see SnapshotManager
 */
final class SynchronousSnapshotManager implements SnapshotManager {
    private static final org.jgroups.logging.Log LOG = LogFactory.getLog(SynchronousSnapshotManager.class);

    private static final int DEFAULT_BUFFER_SIZE = 1 << 20;

    private final StateMachine stateMachine;
    private final PersistentState persistentState;
    private final Log log;
    private final SnapshotSender sender;
    private final DefaultSnapshotMetrics metrics;

    SynchronousSnapshotManager(
            StateMachine stateMachine,
            PersistentState persistentState,
            Log log,
            SnapshotSender sender,
            DefaultSnapshotMetrics metrics
    ) {
        this.stateMachine = stateMachine;
        this.persistentState = persistentState;
        this.log = log;
        this.sender = sender;
        this.metrics = metrics;
    }

    @Override
    public CompletionStage<Void> create(long commitIndex, PostCreateAction action) throws Exception {
        if (stateMachine == null)
            throw new IllegalStateException("State machine is not defined");

        try {
            LOG.debug("Taking snapshot");
            ByteArrayDataOutputStream out = new ByteArrayDataOutputStream(DEFAULT_BUFFER_SIZE, true);
            SnapshotPreamble.covering(log, commitIndex)
                    .writeTo(out, persistentState);
            stateMachine.writeContentTo(out);

            log.setSnapshot(new ByteArrayInputStream(out.buffer(), 0, out.position()));
            action.onSnapshotDone(commitIndex);
            metrics.snapshotCreated();
            return CompletableFutures.completedNull();
        } catch (Exception e) {
            metrics.snapshotFailedCreate();
            throw e;
        }
    }

    @Override
    public void transferTo(Message message, RaftHeader hdr, Address dest) throws Exception {
        byte[] data;
        try (InputStream snapshot = log.getSnapshot()) {
            data = snapshot.readAllBytes();
        }

        SnapshotPreamble preamble = SnapshotPreamble.readFrom(new ByteArrayDataInputStream(data), log);
        LOG.debug("Sending snapshot (%s), to %s (%s)", Util.printBytes(data.length), dest, preamble);
        sender.send(dest, ByteBuffer.wrap(data), preamble.index(), preamble.term());
    }

    @Override
    public void install(ByteBuffer data, RaftHeader hdr, PostInstallAction action) throws Exception {
        if (!(hdr instanceof InstallSnapshotRequest isr)) {
            LOG.warn("Synchronous handler unable to handle request: %s", hdr);
            return;
        }
        long lastIncludedIndex = isr.lastIncludedIndex();
        long lastIncludedTerm = isr.lastIncludedTerm();

        // The node already applied past this snapshot, and restoring it would roll the state machine back.
        // The node only acknowledges, so the leader stops sending it.
        if (lastIncludedIndex <= log.commitIndex()) {
            LOG.debug("Ignoring snapshot at index %d, already committed up to %d", lastIncludedIndex, log.commitIndex());
            action.onSnapshotInstalled(lastIncludedIndex, lastIncludedTerm);
            return;
        }

        LOG.debug("Restoring state machine with snapshot (%d bytes), (index=%d, term=%d)", data.remaining(), lastIncludedIndex, lastIncludedTerm);

        // Capture the bounds before reading the snapshot.
        // We recover the snapshot and then persist it, we track the bounds before consuming.
        int offset = data.position();
        int length = data.remaining();

        metrics.chunkTransferStarted();
        try {
            DataInput in = new ByteArrayDataInputStream(data);
            SnapshotPreamble.readFrom(in, persistentState, log);

            try {
                stateMachine.readContentFrom(in);
            } catch (Throwable t) {
                // The state machine may be cleared or partially restored now.
                throw new StateMachineRestoreException(t);
            }

            // Persist the snapshot only after successfully recovering.
            // This avoids a scenario where we set the snapshot, but fail to perform the recovery.
            // It would leave the node stuck with an invalid snapshot, with this, we at least could fall back to the previous.
            log.setSnapshot(new ByteArrayInputStream(data.array(), offset, length));

            LogEntry le = new LogEntry(lastIncludedTerm, null);
            log.reinitializeTo(lastIncludedIndex, le);
            action.onSnapshotInstalled(lastIncludedIndex, lastIncludedTerm);
            metrics.chunkTransferCompleted();
            metrics.snapshotReceived();
        } catch (Exception e) {
            metrics.snapshotFailedInstall();
            throw e;
        }
    }

    @Override
    public SnapshotPreamble restore() throws Exception {
        try (InputStream snapshot = log.getSnapshot()) {
            if (snapshot == null)
                return new SnapshotPreamble(0, 0);

            DataInput in = new DataInputStream(new BufferedInputStream(snapshot));
            SnapshotPreamble preamble = SnapshotPreamble.readFrom(in, persistentState, log);
            stateMachine.readContentFrom(in);
            LOG.debug("restored state machine from snapshot: %s", preamble);
            return preamble;
        }
    }

    @Override
    public SnapshotMetrics metrics() {
        return metrics;
    }
}
