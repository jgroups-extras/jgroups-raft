package org.jgroups.protocols.raft;

import org.jgroups.Address;
import org.jgroups.EmptyMessage;
import org.jgroups.Message;
import org.jgroups.protocols.raft.internal.snapshot.SnapshotManager;
import org.jgroups.protocols.raft.internal.snapshot.StateMachineRestoreException;

import java.nio.ByteBuffer;

/**
 * Implements the behavior of a RAFT follower
 * @author Bela Ban
 * @since  0.1
 */
public class Follower extends RaftImpl {

    private static final ByteBuffer EMPTY_BUFFER = ByteBuffer.allocate(0);

    public Follower(RAFT raft) {
        super(raft);
    }

    @Override
    public void handleInstallSnapshotRequest(Message msg, RaftHeader hdr, Address leader) {
        if (!raft.canHandleRequests()) {
            // A degraded node cannot store the snapshot or move its commit index.
            // Restoring it would leave the state machine ahead of everything else the node actually holds.
            raft.getLog().debug("%s: degraded, ignoring snapshot from %s", raft.getAddress(), msg.src());
            return;
        }

        if (raft.state_machine == null) {
            raft.getLog().error("%s: no state machine set, cannot install snapshot", raft.getAddress());
            return;
        }
        SnapshotManager snapshotManager = raft.snapshotManager();
        if (snapshotManager == null) {
            raft.getLog().error("%s: snapshot manager not available to handle install", raft.getAddress());
            return;
        }

        try {
            // Read into state machine
            ByteBuffer sn = EMPTY_BUFFER;
            if (msg.getArray() != null)
                sn = ByteBuffer.wrap(msg.getArray(), msg.getOffset(), msg.getLength());
            snapshotManager.install(sn, hdr, (lastIncludedIndex, lastIncludedTerm) -> {
                // The log may keep entries past the snapshot.
                raft.commit_index = raft.log_impl.commitIndex();
                raft.last_appended = raft.log_impl.lastAppended();
                AppendResult result = new AppendResult(AppendResult.Result.OK, lastIncludedIndex)
                        .commitIndex(raft.commitIndex());
                Message ack = new EmptyMessage(leader)
                        .putHeader(raft.getId(), new AppendEntriesResponse(raft.currentTerm(), result));
                raft.getDownProtocol().down(ack);
            });
        } catch (StateMachineRestoreException e) {
            // The state machine may be cleared or partially restored.
            // Applying further entries on top of it would diverge from the cluster.
            raft.enterDegradedState(e);
        } catch (Exception ex) {
            raft.getLog().error("%s: failed applying snapshot from %s: %s", raft.getAddress(), msg.src(), ex);
        }
    }

}
