package org.jgroups.protocols.raft.internal.snapshot;

/**
 * Thrown when the state machine fails while restoring a snapshot.
 *
 * <p>
 * The state machine may be cleared or only partially restored afterwards, so the node must not apply further entries
 * to it. Failures before the restore starts leave the state machine untouched and are reported with other exceptions.
 * </p>
 *
 * @since 2.0
 * @author José Bolina
 */
public final class StateMachineRestoreException extends Exception {

    /**
     * Creates the exception for a failed restore.
     *
     * @param cause the failure thrown by the state machine.
     */
    StateMachineRestoreException(Throwable cause) {
        super("The state machine failed to restore the snapshot", cause);
    }
}
