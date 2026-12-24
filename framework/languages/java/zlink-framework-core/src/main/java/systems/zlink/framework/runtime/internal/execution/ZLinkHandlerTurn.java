package systems.zlink.framework.runtime.internal.execution;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;

import java.util.concurrent.CompletionStage;

/**
 * One handler turn of a serial queue (spec 01-execution/02-handler-turn-and-execution-gate §2). A
 * turn that yielded resumes as the same turn, so two captures of one turn are the same object.
 */
public interface ZLinkHandlerTurn {
    /** Whether this is a turn of {@code queue}. */
    boolean belongsTo(ZLinkSerialExecutionQueue queue);

    /** Completes when the turn ends by any path; a yielded turn ends with its last continuation. */
    CompletionStage<Void> ended();
}
