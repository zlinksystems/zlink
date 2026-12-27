package systems.zlink.framework.runtime.spots;

import java.util.concurrent.CancellationException;

/** Marks cancellation chosen by the target runtime while it is shutting down. */
final class TargetShutdownCancellationException extends CancellationException {
    private static final long serialVersionUID = 1L;
}
