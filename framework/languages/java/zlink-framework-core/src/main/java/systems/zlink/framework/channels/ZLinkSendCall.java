package systems.zlink.framework.channels;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.Map;
import java.util.concurrent.CompletionStage;

public interface ZLinkSendCall {
    /** Adds or replaces a metadata entry on this call and returns the same call. */
    default ZLinkSendCall metadata(String key, String value) {
        throw new UnsupportedOperationException("send metadata is not available");
    }

    /** Merges metadata into this call and returns the same call. */
    default ZLinkSendCall metadata(Map<String, String> metadata) {
        throw new UnsupportedOperationException("send metadata is not available");
    }

    /**
     * For {@code sendToChannel}, channel validation (including metadata support) and logical
     * readiness are resolved when {@code submit} is called. Admission has no time limit.
     */
    CompletionStage<Void> submit();

    /**
     * Blocks the calling application thread until source-local admission completes.
     *
     * @throws systems.zlink.framework.errors.ZLinkFrameworkException with {@code INVALID_OPERATION}
     *     before submission if called from a runtime execution context
     */
    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
