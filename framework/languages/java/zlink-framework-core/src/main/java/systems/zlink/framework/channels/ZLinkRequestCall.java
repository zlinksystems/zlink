package systems.zlink.framework.channels;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletionStage;

public interface ZLinkRequestCall {
    /** Adds or replaces a metadata entry on this call and returns the same call. */
    default ZLinkRequestCall metadata(String key, String value) {
        throw new UnsupportedOperationException("request metadata is not available");
    }

    /** Merges metadata into this call and returns the same call. */
    default ZLinkRequestCall metadata(Map<String, String> metadata) {
        throw new UnsupportedOperationException("request metadata is not available");
    }

    /** Sets the timeout on this call and returns the same call. */
    ZLinkRequestCall timeout(Duration timeout);

    /**
     * For {@code requestToChannel}, channel validation (including metadata support) and the default
     * timeout are resolved when {@code submit} is called.
     */
    <TReply> ZLinkRequestStage<TReply> submit(Class<TReply> replyType);

    /**
     * Blocks the calling application thread until the application reply completes.
     *
     * @throws systems.zlink.framework.errors.ZLinkFrameworkException with {@code INVALID_OPERATION}
     *     before submission if called from a runtime execution context
     */
    default <TReply> TReply submit_sync(Class<TReply> replyType) {
        return ZLinkBlockingCalls.submit(() -> submit(replyType));
    }

    <TReply> CompletionStage<TReply> yield(Class<TReply> replyType);
}
