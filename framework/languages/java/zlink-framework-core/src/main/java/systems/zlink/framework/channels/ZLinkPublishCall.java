package systems.zlink.framework.channels;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.Map;
import java.util.concurrent.CompletionStage;

public interface ZLinkPublishCall {
    /** Adds or replaces a metadata entry on this call and returns the same call. */
    default ZLinkPublishCall metadata(String key, String value) {
        throw new UnsupportedOperationException("publish metadata is not available");
    }

    /** Merges metadata into this call and returns the same call. */
    default ZLinkPublishCall metadata(Map<String, String> metadata) {
        throw new UnsupportedOperationException("publish metadata is not available");
    }

    /**
     * Completes after submission to each local transport or Spot queue has been attempted. It does
     * not wait for a remote queue or handler.
     */
    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
