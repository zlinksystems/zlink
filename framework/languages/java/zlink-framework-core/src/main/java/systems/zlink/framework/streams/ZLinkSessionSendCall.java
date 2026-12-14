package systems.zlink.framework.streams;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkSessionSendCall {
    /** Adds or replaces a metadata entry on this call and returns the same call. */
    ZLinkSessionSendCall metadata(String key, String value);

    /** Enables compression on this call and returns the same call. */
    ZLinkSessionSendCall compress();

    /** Selects an unreliable channel from 0 through 255 on this call and returns the same call. */
    ZLinkSessionSendCall unreliable(int channel);

    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
