package systems.zlink.framework.actors;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkBoundSessionSendCall {
    /** Adds or replaces a metadata entry on this call and returns the same call. */
    ZLinkBoundSessionSendCall metadata(String key, String value);

    /** Selects an unreliable channel from 0 through 255 on this call and returns the same call. */
    ZLinkBoundSessionSendCall unreliable(int channel);

    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
