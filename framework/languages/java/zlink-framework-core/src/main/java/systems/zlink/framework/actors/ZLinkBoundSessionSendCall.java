package systems.zlink.framework.actors;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkBoundSessionSendCall {
    ZLinkBoundSessionSendCall metadata(String key, String value);

    /** Selects an unreliable UDP channel from 0 through 255. */
    ZLinkBoundSessionSendCall unreliable(int channel);

    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
