package systems.zlink.framework.streams;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkSessionSendCall {
    ZLinkSessionSendCall metadata(String key, String value);

    ZLinkSessionSendCall compress();

    /** Selects an unreliable UDP channel from 0 through 255. */
    ZLinkSessionSendCall unreliable(int channel);

    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
