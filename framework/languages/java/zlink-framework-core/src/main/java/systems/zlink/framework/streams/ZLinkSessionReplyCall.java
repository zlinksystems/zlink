package systems.zlink.framework.streams;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkSessionReplyCall {
    /** Enables compression on this call and returns the same call. */
    ZLinkSessionReplyCall compress();

    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
