package systems.zlink.framework.streams;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkSessionReplyCall {
    ZLinkSessionReplyCall compress();

    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
