package systems.zlink.framework.channels;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkFanoutPublishCall {
    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
