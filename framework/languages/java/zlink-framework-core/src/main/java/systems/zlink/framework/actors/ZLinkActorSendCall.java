package systems.zlink.framework.actors;

import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.util.concurrent.CompletionStage;

public interface ZLinkActorSendCall {
    ZLinkActorSendCall metadata(String key, String value);

    CompletionStage<Void> submit();

    default void submit_sync() {
        ZLinkBlockingCalls.submit(this::submit);
    }
}
