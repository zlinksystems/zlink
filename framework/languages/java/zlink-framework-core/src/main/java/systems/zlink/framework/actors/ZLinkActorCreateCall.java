package systems.zlink.framework.actors;

import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

public interface ZLinkActorCreateCall {
    ZLinkActorCreateCall inMesh(String meshName);

    ZLinkActorCreateCall request(Object request);

    ZLinkActorCreateCall request(ZLinkMessage request);

    ZLinkActorCreateCall timeout(Duration timeout);

    CompletionStage<ZLinkActorCreateResult> submit();

    default ZLinkActorCreateResult submit_sync() {
        return ZLinkBlockingCalls.submit(this::submit);
    }

    CompletionStage<ZLinkActorCreateResult> yield();
}
