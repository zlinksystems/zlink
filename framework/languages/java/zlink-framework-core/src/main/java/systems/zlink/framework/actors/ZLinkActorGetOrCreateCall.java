package systems.zlink.framework.actors;

import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

public interface ZLinkActorGetOrCreateCall {
    ZLinkActorGetOrCreateCall inMesh(String meshName);

    ZLinkActorGetOrCreateCall request(Object request);

    ZLinkActorGetOrCreateCall request(ZLinkMessage request);

    ZLinkActorGetOrCreateCall timeout(Duration timeout);

    CompletionStage<ZLinkActorCreateResult> submit();

    default ZLinkActorCreateResult submit_sync() {
        return ZLinkBlockingCalls.submit(this::submit);
    }

    CompletionStage<ZLinkActorCreateResult> yield();
}
