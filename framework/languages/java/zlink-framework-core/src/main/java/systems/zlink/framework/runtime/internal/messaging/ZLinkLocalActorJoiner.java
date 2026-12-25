/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.messaging;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;

import java.util.concurrent.CompletionStage;

@FunctionalInterface
public interface ZLinkLocalActorJoiner extends ZLinkActorRuntime.LocalActorJoiner {
    CompletionStage<ZLinkSpotActorJoinResult> join(
            ZLinkActor actor,
            String spotId,
            Message request,
            String contentType,
            long deadlineNanos);

    @Override
    default CompletionStage<ZLinkSpotActorJoinResult> join(
            ZLinkActor actor, String spotId, Message request, long deadlineNanos) {
        return join(actor, spotId, request, null, deadlineNanos);
    }
}
