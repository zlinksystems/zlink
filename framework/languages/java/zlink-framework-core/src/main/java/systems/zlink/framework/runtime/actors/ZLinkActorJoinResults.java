package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;

import java.util.List;

final class ZLinkActorJoinResults {
    private ZLinkActorJoinResults() {}

    static ZLinkActorJoinOutcome decode(
            systems.zlink.framework.spots.ZLinkSpotActorJoinResult result,
            ZLinkBackendActorRef actor,
            String meshName) {
        ZLinkMessage reply = result.reply() == null ? ZLinkMessage.empty() : result.reply();
        return result.accepted()
                ? new ZLinkActorJoinOutcome.Accepted(
                        ZLinkActorRuntime.toPublicActorRef(actor, meshName), reply)
                : new ZLinkActorJoinOutcome.Rejected(reply);
    }

    static ZLinkActorJoinOutcome decode(
            ZLinkMessageSerializer serializer,
            int joinResultCode,
            ZLinkBackendActorRef actor,
            String meshName,
            List<Message> replyParts) {
        try {
            ZLinkMessage reply =
                    replyParts.isEmpty()
                            ? ZLinkMessage.empty()
                            : ZLinkMessage.fromEncoded(
                                    ZLinkEncodedPayload.from(replyParts.get(0).toByteArray()),
                                    serializer);
            return joinResultCode == 0
                    ? new ZLinkActorJoinOutcome.Accepted(
                            ZLinkActorRuntime.toPublicActorRef(actor, meshName), reply)
                    : new ZLinkActorJoinOutcome.Rejected(reply);
        } finally {
            closeReplyParts(replyParts);
        }
    }

    private static void closeReplyParts(List<Message> replyParts) {
        replyParts.forEach(Message::close);
    }
}
