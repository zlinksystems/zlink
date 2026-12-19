/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.internal.ContractAccess;

import java.util.List;

final class ZLinkTestReceived {
    private ZLinkTestReceived() {}

    static Received fromBackend(ZLinkBackendReceived source) {
        Received target = new Received();
        populate(target, source, null);
        return target;
    }

    static boolean populate(Received target, ZLinkBackendReceived source) {
        return populate(target, source, null);
    }

    static boolean populate(
            Received target, ZLinkBackendReceived source, ZLinkBackendRouterSocket router) {
        if (source == null) {
            return false;
        }
        byte[] rid = source.routingId().map(id -> id.toBytes()).orElse(null);
        List<Message> parts = source.parts();
        boolean hasReply = source.hasDirectReplyPath() || source.requestSeq().isPresent();
        java.util.function.BiConsumer<
                        List<Message>, systems.zlink.contracts.sockets.SendFlags>
                replySender = null;
        if (source.reply() != null) {
            replySender = (replyParts, flags) -> source.reply().accept(replyParts);
        } else if (router != null
                && source.routingId().isPresent()
                && source.requestSeq().isPresent()) {
            var sourceRid = source.routingId().get();
            long seq = source.requestSeq().get();
            replySender = (replyParts, flags) -> router.reply(sourceRid, seq, replyParts);
        }
        if (parts.size() == 1) {
            ContractAccess.receivedPopulateRoutedSinglePart(
                    target, rid, parts.getFirst(), hasReply ? 1L : 0L, hasReply, replySender, null);
        } else {
            ContractAccess.receivedPopulateRoutedParts(
                    target,
                    rid,
                    parts.toArray(Message[]::new),
                    hasReply ? 1L : 0L,
                    hasReply,
                    replySender,
                    null);
        }
        if (hasReply) {
            ContractAccess.receivedSetReplyTokenOwner(target, source);
        }
        return true;
    }
}
