package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.runtime.streams.ZLinkReservedMetadataKey;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;

import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

final class ZLinkRelayMetadataPolicy {
    static final ZLinkRelayMetadataPolicy EMPTY = new ZLinkRelayMetadataPolicy(Set.of(), Set.of());

    private final Set<String> sessionToActorKeys;
    private final Set<String> actorToSessionKeys;

    ZLinkRelayMetadataPolicy(Set<String> sessionToActorKeys, Set<String> actorToSessionKeys) {
        this.sessionToActorKeys =
                sessionToActorKeys == null ? Set.of() : Set.copyOf(sessionToActorKeys);
        this.actorToSessionKeys =
                actorToSessionKeys == null ? Set.of() : Set.copyOf(actorToSessionKeys);
    }

    ZLinkStreamHeader sessionToActor(ZLinkStreamHeader header) {
        // The Session already decompressed the payload that its handler relays.
        EnumSet<ZLinkStreamHeaderFlag> flags = header.flags();
        flags.remove(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED);
        return new ZLinkStreamHeader(
                header.kind(),
                header.codec(),
                flags,
                header.requestSequence(),
                header.name(),
                filter(header.metadata(), sessionToActorKeys),
                header.correlationId(),
                header.flowId(),
                header.flowOrigin());
    }

    ZLinkBoundSessionSendOptions actorToSession(ZLinkBoundSessionSendOptions options) {
        return new ZLinkBoundSessionSendOptions(
                options.defaultPacketName(),
                filter(options.metadata(), actorToSessionKeys),
                options.packetName(),
                options.codec());
    }

    private static Map<String, String> filter(
            Map<String, String> metadata, Set<String> allowedKeys) {
        if (metadata == null || metadata.isEmpty() || allowedKeys.isEmpty()) {
            return Map.of();
        }
        Map<String, String> filtered = new LinkedHashMap<>();
        metadata.forEach(
                (key, value) -> {
                    if (allowedKeys.contains(key) && !ZLinkReservedMetadataKey.isReserved(key)) {
                        filtered.put(key, value);
                    }
                });
        return Map.copyOf(filtered);
    }
}
