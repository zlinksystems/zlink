package systems.zlink.framework.runtime.actors;

import com.google.protobuf.InvalidProtocolBufferException;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

public final class ZLinkActorSpotRoutePackets {
    public static final String ADMISSION_PHASE = "admission";
    public static final String COMMIT_PHASE = "commit";
    public static final String SESSION_DISCONNECTED_PACKET_NAME =
            "zlink.framework.actor.session_disconnected";
    public static final String ACTOR_PACKET_NAME = "__zlink.actor.packet";
    public static final String HANDOFF_DIRECT_REPLY_ACK = "__zlink.actor.handoff.directAck";

    private static final int TRANSFER_REQUEST_FIELD_COUNT = 33;
    private static final int ACTOR_PACKET_MIN_PART_COUNT = 5;
    private static final int HANDOFF_ARRIVAL_PART = ACTOR_PACKET_MIN_PART_COUNT;
    private static final int ACCEPTED_JOURNAL_PART = HANDOFF_ARRIVAL_PART + 1;
    private static final int REPLY_ROUTE_FIELD_COUNT = 7;
    private static final int ACTOR_REF_FIELD_COUNT = 3;

    private ZLinkActorSpotRoutePackets() {}

    public static TransferRequest decodeTransferRequest(Message message) {
        String[] fields = message.toUtf8String().split("\n", -1);
        if (fields.length != TRANSFER_REQUEST_FIELD_COUNT
                || (!ADMISSION_PHASE.equals(fields[0]) && !COMMIT_PHASE.equals(fields[0]))
                || fields[1].isBlank()
                || fields[3].isBlank()
                || fields[4].isBlank()
                || fields[5].isBlank()
                || fields[7].isBlank()
                || fields[8].isBlank()
                || fields[9].isBlank()
                || (fields[10].isBlank() != fields[11].isBlank())) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid actor Spot transfer request");
        }
        try {
            return new TransferRequest(
                    fields[0],
                    fields[1],
                    Long.parseLong(fields[2]),
                    fields[3],
                    fields[4],
                    RoutingId.from(fields[5]),
                    Long.parseUnsignedLong(fields[6]),
                    RoutingId.from(fields[7]),
                    fields[8],
                    fields[9],
                    fields[10].isBlank() ? null : RoutingId.from(fields[10]),
                    fields[11].isBlank() ? null : RoutingId.from(fields[11]),
                    fields[12].isBlank() ? null : fields[12],
                    Integer.parseInt(fields[13]),
                    Boolean.parseBoolean(fields[14]),
                    Long.parseUnsignedLong(fields[15]),
                    Long.parseUnsignedLong(fields[16]),
                    Long.parseUnsignedLong(fields[17]),
                    Long.parseUnsignedLong(fields[18]),
                    Long.parseUnsignedLong(fields[19]),
                    Long.parseUnsignedLong(fields[20]),
                    !fields[21].isBlank()
                            ? new RelocationManifest(
                                    Base64.getDecoder().decode(fields[21]),
                                    Long.parseUnsignedLong(fields[22]),
                                    Long.parseUnsignedLong(fields[24]),
                                    Long.parseUnsignedLong(fields[25]),
                                    Long.parseUnsignedLong(fields[26]),
                                    Long.parseUnsignedLong(fields[27]),
                                    Long.parseUnsignedLong(fields[28]),
                                    fields[23].isBlank()
                                            ? new byte[0]
                                            : Base64.getDecoder().decode(fields[23]))
                            : null,
                    !fields[29].isBlank() ? Base64.getDecoder().decode(fields[29]) : new byte[0],
                    Long.parseUnsignedLong(fields[30]),
                    Long.parseUnsignedLong(fields[31]),
                    Long.parseUnsignedLong(fields[32]));
        } catch (IllegalArgumentException error) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "invalid actor Spot transfer request",
                    error);
        }
    }

    public static List<Message> createActorPacketParts(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorReplyRoute replyRoute) {
        return createActorPacketParts(actorRef, header, payload, replyRoute, null);
    }

    public static List<Message> createActorPacketParts(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorReplyRoute replyRoute,
            Long handoffArrivalIndex) {
        return createActorPacketParts(
                actorRef, header, payload, replyRoute, handoffArrivalIndex, null);
    }

    public static List<Message> createActorPacketParts(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorReplyRoute replyRoute,
            Long handoffArrivalIndex,
            WireRecord acceptedJournalRecord) {
        return List.of(
                Message.from(ACTOR_PACKET_NAME.getBytes(StandardCharsets.UTF_8)),
                encodeActorRef(actorRef),
                encodeReplyRoute(replyRoute),
                Message.from(ZLinkStreamHeaderCodec.encode(header)),
                Message.from(payload),
                Message.from(
                        (handoffArrivalIndex == null ? "" : Long.toString(handoffArrivalIndex))
                                .getBytes(StandardCharsets.UTF_8)),
                encodeAcceptedJournal(acceptedJournalRecord));
    }

    public static ActorPacket decodeActorPacket(List<Message> parts) {
        if (parts.size() < ACTOR_PACKET_MIN_PART_COUNT
                || !ACTOR_PACKET_NAME.equals(parts.get(0).toUtf8String())) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid routed actor packet");
        }
        var acceptedJournal = parts.size() <= ACCEPTED_JOURNAL_PART
                ? null : decodeAcceptedJournal(parts.get(ACCEPTED_JOURNAL_PART));
        return new ActorPacket(
                decodeActorRef(parts.get(1)),
                decodeReplyRoute(parts.get(2)),
                ZLinkStreamHeaderCodec.decodeOrPlain(parts.get(3).toByteArray()),
                Message.from(parts.get(4)),
                parts.size() <= HANDOFF_ARRIVAL_PART
                                || parts.get(HANDOFF_ARRIVAL_PART).toUtf8String().isBlank()
                        ? null
                        : Long.parseLong(parts.get(HANDOFF_ARRIVAL_PART).toUtf8String()),
                acceptedJournal);
    }

    private static Message encodeAcceptedJournal(WireRecord accepted) {
        if (accepted == null) return Message.from(new byte[0]);
        try (var head = Message.from(accepted.header().toByteArray());
                var body = Message.from(accepted.payload())) {
            return ZLinkActorEntryTransferEnvelope.encode(List.of(head, body));
        }
    }

    private static WireRecord decodeAcceptedJournal(Message encoded) {
        if (encoded.size() == 0) return null;
        var frames = ZLinkActorEntryTransferEnvelope.decode(encoded);
        try {
            if (frames.size() != 2) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid accepted Actor journal frames");
            }
            var head = ServiceWireV1.FrozenRecord.parseFrom(frames.getFirst().dataBuffer());
            var error = ServiceWireValidator.validate(head);
            if (error != null) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "invalid accepted Actor journal " + error.rule() + " at " + error.field());
            }
            var accepted = new WireRecord(head, frames.get(1).toByteArray());
            if (!ZLinkServiceFrozenRecordCodec.isActorRecord(accepted)) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid accepted Actor journal body");
            }
            return accepted;
        } catch (InvalidProtocolBufferException error) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid accepted Actor journal header", error);
        } finally {
            frames.forEach(Message::close);
        }
    }

    public static Message createHandoffDirectReplyAck() {
        return Message.from(HANDOFF_DIRECT_REPLY_ACK.getBytes(StandardCharsets.UTF_8));
    }

    public static boolean isHandoffDirectReplyAck(Message message) {
        return message != null && HANDOFF_DIRECT_REPLY_ACK.equals(message.toUtf8String());
    }

    private static Message encodeActorRef(ZLinkBackendActorRef actorRef) {
        return Message.from(
                String.join(
                                "\n",
                                actorRef.nodeRid().toString(),
                                actorRef.actorId(),
                                Long.toUnsignedString(actorRef.generation()))
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static Message encodeReplyRoute(ZLinkActorReplyRoute route) {
        if (route == null) {
            return Message.from(new byte[0]);
        }
        return Message.from(
                String.join(
                                "\n",
                                route.actorRef().nodeRid().toString(),
                                route.actorRef().actorId(),
                                Long.toUnsignedString(route.actorRef().generation()),
                                route.sourceNodeRid().toString(),
                                route.sourceSessionRid().toString(),
                                Long.toUnsignedString(route.requestId()),
                                Integer.toUnsignedString(route.flags()))
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static ZLinkActorReplyRoute decodeReplyRoute(Message message) {
        if (message.toByteArray().length == 0) {
            return null;
        }
        String[] fields = message.toUtf8String().split("\n", -1);
        if (fields.length != REPLY_ROUTE_FIELD_COUNT
                || fields[0].isBlank()
                || fields[1].isBlank()
                || fields[3].isBlank()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid actor transfer reply route");
        }
        return new ZLinkActorReplyRoute(
                new ZLinkBackendActorRef(
                        RoutingId.from(fields[0]), fields[1], Long.parseUnsignedLong(fields[2])),
                RoutingId.from(fields[3]),
                RoutingId.from(fields[4]),
                Long.parseUnsignedLong(fields[5]),
                Integer.parseUnsignedInt(fields[6]));
    }

    private static ZLinkBackendActorRef decodeActorRef(Message metadata) {
        String[] fields = metadata.toUtf8String().split("\n", -1);
        if (fields.length != ACTOR_REF_FIELD_COUNT || fields[0].isBlank() || fields[1].isBlank()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid routed actor packet metadata");
        }
        return new ZLinkBackendActorRef(
                RoutingId.from(fields[0]), fields[1], Long.parseUnsignedLong(fields[2]));
    }

    record RelocationManifest(
            byte[] root,
            long checksumCrc32c,
            long operationIdHigh,
            long operationIdLow,
            long aggregateIdHigh,
            long aggregateIdLow,
            long aggregateGeneration,
            byte[] rawReply) {
        RelocationManifest {
            root = Objects.requireNonNull(root, "root").clone();
            if (root.length == 0) {
                throw new IllegalArgumentException("invalid direct Actor Join relocation manifest");
            }
            rawReply = Objects.requireNonNull(rawReply, "rawReply").clone();
            if (operationIdHigh == 0 && operationIdLow == 0) {
                throw new IllegalArgumentException(
                        "direct Actor Join operation identity is missing");
            }
            if ((aggregateIdHigh == 0 && aggregateIdLow == 0) || aggregateGeneration <= 0) {
                throw new IllegalArgumentException("direct Join aggregate fence is missing");
            }
        }

        @Override
        public byte[] root() {
            return root.clone();
        }

        @Override
        public byte[] rawReply() {
            return rawReply.clone();
        }
    }

    public record TransferRequest(
            String phase,
            String transferId,
            long timeoutMillis,
            String actorId,
            String actorType,
            RoutingId actorNodeRid,
            long actorGeneration,
            RoutingId sourceEntrySpotNodeRid,
            String sourceEntrySpotId,
            String sourceEntryRouterChannelId,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            String adapterKey,
            int backlogCount,
            boolean coreTransfer,
            long coreTransferIdHigh,
            long coreTransferIdLow,
            long coreMembershipEpoch,
            long coreFinalSequence,
            long coreReserveMessageCount,
            long coreReserveByteCount,
            RelocationManifest relocationManifest,
            byte[] sessionRouteCommand44,
            long actorNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        public TransferRequest(
                String phase,
                String transferId,
                long timeoutMillis,
                String actorId,
                String actorType,
                RoutingId actorNodeRid,
                long actorGeneration,
                RoutingId sourceEntrySpotNodeRid,
                String sourceEntrySpotId,
                String sourceEntryRouterChannelId,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                String adapterKey,
                int backlogCount,
                boolean coreTransfer,
                long coreTransferIdHigh,
                long coreTransferIdLow,
                long coreMembershipEpoch,
                long coreFinalSequence,
                long coreReserveMessageCount,
                long coreReserveByteCount,
                RelocationManifest relocationManifest,
                byte[] sessionRouteCommand44) {
            this(
                    phase,
                    transferId,
                    timeoutMillis,
                    actorId,
                    actorType,
                    actorNodeRid,
                    actorGeneration,
                    sourceEntrySpotNodeRid,
                    sourceEntrySpotId,
                    sourceEntryRouterChannelId,
                    sourceNodeRid,
                    sourceSessionRid,
                    adapterKey,
                    backlogCount,
                    coreTransfer,
                    coreTransferIdHigh,
                    coreTransferIdLow,
                    coreMembershipEpoch,
                    coreFinalSequence,
                    coreReserveMessageCount,
                    coreReserveByteCount,
                    relocationManifest,
                    sessionRouteCommand44,
                    0L,
                    0L,
                    0L);
        }

        public TransferRequest(
                String phase,
                String transferId,
                long timeoutMillis,
                String actorId,
                String actorType,
                RoutingId actorNodeRid,
                long actorGeneration,
                RoutingId sourceEntrySpotNodeRid,
                String sourceEntrySpotId,
                String sourceEntryRouterChannelId,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                String adapterKey,
                int backlogCount,
                boolean coreTransfer,
                long coreTransferIdHigh,
                long coreTransferIdLow,
                long coreMembershipEpoch,
                long coreFinalSequence,
                long coreReserveMessageCount,
                long coreReserveByteCount,
                RelocationManifest relocationManifest) {
            this(
                    phase,
                    transferId,
                    timeoutMillis,
                    actorId,
                    actorType,
                    actorNodeRid,
                    actorGeneration,
                    sourceEntrySpotNodeRid,
                    sourceEntrySpotId,
                    sourceEntryRouterChannelId,
                    sourceNodeRid,
                    sourceSessionRid,
                    adapterKey,
                    backlogCount,
                    coreTransfer,
                    coreTransferIdHigh,
                    coreTransferIdLow,
                    coreMembershipEpoch,
                    coreFinalSequence,
                    coreReserveMessageCount,
                    coreReserveByteCount,
                    relocationManifest,
                    new byte[0],
                    0L,
                    0L,
                    0L);
        }

        public TransferRequest {
            sessionRouteCommand44 =
                    sessionRouteCommand44 == null ? new byte[0] : sessionRouteCommand44.clone();
        }

        @Override
        public byte[] sessionRouteCommand44() {
            return sessionRouteCommand44.clone();
        }

        public TransferRequest withActorType(String stableType) {
            return new TransferRequest(
                    phase,
                    transferId,
                    timeoutMillis,
                    actorId,
                    stableType,
                    actorNodeRid,
                    actorGeneration,
                    sourceEntrySpotNodeRid,
                    sourceEntrySpotId,
                    sourceEntryRouterChannelId,
                    sourceNodeRid,
                    sourceSessionRid,
                    adapterKey,
                    backlogCount,
                    coreTransfer,
                    coreTransferIdHigh,
                    coreTransferIdLow,
                    coreMembershipEpoch,
                    coreFinalSequence,
                    coreReserveMessageCount,
                    coreReserveByteCount,
                    relocationManifest,
                    sessionRouteCommand44,
                    actorNodeGeneration,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration);
        }

        public ZLinkBackendActorRef actorRef() {
            return new ZLinkBackendActorRef(actorNodeRid, actorId, actorGeneration);
        }

        public boolean admission() {
            return ADMISSION_PHASE.equals(phase);
        }

        public boolean commit() {
            return COMMIT_PHASE.equals(phase);
        }

        public boolean hasSourceSessionRoute() {
            return sourceNodeRid != null && sourceSessionRid != null;
        }
    }

    public record ActorPacket(
            ZLinkBackendActorRef actorRef,
            ZLinkActorReplyRoute replyRoute,
            ZLinkStreamHeader header,
            Message payload,
            Long handoffArrivalIndex,
            WireRecord acceptedJournalRecord)
            implements AutoCloseable {
        @Override
        public void close() {
            payload.close();
        }
    }
}
