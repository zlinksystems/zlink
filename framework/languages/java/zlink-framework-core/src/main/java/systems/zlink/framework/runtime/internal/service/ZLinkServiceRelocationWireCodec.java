package systems.zlink.framework.runtime.internal.service;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** Canonical service-wire command 33/46 relocation reply codec. */
public final class ZLinkServiceRelocationWireCodec {
    public List<byte[]> encodeReplyRelayFrames(StoredReply reply) {
        if (reply.receivedFrames != null) return reply.receivedFrames;
        return List.of(
                ZLinkServiceM6AWireCodec.encodeRecord(relayRecord(reply), relayPayload(reply)));
    }

    public Message encodeReplyRelayMessage(StoredReply reply) {
        if (reply.receivedFrames != null) return Message.from(reply.receivedFrames.getFirst());
        return ZLinkServiceM6AWireCodec.encodeRecordMessage(
                relayRecord(reply), relayPayload(reply));
    }

    private static ByteBuffer relayPayload(StoredReply reply) {
        byte[] body = reply.payload();
        return body == null ? ByteBuffer.allocate(0) : ByteBuffer.wrap(body);
    }

    private static ServiceWireV1.ServiceRecord relayRecord(StoredReply reply) {
        var value = reply.relay();
        var relay =
                ServiceWireV1.ReplyRelay.newBuilder()
                        .setOperation(protobufOperation(value.operation()))
                        .setReplyRouteId(value.replyRouteId())
                        .setContext(
                                ServiceWireV1.ReplyRelayContext.newBuilder()
                                        .setCase2(
                                                ServiceWireV1.ReplyRelayContext.Case2.newBuilder()
                                                        .setRelocation(
                                                                protobufRelocation(
                                                                        value.relocation()))
                                                        .setTargetAttemptGeneration(
                                                                value.targetAttemptGeneration())
                                                        .setCoordinator(
                                                                protobufCoordinator(
                                                                        value.coordinator()))
                                                        .setParticipantId(value.participantId())
                                                        .setSequence(value.sequence())))
                        .setTerminalResult(
                                ZLinkServiceM6AWireCodec.protobufTerminal(value.terminalResult()));
        if (value.failureCode() != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
            relay.setFailureCodeValue(value.failureCode());
        }
        if (reply.payloadDescriptor() != null)
            relay.setPayloadDescriptor(reply.payloadDescriptor());
        return ServiceWireV1.ServiceRecord.newBuilder().setReplyRelay(relay).build();
    }

    public StoredReply decodeReplyRelayFrames(List<byte[]> frames) {
        var ranges = ZLinkServiceM6AWireCodec.serviceBytes(frames);
        var record = ZLinkServiceM6AWireCodec.parseHead(ranges.head());
        ZLinkServiceM6AWireCodec.validatePayload(
                record, ranges.payload().remaining(), ServiceWireValidator.NO_CONTEXT);
        if (!record.hasReplyRelay()) throw invalid("expected command 33");
        return projectReplyRelay(
                record.getReplyRelay(),
                record.getReplyRelay().hasPayloadDescriptor() ? ranges.copyPayload() : null,
                List.copyOf(frames));
    }

    public StoredReply projectReplyRelay(ServiceWireV1.ReplyRelay value, byte[] payload) {
        return projectReplyRelay(value, payload, null);
    }

    private StoredReply projectReplyRelay(
            ServiceWireV1.ReplyRelay value, byte[] payload, List<byte[]> receivedFrames) {
        if (!value.getContext().hasCase2()) throw invalid("command 33 maintenance context");
        var context = value.getContext().getCase2();
        var relay =
                new ReplyRelay(
                        projectOperation(value.getOperation()),
                        value.getReplyRouteId(),
                        projectRelocation(context.getRelocation()),
                        context.getTargetAttemptGeneration(),
                        projectCoordinator(context.getCoordinator()),
                        context.getParticipantId(),
                        context.getSequence(),
                        ZLinkServiceM6AWireCodec.terminalResult(value.getTerminalResult()),
                        value.getFailureCodeValue());
        return new StoredReply(
                relay,
                value.hasPayloadDescriptor() ? value.getPayloadDescriptor() : null,
                payload,
                receivedFrames);
    }

    public static final class StoredReply {
        private final ReplyRelay relay;
        private final ServiceWireV1.PayloadDescriptor payloadDescriptor;
        private final byte[] payload;
        private final List<byte[]> receivedFrames;

        public StoredReply(
                ReplyRelay relay,
                ServiceWireV1.PayloadDescriptor payloadDescriptor,
                byte[] payload) {
            this(relay, payloadDescriptor, payload, null);
        }

        private StoredReply(
                ReplyRelay relay,
                ServiceWireV1.PayloadDescriptor payloadDescriptor,
                byte[] payload,
                List<byte[]> receivedFrames) {
            this.relay = relay;
            this.payloadDescriptor = payloadDescriptor;
            this.payload = payload;
            this.receivedFrames = receivedFrames;
        }

        public ReplyRelay relay() {
            return relay;
        }

        public ServiceWireV1.PayloadDescriptor payloadDescriptor() {
            return payloadDescriptor;
        }

        public byte[] payload() {
            return payload;
        }

        public List<Message> parts() {
            if (payload == null) return List.of();
            var multipart = ZLinkServiceM6AWireCodec.multipartDescriptor();
            if (!multipart.getPacketName().equals(payloadDescriptor.getPacketName())
                    || !multipart.getContentType().equals(payloadDescriptor.getContentType())) {
                return List.of(Message.from(payload));
            }
            return ZLinkServiceM6AWireCodec.decodeApplicationPayloadView(
                            payloadDescriptor, ByteBuffer.wrap(payload))
                    .detachAll();
        }
    }

    public byte[] encodeStoredReply(StoredReply reply) {
        var frames = encodeReplyRelayFrames(reply);
        int size = Integer.BYTES;
        for (byte[] frame : frames)
            size = Math.addExact(size, Math.addExact(Integer.BYTES, frame.length));
        var bytes = ByteBuffer.allocate(size).putInt(frames.size());
        for (byte[] frame : frames) bytes.putInt(frame.length).put(frame);
        return bytes.array();
    }

    public StoredReply decodeStoredReply(byte[] encoded) {
        try {
            return decodeReplyRelayFrames(storedReplyFrames(encoded));
        } catch (IllegalArgumentException malformed) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    "Stored relocation reply is unreadable.",
                    malformed);
        }
    }

    private static List<byte[]> storedReplyFrames(byte[] encoded) {
        var bytes = ByteBuffer.wrap(encoded);
        if (bytes.remaining() < Integer.BYTES) throw invalid("stored command 33 part count");
        int count = bytes.getInt();
        if (count < 1 || count > 2) throw invalid("stored command 33 part count");
        List<byte[]> frames = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            if (bytes.remaining() < Integer.BYTES) throw invalid("stored command 33 part length");
            int length = bytes.getInt();
            if (length < 0 || length > bytes.remaining())
                throw invalid("stored command 33 part length");
            byte[] frame = new byte[length];
            bytes.get(frame);
            frames.add(frame);
        }
        if (bytes.hasRemaining()) throw invalid("stored command 33 trailing bytes");
        return frames;
    }

    public byte[] encodeReplyRelayAck(ReplyRelayAck value) {
        var source = value.requestSource();
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setReplyRelayAck(
                                ServiceWireV1.ReplyRelayAck.newBuilder()
                                        .setRelocation(protobufRelocation(value.relocation()))
                                        .setCoordinator(protobufCoordinator(value.coordinator()))
                                        .setOperation(protobufOperation(value.operation()))
                                        .setReplyRouteId(value.replyRouteId())
                                        .setRequestSource(
                                                ServiceWireV1.RequestSourceFence.newBuilder()
                                                        .setSourceOwnerId(source.ownerId())
                                                        .setSourceOwnerLeaseGeneration(
                                                                source.leaseGeneration())
                                                        .setSourceNodeRid(
                                                                ByteString.copyFrom(
                                                                        source.nodeRid().toBytes()))
                                                        .setSourceNodeGeneration(
                                                                source.nodeGeneration()))
                                        .setStatus(
                                                switch (value.status()) {
                                                    case ReplyRelayAck.TERMINAL_RECEIVED ->
                                                            ServiceWireV1.ReplyRelayAckStatus
                                                                    .REPLY_RELAY_ACK_STATUS_TERMINAL_RECEIVED;
                                                    case ReplyRelayAck.ALREADY_TERMINAL ->
                                                            ServiceWireV1.ReplyRelayAckStatus
                                                                    .REPLY_RELAY_ACK_STATUS_ALREADY_TERMINAL;
                                                    default ->
                                                            throw invalid(
                                                                    "unknown acknowledgement status");
                                                }))
                        .build());
    }

    public ReplyRelayAck projectReplyRelayAck(ServiceWireV1.ReplyRelayAck value) {
        var source = value.getRequestSource();
        return new ReplyRelayAck(
                projectRelocation(value.getRelocation()),
                projectCoordinator(value.getCoordinator()),
                projectOperation(value.getOperation()),
                value.getReplyRouteId(),
                new RequestSourceFence(
                        source.getSourceOwnerId(),
                        source.getSourceOwnerLeaseGeneration(),
                        RoutingId.from(source.getSourceNodeRid().toByteArray()),
                        source.getSourceNodeGeneration()),
                switch (value.getStatus()) {
                    case REPLY_RELAY_ACK_STATUS_TERMINAL_RECEIVED ->
                            ReplyRelayAck.TERMINAL_RECEIVED;
                    case REPLY_RELAY_ACK_STATUS_ALREADY_TERMINAL -> ReplyRelayAck.ALREADY_TERMINAL;
                    default -> throw invalid("unknown acknowledgement status");
                });
    }

    private static ServiceWireV1.OperationId protobufOperation(Operation value) {
        return ServiceWireV1.OperationId.newBuilder()
                .setHigh(value.high())
                .setLow(value.low())
                .build();
    }

    private static Operation projectOperation(ServiceWireV1.OperationId value) {
        return new Operation(value.getHigh(), value.getLow());
    }

    private static ServiceWireV1.RelocationId protobufRelocation(RelocationId value) {
        return ServiceWireV1.RelocationId.newBuilder()
                .setHigh(value.high())
                .setLow(value.low())
                .build();
    }

    private static RelocationId projectRelocation(ServiceWireV1.RelocationId value) {
        return new RelocationId(value.getHigh(), value.getLow());
    }

    private static ServiceWireV1.RelocationCoordinatorFence protobufCoordinator(
            CoordinatorFence value) {
        return ServiceWireV1.RelocationCoordinatorFence.newBuilder()
                .setCoordinatorOwnerId(value.ownerId())
                .setCoordinatorLeaseGeneration(value.leaseGeneration())
                .setCoordinatorNodeRid(ByteString.copyFrom(value.nodeRid().toBytes()))
                .setCoordinatorNodeGeneration(value.nodeGeneration())
                .setExpectedAuthorityStoreVersion(value.expectedAuthorityStoreVersion())
                .build();
    }

    private static CoordinatorFence projectCoordinator(
            ServiceWireV1.RelocationCoordinatorFence value) {
        return new CoordinatorFence(
                value.getCoordinatorOwnerId(),
                value.getCoordinatorLeaseGeneration(),
                RoutingId.from(value.getCoordinatorNodeRid().toByteArray()),
                value.getCoordinatorNodeGeneration(),
                value.getExpectedAuthorityStoreVersion());
    }

    private static IllegalArgumentException invalid(String field) {
        return new IllegalArgumentException("invalid canonical reply relay " + field);
    }

    public record Operation(long high, long low) {}

    public record RelocationId(long high, long low) {}

    public record CoordinatorFence(
            String ownerId,
            long leaseGeneration,
            RoutingId nodeRid,
            long nodeGeneration,
            String expectedAuthorityStoreVersion) {}

    public record RequestSourceFence(
            String ownerId, long leaseGeneration, RoutingId nodeRid, long nodeGeneration) {}

    public record ReplyRelay(
            Operation operation,
            long replyRouteId,
            RelocationId relocation,
            long targetAttemptGeneration,
            CoordinatorFence coordinator,
            long participantId,
            long sequence,
            int terminalResult,
            int failureCode) {}

    public record ReplyRelayAck(
            RelocationId relocation,
            CoordinatorFence coordinator,
            Operation operation,
            long replyRouteId,
            RequestSourceFence requestSource,
            int status) {
        public static final int TERMINAL_RECEIVED = 1;
        public static final int ALREADY_TERMINAL = 2;
    }
}
