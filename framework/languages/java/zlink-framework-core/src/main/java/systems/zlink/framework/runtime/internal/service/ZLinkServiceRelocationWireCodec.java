package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;
import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec;
import zlink.framework.service.v1.ServiceWireV1;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Canonical service-wire command 33/46 relocation reply codec. */
public final class ZLinkServiceRelocationWireCodec {
    public byte[] encodeReplyRelay(ReplyRelay value) {
        return encodeReplyRelayFrames(value, null).getFirst();
    }

    public List<byte[]> encodeReplyRelayFrames(
            ReplyRelay value, ServiceWirePilotCodec.ApplicationPayloadEnvelopeV1 payload) {
        var relay = ServiceWireV1.ReplyRelay.newBuilder()
                .setOperation(protobufOperation(value.operation()))
                .setReplyRouteId(value.replyRouteId())
                .setContext(ServiceWireV1.ReplyRelayContext.newBuilder()
                        .setCase2(ServiceWireV1.ReplyRelayContext.Case2.newBuilder()
                                .setRelocation(protobufRelocation(value.relocation()))
                                .setTargetAttemptGeneration(value.targetAttemptGeneration())
                                .setCoordinator(protobufCoordinator(value.coordinator()))
                                .setParticipantId(value.participantId())
                                .setSequence(value.sequence())))
                .setTerminalResultValue(value.terminalResult() + 1);
        if (value.failureCode() != 0) relay.setFailureCodeValue(value.failureCode() + 1);
        if (payload != null) relay.setPayloadDescriptor(ServiceWireV1.PayloadDescriptor.newBuilder()
                .setPacketName(payload.packetName()).setContentType(payload.contentType()));
        var record = ServiceWireV1.ServiceRecord.newBuilder().setReplyRelay(relay).build();
        byte[] body = payload == null ? null : payload.payload();
        ZLinkServiceM6AWireCodec.validateRecord(record, body == null ? 1 : 2, body == null ? -1 : body.length);
        return body == null ? List.of(record.toByteArray()) : List.of(record.toByteArray(), body);
    }

    private List<byte[]> encodeStoredReplyFrames(
            ReplyRelay value, ServiceWirePilotCodec.ApplicationPayloadEnvelopeV1 payload) {
        Objects.requireNonNull(value, "value");
        value.validate();
        try {
            return ServiceWirePilotCodec.encodeReplyRelay33(
                    new ServiceWirePilotCodec.ReplyRelay33(
                            toGenerated(value.operation()),
                            value.replyRouteId(),
                            new ServiceWirePilotCodec.MaintenanceRelocationReplyContext(
                                    toGenerated(value.relocation()),
                                    value.targetAttemptGeneration(),
                                    toGenerated(value.coordinator()),
                                    value.participantId(),
                                    value.sequence()),
                            value.terminalResult(),
                            value.failureCode(),
                            payload));
        } catch (IOException failure) {
            throw invalid("command 33 field", failure);
        }
    }

    public ReplyRelay decodeReplyRelay(byte[] encoded) {
        return decodeReplyRelayFrames(List.of(encoded)).relay();
    }

    public StoredReply decodeReplyRelayFrames(List<byte[]> frames) {
        if (frames.isEmpty()) throw invalid("missing command 33 head");
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(frames.getFirst()));
        byte[] payload = frames.size() == 2 ? frames.get(1) : null;
        ZLinkServiceM6AWireCodec.validateRecord(record, frames.size(), payload == null ? -1 : payload.length);
        if (!record.hasReplyRelay()) throw invalid("expected command 33");
        return projectReplyRelay(record.getReplyRelay(), payload);
    }

    public StoredReply projectReplyRelay(ServiceWireV1.ReplyRelay value, byte[] payload) {
        if (!value.getContext().hasCase2()) throw invalid("command 33 maintenance context");
        var context = value.getContext().getCase2();
        var relay = new ReplyRelay(projectOperation(value.getOperation()), value.getReplyRouteId(),
                projectRelocation(context.getRelocation()), context.getTargetAttemptGeneration(),
                projectCoordinator(context.getCoordinator()), context.getParticipantId(), context.getSequence(),
                value.getTerminalResultValue() - 1, value.hasFailureCode() ? value.getFailureCodeValue() - 1 : 0);
        var descriptor = value.getPayloadDescriptor();
        return new StoredReply(relay, payload == null ? null
                : new ServiceWirePilotCodec.ApplicationPayloadEnvelopeV1(
                        descriptor.getPacketName(), descriptor.getContentType(), payload));
    }

    private StoredReply decodeStoredReplyFrames(List<byte[]> frames) {
        try {
            var generated = ServiceWirePilotCodec.decodeReplyRelay33(frames);
            if (!(generated.context()
                    instanceof ServiceWirePilotCodec.MaintenanceRelocationReplyContext context)) {
                throw invalid("command 33 frame projection");
            }
            ReplyRelay result =
                    new ReplyRelay(
                            fromGenerated(generated.operation()),
                            generated.replyRouteId(),
                            fromGenerated(context.relocation()),
                            context.targetAttemptGeneration(),
                            fromGenerated(context.coordinator()),
                            context.participantId(),
                            context.sequence(),
                            generated.terminalResult(),
                            generated.failureCode());
            result.validate();
            return new StoredReply(result, generated.payload());
        } catch (IOException failure) {
            throw invalid("command 33 frame", failure);
        }
    }

    public record StoredReply(
            ReplyRelay relay, ServiceWirePilotCodec.ApplicationPayloadEnvelopeV1 payload) {}

    public byte[] encodeStoredReply(
            ReplyRelay value, ServiceWirePilotCodec.ApplicationPayloadEnvelopeV1 payload) {
        var frames = encodeStoredReplyFrames(value, payload);
        int size = Integer.BYTES;
        for (byte[] frame : frames)
            size = Math.addExact(size, Math.addExact(Integer.BYTES, frame.length));
        var bytes = ByteBuffer.allocate(size).putInt(frames.size());
        for (byte[] frame : frames) bytes.putInt(frame.length).put(frame);
        return bytes.array();
    }

    public StoredReply decodeStoredReply(byte[] encoded) {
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
        return decodeStoredReplyFrames(frames);
    }

    public byte[] encodeReplyRelayAck(ReplyRelayAck value) {
        var source = value.requestSource();
        return ZLinkServiceM6AWireCodec.encodeRecord(ServiceWireV1.ServiceRecord.newBuilder()
                .setReplyRelayAck(ServiceWireV1.ReplyRelayAck.newBuilder()
                        .setRelocation(protobufRelocation(value.relocation()))
                        .setCoordinator(protobufCoordinator(value.coordinator()))
                        .setOperation(protobufOperation(value.operation()))
                        .setReplyRouteId(value.replyRouteId())
                        .setRequestSource(ServiceWireV1.RequestSourceFence.newBuilder()
                                .setSourceOwnerId(source.ownerId())
                                .setSourceOwnerLeaseGeneration(source.leaseGeneration())
                                .setSourceNodeRid(ByteString.copyFrom(source.nodeRid().toBytes()))
                                .setSourceNodeGeneration(source.nodeGeneration()))
                        .setStatusValue(value.status() + 1))
                .build());
    }

    public ReplyRelayAck decodeReplyRelayAck(byte[] encoded) {
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(encoded));
        ZLinkServiceM6AWireCodec.validateRecord(record, 1, -1);
        if (!record.hasReplyRelayAck()) throw invalid("expected command 46");
        return projectReplyRelayAck(record.getReplyRelayAck());
    }

    public ReplyRelayAck projectReplyRelayAck(ServiceWireV1.ReplyRelayAck value) {
        var source = value.getRequestSource();
        return new ReplyRelayAck(projectRelocation(value.getRelocation()), projectCoordinator(value.getCoordinator()),
                projectOperation(value.getOperation()), value.getReplyRouteId(),
                new RequestSourceFence(source.getSourceOwnerId(), source.getSourceOwnerLeaseGeneration(),
                        RoutingId.from(source.getSourceNodeRid().toByteArray()), source.getSourceNodeGeneration()),
                value.getStatusValue() - 1);
    }

    private static ServiceWireV1.OperationId protobufOperation(Operation value) {
        return ServiceWireV1.OperationId.newBuilder().setHigh(value.high()).setLow(value.low()).build();
    }

    private static Operation projectOperation(ServiceWireV1.OperationId value) {
        return new Operation(value.getHigh(), value.getLow());
    }

    private static ServiceWireV1.RelocationId protobufRelocation(RelocationId value) {
        return ServiceWireV1.RelocationId.newBuilder().setHigh(value.high()).setLow(value.low()).build();
    }

    private static RelocationId projectRelocation(ServiceWireV1.RelocationId value) {
        return new RelocationId(value.getHigh(), value.getLow());
    }

    private static ServiceWireV1.RelocationCoordinatorFence protobufCoordinator(CoordinatorFence value) {
        return ServiceWireV1.RelocationCoordinatorFence.newBuilder()
                .setCoordinatorOwnerId(value.ownerId())
                .setCoordinatorLeaseGeneration(value.leaseGeneration())
                .setCoordinatorNodeRid(ByteString.copyFrom(value.nodeRid().toBytes()))
                .setCoordinatorNodeGeneration(value.nodeGeneration())
                .setExpectedAuthorityStoreVersion(value.expectedAuthorityStoreVersion())
                .build();
    }

    private static CoordinatorFence projectCoordinator(ServiceWireV1.RelocationCoordinatorFence value) {
        return new CoordinatorFence(value.getCoordinatorOwnerId(),
                value.getCoordinatorLeaseGeneration(), RoutingId.from(value.getCoordinatorNodeRid().toByteArray()),
                value.getCoordinatorNodeGeneration(), value.getExpectedAuthorityStoreVersion());
    }

    private static ServiceWirePilotCodec.OperationId toGenerated(Operation value) {
        return new ServiceWirePilotCodec.OperationId(value.high(), value.low());
    }

    private static Operation fromGenerated(ServiceWirePilotCodec.OperationId value) {
        return new Operation(value.high(), value.low());
    }

    private static ServiceWirePilotCodec.RelocationId toGenerated(RelocationId value) {
        return new ServiceWirePilotCodec.RelocationId(value.high(), value.low());
    }

    private static RelocationId fromGenerated(ServiceWirePilotCodec.RelocationId value) {
        return new RelocationId(value.high(), value.low());
    }

    private static ServiceWirePilotCodec.CoordinatorFence toGenerated(CoordinatorFence value) {
        return new ServiceWirePilotCodec.CoordinatorFence(
                value.ownerId(),
                value.leaseGeneration(),
                value.nodeRid().toBytes(),
                value.nodeGeneration(),
                value.expectedAuthorityStoreVersion());
    }

    private static CoordinatorFence fromGenerated(ServiceWirePilotCodec.CoordinatorFence value) {
        return new CoordinatorFence(
                value.coordinatorOwnerId(),
                value.coordinatorLeaseGeneration(),
                RoutingId.from(value.coordinatorNodeRid()),
                value.coordinatorNodeGeneration(),
                value.expectedAuthorityStoreVersion());
    }

    private static boolean validFailureCode(int value) {
        return value >= ServiceWireConstants.FRAMEWORK_ERROR_NONE
                        && value <= ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_CREATE_REJECTED
                || value >= ServiceWireConstants.FRAMEWORK_ERROR_SPOT_GENERATION_STALE
                        && value <= ServiceWireConstants.FRAMEWORK_ERROR_RELOCATION_DATA_LOST;
    }

    private static boolean validTerminalResult(int value) {
        return value == RequestResult.OK.value()
                || value >= RequestResult.TIMED_OUT.value()
                        && value <= RequestResult.BACKPRESSURED.value();
    }

    private static boolean validTerminalFailure(int terminalResult, int failureCode) {
        //  Schema terminal-failure-integrity (spec 51:43-47): delegate to the
        //  generated single source instead of redefining the pair table here.
        return ServiceWireConstants.validTerminalFailure(terminalResult, failureCode);
    }

    private static IllegalArgumentException invalid(String field) {
        return new IllegalArgumentException("invalid canonical reply relay " + field);
    }

    private static IllegalArgumentException invalid(String field, Throwable cause) {
        return new IllegalArgumentException("invalid canonical reply relay " + field, cause);
    }

    public record Operation(long high, long low) {
        private void validate() {
            if (high == 0 && low == 0) throw invalid("operation");
        }
    }

    public record RelocationId(long high, long low) {
        private void validate() {
            if (high == 0 && low == 0) throw invalid("relocation id");
        }
    }

    public record CoordinatorFence(
            String ownerId,
            long leaseGeneration,
            RoutingId nodeRid,
            long nodeGeneration,
            String expectedAuthorityStoreVersion) {
        private void validate() {
            requireText(ownerId, "coordinator owner");
            requireText(expectedAuthorityStoreVersion, "expected authority store version");
            Objects.requireNonNull(nodeRid, "nodeRid");
            if (leaseGeneration == 0 || nodeGeneration == 0) {
                throw invalid("coordinator fence");
            }
        }
    }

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
            int failureCode) {
        private void validate() {
            Objects.requireNonNull(operation, "operation").validate();
            Objects.requireNonNull(relocation, "relocation").validate();
            Objects.requireNonNull(coordinator, "coordinator").validate();
            if (replyRouteId == 0
                    || targetAttemptGeneration == 0
                    || participantId == 0
                    || sequence == 0
                    || !validTerminalResult(terminalResult)
                    || !validFailureCode(failureCode)
                    || !validTerminalFailure(terminalResult, failureCode)) {
                throw invalid("command 33 field");
            }
        }
    }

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

    private static void requireText(String value, String field) {
        if (value == null || value.isEmpty() || value.indexOf('\0') >= 0) {
            throw invalid(field);
        }
    }
}
