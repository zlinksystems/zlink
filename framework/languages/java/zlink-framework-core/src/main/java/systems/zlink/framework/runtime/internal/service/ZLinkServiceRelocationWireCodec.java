package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;
import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec;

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
        var frames = encodeReplyRelayFrames(value, payload);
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
        return decodeReplyRelayFrames(frames);
    }

    public byte[] encodeReplyRelayAck(ReplyRelayAck value) {
        Objects.requireNonNull(value, "value");
        value.validate();
        try {
            return ServiceWirePilotCodec.encodeReplyRelayAck46(
                    new ServiceWirePilotCodec.ReplyRelayAck46(
                            toGenerated(value.relocation()),
                            toGenerated(value.coordinator()),
                            toGenerated(value.operation()),
                            value.replyRouteId(),
                            toGenerated(value.requestSource()),
                            value.status()));
        } catch (IOException failure) {
            throw invalid("command 46 field", failure);
        }
    }

    public ReplyRelayAck decodeReplyRelayAck(byte[] encoded) {
        Objects.requireNonNull(encoded, "encoded");
        try {
            var generated = ServiceWirePilotCodec.decodeReplyRelayAck46(encoded);
            ReplyRelayAck result =
                    new ReplyRelayAck(
                            fromGenerated(generated.relocation()),
                            fromGenerated(generated.coordinator()),
                            fromGenerated(generated.operation()),
                            generated.replyRouteId(),
                            fromGenerated(generated.requestSource()),
                            generated.status());
            result.validate();
            return result;
        } catch (IOException failure) {
            throw invalid("command 46 frame", failure);
        }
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

    private static ServiceWirePilotCodec.RequestSourceFence toGenerated(RequestSourceFence value) {
        return new ServiceWirePilotCodec.RequestSourceFence(
                value.ownerId(),
                value.leaseGeneration(),
                value.nodeRid().toBytes(),
                value.nodeGeneration());
    }

    private static RequestSourceFence fromGenerated(
            ServiceWirePilotCodec.RequestSourceFence value) {
        return new RequestSourceFence(
                value.sourceOwnerId(),
                value.sourceOwnerLeaseGeneration(),
                RoutingId.from(value.sourceNodeRid()),
                value.sourceNodeGeneration());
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
            String ownerId, long leaseGeneration, RoutingId nodeRid, long nodeGeneration) {
        private void validate() {
            requireText(ownerId, "request source owner");
            Objects.requireNonNull(nodeRid, "nodeRid");
            if (leaseGeneration == 0 || nodeGeneration == 0) {
                throw invalid("request source fence");
            }
        }
    }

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

        private void validate() {
            Objects.requireNonNull(relocation, "relocation").validate();
            Objects.requireNonNull(coordinator, "coordinator").validate();
            Objects.requireNonNull(operation, "operation").validate();
            Objects.requireNonNull(requestSource, "requestSource").validate();
            if (replyRouteId == 0 || status != TERMINAL_RECEIVED && status != ALREADY_TERMINAL) {
                throw invalid("command 46 field");
            }
        }
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isEmpty() || value.indexOf('\0') >= 0) {
            throw invalid(field);
        }
    }
}
