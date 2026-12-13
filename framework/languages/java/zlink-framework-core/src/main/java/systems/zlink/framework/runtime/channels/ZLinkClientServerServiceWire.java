package systems.zlink.framework.runtime.channels;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.util.List;

final class ZLinkClientServerServiceWire {
    private static final ServiceWireV1.ClientServerDirection DIRECTION =
            ServiceWireV1.ClientServerDirection.CLIENT_SERVER_DIRECTION_CLIENT_TO_SERVER;

    private static final ServiceWireValidator.ValidatorContext SINGLE_FRAME =
            new ServiceWireValidator.ValidatorContext(
                    1,
                    -1,
                    false,
                    0,
                    ServiceWireValidator.NO_CONTEXT,
                    ServiceWireValidator.NO_CONTEXT);

    private ZLinkClientServerServiceWire() {}

    static byte[] encodeHello(Hello value) {
        var client =
                ServiceWireV1.ClientServerAdmission.Case1.newBuilder()
                        .setChannelName(value.channelName())
                        .setDirection(DIRECTION)
                        .setSecurityIdentity(value.securityIdentity())
                        .setNormalizedEffectiveMaxMessageBytes(
                                value.normalizedEffectiveMaxMessageBytes());
        return encode(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setHello(
                                ServiceWireV1.Hello.newBuilder()
                                        .setWireMajor(
                                                (int) ServiceWireValidator.CONSTANTS.wireMajor)
                                        .setAdmission(
                                                admission(
                                                        ServiceWireV1.ClientServerAdmission
                                                                .newBuilder()
                                                                .setCase1(client))))
                        .build());
    }

    static byte[] encodeAdmit(
            ZLinkClientServerServerDescriptor descriptor, int normalizedEffectiveMaxMessageBytes) {
        return encode(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setAdmit(
                                ServiceWireV1.Admit.newBuilder()
                                        .setAdmission(
                                                serverAdmission(
                                                        descriptor,
                                                        normalizedEffectiveMaxMessageBytes)))
                        .build());
    }

    static byte[] encodeUpdate(
            ZLinkClientServerServerDescriptor descriptor, int normalizedEffectiveMaxMessageBytes) {
        return encode(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setUpdate(
                                ServiceWireV1.Update.newBuilder()
                                        .setAdmission(
                                                serverAdmission(
                                                        descriptor,
                                                        normalizedEffectiveMaxMessageBytes)))
                        .build());
    }

    static byte[] encodeReject(ServiceWireV1.RejectReason reason) {
        return encode(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setReject(ServiceWireV1.Reject.newBuilder().setReason(reason))
                        .build());
    }

    static byte[] encodeLivenessProbe(long probeId) {
        return encode(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessProbe(
                                ServiceWireV1.LivenessProbe.newBuilder().setProbeId(probeId))
                        .build());
    }

    static byte[] encodeLivenessAck(long probeId) {
        return encode(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessAck(ServiceWireV1.LivenessAck.newBuilder().setProbeId(probeId))
                        .build());
    }

    private static byte[] encode(ServiceWireV1.ServiceRecord record) {
        validate(record, SINGLE_FRAME);
        return record.toByteArray();
    }

    static Control decode(List<Message> parts) {
        if (parts.isEmpty()) {
            throw new MissingCommand("ClientServer record has no head", null);
        }
        return project(parse(parts.getFirst().dataBuffer()), parts.size());
    }

    static Control decodeServerInbound(List<Message> parts, boolean request) {
        var record = parse(parts.getFirst().dataBuffer());
        var command = record.getCommandCase();
        var transfer = ZLinkServiceM6AWireCodec.commandTransfer(command);
        // ClientServer admission uses the Hello request's reply leg (wire §4).
        if (command != ServiceWireV1.ServiceRecord.CommandCase.COMMAND_NOT_SET
                && (command == ServiceWireV1.ServiceRecord.CommandCase.HELLO
                        ? !request
                        : request || transfer != ServiceWireValidator.CommandTransfer.SEND)) {
            throw new UnexpectedTransfer(
                    "ClientServer protocol error: "
                            + command
                            + " arrived as Core "
                            + (request ? "request" : "send"));
        }
        return project(record, parts.size());
    }

    private static ServiceWireV1.ServiceRecord parse(ByteBuffer head) {
        try {
            return ServiceWireV1.ServiceRecord.parseFrom(head);
        } catch (InvalidProtocolBufferException failure) {
            throw new MissingCommand("Invalid ClientServer record", failure);
        }
    }

    private static Control project(ServiceWireV1.ServiceRecord record, int frameCount) {
        validate(
                record,
                frameCount == 1
                        ? SINGLE_FRAME
                        : new ServiceWireValidator.ValidatorContext(
                                frameCount,
                                -1,
                                false,
                                0,
                                ServiceWireValidator.NO_CONTEXT,
                                ServiceWireValidator.NO_CONTEXT));
        return switch (record.getCommandCase()) {
            case HELLO -> {
                var admission = clientServer(record.getHello().getAdmission());
                if (!admission.hasCase1()) {
                    throw new IllegalArgumentException(
                            "HELLO requires a ClientServer client descriptor");
                }
                var client = admission.getCase1();
                yield new Hello(
                        client.getChannelName(),
                        client.getSecurityIdentity(),
                        client.getNormalizedEffectiveMaxMessageBytes());
            }
            case ADMIT -> new Admit(projectAdmission(record.getAdmit().getAdmission()));
            case UPDATE -> new Update(projectAdmission(record.getUpdate().getAdmission()));
            case REJECT -> new Reject(record.getReject().getReason());
            case LIVENESS_PROBE -> new LivenessProbe(record.getLivenessProbe().getProbeId());
            case LIVENESS_ACK -> new LivenessAck(record.getLivenessAck().getProbeId());
            default ->
                    throw new IllegalArgumentException(
                            "Unexpected ClientServer command " + record.getCommandCase());
        };
    }

    private static void validate(
            ServiceWireV1.ServiceRecord record, ServiceWireValidator.ValidatorContext context) {
        var error = ServiceWireValidator.validate(record, context);
        if (error == null) {
            return;
        }
        if (record.getCommandCase() == ServiceWireV1.ServiceRecord.CommandCase.COMMAND_NOT_SET) {
            throw new MissingCommand("ClientServer record has no command", null);
        }
        if (record.hasHello()
                && record.getHello().getWireMajor() != ServiceWireValidator.CONSTANTS.wireMajor) {
            throw new UnsupportedVersion(error.field());
        }
        throw new IllegalArgumentException(error.rule() + " " + error.field());
    }

    private static ServiceWireV1.ClientServerAdmission clientServer(
            ServiceWireV1.ServiceAdmission admission) {
        if (!admission.hasCase2()) {
            throw new IllegalArgumentException("Expected ClientServer admission");
        }
        return admission.getCase2().getClientServer();
    }

    private static Admission projectAdmission(ServiceWireV1.ServiceAdmission admission) {
        var wire = clientServer(admission);
        if (!wire.hasCase2()) {
            throw new IllegalArgumentException(
                    "ADMIT or UPDATE requires a ClientServer server descriptor");
        }
        var server = wire.getCase2();
        return new Admission(
                server.getChannelName(),
                RoutingId.from(server.getServerRid().toByteArray()),
                server.getLifecycleGeneration(),
                server.getDescriptorRevision(),
                server.getWeight(),
                stateFromWire(server.getRuntimeState()),
                server.getSecurityIdentity(),
                server.getNormalizedEffectiveMaxMessageBytes(),
                server.getAdvertisedEndpoint());
    }

    private static ServiceWireV1.ServiceAdmission admission(
            ServiceWireV1.ClientServerAdmission.Builder clientServer) {
        return ServiceWireV1.ServiceAdmission.newBuilder()
                .setCase2(
                        ServiceWireV1.ServiceAdmission.Case2.newBuilder()
                                .setClientServer(clientServer))
                .build();
    }

    private static ServiceWireV1.ServiceAdmission serverAdmission(
            ZLinkClientServerServerDescriptor descriptor, int normalizedEffectiveMaxMessageBytes) {
        var server =
                ServiceWireV1.ClientServerAdmission.Case2.newBuilder()
                        .setChannelName(descriptor.channelName())
                        .setDirection(DIRECTION)
                        .setServerRid(ByteString.copyFrom(descriptor.serverRid().toBytes()))
                        .setLifecycleGeneration(descriptor.lifecycleGeneration())
                        .setDescriptorRevision(descriptor.descriptorRevision())
                        .setWeight(descriptor.weight())
                        .setRuntimeState(stateToWire(descriptor.state()))
                        .setSecurityIdentity(descriptor.securityIdentity())
                        .setNormalizedEffectiveMaxMessageBytes(normalizedEffectiveMaxMessageBytes)
                        .setAdvertisedEndpoint(descriptor.endpoint());
        return admission(ServiceWireV1.ClientServerAdmission.newBuilder().setCase2(server));
    }

    private static ServiceWireV1.RuntimeState stateToWire(ZLinkFrameworkRuntimeState state) {
        return switch (state) {
            case PREPARING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_PREPARING;
            case SERVING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_SERVING;
            case RELOCATING, RELOCATED, DRAINING ->
                    ServiceWireV1.RuntimeState.RUNTIME_STATE_DRAINING;
            case STOPPED -> ServiceWireV1.RuntimeState.RUNTIME_STATE_STOPPED;
            case ERROR -> ServiceWireV1.RuntimeState.RUNTIME_STATE_ERROR;
        };
    }

    private static ZLinkFrameworkRuntimeState stateFromWire(ServiceWireV1.RuntimeState state) {
        return switch (state) {
            case RUNTIME_STATE_PREPARING -> ZLinkFrameworkRuntimeState.PREPARING;
            case RUNTIME_STATE_SERVING -> ZLinkFrameworkRuntimeState.SERVING;
            case RUNTIME_STATE_DRAINING -> ZLinkFrameworkRuntimeState.DRAINING;
            case RUNTIME_STATE_STOPPED -> ZLinkFrameworkRuntimeState.STOPPED;
            case RUNTIME_STATE_ERROR -> ZLinkFrameworkRuntimeState.ERROR;
            default -> throw new IllegalArgumentException("Unexpected runtime state " + state);
        };
    }

    sealed interface Control permits Hello, Admit, Update, Reject, LivenessProbe, LivenessAck {}

    record Hello(
            String channelName, String securityIdentity, int normalizedEffectiveMaxMessageBytes)
            implements Control {}

    record Admission(
            String channelName,
            RoutingId serverRid,
            long lifecycleGeneration,
            long descriptorRevision,
            int weight,
            ZLinkFrameworkRuntimeState state,
            String securityIdentity,
            int normalizedEffectiveMaxMessageBytes,
            String advertisedEndpoint) {}

    record Admit(Admission admission) implements Control {}

    record Update(Admission admission) implements Control {}

    record Reject(ServiceWireV1.RejectReason reason) implements Control {}

    record LivenessProbe(long probeId) implements Control {}

    record LivenessAck(long probeId) implements Control {}

    static final class UnexpectedTransfer extends IllegalArgumentException {
        private UnexpectedTransfer(String message) {
            super(message);
        }
    }

    static final class UnsupportedVersion extends IllegalArgumentException {
        private UnsupportedVersion(String field) {
            super("Unsupported ClientServer " + field);
        }
    }

    static final class MissingCommand extends IllegalArgumentException {
        private MissingCommand(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
