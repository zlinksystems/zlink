package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import systems.zlink.contracts.core.RoutingId;
import zlink.framework.service.v1.ServiceWireV1;

import static systems.zlink.framework.runtime.internal.service.ServiceWireCodec.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/** Encodes and decodes canonical service-wire-v1 frozen Spot and Actor operations. */
public final class ZLinkServiceFrozenRecordCodec {
    public static final int ACCEPTED_RECORD_OVERHEAD_BYTES = 512;
    private static final int MAX_UTF8_BYTES_PER_UTF16_CODE_UNIT = 3;
    private static final String MESSAGE_FOLLOW_HOP_METADATA_KEY = "__zlink.messageFollowHopCount";

    private ZLinkServiceFrozenRecordCodec() {}

    public record WireRecord(ServiceWireV1.FrozenRecord header, byte[] payload) {}

    /** Projects the in-process accepted record onto the relocation wire. */
    public static WireRecord toWire(byte[] saved) {
        try {
            var value = ServiceWireCodec.decodeFrozenRecord(saved, ZLinkServiceM6BWireCodec.generatedContext());
            var header = ServiceWireV1.FrozenRecord.newBuilder().setSource(toWire(value.source()));
            if (value.hasMetadata() == Bool8.TRUE) {
                var metadata = new LinkedHashMap<String, String>();
                for (var entry : value.metadata().entries()) {
                    metadata.put(entry.key().value(), entry.value().value());
                }
                header.setMetadata(ZLinkRouteMeshApplicationWire.metadata(metadata));
            }
            var operation = value.operationId();
            if (operation.high().value() != 0 || operation.low().value() != 0) {
                header.setOperationId(ServiceWireV1.OperationId.newBuilder()
                        .setHigh(operation.high().value()).setLow(operation.low().value()));
            }
            if (value.operationKind() != MeshOperationKind.NONE) {
                header.setOperationKindValue((int) value.operationKind().wire + 1);
                header.setReplyRoute(toWire(value.replyRoute()));
            }
            var body = ServiceWireV1.FrozenRecordBody.newBuilder();
            var application = switch (value.body()) {
                case FrozenRecordBodyNodeSend part -> {
                    var payload = part.payload();
                    body.setCase1(ServiceWireV1.FrozenRecordBody.Case1.newBuilder()
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodyNodeRequest part -> {
                    var payload = part.payload();
                    body.setCase2(ServiceWireV1.FrozenRecordBody.Case2.newBuilder()
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodyChannelSend part -> {
                    var payload = part.payload();
                    body.setCase3(ServiceWireV1.FrozenRecordBody.Case3.newBuilder()
                            .setChannelName(part.channelName().value())
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodyChannelRequest part -> {
                    var payload = part.payload();
                    body.setCase4(ServiceWireV1.FrozenRecordBody.Case4.newBuilder()
                            .setChannelName(part.channelName().value())
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodySpotSend part -> {
                    var payload = part.payload();
                    body.setCase5(ServiceWireV1.FrozenRecordBody.Case5.newBuilder()
                            .setTargetSpot(toWire(part.targetSpot()))
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodySpotRequest part -> {
                    var payload = part.payload();
                    body.setCase6(ServiceWireV1.FrozenRecordBody.Case6.newBuilder()
                            .setTargetSpot(toWire(part.targetSpot()))
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodySpotMulticast part -> {
                    var payload = part.payload();
                    body.setCase7(ServiceWireV1.FrozenRecordBody.Case7.newBuilder()
                            .setChannelName(part.channelName().value())
                            .setTopic(part.topic().value())
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodyActorSend part -> {
                    var payload = part.payload();
                    body.setCase9(ServiceWireV1.FrozenRecordBody.Case9.newBuilder()
                            .setTargetActor(toWire(part.targetActor()))
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodyActorRequest part -> {
                    var payload = part.payload();
                    body.setCase10(ServiceWireV1.FrozenRecordBody.Case10.newBuilder()
                            .setTargetActor(toWire(part.targetActor()))
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                case FrozenRecordBodyCompletion part -> {
                    var completion = ServiceWireV1.FrozenRecordBody.Case11.newBuilder()
                            .setTerminalResultValue((int) part.terminalResult().wire + 1);
                    if (part.failureCode().wire != 0) {
                        completion.setFailureCodeValue((int) part.failureCode().wire + 1);
                    }
                    if (part.hasPayload() == Bool8.TRUE) {
                        completion.setPayloadDescriptor(descriptor(part.payload()));
                    }
                    body.setCase11(completion);
                    yield part.hasPayload() == Bool8.TRUE ? part.payload() : null;
                }
                case FrozenRecordBodyInstanceSpotActivation part -> {
                    var payload = part.payload();
                    body.setCase14(ServiceWireV1.FrozenRecordBody.Case14.newBuilder()
                            .setRoute(toWire(part.route())).setSourceNodeGeneration(part.sourceNodeGeneration().value())
                            .setOperationKindValue((int) part.operationKind().wire + 1)
                            .setPayloadDescriptor(descriptor(payload)));
                    yield payload;
                }
                default -> throw new IllegalArgumentException("unsupported frozen operation " + value.recordKind());
            };
            return new WireRecord(header.setBody(body).build(), application == null ? null : application.payload().value());
        } catch (IOException failure) {
            throw new IllegalArgumentException("invalid accepted frozen record", failure);
        }
    }

    /** Restores the accepted record consumed by the existing relocation and dispatch owners. */
    public static byte[] fromWire(ServiceWireV1.FrozenRecord header, byte[] payload) {
        var body = header.getBody();
        FrozenRecordBody value = switch (body.getSelectedCaseCase()) {
            case CASE_1 -> new FrozenRecordBodyNodeSend(
                    payload(body.getCase1().getPayloadDescriptor(), payload));
            case CASE_2 -> new FrozenRecordBodyNodeRequest(
                    payload(body.getCase2().getPayloadDescriptor(), payload));
            case CASE_3 -> new FrozenRecordBodyChannelSend(
                    new Text8(body.getCase3().getChannelName()), payload(body.getCase3().getPayloadDescriptor(), payload));
            case CASE_4 -> new FrozenRecordBodyChannelRequest(
                    new Text8(body.getCase4().getChannelName()), payload(body.getCase4().getPayloadDescriptor(), payload));
            case CASE_5 -> new FrozenRecordBodySpotSend(
                    fromWire(body.getCase5().getTargetSpot()), payload(body.getCase5().getPayloadDescriptor(), payload));
            case CASE_6 -> new FrozenRecordBodySpotRequest(
                    fromWire(body.getCase6().getTargetSpot()), payload(body.getCase6().getPayloadDescriptor(), payload));
            case CASE_7 -> new FrozenRecordBodySpotMulticast(
                    new Text8(body.getCase7().getChannelName()), new Text8(body.getCase7().getTopic()), payload(body.getCase7().getPayloadDescriptor(), payload));
            case CASE_9 -> new FrozenRecordBodyActorSend(
                    fromWire(body.getCase9().getTargetActor()), payload(body.getCase9().getPayloadDescriptor(), payload));
            case CASE_10 -> new FrozenRecordBodyActorRequest(
                    fromWire(body.getCase10().getTargetActor()), payload(body.getCase10().getPayloadDescriptor(), payload));
            case CASE_11 -> new FrozenRecordBodyCompletion(
                    terminal(body.getCase11().getTerminalResultValue()),
                    failure(body.getCase11().getFailureCodeValue()),
                    body.getCase11().hasPayloadDescriptor() ? Bool8.TRUE : Bool8.FALSE,
                    body.getCase11().hasPayloadDescriptor()
                            ? payload(body.getCase11().getPayloadDescriptor(), payload) : null);
            case CASE_14 -> new FrozenRecordBodyInstanceSpotActivation(
                    fromWire(body.getCase14().getRoute()), new NonzeroU64(body.getCase14().getSourceNodeGeneration()),
                    instanceOperation(body.getCase14().getOperationKind()), payload(body.getCase14().getPayloadDescriptor(), payload));
            default -> throw new IllegalArgumentException("unsupported frozen operation " + body.getSelectedCaseCase());
        };
        var operation = header.getOperationId();
        var metadata = new MetadataFrame(header.getMetadata().getItemsList().stream()
                .map(entry -> new MetadataEntry(new Text8(entry.getKey()), new MetadataValue(entry.getValue())))
                .toList());
        var record = new FrozenRecord(
                recordKind(body.getSelectedCaseCase()),
                fromWire(header.getSource()), header.hasMetadata() ? Bool8.TRUE : Bool8.FALSE,
                header.hasMetadata() ? metadata : null,
                new OperationIdOrZero(new U64(operation.getHigh()), new U64(operation.getLow())),
                header.hasOperationKind() ? meshOperation(header.getOperationKind()) : MeshOperationKind.NONE,
                fromWire(header.getReplyRoute()), value);
        try {
            return ServiceWireCodec.encodeFrozenRecord(record, ZLinkServiceM6BWireCodec.generatedContext());
        } catch (IOException failure) {
            throw new IllegalArgumentException("invalid received frozen record", failure);
        }
    }

    private static InstanceOperationKind instanceOperation(ServiceWireV1.InstanceOperationKind kind) {
        return switch (kind) {
            case INSTANCE_OPERATION_KIND_SEND -> InstanceOperationKind.SEND;
            case INSTANCE_OPERATION_KIND_REQUEST -> InstanceOperationKind.REQUEST;
            default -> throw new IllegalArgumentException("unknown frozen Instance Spot operation");
        };
    }

    private static MeshRecordKind recordKind(ServiceWireV1.FrozenRecordBody.SelectedCaseCase kind) {
        return switch (kind) {
            case CASE_1 -> MeshRecordKind.NODE_SEND;
            case CASE_2 -> MeshRecordKind.NODE_REQUEST;
            case CASE_3 -> MeshRecordKind.CHANNEL_SEND;
            case CASE_4 -> MeshRecordKind.CHANNEL_REQUEST;
            case CASE_5 -> MeshRecordKind.SPOT_SEND;
            case CASE_6 -> MeshRecordKind.SPOT_REQUEST;
            case CASE_7 -> MeshRecordKind.SPOT_MULTICAST;
            case CASE_9 -> MeshRecordKind.ACTOR_SEND;
            case CASE_10 -> MeshRecordKind.ACTOR_REQUEST;
            case CASE_11 -> MeshRecordKind.COMPLETION;
            case CASE_14 -> MeshRecordKind.INSTANCE_SPOT_ACTIVATION;
            default -> throw new IllegalArgumentException("unsupported frozen operation " + kind);
        };
    }

    private static MeshOperationKind meshOperation(ServiceWireV1.MeshOperationKind kind) {
        if (kind == ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_UNSPECIFIED
                || kind == ServiceWireV1.MeshOperationKind.UNRECOGNIZED) {
            throw new IllegalArgumentException("unknown frozen request operation");
        }
        return MeshOperationKind.valueOf(kind.name().substring("MESH_OPERATION_KIND_".length()));
    }

    private static RequestTerminalResult terminal(int value) {
        return Arrays.stream(RequestTerminalResult.values()).filter(result -> result.wire + 1 == value)
                .findFirst().orElseThrow(() -> new IllegalArgumentException("unknown frozen terminal"));
    }

    private static FrameworkErrorCode failure(int value) {
        int wire = value == 0 ? 0 : value - 1;
        return Arrays.stream(FrameworkErrorCode.values()).filter(error -> error.wire == wire)
                .findFirst().orElseThrow(() -> new IllegalArgumentException("unknown frozen failure"));
    }

    private static ServiceWireV1.PayloadDescriptor descriptor(ApplicationPayloadEnvelopeV1 payload) {
        return ServiceWireV1.PayloadDescriptor.newBuilder()
                .setPacketName(payload.packetName().value()).setContentType(payload.contentType().value()).build();
    }

    private static ApplicationPayloadEnvelopeV1 payload(ServiceWireV1.PayloadDescriptor descriptor, byte[] bytes) {
        return new ApplicationPayloadEnvelopeV1(new PacketName(descriptor.getPacketName()),
                new ContentType(descriptor.getContentType()), new ApplicationPayloadBytes(bytes));
    }

    private static ServiceWireV1.FrozenSourceIdentity toWire(FrozenSourceIdentity source) {
        var result = ServiceWireV1.FrozenSourceIdentity.newBuilder();
        switch (source) {
            case FrozenSourceIdentityNode value -> result.setCase1(
                    ServiceWireV1.FrozenSourceIdentity.Case1.newBuilder()
                            .setSourceNodeRid(ByteString.copyFrom(value.sourceNodeRid().value()))
                            .setSourceNodeGeneration(value.sourceNodeGeneration().value())
                            .setSourceOwnerId(value.sourceOwnerId().value())
                            .setSourceOwnerLeaseGeneration(value.sourceOwnerLeaseGeneration().value()));
            case FrozenSourceIdentitySpot value -> result.setCase2(
                    ServiceWireV1.FrozenSourceIdentity.Case2.newBuilder()
                            .setSourceNodeRid(ByteString.copyFrom(value.sourceNodeRid().value()))
                            .setSourceNodeGeneration(value.sourceNodeGeneration().value())
                            .setSourceOwnerId(value.sourceOwnerId().value())
                            .setSourceOwnerLeaseGeneration(value.sourceOwnerLeaseGeneration().value())
                            .setSourceSpotId(value.sourceSpotId().value()));
            case FrozenSourceIdentityActor value -> result.setCase3(
                    ServiceWireV1.FrozenSourceIdentity.Case3.newBuilder()
                            .setSourceNodeRid(ByteString.copyFrom(value.sourceNodeRid().value()))
                            .setSourceNodeGeneration(value.sourceNodeGeneration().value())
                            .setSourceOwnerId(value.sourceOwnerId().value())
                            .setSourceOwnerLeaseGeneration(value.sourceOwnerLeaseGeneration().value())
                            .setSourceActorId(value.sourceActor().actorId().value())
                            .setSourceActorObjectGeneration(value.sourceActor().objectGeneration().value()));
            case FrozenSourceIdentityBoundSession value -> result.setCase4(
                    ServiceWireV1.FrozenSourceIdentity.Case4.newBuilder()
                            .setSourceNodeRid(ByteString.copyFrom(value.sourceNodeRid().value()))
                            .setSourceNodeGeneration(value.sourceNodeGeneration().value())
                            .setSourceOwnerId(value.sourceOwnerId().value())
                            .setSourceOwnerLeaseGeneration(value.sourceOwnerLeaseGeneration().value())
                            .setSourceActorId(value.sourceActor().actorId().value())
                            .setSourceActorObjectGeneration(value.sourceActor().objectGeneration().value())
                            .setSourceSessionRid(ByteString.copyFrom(value.sourceSessionRid().value()))
                            .setSourceBindingGeneration(value.sourceBindingGeneration().value())
                            .setSourceSessionSequence(value.sourceSessionSequence().value()));
        }
        return result.build();
    }

    private static FrozenSourceIdentity fromWire(ServiceWireV1.FrozenSourceIdentity source) {
        return switch (source.getSelectedCaseCase()) {
            case CASE_1 -> {
                var value = source.getCase1();
                yield new FrozenSourceIdentityNode(FrozenSourceKind.NODE,
                        new Rid(value.getSourceNodeRid().toByteArray()), new NonzeroU64(value.getSourceNodeGeneration()),
                        new Text8(value.getSourceOwnerId()), new NonzeroU64(value.getSourceOwnerLeaseGeneration()));
            }
            case CASE_2 -> {
                var value = source.getCase2();
                yield new FrozenSourceIdentitySpot(FrozenSourceKind.SPOT,
                        new Rid(value.getSourceNodeRid().toByteArray()), new NonzeroU64(value.getSourceNodeGeneration()),
                        new Text8(value.getSourceOwnerId()), new NonzeroU64(value.getSourceOwnerLeaseGeneration()),
                        new Text8(value.getSourceSpotId()));
            }
            case CASE_3 -> {
                var value = source.getCase3();
                yield new FrozenSourceIdentityActor(FrozenSourceKind.ACTOR,
                        new Rid(value.getSourceNodeRid().toByteArray()), new NonzeroU64(value.getSourceNodeGeneration()),
                        new Text8(value.getSourceOwnerId()), new NonzeroU64(value.getSourceOwnerLeaseGeneration()),
                        new ActorRef(new Text8(value.getSourceActorId()), new NonzeroU64(value.getSourceActorObjectGeneration())));
            }
            case CASE_4 -> {
                var value = source.getCase4();
                yield new FrozenSourceIdentityBoundSession(FrozenSourceKind.BOUND_SESSION,
                        new Rid(value.getSourceNodeRid().toByteArray()), new NonzeroU64(value.getSourceNodeGeneration()),
                        new Text8(value.getSourceOwnerId()), new NonzeroU64(value.getSourceOwnerLeaseGeneration()),
                        new ActorRef(new Text8(value.getSourceActorId()), new NonzeroU64(value.getSourceActorObjectGeneration())),
                        new Rid(value.getSourceSessionRid().toByteArray()),
                        new NonzeroU64(value.getSourceBindingGeneration()), new NonzeroU64(value.getSourceSessionSequence()));
            }
            default -> throw new IllegalArgumentException("missing frozen source");
        };
    }

    private static ServiceWireV1.FrozenReplyRoute toWire(FrozenReplyRoute route) {
        var result = ServiceWireV1.FrozenReplyRoute.newBuilder();
        switch (route) {
            case FrozenReplyRouteNodeRequest value -> result.setCase1(
                    ServiceWireV1.FrozenReplyRoute.Case1.newBuilder().setReplyRouteId(value.replyRouteId().value()));
            case FrozenReplyRouteChannelRequest value -> result.setCase2(
                    ServiceWireV1.FrozenReplyRoute.Case2.newBuilder().setReplyRouteId(value.replyRouteId().value()));
            case FrozenReplyRouteSpotRequest value -> result.setCase3(
                    ServiceWireV1.FrozenReplyRoute.Case3.newBuilder().setReplyRouteId(value.replyRouteId().value()));
            case FrozenReplyRouteActorRequest value -> result.setCase4(
                    ServiceWireV1.FrozenReplyRoute.Case4.newBuilder().setReplyRouteId(value.replyRouteId().value()));
            case FrozenReplyRouteInstanceSpotRequest value -> result.setCase5(
                    ServiceWireV1.FrozenReplyRoute.Case5.newBuilder().setReplyRouteId(value.replyRouteId().value()));
            case FrozenReplyRouteOtherwise ignored -> result.setOtherwiseCase(
                    ServiceWireV1.FrozenReplyRoute.OtherwiseCase.getDefaultInstance());
        }
        return result.build();
    }

    private static FrozenReplyRoute fromWire(ServiceWireV1.FrozenReplyRoute route) {
        return switch (route.getSelectedCaseCase()) {
            case CASE_1 -> new FrozenReplyRouteNodeRequest(new NonzeroU64(route.getCase1().getReplyRouteId()));
            case CASE_2 -> new FrozenReplyRouteChannelRequest(new NonzeroU64(route.getCase2().getReplyRouteId()));
            case CASE_3 -> new FrozenReplyRouteSpotRequest(new NonzeroU64(route.getCase3().getReplyRouteId()));
            case CASE_4 -> new FrozenReplyRouteActorRequest(new NonzeroU64(route.getCase4().getReplyRouteId()));
            case CASE_5 -> new FrozenReplyRouteInstanceSpotRequest(new NonzeroU64(route.getCase5().getReplyRouteId()));
            case OTHERWISE_CASE, SELECTEDCASE_NOT_SET -> new FrozenReplyRouteOtherwise();
        };
    }

    private static ServiceWireV1.SpotRouteFence toWire(SpotRouteFence fence) {
        return ServiceWireV1.SpotRouteFence.newBuilder()
                .setSpotId(fence.spot().spotId().value())
                .setSpotObjectGeneration(fence.spot().objectGeneration().value())
                .setTargetNodeRid(ByteString.copyFrom(fence.targetNodeRid().value()))
                .setTargetNodeGeneration(fence.targetNodeGeneration().value())
                .setExpectedAuthorityOwnerGeneration(fence.expectedAuthorityOwnerGeneration().value())
                .setExpectedOwnerLeaseGeneration(fence.expectedOwnerLeaseGeneration().value()).build();
    }

    private static SpotRouteFence fromWire(ServiceWireV1.SpotRouteFence fence) {
        return new SpotRouteFence(new SpotRef(new Text8(fence.getSpotId()), new NonzeroU64(fence.getSpotObjectGeneration())),
                new Rid(fence.getTargetNodeRid().toByteArray()), new NonzeroU64(fence.getTargetNodeGeneration()),
                new NonzeroU64(fence.getExpectedAuthorityOwnerGeneration()), new NonzeroU64(fence.getExpectedOwnerLeaseGeneration()));
    }

    private static ServiceWireV1.ActorRouteFence toWire(ActorRouteFence fence) {
        return ServiceWireV1.ActorRouteFence.newBuilder()
                .setActorId(fence.actor().actorId().value())
                .setActorObjectGeneration(fence.actor().objectGeneration().value())
                .setTargetNodeRid(ByteString.copyFrom(fence.targetNodeRid().value()))
                .setTargetNodeGeneration(fence.targetNodeGeneration().value())
                .setExpectedAuthorityOwnerGeneration(fence.expectedAuthorityOwnerGeneration().value())
                .setExpectedOwnerLeaseGeneration(fence.expectedOwnerLeaseGeneration().value()).build();
    }

    private static ActorRouteFence fromWire(ServiceWireV1.ActorRouteFence fence) {
        return new ActorRouteFence(new ActorRef(new Text8(fence.getActorId()), new NonzeroU64(fence.getActorObjectGeneration())),
                new Rid(fence.getTargetNodeRid().toByteArray()), new NonzeroU64(fence.getTargetNodeGeneration()),
                new NonzeroU64(fence.getExpectedAuthorityOwnerGeneration()), new NonzeroU64(fence.getExpectedOwnerLeaseGeneration()));
    }

    private static ServiceWireV1.InstanceRouteV1 toWire(InstanceRouteV1 route) {
        if (!(route instanceof InstanceRouteV1Ready ready)) {
            throw new IllegalArgumentException("frozen Instance Spot operation requires a Ready route");
        }
        var authority = ready.authority();
        return ServiceWireV1.InstanceRouteV1.newBuilder()
                .setCase1(ServiceWireV1.InstanceRouteV1.Case1.newBuilder()
                        .setTargetNodeRid(ByteString.copyFrom(ready.targetNodeRid().value()))
                        .setTargetNodeGeneration(ready.targetNodeGeneration().value())
                        .setTargetSpotId(ready.targetSpotId().value())
                        .setInstanceIntent(ready.instanceIntent() == Bool8.TRUE)
                        .setAuthority(ServiceWireV1.AuthorityGenerationFence.newBuilder()
                                .setObjectGeneration(authority.objectGeneration().value())
                                .setOwnerId(authority.ownerId().value())
                                .setAuthorityOwnerGeneration(authority.authorityOwnerGeneration().value())
                                .setLeaseGeneration(authority.leaseGeneration().value())
                                .setStoreVersion(authority.storeVersion().value()))).build();
    }

    private static InstanceRouteV1 fromWire(ServiceWireV1.InstanceRouteV1 route) {
        if (!route.hasCase1()) {
            throw new IllegalArgumentException("frozen Instance Spot operation requires a Ready route");
        }
        var ready = route.getCase1();
        var authority = ready.getAuthority();
        return new InstanceRouteV1Ready(InstanceRouteKind.READY, new Rid(ready.getTargetNodeRid().toByteArray()),
                new NonzeroU64(ready.getTargetNodeGeneration()), new Text8(ready.getTargetSpotId()),
                new AuthorityGenerationFence(new NonzeroU64(authority.getObjectGeneration()), new Text8(authority.getOwnerId()),
                        new NonzeroU64(authority.getAuthorityOwnerGeneration()), new NonzeroU64(authority.getLeaseGeneration()),
                        new AuthorityStoreVersion(authority.getStoreVersion())),
                ready.getInstanceIntent() ? Bool8.TRUE : Bool8.FALSE);
    }

    public static boolean isCanonical(byte[] encoded) {
        return encoded != null
                && encoded.length != 0
                && (encoded[0] == (int) ServiceWireCodec.MeshRecordKind.SPOT_SEND.wire
                        || encoded[0] == (int) ServiceWireCodec.MeshRecordKind.SPOT_REQUEST.wire
                        || encoded[0]
                                == (int)
                                        ServiceWireCodec.MeshRecordKind.INSTANCE_SPOT_ACTIVATION
                                                .wire
                        || isActorKind(encoded[0]));
    }

    public static boolean isActorRecord(byte[] encoded) {
        return encoded != null && encoded.length != 0 && isActorKind(encoded[0]);
    }

    private static boolean isActorKind(int kind) {
        return kind == ServiceWireCodec.MeshRecordKind.ACTOR_SEND.wire
                || kind == ServiceWireCodec.MeshRecordKind.ACTOR_REQUEST.wire;
    }

    public static boolean mayHaveReplyRoute(byte[] encoded) {
        return encoded.length != 0
                && (encoded[0] == (int) ServiceWireCodec.MeshRecordKind.SPOT_REQUEST.wire
                        || encoded[0] == (int) ServiceWireCodec.MeshRecordKind.ACTOR_REQUEST.wire
                        || encoded[0]
                                == (int)
                                        ServiceWireCodec.MeshRecordKind.INSTANCE_SPOT_ACTIVATION
                                                .wire);
    }

    public static DecodedSpot decodeSpot(byte[] encoded) {
        Reader reader = new Reader(encoded);
        int kind = reader.u8();
        boolean instance = kind == ServiceWireCodec.MeshRecordKind.INSTANCE_SPOT_ACTIVATION.wire;
        if (!instance
                && kind != (int) ServiceWireCodec.MeshRecordKind.SPOT_SEND.wire
                && kind != (int) ServiceWireCodec.MeshRecordKind.SPOT_REQUEST.wire) {
            throw new IllegalArgumentException("frozen record is not a Spot operation");
        }
        Source source = reader.source();
        Metadata metadata = reader.metadata();
        OperationId operation =
                instance ? new OperationId(reader.u64(), reader.u64()) : reader.operationId();
        int operationKind = reader.u32();
        Optional<Long> replyRoute = reader.replyRoute();
        String targetSpotId;
        long objectGeneration;
        ApplicationPayload payload;
        if (instance) {
            ServiceWireCodec.FrozenRecordBodyInstanceSpotActivation body;
            try {
                body =
                        (ServiceWireCodec.FrozenRecordBodyInstanceSpotActivation)
                                ServiceWireCodec.decodeFrozenRecordBody(
                                        reader.take(reader.bytes.length - reader.offset),
                                        ZLinkServiceM6BWireCodec.generatedContext(),
                                        ServiceWireCodec.MeshRecordKind.INSTANCE_SPOT_ACTIVATION);
            } catch (IOException failure) {
                throw new IllegalArgumentException("invalid frozen Instance Spot body", failure);
            }
            validateInstanceOperation(
                    body.operationKind(),
                    operationKind,
                    operation.high(),
                    operation.low(),
                    replyRoute.isPresent());
            if (!(body.route() instanceof ServiceWireCodec.InstanceRouteV1Ready route)) {
                throw new IllegalArgumentException(
                        "accepted Instance Spot record has no Ready fence");
            }
            targetSpotId = route.targetSpotId().value();
            objectGeneration = route.authority().objectGeneration().value();
            payload =
                    new ApplicationPayload(
                            body.payload().packetName().value(),
                            body.payload().contentType().value(),
                            body.payload().payload().value());
        } else {
            if ((kind == (int) ServiceWireCodec.MeshRecordKind.SPOT_REQUEST.wire)
                    != (operationKind == (int) ServiceWireCodec.MeshOperationKind.SPOT_REQUEST.wire
                            && replyRoute.isPresent())) {
                throw new IllegalArgumentException(
                        "frozen Spot operation kind does not match record kind");
            }
            targetSpotId = reader.text8();
            objectGeneration = reader.nonzeroU64();
            reader.rid();
            reader.nonzeroU64();
            reader.nonzeroU64();
            reader.nonzeroU64();
            payload = reader.applicationPayload();
            reader.end();
        }
        return new DecodedSpot(
                source.nodeRid(),
                source.nodeGeneration(),
                source.ownerId(),
                source.ownerLeaseGeneration(),
                source.spotId(),
                operation.high(),
                operation.low(),
                replyRoute,
                metadata.encoded(),
                payload.packetName(),
                payload.contentType(),
                payload.payload(),
                targetSpotId,
                objectGeneration);
    }

    public static DecodedActor decodeActor(byte[] encoded) {
        Reader reader = new Reader(encoded);
        int kind = reader.u8();
        if (!isActorKind(kind)) {
            throw new IllegalArgumentException("frozen record is not an Actor operation");
        }
        Source source = reader.source();
        Map<String, String> metadata = reader.metadata().entries();
        int messageFollowHopCount = takeActorMessageFollowHopCount(metadata);
        OperationId operation = reader.operationId();
        int operationKind = reader.u32();
        Optional<Long> replyRoute = reader.replyRoute();
        if ((kind == (int) ServiceWireCodec.MeshRecordKind.ACTOR_REQUEST.wire)
                != (operationKind == (int) ServiceWireCodec.MeshOperationKind.ACTOR_REQUEST.wire
                        && replyRoute.isPresent())) {
            throw new IllegalArgumentException(
                    "frozen Actor operation kind does not match record kind");
        }
        String targetActorId = reader.text8();
        long objectGeneration = reader.nonzeroU64();
        reader.rid();
        reader.nonzeroU64();
        reader.nonzeroU64();
        reader.nonzeroU64();
        ApplicationPayload payload = reader.applicationPayload();
        reader.end();
        return new DecodedActor(
                targetActorId,
                source.nodeRid(),
                source.nodeGeneration(),
                source.ownerId(),
                source.ownerLeaseGeneration(),
                source.sessionRid(),
                source.bindingGeneration(),
                source.sessionSequence(),
                operation.high(),
                operation.low(),
                replyRoute,
                metadata,
                messageFollowHopCount,
                payload.packetName(),
                payload.contentType(),
                payload.payload(),
                objectGeneration);
    }

    public static byte[] encodeSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkInternalMeshNode.PeerAuthorityFence targetOwner,
            ZLinkServiceM6BWireCodec.SpotMessage operation,
            byte[] metadataFrame,
            byte[] applicationPayloadEnvelope) {
        return encode(
                operation.request()
                        ? (int) ServiceWireCodec.MeshRecordKind.SPOT_REQUEST.wire
                        : (int) ServiceWireCodec.MeshRecordKind.SPOT_SEND.wire,
                sourceIdentity(source, operation.sourceSpotId(), null, null),
                metadataFrame,
                operation.operationHigh(),
                operation.operationLow(),
                operation.request()
                        ? (int) ServiceWireCodec.MeshOperationKind.SPOT_REQUEST.wire
                        : (int) ServiceWireCodec.MeshOperationKind.NONE.wire,
                operation.request() ? operation.correlation() : null,
                output -> {
                    writeText8(output, operation.target().spotId());
                    output.writeLong(operation.target().spotGeneration());
                    writeRid(output, operation.target().targetNodeRid());
                    output.writeLong(operation.target().targetNodeGeneration());
                    output.writeLong(operation.target().authorityOwnerGeneration());
                    output.writeLong(targetOwner.ownerLeaseGeneration());
                    output.write(applicationPayloadEnvelope);
                });
    }

    public static int instanceAcceptedRecordOverhead(
            ZLinkServiceM6BWireCodec.InstanceRouteFence target) {
        // These Ready authority fields add UTF-8 text to the ordinary Spot record overhead.
        return ACCEPTED_RECORD_OVERHEAD_BYTES
                + MAX_UTF8_BYTES_PER_UTF16_CODE_UNIT
                        * (target.ownerId().length() + target.storeVersion().length());
    }

    public static byte[] encodeInstanceSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage operation,
            ZLinkServiceM6BWireCodec.InstanceRouteFence target,
            byte[] metadataFrame,
            byte[] applicationPayloadEnvelope) {
        var kind = ServiceWireCodec.MeshRecordKind.INSTANCE_SPOT_ACTIVATION;
        var instanceOperation =
                operation.request()
                        ? ServiceWireCodec.InstanceOperationKind.REQUEST
                        : ServiceWireCodec.InstanceOperationKind.SEND;
        var operationKind = instanceMeshOperation(instanceOperation);
        validateInstanceOperation(
                instanceOperation,
                operationKind.wire,
                operation.operationHigh(),
                operation.operationLow(),
                operation.replyRouteId() != null);
        byte[] body;
        try {
            var context = ZLinkServiceM6BWireCodec.generatedContext();
            body =
                    ServiceWireCodec.encodeFrozenRecordBody(
                            new ServiceWireCodec.FrozenRecordBodyInstanceSpotActivation(
                                    ZLinkServiceM6BWireCodec.generatedReadyInstanceRoute(
                                            target, operation.instanceIntent()),
                                    new ServiceWireCodec.NonzeroU64(
                                            operation.sourceNodeGeneration()),
                                    instanceOperation,
                                    ServiceWireCodec.decodeApplicationPayloadEnvelopeV1(
                                            applicationPayloadEnvelope, context)),
                            context,
                            kind);
        } catch (IOException failure) {
            throw new IllegalArgumentException("invalid accepted Instance Spot body", failure);
        }
        return encode(
                (int) kind.wire,
                sourceIdentity(source, operation.sourceSpotId(), null, null),
                metadataFrame,
                operation.operationHigh(),
                operation.operationLow(),
                (int) operationKind.wire,
                operation.replyRouteId(),
                output -> output.write(body));
    }

    private static void validateInstanceOperation(
            ServiceWireCodec.InstanceOperationKind instanceOperation,
            long operationKind,
            long operationHigh,
            long operationLow,
            boolean hasReply) {
        boolean request = instanceOperation == ServiceWireCodec.InstanceOperationKind.REQUEST;
        if (operationKind != instanceMeshOperation(instanceOperation).wire
                || request != (operationHigh != 0 || operationLow != 0)
                || request != hasReply) {
            throw new IllegalArgumentException(
                    "invalid frozen Instance Spot operation identity or reply route");
        }
    }

    private static ServiceWireCodec.MeshOperationKind instanceMeshOperation(
            ServiceWireCodec.InstanceOperationKind operation) {
        return operation == ServiceWireCodec.InstanceOperationKind.REQUEST
                ? ServiceWireCodec.MeshOperationKind.INSTANCE_SPOT_REQUEST
                : ServiceWireCodec.MeshOperationKind.NONE;
    }

    public static byte[] encodeActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkInternalMeshNode.PeerAuthorityFence targetOwner,
            ZLinkServiceM6BWireCodec.ActorMessage operation,
            Map<String, String> metadata,
            byte[] applicationPayloadEnvelope) {
        return encode(
                operation.request()
                        ? (int) ServiceWireCodec.MeshRecordKind.ACTOR_REQUEST.wire
                        : (int) ServiceWireCodec.MeshRecordKind.ACTOR_SEND.wire,
                sourceIdentity(
                        source,
                        null,
                        operation.sourceActor() != null
                                ? operation.sourceActor()
                                : operation.boundSession() == null
                                        ? null
                                        : new ZLinkServiceM6BWireCodec.ActorIdentity(
                                                operation.target().actor().actorId(),
                                                operation.target().actor().generation()),
                        operation.boundSession()),
                encodeActorMetadata(metadata, operation.messageFollowHopCount()),
                operation.operationHigh(),
                operation.operationLow(),
                operation.request()
                        ? (int) ServiceWireCodec.MeshOperationKind.ACTOR_REQUEST.wire
                        : (int) ServiceWireCodec.MeshOperationKind.NONE.wire,
                operation.request() ? operation.correlation() : null,
                output -> {
                    writeText8(output, operation.target().actor().actorId());
                    output.writeLong(operation.target().actor().generation());
                    writeRid(output, operation.target().actor().nodeRid());
                    output.writeLong(operation.target().targetNodeGeneration());
                    output.writeLong(operation.target().authorityOwnerGeneration());
                    output.writeLong(targetOwner.ownerLeaseGeneration());
                    output.write(applicationPayloadEnvelope);
                });
    }

    public static byte[] withActorMessageFollowHopCount(byte[] encoded, int hop) {
        Reader reader = new Reader(encoded);
        if (!isActorKind(reader.u8())) {
            throw new IllegalArgumentException("frozen record is not an Actor operation");
        }
        reader.source();
        int metadataOffset = reader.offset;
        Map<String, String> metadata = reader.metadata().entries();
        takeActorMessageFollowHopCount(metadata);
        byte[] metadataFrame = encodeActorMetadata(metadata, hop);
        return encodeSection(
                output -> {
                    output.write(reader.bytes, 0, metadataOffset);
                    writeMetadata(output, metadataFrame);
                    output.write(reader.bytes, reader.offset, reader.bytes.length - reader.offset);
                });
    }

    private static int takeActorMessageFollowHopCount(Map<String, String> metadata) {
        String text = metadata.get(MESSAGE_FOLLOW_HOP_METADATA_KEY);
        if (text == null) {
            return 0;
        }
        if (text.length() != 1) {
            throw new IllegalArgumentException("invalid frozen Actor Message Follow hop count");
        }
        int hop = text.charAt(0) - '0';
        requireActorMessageFollowHopCount(hop);
        metadata.remove(MESSAGE_FOLLOW_HOP_METADATA_KEY);
        return hop;
    }

    private static void requireActorMessageFollowHopCount(int hop) {
        if (hop < 0 || hop > ZLinkServiceMessageFollowWireCodec.MAX_HOP_COUNT) {
            throw new IllegalArgumentException("invalid frozen Actor Message Follow hop count");
        }
    }

    private static byte[] encodeActorMetadata(Map<String, String> metadata, int hop) {
        requireActorMessageFollowHopCount(hop);
        if (metadata.containsKey(MESSAGE_FOLLOW_HOP_METADATA_KEY)) {
            throw new IllegalArgumentException("reserved frozen Actor Message Follow metadata key");
        }
        if (metadata.isEmpty() && hop == 0) {
            return new byte[0];
        }
        var values = new LinkedHashMap<>(metadata);
        if (hop != 0) {
            values.put(MESSAGE_FOLLOW_HOP_METADATA_KEY, Integer.toString(hop));
        }
        var entries = ZLinkRouteMeshApplicationWire.metadata(values).getItemsList().stream()
                .map(entry -> new MetadataEntry(new Text8(entry.getKey()), new MetadataValue(entry.getValue())))
                .toList();
        try {
            return ServiceWireCodec.encodeMetadataFrame(
                    new ServiceWireCodec.MetadataFrame(entries),
                    ZLinkServiceM6BWireCodec.generatedContext());
        } catch (IOException failure) {
            throw new IllegalArgumentException("invalid frozen Actor metadata", failure);
        }
    }

    private static void writeMetadata(DataOutputStream output, byte[] metadata) throws IOException {
        output.writeByte(metadata.length == 0 ? 0 : 1);
        output.write(metadata);
    }

    private static byte[] encode(
            int recordKind,
            byte[] source,
            byte[] metadataFrame,
            long operationHigh,
            long operationLow,
            int operationKind,
            Long replyRouteId,
            Writer body) {
        if (recordKind != ServiceWireCodec.MeshRecordKind.INSTANCE_SPOT_ACTIVATION.wire
                && operationHigh == 0
                && operationLow == 0) {
            throw new IllegalArgumentException("accepted operationId must not be zero");
        }
        byte[] metadata = metadataFrame == null ? new byte[0] : metadataFrame.clone();
        byte[] replyRoute =
                encodeSection(
                        output -> {
                            if (replyRouteId != null) {
                                if (replyRouteId == 0) {
                                    throw new IllegalArgumentException(
                                            "replyRouteId must be non-zero");
                                }
                                output.writeLong(replyRouteId);
                            }
                        });
        return encodeSection(
                output -> {
                    output.writeByte(recordKind);
                    output.write(source);
                    writeMetadata(output, metadata);
                    output.writeLong(operationHigh);
                    output.writeLong(operationLow);
                    output.writeInt(operationKind);
                    writeU16Section(output, replyRoute);
                    body.write(output);
                });
    }

    private static byte[] sourceIdentity(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            String sourceSpotId,
            ZLinkServiceM6BWireCodec.ActorIdentity sourceActor,
            ZLinkServiceM6BWireCodec.BoundSessionTail boundSession) {
        int sourceKind =
                boundSession != null
                        ? (int) ServiceWireCodec.FrozenSourceKind.BOUND_SESSION.wire
                        : sourceActor != null
                                ? (int) ServiceWireCodec.FrozenSourceKind.ACTOR.wire
                                : sourceSpotId != null && !sourceSpotId.isBlank()
                                        ? (int) ServiceWireCodec.FrozenSourceKind.SPOT.wire
                                        : (int) ServiceWireCodec.FrozenSourceKind.NODE.wire;
        byte[] body =
                encodeSection(
                        output -> {
                            writeRid(output, source.sourceNodeRid());
                            output.writeLong(source.sourceNodeGeneration());
                            writeText8(output, source.ownerId());
                            output.writeLong(source.ownerLeaseGeneration());
                            if (sourceKind == (int) ServiceWireCodec.FrozenSourceKind.SPOT.wire) {
                                writeText8(output, sourceSpotId);
                            } else if (sourceKind
                                            == (int) ServiceWireCodec.FrozenSourceKind.ACTOR.wire
                                    || sourceKind
                                            == (int)
                                                    ServiceWireCodec.FrozenSourceKind.BOUND_SESSION
                                                            .wire) {
                                writeText8(output, sourceActor.actorId());
                                output.writeLong(sourceActor.generation());
                                if (sourceKind
                                        == (int)
                                                ServiceWireCodec.FrozenSourceKind.BOUND_SESSION
                                                        .wire) {
                                    writeRid(output, boundSession.sourceSessionRid());
                                    output.writeLong(boundSession.sourceBindingGeneration());
                                    output.writeLong(boundSession.sourceSessionSequence());
                                }
                            }
                        });
        return encodeSection(
                output -> {
                    output.writeByte(sourceKind);
                    writeU16Section(output, body);
                });
    }

    private static void writeRid(DataOutputStream output, RoutingId routingId) throws IOException {
        writeU8Bytes(output, routingId.toBytes(), "RoutingId");
    }

    private static void writeText8(DataOutputStream output, String value) throws IOException {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("text8 must be non-blank and contain no NUL");
        }
        writeU8Bytes(output, value.getBytes(StandardCharsets.UTF_8), "text8");
    }

    private static void writeU8Bytes(DataOutputStream output, byte[] value, String name)
            throws IOException {
        if (value.length == 0 || value.length > 255) {
            throw new IllegalArgumentException(name + " length must be in 1..255");
        }
        output.writeByte(value.length);
        output.write(value);
    }

    private static void writeU16Section(DataOutputStream output, byte[] value) throws IOException {
        if (value.length > 0xffff) {
            throw new IllegalArgumentException("conditional body exceeds u16 length");
        }
        output.writeShort(value.length);
        output.write(value);
    }

    private static byte[] encodeSection(Writer writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes);
            writer.write(output);
            output.flush();
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new IllegalStateException("failed to encode canonical frozen record", failure);
        }
    }

    @FunctionalInterface
    private interface Writer {
        void write(DataOutputStream output) throws IOException;
    }

    public record DecodedSpot(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            Optional<String> sourceSpotId,
            long operationHigh,
            long operationLow,
            Optional<Long> replyRouteId,
            byte[] metadataFrame,
            String packetName,
            String contentType,
            byte[] payload,
            String targetSpotId,
            long objectGeneration) {
        public DecodedSpot {
            metadataFrame = metadataFrame.clone();
            payload = payload.clone();
        }
    }

    public record DecodedActor(
            String actorId,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long operationHigh,
            long operationLow,
            Optional<Long> replyRouteId,
            Map<String, String> metadata,
            int messageFollowHopCount,
            String packetName,
            String contentType,
            byte[] payload,
            long objectGeneration) {
        public DecodedActor {
            metadata = Map.copyOf(metadata);
            payload = payload.clone();
        }
    }

    private record Source(
            RoutingId nodeRid,
            long nodeGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            Optional<String> spotId,
            RoutingId sessionRid,
            long bindingGeneration,
            long sessionSequence) {}

    private record OperationId(long high, long low) {}

    private record Metadata(byte[] encoded, Map<String, String> entries) {}

    private record ApplicationPayload(String packetName, String contentType, byte[] payload) {}

    private static final class Reader {
        private final byte[] bytes;
        private int offset;

        private Reader(byte[] bytes) {
            this.bytes = bytes == null ? new byte[0] : bytes.clone();
        }

        private Source source() {
            int kind = u8();
            int end = sectionEnd(u16());
            RoutingId nodeRid = rid();
            long nodeGeneration = nonzeroU64();
            String ownerId = text8();
            long ownerLeaseGeneration = nonzeroU64();
            Optional<String> spotId = Optional.empty();
            RoutingId sessionRid = null;
            long bindingGeneration = 0;
            long sessionSequence = 0;
            if (kind == (int) ServiceWireCodec.FrozenSourceKind.SPOT.wire) {
                spotId = Optional.of(text8());
            } else if (kind == (int) ServiceWireCodec.FrozenSourceKind.ACTOR.wire
                    || kind == (int) ServiceWireCodec.FrozenSourceKind.BOUND_SESSION.wire) {
                text8();
                nonzeroU64();
                if (kind == (int) ServiceWireCodec.FrozenSourceKind.BOUND_SESSION.wire) {
                    sessionRid = rid();
                    bindingGeneration = nonzeroU64();
                    sessionSequence = nonzeroU64();
                }
            } else if (kind != (int) ServiceWireCodec.FrozenSourceKind.NODE.wire) {
                throw invalid("unknown frozen source kind");
            }
            requireOffset(end, "frozen source identity");
            return new Source(
                    nodeRid,
                    nodeGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    spotId,
                    sessionRid,
                    bindingGeneration,
                    sessionSequence);
        }

        private Metadata metadata() {
            int present = u8();
            if (present == 0) {
                return new Metadata(new byte[0], Map.of());
            }
            if (present != 1) {
                throw invalid("invalid frozen metadata presence");
            }
            int start = offset;
            if (u8() != 1) {
                throw invalid("unsupported metadata frame version");
            }
            int count = u8();
            Map<String, String> entries = new LinkedHashMap<>();
            for (int index = 0; index < count; index++) {
                String key = text8();
                int length = u16();
                String value = utf8(take(length));
                if (entries.putIfAbsent(key, value) != null) {
                    throw invalid("duplicate metadata key");
                }
            }
            return new Metadata(Arrays.copyOfRange(bytes, start, offset), entries);
        }

        private OperationId operationId() {
            long high = u64();
            long low = u64();
            if (high == 0 && low == 0) {
                throw invalid("zero frozen operationId");
            }
            return new OperationId(high, low);
        }

        private Optional<Long> replyRoute() {
            int end = sectionEnd(u16());
            Optional<Long> value = offset == end ? Optional.empty() : Optional.of(nonzeroU64());
            requireOffset(end, "frozen reply route");
            return value;
        }

        private ApplicationPayload applicationPayload() {
            if (u8() != 1) {
                throw invalid("unsupported application payload version");
            }
            int end = sectionEnd(u32());
            String packetName = text8();
            String contentType = text8();
            byte[] payload = take(u32());
            requireOffset(end, "application payload envelope");
            return new ApplicationPayload(packetName, contentType, payload);
        }

        private RoutingId rid() {
            return RoutingId.from(take(u8()));
        }

        private String text8() {
            return utf8(take(u8()));
        }

        private String utf8(byte[] value) {
            try {
                return StandardCharsets.UTF_8
                        .newDecoder()
                        .onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT)
                        .decode(ByteBuffer.wrap(value))
                        .toString();
            } catch (CharacterCodingException failure) {
                throw invalid("invalid UTF-8");
            }
        }

        private long nonzeroU64() {
            long value = u64();
            if (value == 0) {
                throw invalid("expected nonzero u64");
            }
            return value;
        }

        private long u64() {
            require(8);
            long value = ByteBuffer.wrap(bytes, offset, 8).getLong();
            offset += 8;
            return value;
        }

        private int u32() {
            require(4);
            long value = Integer.toUnsignedLong(ByteBuffer.wrap(bytes, offset, 4).getInt());
            offset += 4;
            if (value > Integer.MAX_VALUE) {
                throw invalid("u32 exceeds JVM buffer bound");
            }
            return (int) value;
        }

        private int u16() {
            require(2);
            int value = Short.toUnsignedInt(ByteBuffer.wrap(bytes, offset, 2).getShort());
            offset += 2;
            return value;
        }

        private int u8() {
            require(1);
            return Byte.toUnsignedInt(bytes[offset++]);
        }

        private byte[] take(int length) {
            require(length);
            byte[] value = Arrays.copyOfRange(bytes, offset, offset + length);
            offset += length;
            return value;
        }

        private int sectionEnd(int length) {
            require(length);
            return offset + length;
        }

        private void requireOffset(int expected, String section) {
            if (offset != expected) {
                throw invalid(section + " length mismatch");
            }
        }

        private void require(int length) {
            if (length < 0 || offset > bytes.length - length) {
                throw invalid("truncated frozen record");
            }
        }

        private void end() {
            if (offset != bytes.length) {
                throw invalid("frozen record has trailing bytes");
            }
        }

        private IllegalArgumentException invalid(String message) {
            return new IllegalArgumentException(message);
        }
    }
}
