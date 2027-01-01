package systems.zlink.framework.runtime.internal.service;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Closed codec for the M6B Spot route fence. The codec validates the complete header before the
 * record can enter a Framework-owned Spot mailbox.
 */
public final class ZLinkServiceM6BWireCodec {
    private static final long MAX_U32_VALUE = ServiceWireValidator.BOUNDS.uint32Max;

    public byte[] encodeActorDestroy(long correlation, ActorRouteFence actor) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setActorDestroy(
                                ServiceWireV1.ActorDestroy.newBuilder()
                                        .setCorrelation(correlation)
                                        .setActor(protobufActorRoute(actor)))
                        .build());
    }

    public static ServiceWireV1.ActorRouteFence protobufActorRoute(ActorRouteFence value) {
        return ServiceWireV1.ActorRouteFence.newBuilder()
                .setActorId(value.actor().actorId())
                .setActorObjectGeneration(value.actor().generation())
                .setTargetNodeRid(ByteString.copyFrom(value.actor().nodeRid().toBytes()))
                .setTargetNodeGeneration(value.targetNodeGeneration())
                .setExpectedAuthorityOwnerGeneration(value.authorityOwnerGeneration())
                .setExpectedOwnerLeaseGeneration(value.ownerLeaseGeneration())
                .build();
    }

    public static ActorRouteFence projectActorRoute(ServiceWireV1.ActorRouteFence value) {
        return new ActorRouteFence(
                new ZLinkBackendActorRef(
                        RoutingId.from(value.getTargetNodeRid().toByteArray()),
                        value.getActorId(),
                        value.getActorObjectGeneration()),
                value.getTargetNodeGeneration(),
                value.getExpectedAuthorityOwnerGeneration(),
                value.getExpectedOwnerLeaseGeneration());
    }

    public byte[] encodeBoundSessionBindHeader(BoundSessionBind binding) {
        var transition = ServiceWireV1.BoundSessionBindingTransition.newBuilder();
        if (binding.active()) {
            transition.setCase1(
                    ServiceWireV1.BoundSessionBindingTransition.Case1.newBuilder()
                            .setBindingGeneration(binding.bindingGeneration()));
        } else {
            transition.setCase2(
                    ServiceWireV1.BoundSessionBindingTransition.Case2.newBuilder()
                            .setRetiredBindingGeneration(binding.bindingGeneration()));
        }
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setBoundSessionBind(
                                ServiceWireV1.BoundSessionBind.newBuilder()
                                        .setCorrelation(binding.correlation())
                                        .setActor(protobufActorRoute(binding.actor()))
                                        .setSessionRid(
                                                ByteString.copyFrom(binding.sessionRid().toBytes()))
                                        .setBinding(transition))
                        .build());
    }

    public record BoundSessionBindReply(
            long correlation,
            int terminalResult,
            int failureCode,
            long bindingGeneration,
            long authorityOwnerGeneration,
            String rejectionMessage) {
        public BoundSessionBindReply(
                long correlation,
                int terminalResult,
                int failureCode,
                long bindingGeneration,
                long authorityOwnerGeneration) {
            this(
                    correlation,
                    terminalResult,
                    failureCode,
                    bindingGeneration,
                    authorityOwnerGeneration,
                    "");
        }
    }

    public byte[] encodeBoundSessionBindReply(BoundSessionBindReply reply, boolean active) {
        var tail = ZLinkServiceM6AWireCodec.genericReplyTail();
        if (active && reply.terminalResult() == RequestResult.OK.value()) {
            tail =
                    ServiceWireV1.RequestSpecificTail.newBuilder()
                            .setCase3(
                                    ServiceWireV1.RequestSpecificTail.Case3.newBuilder()
                                            .setBindingGeneration(reply.bindingGeneration())
                                            .setAuthorityOwnerGeneration(
                                                    reply.authorityOwnerGeneration()))
                            .build();
        } else if (active && reply.terminalResult() == RequestResult.REJECTED.value()) {
            tail =
                    ServiceWireV1.RequestSpecificTail.newBuilder()
                            .setCase4(
                                    ServiceWireV1.RequestSpecificTail.Case4.newBuilder()
                                            .setRejectionMessage(reply.rejectionMessage()))
                            .build();
        }
        return ZLinkServiceM6AWireCodec.encodeReplyRecord(
                reply.correlation(),
                reply.terminalResult(),
                reply.failureCode(),
                tail,
                null,
                ByteBuffer.allocate(0),
                bindingOperation(active));
    }

    public BoundSessionBindReply decodeBoundSessionBindReply(byte[] frame, boolean active) {
        return projectBoundSessionBindReply(
                requireNoControlPayload(
                        readControlReply(List.of(frame), bindingOperation(active))));
    }

    public BoundSessionBindReply decodeBoundSessionBindReply(
            List<systems.zlink.contracts.messaging.Message> parts, boolean active) {
        return projectBoundSessionBindReply(
                requireNoControlPayload(
                        ZLinkServiceM6AWireCodec.readReply(
                                ZLinkServiceM6AWireCodec.serviceMessages(parts),
                                bindingOperation(active))));
    }

    private static BoundSessionBindReply projectBoundSessionBindReply(ServiceWireV1.Reply reply) {
        var status = ZLinkServiceM6AWireCodec.replyStatus(reply);
        return new BoundSessionBindReply(
                status.correlation(),
                status.terminalResult(),
                status.failureCode(),
                reply.getTail().getCase3().getBindingGeneration(),
                reply.getTail().getCase3().getAuthorityOwnerGeneration(),
                reply.getTail().getCase4().getRejectionMessage());
    }

    private static int bindingOperation(boolean active) {
        return active
                ? ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_STREAM_BIND_VALUE
                : ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_STREAM_UNBIND_VALUE;
    }

    public BoundSessionBind projectBoundSessionBind(ServiceWireV1.BoundSessionBind value) {
        var transition = value.getBinding();
        boolean active = transition.hasCase1();
        return new BoundSessionBind(
                value.getCorrelation(),
                projectActorRoute(value.getActor()),
                RoutingId.from(value.getSessionRid().toByteArray()),
                active,
                active
                        ? transition.getCase1().getBindingGeneration()
                        : transition.getCase2().getRetiredBindingGeneration());
    }

    public record BoundSessionClose(
            long correlation,
            String actorId,
            long objectGeneration,
            RetiredSessionRouteFence session) {}

    public ZLinkServiceM6AWireCodec.Reply decodeBoundSessionCloseReply(byte[] frame) {
        return decodeBoundSessionCloseReply(List.of(frame));
    }

    public ZLinkServiceM6AWireCodec.Reply decodeBoundSessionCloseReply(List<byte[]> parts) {
        return ZLinkServiceM6AWireCodec.replyStatus(
                requireNoControlPayload(
                        readControlReply(
                                parts,
                                ServiceWireV1.MeshOperationKind
                                        .MESH_OPERATION_KIND_STREAM_CLOSE_VALUE)));
    }

    public byte[] encodeBoundSessionClose(BoundSessionClose close) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setBoundSessionClose(
                                ServiceWireV1.BoundSessionClose.newBuilder()
                                        .setCorrelation(close.correlation())
                                        .setActorId(close.actorId())
                                        .setActorObjectGeneration(close.objectGeneration())
                                        .setSession(protobufRetiredSession(close.session())))
                        .build());
    }

    public BoundSessionClose projectBoundSessionClose(ServiceWireV1.BoundSessionClose close) {
        return new BoundSessionClose(
                close.getCorrelation(),
                close.getActorId(),
                close.getActorObjectGeneration(),
                projectRetiredSession(close.getSession()));
    }

    public record BoundSessionUnbound(
            String actorId, long objectGeneration, RetiredSessionRouteFence session) {}

    public byte[] encodeBoundSessionUnbound(BoundSessionUnbound unbound) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setBoundSessionUnbound(
                                ServiceWireV1.BoundSessionUnbound.newBuilder()
                                        .setActorId(unbound.actorId())
                                        .setActorObjectGeneration(unbound.objectGeneration())
                                        .setSession(protobufRetiredSession(unbound.session())))
                        .build());
    }

    public BoundSessionUnbound projectBoundSessionUnbound(
            ServiceWireV1.BoundSessionUnbound unbound) {
        return new BoundSessionUnbound(
                unbound.getActorId(),
                unbound.getActorObjectGeneration(),
                projectRetiredSession(unbound.getSession()));
    }

    public byte[] encodeBoundSessionReplaced(BoundSessionReplaced replacement) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setBoundSessionReplaced(
                                ServiceWireV1.BoundSessionReplaced.newBuilder()
                                        .setActorAuthority(
                                                protobufActorRoute(replacement.actorAuthority()))
                                        .setRetiredSession(
                                                protobufRetiredSession(
                                                        replacement.retiredSession())))
                        .build());
    }

    public BoundSessionReplaced projectBoundSessionReplaced(
            ServiceWireV1.BoundSessionReplaced value) {
        return new BoundSessionReplaced(
                projectActorRoute(value.getActorAuthority()),
                projectRetiredSession(value.getRetiredSession()));
    }

    private static ServiceWireV1.RetiredBoundSessionRouteFence protobufRetiredSession(
            RetiredSessionRouteFence session) {
        return ServiceWireV1.RetiredBoundSessionRouteFence.newBuilder()
                .setSessionOwnerNodeRid(
                        ByteString.copyFrom(session.sessionOwnerNodeRid().toBytes()))
                .setSessionOwnerNodeGeneration(session.sessionOwnerNodeGeneration())
                .setSessionOwnerId(session.sessionOwnerId())
                .setSessionOwnerLeaseGeneration(session.sessionOwnerLeaseGeneration())
                .setSessionRid(ByteString.copyFrom(session.sessionRid().toBytes()))
                .setRetiredBindingGeneration(session.retiredBindingGeneration())
                .build();
    }

    private static RetiredSessionRouteFence projectRetiredSession(
            ServiceWireV1.RetiredBoundSessionRouteFence value) {
        return new RetiredSessionRouteFence(
                RoutingId.from(value.getSessionOwnerNodeRid().toByteArray()),
                value.getSessionOwnerNodeGeneration(),
                value.getSessionOwnerId(),
                value.getSessionOwnerLeaseGeneration(),
                RoutingId.from(value.getSessionRid().toByteArray()),
                value.getRetiredBindingGeneration());
    }

    public byte[] encodeUserSpotCreateHeader(UserSpotCreate message) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setUserSpotCreate(
                                ServiceWireV1.UserSpotCreate.newBuilder()
                                        .setCorrelation(message.correlation())
                                        .setOperation(
                                                protobufOperation(
                                                        message.operationHigh(),
                                                        message.operationLow()))
                                        .setSourceNodeRid(
                                                ByteString.copyFrom(
                                                        message.sourceNodeRid().toBytes()))
                                        .setSourceNodeGeneration(message.sourceNodeGeneration())
                                        .setSpotId(message.spotId())
                                        .setStableType(message.stableType())
                                        .setDeadlineUnixMs(message.deadlineUnixMs())
                                        .setTargetNodeRid(
                                                ByteString.copyFrom(
                                                        message.targetNodeRid().toBytes()))
                                        .setTargetNodeGeneration(message.targetNodeGeneration())
                                        .setPayloadDescriptor(message.payload().descriptor()))
                        .build(),
                message.payload().payloadForCodec());
    }

    public UserSpotCreate projectUserSpotCreate(
            ServiceWireV1.UserSpotCreate value, ByteBuffer payload) {
        return new UserSpotCreate(
                value.getCorrelation(),
                value.getOperation().getHigh(),
                value.getOperation().getLow(),
                RoutingId.from(value.getSourceNodeRid().toByteArray()),
                value.getSourceNodeGeneration(),
                value.getSpotId(),
                value.getStableType(),
                RoutingId.from(value.getTargetNodeRid().toByteArray()),
                value.getTargetNodeGeneration(),
                ZLinkRouteMeshApplicationWire.application(value.getPayloadDescriptor(), payload),
                value.getDeadlineUnixMs());
    }

    public byte[] encodeActorCreateHeader(ActorCreate message) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setActorCreate(
                                ServiceWireV1.ActorCreate.newBuilder()
                                        .setCorrelation(message.correlation())
                                        .setOperation(
                                                protobufOperation(
                                                        message.operationHigh(),
                                                        message.operationLow()))
                                        .setSourceNodeRid(
                                                ByteString.copyFrom(
                                                        message.sourceNodeRid().toBytes()))
                                        .setSourceNodeGeneration(message.sourceNodeGeneration())
                                        .setActorId(message.actorId())
                                        .setStableType(message.stableType())
                                        .setDeadlineUnixMs(message.deadlineUnixMs())
                                        .setTargetNodeRid(
                                                ByteString.copyFrom(
                                                        message.targetNodeRid().toBytes()))
                                        .setTargetNodeGeneration(message.targetNodeGeneration())
                                        .setPayloadDescriptor(message.payload().descriptor()))
                        .build(),
                message.payload().payloadForCodec());
    }

    public ActorCreate projectActorCreate(ServiceWireV1.ActorCreate value, ByteBuffer payload) {
        return new ActorCreate(
                value.getCorrelation(),
                value.getOperation().getHigh(),
                value.getOperation().getLow(),
                RoutingId.from(value.getSourceNodeRid().toByteArray()),
                value.getSourceNodeGeneration(),
                value.getActorId(),
                value.getStableType(),
                RoutingId.from(value.getTargetNodeRid().toByteArray()),
                value.getTargetNodeGeneration(),
                ZLinkRouteMeshApplicationWire.application(value.getPayloadDescriptor(), payload),
                value.getDeadlineUnixMs());
    }

    public byte[] encodeUserSpotCloseHeader(UserSpotClose message) {
        var target = message.target();
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setUserSpotClose(
                                ServiceWireV1.UserSpotClose.newBuilder()
                                        .setCorrelation(message.correlation())
                                        .setOperation(
                                                protobufOperation(
                                                        message.operationHigh(),
                                                        message.operationLow()))
                                        .setSourceNodeRid(
                                                ByteString.copyFrom(
                                                        message.sourceNodeRid().toBytes()))
                                        .setSourceNodeGeneration(message.sourceNodeGeneration())
                                        .setTarget(
                                                ServiceWireV1.UserSpotCloseFenceV1.newBuilder()
                                                        .setSpotId(target.spotId())
                                                        .setSpotObjectGeneration(
                                                                target.objectGeneration())
                                                        .setTargetNodeRid(
                                                                ByteString.copyFrom(
                                                                        target.targetNodeRid()
                                                                                .toBytes()))
                                                        .setTargetNodeGeneration(
                                                                target.targetNodeGeneration())
                                                        .setExpectedAuthorityOwnerGeneration(
                                                                target.authorityOwnerGeneration())
                                                        .setExpectedStoreVersion(
                                                                target.storeVersion()))
                                        .setDeadlineUnixMs(message.deadlineUnixMs()))
                        .build());
    }

    public UserSpotClose projectUserSpotClose(ServiceWireV1.UserSpotClose value) {
        var target = value.getTarget();
        return new UserSpotClose(
                value.getCorrelation(),
                value.getOperation().getHigh(),
                value.getOperation().getLow(),
                RoutingId.from(value.getSourceNodeRid().toByteArray()),
                value.getSourceNodeGeneration(),
                new UserSpotCloseFence(
                        target.getSpotId(),
                        target.getSpotObjectGeneration(),
                        RoutingId.from(target.getTargetNodeRid().toByteArray()),
                        target.getTargetNodeGeneration(),
                        target.getExpectedAuthorityOwnerGeneration(),
                        target.getExpectedStoreVersion()),
                value.getDeadlineUnixMs());
    }

    private static ServiceWireV1.OperationId protobufOperation(long high, long low) {
        return ServiceWireV1.OperationId.newBuilder().setHigh(high).setLow(low).build();
    }

    public byte[] encodeUserSpotCreateReply(
            long correlation, int terminalResult, int failureCode, UserSpotCreateTerminal success) {
        return encodeUserSpotCreateReply(correlation, terminalResult, failureCode, success, null)
                .getFirst();
    }

    public List<byte[]> encodeUserSpotCreateReply(
            long correlation,
            int terminalResult,
            int failureCode,
            UserSpotCreateTerminal success,
            ZLinkServiceM6AWireCodec.ApplicationPayload application) {
        var tail =
                success == null
                        ? ZLinkServiceM6AWireCodec.genericReplyTail()
                        : ServiceWireV1.RequestSpecificTail.newBuilder()
                                .setCase5(
                                        ServiceWireV1.RequestSpecificTail.Case5.newBuilder()
                                                .setCreateResult(success.result().wireValue)
                                                .setSpotId(success.spotId())
                                                .setSpotObjectGeneration(
                                                        success.objectGeneration()))
                                .build();
        return encodeControlReply(
                correlation,
                terminalResult,
                failureCode,
                tail,
                application,
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_USER_SPOT_CREATE_VALUE);
    }

    public UserSpotCreateReply decodeUserSpotCreateReply(List<byte[]> frames) {
        var reply =
                readControlReply(
                        frames,
                        ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_USER_SPOT_CREATE_VALUE);
        var status = ZLinkServiceM6AWireCodec.replyStatus(reply);
        var tail = reply.getTail();
        UserSpotCreateTerminal creation = null;
        if (tail.hasCase5()) {
            var value = tail.getCase5();
            creation =
                    new UserSpotCreateTerminal(
                            UserSpotCreateResult.fromWire(value.getCreateResult()),
                            value.getSpotId(),
                            value.getSpotObjectGeneration());
        }
        return new UserSpotCreateReply(
                status.correlation(),
                status.terminalResult(),
                status.failureCode(),
                creation,
                projectControlReplyApplication(reply, frames));
    }

    public List<byte[]> encodeActorCreateReply(long correlation, ActorCreationTerminal terminal) {
        var tail =
                terminal.creation() == null
                        ? ZLinkServiceM6AWireCodec.genericReplyTail()
                        : ServiceWireV1.RequestSpecificTail.newBuilder()
                                .setCase7(
                                        ServiceWireV1.RequestSpecificTail.Case7.newBuilder()
                                                .setCreation(protobufCreation(terminal.creation())))
                                .build();
        return encodeControlReply(
                correlation,
                terminal.terminalResult(),
                terminal.failureCode(),
                tail,
                terminal.applicationPayload(),
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_CREATE_VALUE);
    }

    public ActorCreateReply decodeActorCreateReply(
            List<byte[]> frames, String meshName, RoutingId nodeRid) {
        var reply =
                readControlReply(
                        frames,
                        ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_CREATE_VALUE);
        var status = ZLinkServiceM6AWireCodec.replyStatus(reply);
        var tail = reply.getTail();
        var creation =
                tail.hasCase7()
                        ? projectCreation(tail.getCase7().getCreation(), meshName, nodeRid)
                        : null;
        var application = projectControlReplyApplication(reply, frames);
        return new ActorCreateReply(
                status.correlation(),
                new ActorCreationTerminal(
                        status.terminalResult(), status.failureCode(), creation, application));
    }

    private static List<byte[]> encodeControlReply(
            long correlation,
            int terminal,
            int failure,
            ServiceWireV1.RequestSpecificTail tail,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            int operationKind) {
        if (payload == null) {
            return List.of(
                    ZLinkServiceM6AWireCodec.encodeReplyRecord(
                            correlation,
                            terminal,
                            failure,
                            tail,
                            null,
                            ByteBuffer.allocate(0),
                            operationKind));
        }

        return List.of(
                ZLinkServiceM6AWireCodec.encodeReplyRecord(
                        correlation,
                        terminal,
                        failure,
                        tail,
                        payload.descriptor(),
                        payload.payloadForCodec(),
                        operationKind));
    }

    private static ServiceWireV1.Reply requireNoControlPayload(ServiceWireV1.Reply reply) {
        if (reply.hasPayloadDescriptor())
            throw protocol("control reply cannot carry application payload");
        return reply;
    }

    private static ServiceWireV1.Reply readControlReply(List<byte[]> frames, int operationKind) {
        return ZLinkServiceM6AWireCodec.readReply(
                ZLinkServiceM6AWireCodec.serviceBytes(frames), operationKind);
    }

    private static ZLinkServiceM6AWireCodec.ApplicationPayload projectControlReplyApplication(
            ServiceWireV1.Reply reply, List<byte[]> frames) {
        if (!reply.hasPayloadDescriptor()) return null;
        var descriptor = reply.getPayloadDescriptor();
        return new ZLinkServiceM6AWireCodec.ApplicationPayload(
                descriptor.getPacketName(),
                descriptor.getContentType(),
                ZLinkServiceM6AWireCodec.serviceBytes(frames).payload());
    }

    public byte[] encodeCreationOperationTerminal(ActorCreationTerminal terminal) {
        var value =
                ServiceWireV1.CreationOperationTerminalV2.newBuilder()
                        .setTerminalResult(
                                ZLinkServiceM6AWireCodec.protobufTerminal(
                                        terminal.terminalResult()));
        if (terminal.failureCode() != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
            value.setFailureCodeValue(terminal.failureCode());
        }
        if (terminal.creation() != null) value.setCreation(protobufCreation(terminal.creation()));
        var payload = terminal.applicationPayload();
        if (payload != null) {
            value.setPayloadDescriptor(payload.descriptor());
            value.setPayload(ByteString.copyFrom(payload.payloadForCodec()));
        }
        var built = value.build();
        validateCreationOperationTerminal(built);
        return built.toByteArray();
    }

    public ActorCreationTerminal decodeCreationOperationTerminal(
            byte[] envelope, String targetMeshName, RoutingId targetNodeRid) {
        ServiceWireV1.CreationOperationTerminalV2 terminal;
        try {
            terminal = ServiceWireV1.CreationOperationTerminalV2.parseFrom(envelope);
            validateCreationOperationTerminal(terminal);
        } catch (InvalidProtocolBufferException | IllegalArgumentException failure) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    "Stored creation operation terminal could not be decoded",
                    failure);
        }
        var application =
                terminal.hasPayload()
                        ? ZLinkRouteMeshApplicationWire.application(
                                terminal.getPayloadDescriptor(),
                                terminal.getPayload().asReadOnlyByteBuffer())
                        : null;
        return new ActorCreationTerminal(
                ZLinkServiceM6AWireCodec.terminalResult(terminal.getTerminalResult()),
                terminal.getFailureCodeValue(),
                terminal.hasCreation()
                        ? projectCreation(terminal.getCreation(), targetMeshName, targetNodeRid)
                        : null,
                application);
    }

    private static void validateCreationOperationTerminal(
            ServiceWireV1.CreationOperationTerminalV2 value) {
        var error = ServiceWireValidator.validate(value);
        if (error != null) {
            throw protocol(
                    "invalid creation operation terminal " + error.rule() + " at " + error.field());
        }
    }

    private static ServiceWireV1.ActorCreateTerminal protobufCreation(
            ActorCreateTerminal terminal) {
        var value = ServiceWireV1.ActorCreateTerminal.newBuilder();
        var actor = terminal.actor();
        return switch (terminal.result()) {
            case EXISTING ->
                    value.setCase1(
                                    ServiceWireV1.ActorCreateTerminal.Case1.newBuilder()
                                            .setActorId(actor.actorId())
                                            .setActorObjectGeneration(actor.objectGeneration()))
                            .build();
            case CREATED ->
                    value.setCase2(
                                    ServiceWireV1.ActorCreateTerminal.Case2.newBuilder()
                                            .setActorId(actor.actorId())
                                            .setActorObjectGeneration(actor.objectGeneration()))
                            .build();
            case REJECTED ->
                    value.setCase3(
                                    ServiceWireV1.ActorCreateTerminal.Case3.newBuilder()
                                            .setActorId(actor.actorId())
                                            .setActorObjectGeneration(actor.objectGeneration()))
                            .build();
        };
    }

    private static ActorCreateTerminal projectCreation(
            ServiceWireV1.ActorCreateTerminal terminal, String meshName, RoutingId nodeRid) {
        if (meshName == null || nodeRid == null) {
            throw protocol("Actor create terminal target route is required");
        }
        if (terminal.hasCase3()) {
            var rejected = terminal.getCase3();
            return new ActorCreateTerminal(
                    ActorCreateResult.REJECTED,
                    new ActorRef(
                            rejected.getActorId(),
                            rejected.getActorObjectGeneration(),
                            meshName,
                            nodeRid));
        }
        if (terminal.hasCase1()) {
            var existing = terminal.getCase1();
            return new ActorCreateTerminal(
                    ActorCreateResult.EXISTING,
                    new ActorRef(
                            existing.getActorId(),
                            existing.getActorObjectGeneration(),
                            meshName,
                            nodeRid));
        }
        var created = terminal.getCase2();
        return new ActorCreateTerminal(
                ActorCreateResult.CREATED,
                new ActorRef(
                        created.getActorId(),
                        created.getActorObjectGeneration(),
                        meshName,
                        nodeRid));
    }

    public byte[] encodeUserSpotCloseReply(
            long correlation, int terminalResult, int failureCode, Boolean closed) {
        var tail =
                closed == null
                        ? ZLinkServiceM6AWireCodec.genericReplyTail()
                        : ServiceWireV1.RequestSpecificTail.newBuilder()
                                .setCase6(
                                        ServiceWireV1.RequestSpecificTail.Case6.newBuilder()
                                                .setClosed(closed))
                                .build();
        return ZLinkServiceM6AWireCodec.encodeReplyRecord(
                correlation,
                terminalResult,
                failureCode,
                tail,
                null,
                ByteBuffer.allocate(0),
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_USER_SPOT_CLOSE_VALUE);
    }

    public UserSpotCloseReply decodeUserSpotCloseReply(byte[] frame) {
        return decodeUserSpotCloseReply(List.of(frame));
    }

    public UserSpotCloseReply decodeUserSpotCloseReply(List<byte[]> parts) {
        var reply =
                requireNoControlPayload(
                        readControlReply(
                                parts,
                                ServiceWireV1.MeshOperationKind
                                        .MESH_OPERATION_KIND_USER_SPOT_CLOSE_VALUE));
        var status = ZLinkServiceM6AWireCodec.replyStatus(reply);
        return new UserSpotCloseReply(
                status.correlation(),
                status.terminalResult(),
                status.failureCode(),
                reply.getTail().hasCase6() ? reply.getTail().getCase6().getClosed() : null);
    }

    public byte[] encodeSessionRelocationRoute(SessionRelocationRoute route) {
        var update = ServiceWireV1.SessionRelocationRouteUpdate.newBuilder();
        if (route.action() == SessionRelocationRouteAction.COMMIT) {
            update.setCase1(
                    ServiceWireV1.SessionRelocationRouteUpdate.Case1.newBuilder()
                            .setPreviousAuthorityOwnerGeneration(
                                    route.previousAuthorityOwnerGeneration())
                            .setTargetAuthorityOwnerGeneration(
                                    route.currentAuthorityOwnerGeneration())
                            .setTargetNodeRid(ByteString.copyFrom(route.targetNodeRid().toBytes()))
                            .setTargetNodeGeneration(route.targetNodeGeneration())
                            .setTargetOwnerLeaseGeneration(route.targetOwnerLeaseGeneration()));
        } else {
            update.setCase2(
                    ServiceWireV1.SessionRelocationRouteUpdate.Case2.newBuilder()
                            .setCurrentAuthorityOwnerGeneration(
                                    route.currentAuthorityOwnerGeneration()));
        }
        var session = route.session();
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setSessionRelocationRoute(
                                ServiceWireV1.SessionRelocationRoute.newBuilder()
                                        .setRelocation(protobufRelocationId(route.relocation()))
                                        .setCoordinator(protobufCoordinator(route.coordinator()))
                                        .setSenderRole(route.senderRole().wireValue)
                                        .setActorId(route.actor().actorId())
                                        .setActorObjectGeneration(route.actor().generation())
                                        .setSessionOwnerNodeRid(
                                                ByteString.copyFrom(session.nodeRid().toBytes()))
                                        .setSessionOwnerNodeGeneration(session.nodeGeneration())
                                        .setSessionOwnerId(session.ownerId())
                                        .setSessionOwnerLeaseGeneration(
                                                session.ownerLeaseGeneration())
                                        .setSessionRid(
                                                ByteString.copyFrom(session.sessionRid().toBytes()))
                                        .setBindingGeneration(session.bindingGeneration())
                                        .setRoute(update))
                        .build());
    }

    public SessionRelocationRoute projectSessionRelocationRoute(
            ServiceWireV1.SessionRelocationRoute value) {
        var route = value.getRoute();
        var commit = route.getCase1();
        var session =
                projectSessionOwnerFence(
                        value.getSessionOwnerNodeRid(),
                        value.getSessionOwnerNodeGeneration(),
                        value.getSessionOwnerId(),
                        value.getSessionOwnerLeaseGeneration(),
                        value.getSessionRid(),
                        value.getBindingGeneration());
        return new SessionRelocationRoute(
                projectRelocationId(value.getRelocation()),
                projectCoordinator(value.getCoordinator()),
                RelocationRole.fromWire(value.getSenderRole()),
                new ActorIdentity(value.getActorId(), value.getActorObjectGeneration()),
                session,
                route.hasCase1()
                        ? SessionRelocationRouteAction.COMMIT
                        : SessionRelocationRouteAction.ABORT,
                commit.getPreviousAuthorityOwnerGeneration(),
                route.hasCase1()
                        ? commit.getTargetAuthorityOwnerGeneration()
                        : route.getCase2().getCurrentAuthorityOwnerGeneration(),
                route.hasCase1() ? RoutingId.from(commit.getTargetNodeRid().toByteArray()) : null,
                commit.getTargetNodeGeneration(),
                commit.getTargetOwnerLeaseGeneration());
    }

    public byte[] encodeActorLeft(ActorLeft left) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setActorLeft(
                                ServiceWireV1.ActorLeft.newBuilder()
                                        .setActorId(left.actor().actorId())
                                        .setActorObjectGeneration(left.actor().generation())
                                        .setPreviousMembershipSpotId(left.previousSpotId())
                                        .setPreviousMembershipSpotObjectGeneration(
                                                left.previousSpotGeneration())
                                        .setCurrentAuthorityOwnerGeneration(
                                                left.currentAuthorityOwnerGeneration()))
                        .build());
    }

    public ActorLeft projectActorLeft(ServiceWireV1.ActorLeft left) {
        return new ActorLeft(
                new ActorIdentity(left.getActorId(), left.getActorObjectGeneration()),
                left.getPreviousMembershipSpotId(),
                left.getPreviousMembershipSpotObjectGeneration(),
                left.getCurrentAuthorityOwnerGeneration());
    }

    public byte[] encodeSessionRelocationSeal(SessionRelocationSeal seal) {
        var session = seal.session();
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setSessionRelocationSeal(
                                ServiceWireV1.SessionRelocationSeal.newBuilder()
                                        .setRelocation(protobufRelocationId(seal.relocation()))
                                        .setCoordinator(protobufCoordinator(seal.coordinator()))
                                        .setSenderRole(seal.senderRole().wireValue)
                                        .setActor(protobufActorRoute(seal.actor()))
                                        .setSessionOwnerNodeRid(
                                                ByteString.copyFrom(session.nodeRid().toBytes()))
                                        .setSessionOwnerNodeGeneration(session.nodeGeneration())
                                        .setSessionOwnerId(session.ownerId())
                                        .setSessionOwnerLeaseGeneration(
                                                session.ownerLeaseGeneration())
                                        .setSessionRid(
                                                ByteString.copyFrom(session.sessionRid().toBytes()))
                                        .setBindingGeneration(session.bindingGeneration())
                                        .setTargetNodeRid(
                                                ByteString.copyFrom(seal.targetNodeRid().toBytes()))
                                        .setTargetNodeGeneration(seal.targetNodeGeneration()))
                        .build());
    }

    public SessionRelocationSeal projectSessionRelocationSeal(
            ServiceWireV1.SessionRelocationSeal value) {
        return new SessionRelocationSeal(
                projectRelocationId(value.getRelocation()),
                projectCoordinator(value.getCoordinator()),
                RelocationRole.fromWire(value.getSenderRole()),
                projectActorRoute(value.getActor()),
                projectSessionOwnerFence(
                        value.getSessionOwnerNodeRid(),
                        value.getSessionOwnerNodeGeneration(),
                        value.getSessionOwnerId(),
                        value.getSessionOwnerLeaseGeneration(),
                        value.getSessionRid(),
                        value.getBindingGeneration()),
                RoutingId.from(value.getTargetNodeRid().toByteArray()),
                value.getTargetNodeGeneration());
    }

    public byte[] encodeSessionRelocationSealed(SessionRelocationSealed sealed) {
        var session = sealed.session();
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setSessionRelocationSealed(
                                ServiceWireV1.SessionRelocationSealed.newBuilder()
                                        .setRelocation(protobufRelocationId(sealed.relocation()))
                                        .setCoordinator(protobufCoordinator(sealed.coordinator()))
                                        .setActor(protobufActorRoute(sealed.actor()))
                                        .setSessionOwnerNodeRid(
                                                ByteString.copyFrom(session.nodeRid().toBytes()))
                                        .setSessionOwnerNodeGeneration(session.nodeGeneration())
                                        .setSessionOwnerId(session.ownerId())
                                        .setSessionOwnerLeaseGeneration(
                                                session.ownerLeaseGeneration())
                                        .setSessionRid(
                                                ByteString.copyFrom(session.sessionRid().toBytes()))
                                        .setBindingGeneration(session.bindingGeneration())
                                        .setSealResult(sealed.result()))
                        .build());
    }

    public SessionRelocationSealed projectSessionRelocationSealed(
            ServiceWireV1.SessionRelocationSealed value) {
        return new SessionRelocationSealed(
                projectRelocationId(value.getRelocation()),
                projectCoordinator(value.getCoordinator()),
                projectActorRoute(value.getActor()),
                projectSessionOwnerFence(
                        value.getSessionOwnerNodeRid(),
                        value.getSessionOwnerNodeGeneration(),
                        value.getSessionOwnerId(),
                        value.getSessionOwnerLeaseGeneration(),
                        value.getSessionRid(),
                        value.getBindingGeneration()),
                value.getSealResult());
    }

    public enum RelocationRole {
        SOURCE(ServiceWireV1.RelocationRole.RELOCATION_ROLE_SOURCE),
        TARGET(ServiceWireV1.RelocationRole.RELOCATION_ROLE_TARGET),
        COORDINATOR(ServiceWireV1.RelocationRole.RELOCATION_ROLE_COORDINATOR);
        private final ServiceWireV1.RelocationRole wireValue;

        RelocationRole(ServiceWireV1.RelocationRole wireValue) {
            this.wireValue = wireValue;
        }

        private static RelocationRole fromWire(ServiceWireV1.RelocationRole value) {
            return switch (value) {
                case RELOCATION_ROLE_SOURCE -> SOURCE;
                case RELOCATION_ROLE_TARGET -> TARGET;
                case RELOCATION_ROLE_COORDINATOR -> COORDINATOR;
                default -> throw protocol("unknown relocation role");
            };
        }
    }

    public enum SessionRelocationRouteAction {
        COMMIT,
        ABORT
    }

    public record RelocationIdentity(long high, long low) {
        public RelocationIdentity {
            if (high == 0 && low == 0) throw protocol("relocation id is zero");
        }
    }

    public record RelocationCoordinatorFence(
            String ownerId,
            long leaseGeneration,
            RoutingId nodeRid,
            long nodeGeneration,
            String expectedAuthorityStoreVersion) {
        public RelocationCoordinatorFence {
            Objects.requireNonNull(ownerId, "ownerId");
            Objects.requireNonNull(nodeRid, "nodeRid");
            Objects.requireNonNull(expectedAuthorityStoreVersion, "expectedAuthorityStoreVersion");
            if (leaseGeneration <= 0 || nodeGeneration == 0) {
                throw protocol("coordinator generations must be nonzero");
            }
        }
    }

    public record SessionOwnerFence(
            RoutingId nodeRid,
            long nodeGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            RoutingId sessionRid,
            long bindingGeneration) {
        public SessionOwnerFence {
            Objects.requireNonNull(nodeRid, "nodeRid");
            Objects.requireNonNull(ownerId, "ownerId");
            Objects.requireNonNull(sessionRid, "sessionRid");
            if (nodeGeneration == 0 || ownerLeaseGeneration <= 0 || bindingGeneration == 0) {
                throw protocol("Session owner generations must be nonzero");
            }
        }
    }

    /**
     * Command 42. The relocation source asks the Session owner to seal this binding's ingress
     * boundary. `commandRules` in the service wire schema fixes senderRole to `source` and the
     * phase to `preparing`.
     */
    public record SessionRelocationSeal(
            RelocationIdentity relocation,
            RelocationCoordinatorFence coordinator,
            RelocationRole senderRole,
            ActorRouteFence actor,
            SessionOwnerFence session,
            RoutingId targetNodeRid,
            long targetNodeGeneration) {
        public SessionRelocationSeal {
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            if (targetNodeGeneration == 0)
                throw protocol("Relocation target generation is required");
            Objects.requireNonNull(relocation, "relocation");
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(senderRole, "senderRole");
            Objects.requireNonNull(actor, "actor");
            Objects.requireNonNull(session, "session");
            if (senderRole != RelocationRole.SOURCE) {
                throw protocol("Session relocation seal sender is invalid");
            }
        }
    }

    /**
     * Command 43. Echoes the command 42 relocation, coordinator, Actor and Session fences and
     * carries the Session owner's seal result (Session-Actor binding §8.2·§8.3).
     */
    public record SessionRelocationSealed(
            RelocationIdentity relocation,
            RelocationCoordinatorFence coordinator,
            ActorRouteFence actor,
            SessionOwnerFence session,
            ServiceWireV1.SessionSealResult result) {
        public SessionRelocationSealed {
            Objects.requireNonNull(relocation, "relocation");
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(actor, "actor");
            Objects.requireNonNull(session, "session");
            if (result != ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED
                    && result
                            != ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT) {
                throw protocol("invalid Session relocation seal result");
            }
        }

        /** Builds the reply to {@code seal} with the given result. */
        public static SessionRelocationSealed replyTo(
                SessionRelocationSeal seal, ServiceWireV1.SessionSealResult result) {
            return new SessionRelocationSealed(
                    seal.relocation(), seal.coordinator(), seal.actor(), seal.session(), result);
        }

        /** True when the Session owner sealed the binding; false for bindingAbsent. */
        public boolean sealed() {
            return result == ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED;
        }

        /** True when this ACK echoes the seal it answers, field for field. */
        public boolean echoes(SessionRelocationSeal seal) {
            return seal != null
                    && relocation.equals(seal.relocation())
                    && coordinator.equals(seal.coordinator())
                    && actor.equals(seal.actor())
                    && session.equals(seal.session());
        }
    }

    public record SessionRelocationRoute(
            RelocationIdentity relocation,
            RelocationCoordinatorFence coordinator,
            RelocationRole senderRole,
            ActorIdentity actor,
            SessionOwnerFence session,
            SessionRelocationRouteAction action,
            long previousAuthorityOwnerGeneration,
            long currentAuthorityOwnerGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long targetOwnerLeaseGeneration) {
        public SessionRelocationRoute {
            Objects.requireNonNull(relocation, "relocation");
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(senderRole, "senderRole");
            Objects.requireNonNull(actor, "actor");
            Objects.requireNonNull(session, "session");
            Objects.requireNonNull(action, "action");
            if (currentAuthorityOwnerGeneration <= 0) {
                throw protocol("route update generations are invalid");
            }
            if (action == SessionRelocationRouteAction.COMMIT) {
                if (senderRole != RelocationRole.TARGET) {
                    throw protocol("route commit sender must be target");
                }
                Objects.requireNonNull(targetNodeRid, "targetNodeRid");
                if (previousAuthorityOwnerGeneration <= 0
                        || currentAuthorityOwnerGeneration <= previousAuthorityOwnerGeneration
                        || targetNodeGeneration == 0
                        || targetOwnerLeaseGeneration <= 0) {
                    throw protocol("commit route update is invalid");
                }
            } else {
                if (senderRole != RelocationRole.SOURCE) {
                    throw protocol("route abort sender must be source");
                }
                if (previousAuthorityOwnerGeneration != 0
                        || targetNodeRid != null
                        || targetNodeGeneration != 0
                        || targetOwnerLeaseGeneration != 0) {
                    throw protocol("abort route update contains commit fields");
                }
            }
        }
    }

    public record SpotRouteFence(
            String spotId,
            long spotGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        public SpotRouteFence {
            Objects.requireNonNull(spotId, "spotId");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            if (spotGeneration <= 0
                    || targetNodeGeneration == 0
                    || authorityOwnerGeneration <= 0
                    || ownerLeaseGeneration <= 0) {
                throw protocol("Spot route fence generations must be nonzero");
            }
        }
    }

    public record SpotMessage(
            boolean request,
            Long correlation,
            long operationHigh,
            long operationLow,
            int messageFollowHopCount,
            String sourceSpotId,
            SpotRouteFence target) {
        public SpotMessage(
                boolean request, Long correlation, String sourceSpotId, SpotRouteFence target) {
            this(request, correlation, 1, 1, 0, sourceSpotId, target);
        }

        public SpotMessage withAuthorityOwnerGeneration(long generation) {
            return new SpotMessage(
                    request,
                    correlation,
                    operationHigh,
                    operationLow,
                    messageFollowHopCount,
                    sourceSpotId,
                    new SpotRouteFence(
                            target.spotId(),
                            target.spotGeneration(),
                            target.targetNodeRid(),
                            target.targetNodeGeneration(),
                            generation,
                            target.ownerLeaseGeneration()));
        }
    }

    public record ActorRouteFence(
            ZLinkBackendActorRef actor,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        public ActorRouteFence {
            Objects.requireNonNull(actor, "actor");
            if (actor.generation() <= 0
                    || targetNodeGeneration == 0
                    || authorityOwnerGeneration <= 0
                    || ownerLeaseGeneration <= 0) {
                throw protocol("Actor route fence generations must be nonzero");
            }
        }
    }

    /** Relays keep the wire value. Only a receiving host samples its own clocks. */
    public record ActorDeadline(long unixMs, long receivedMs, long receivedNanos) {
        public ActorDeadline {
            if (unixMs <= 0) throw new IllegalArgumentException("Invalid Actor request deadline");
        }

        public static ActorDeadline after(Duration timeout) {
            return new ActorDeadline(System.currentTimeMillis() + timeout.toMillis(), 0, 0);
        }

        public static ActorDeadline received(long unixMs) {
            return new ActorDeadline(unixMs, System.currentTimeMillis(), System.nanoTime());
        }
    }

    public record ActorMessage(
            boolean request,
            Long correlation,
            long operationHigh,
            long operationLow,
            int messageFollowHopCount,
            ActorIdentity sourceActor,
            ActorRouteFence target,
            BoundSessionTail boundSession,
            ActorDeadline deadline) {
        public ActorMessage {
            if (deadline != null && !request)
                throw new IllegalArgumentException("Invalid Actor request deadline");
        }

        public ActorMessage(
                boolean request,
                Long correlation,
                long operationHigh,
                long operationLow,
                int messageFollowHopCount,
                ActorIdentity sourceActor,
                ActorRouteFence target,
                BoundSessionTail boundSession) {
            this(
                    request,
                    correlation,
                    operationHigh,
                    operationLow,
                    messageFollowHopCount,
                    sourceActor,
                    target,
                    boundSession,
                    null);
        }

        public ActorMessage(
                boolean request,
                Long correlation,
                long operationHigh,
                long operationLow,
                int messageFollowHopCount,
                ActorIdentity sourceActor,
                ActorRouteFence target) {
            this(
                    request,
                    correlation,
                    operationHigh,
                    operationLow,
                    messageFollowHopCount,
                    sourceActor,
                    target,
                    null);
        }

        public ActorMessage(
                boolean request,
                Long correlation,
                ActorIdentity sourceActor,
                ActorRouteFence target) {
            this(request, correlation, 1, 1, 0, sourceActor, target, null);
        }

        public ActorMessage(
                boolean request,
                Long correlation,
                ActorIdentity sourceActor,
                ActorRouteFence target,
                BoundSessionTail boundSession) {
            this(request, correlation, 1, 1, 0, sourceActor, target, boundSession);
        }

        public ActorMessage withAuthorityOwnerGeneration(long generation) {
            return new ActorMessage(
                    request,
                    correlation,
                    operationHigh,
                    operationLow,
                    messageFollowHopCount,
                    sourceActor,
                    new ActorRouteFence(
                            target.actor(),
                            target.targetNodeGeneration(),
                            generation,
                            target.ownerLeaseGeneration()),
                    boundSession,
                    deadline);
        }
    }

    public record BoundSessionTail(
            RoutingId sourceSessionRid, long sourceBindingGeneration, long sourceSessionSequence) {
        public BoundSessionTail {
            Objects.requireNonNull(sourceSessionRid, "sourceSessionRid");
            if (sourceBindingGeneration <= 0 || sourceSessionSequence <= 0) {
                throw protocol("bound session tail generations must be nonzero");
            }
        }
    }

    public record ActorIdentity(String actorId, long generation) {
        public ActorIdentity {
            if (actorId == null || actorId.isBlank() || generation <= 0) {
                throw protocol("invalid Actor identity");
            }
        }
    }

    public record ActorLeft(
            ActorIdentity actor,
            String previousSpotId,
            long previousSpotGeneration,
            long currentAuthorityOwnerGeneration) {
        public ActorLeft {
            Objects.requireNonNull(actor, "actor");
            if (previousSpotId == null
                    || previousSpotId.isBlank()
                    || previousSpotGeneration <= 0
                    || currentAuthorityOwnerGeneration <= 0) {
                throw protocol("Actor Left fence is invalid");
            }
        }
    }

    public record BoundSessionSend(
            ActorRouteFence actor, long expectedBindingGeneration, int channel) {
        public BoundSessionSend(ActorRouteFence actor, long expectedBindingGeneration) {
            this(actor, expectedBindingGeneration, -1);
        }

        public BoundSessionSend {
            Objects.requireNonNull(actor, "actor");
            if (expectedBindingGeneration <= 0) {
                throw protocol("expectedBindingGeneration must be nonzero");
            }
        }
    }

    public record BoundSessionBind(
            long correlation,
            ActorRouteFence actor,
            RoutingId sessionRid,
            boolean active,
            long bindingGeneration) {
        public BoundSessionBind {
            Objects.requireNonNull(actor, "actor");
            Objects.requireNonNull(sessionRid, "sessionRid");
            if (correlation == 0 || bindingGeneration <= 0) {
                throw protocol("bound session generations must be nonzero");
            }
        }
    }

    public record RetiredSessionRouteFence(
            RoutingId sessionOwnerNodeRid,
            long sessionOwnerNodeGeneration,
            String sessionOwnerId,
            long sessionOwnerLeaseGeneration,
            RoutingId sessionRid,
            long retiredBindingGeneration) {
        public RetiredSessionRouteFence {
            Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
            Objects.requireNonNull(sessionOwnerId, "sessionOwnerId");
            Objects.requireNonNull(sessionRid, "sessionRid");
            if (sessionOwnerNodeGeneration == 0
                    || sessionOwnerLeaseGeneration <= 0
                    || retiredBindingGeneration == 0
                    || sessionOwnerId.isBlank()) {
                throw protocol("retired Session route fence generations must be nonzero");
            }
        }
    }

    public record BoundSessionReplaced(
            ActorRouteFence actorAuthority, RetiredSessionRouteFence retiredSession) {
        public BoundSessionReplaced {
            Objects.requireNonNull(actorAuthority, "actorAuthority");
            Objects.requireNonNull(retiredSession, "retiredSession");
        }
    }

    public sealed interface InstanceRoute permits InstanceRouteFence, InstanceColdActivation {
        RoutingId targetNodeRid();

        long targetNodeGeneration();

        String targetSpotId();
    }

    public record InstanceColdActivation(
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            String targetSpotId,
            String targetMeshName,
            String stableType,
            String targetDescriptorVersion,
            long deadlineUnixMs)
            implements InstanceRoute {
        public InstanceColdActivation {
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(targetSpotId, "targetSpotId");
            Objects.requireNonNull(targetMeshName, "targetMeshName");
            Objects.requireNonNull(stableType, "stableType");
            Objects.requireNonNull(targetDescriptorVersion, "targetDescriptorVersion");
            if (targetNodeGeneration == 0 || deadlineUnixMs <= 0) {
                throw protocol("invalid cold activation lifecycle or deadline");
            }
        }
    }

    public record InstanceRouteFence(
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            String targetSpotId,
            long objectGeneration,
            String ownerId,
            long authorityOwnerGeneration,
            long leaseGeneration,
            String storeVersion)
            implements InstanceRoute {
        public SpotRouteFence spotFence() {
            return new SpotRouteFence(
                    targetSpotId,
                    objectGeneration,
                    targetNodeRid,
                    targetNodeGeneration,
                    authorityOwnerGeneration,
                    leaseGeneration);
        }

        public InstanceRouteFence {
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(targetSpotId, "targetSpotId");
            if (targetNodeGeneration == 0
                    || objectGeneration <= 0
                    || authorityOwnerGeneration <= 0
                    || leaseGeneration <= 0) {
                throw protocol("Instance route generations must be nonzero");
            }
            if (ownerId == null
                    || ownerId.isBlank()
                    || storeVersion == null
                    || storeVersion.isBlank()) {
                throw protocol("Instance route owner and store version are required");
            }
        }
    }

    public record InstanceSpotFollow(
            long sourceNodeGeneration,
            RoutingId sourceNodeRid,
            String sourceSpotId,
            int hop,
            SpotRouteFence target) {
        public InstanceSpotMessage readyMessage(InstanceRouteFence route) {
            return new InstanceSpotMessage(
                    route,
                    true,
                    sourceNodeGeneration,
                    sourceNodeRid,
                    sourceSpotId,
                    false,
                    0,
                    0,
                    null,
                    hop);
        }
    }

    public record InstanceSpotMessage(
            InstanceRoute route,
            boolean instanceIntent,
            long sourceNodeGeneration,
            RoutingId sourceNodeRid,
            String sourceSpotId,
            boolean request,
            long operationHigh,
            long operationLow,
            Long replyRouteId,
            int followHop) {
        public boolean followed() {
            return followHop > 0;
        }

        public boolean sameOperation(InstanceSpotMessage other) {
            return sourceNodeRid.equals(other.sourceNodeRid)
                    && sourceNodeGeneration == other.sourceNodeGeneration
                    && operationHigh == other.operationHigh
                    && operationLow == other.operationLow;
        }

        public InstanceSpotMessage(
                InstanceRoute route,
                boolean instanceIntent,
                long sourceNodeGeneration,
                RoutingId sourceNodeRid,
                String sourceSpotId,
                boolean request,
                long operationHigh,
                long operationLow,
                Long replyRouteId) {
            this(
                    route,
                    instanceIntent,
                    sourceNodeGeneration,
                    sourceNodeRid,
                    sourceSpotId,
                    request,
                    operationHigh,
                    operationLow,
                    replyRouteId,
                    0);
        }

        public InstanceSpotMessage {
            Objects.requireNonNull(route, "route");
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            if (followHop < 0) {
                throw protocol("Instance follow hop must not be negative");
            }
        }
    }

    public record UserSpotCreate(
            long correlation,
            long operationHigh,
            long operationLow,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String spotId,
            String stableType,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            long deadlineUnixMs) {
        public UserSpotCreate {
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            Objects.requireNonNull(spotId, "spotId");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(payload, "payload");
            if (stableType == null || stableType.isBlank()) {
                throw protocol("stableType is required");
            }
            if (targetNodeGeneration == 0) {
                throw protocol("targetNodeGeneration must be nonzero");
            }
            if (payload.payloadForCodec().remaining()
                    > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
                throw protocol("User Spot creation request payload exceeds 1 MiB");
            }
        }
    }

    public record ActorCreate(
            long correlation,
            long operationHigh,
            long operationLow,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String actorId,
            String stableType,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            long deadlineUnixMs) {
        public ActorCreate {
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            if (actorId == null
                    || actorId.isBlank()
                    || stableType == null
                    || stableType.isBlank()) {
                throw protocol("Actor create identity is required");
            }
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(payload, "payload");
            if (targetNodeGeneration == 0) {
                throw protocol("targetNodeGeneration must be nonzero");
            }
            if (payload.payloadForCodec().remaining()
                    > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
                throw protocol("Actor creation request payload exceeds 1 MiB");
            }
        }
    }

    public enum ActorCreateResult {
        EXISTING,
        CREATED,
        REJECTED
    }

    public record ActorCreateTerminal(ActorCreateResult result, ActorRef actor) {
        public ActorCreateTerminal {
            Objects.requireNonNull(result, "result");
            if (actor == null) {
                throw protocol("ActorCreateTerminal requires an ActorRef");
            }
        }
    }

    public record ActorCreationTerminal(
            int terminalResult,
            int failureCode,
            ActorCreateTerminal creation,
            ZLinkServiceM6AWireCodec.ApplicationPayload applicationPayload) {}

    public record ActorCreateReply(long correlation, ActorCreationTerminal terminal) {}

    public record UserSpotCloseFence(
            String spotId,
            long objectGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            String storeVersion) {
        public UserSpotCloseFence {
            Objects.requireNonNull(spotId, "spotId");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            // targetNodeGeneration is a node lifecycle-generation opaque
            // equality token (.NET ulong, spec 01-glossary "Lifecycle
            // generation"): full range, only zero is unassigned. A signed
            // `<= 0` sentinel wrongly rejects a legitimate negative-as-long
            // value. objectGeneration/authorityOwnerGeneration are
            // spec-bounded to `1..long.MaxValue`, so `<= 0` is correct for
            // them.
            if (objectGeneration <= 0
                    || targetNodeGeneration == 0
                    || authorityOwnerGeneration <= 0
                    || storeVersion == null
                    || storeVersion.isBlank()) {
                throw protocol("invalid User Spot close fence");
            }
        }
    }

    public record UserSpotClose(
            long correlation,
            long operationHigh,
            long operationLow,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            UserSpotCloseFence target,
            long deadlineUnixMs) {
        public UserSpotClose {
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            Objects.requireNonNull(target, "target");
        }
    }

    public enum UserSpotCreateResult {
        EXISTING(ServiceWireV1.UserSpotCreateResult.USER_SPOT_CREATE_RESULT_EXISTING),
        CREATED(ServiceWireV1.UserSpotCreateResult.USER_SPOT_CREATE_RESULT_CREATED),
        REJECTED(ServiceWireV1.UserSpotCreateResult.USER_SPOT_CREATE_RESULT_REJECTED);

        private final ServiceWireV1.UserSpotCreateResult wireValue;

        UserSpotCreateResult(ServiceWireV1.UserSpotCreateResult wireValue) {
            this.wireValue = wireValue;
        }

        static UserSpotCreateResult fromWire(ServiceWireV1.UserSpotCreateResult value) {
            for (UserSpotCreateResult result : values()) {
                if (result.wireValue == value) return result;
            }
            throw protocol("unknown User Spot create result");
        }
    }

    public record UserSpotCreateTerminal(
            UserSpotCreateResult result, String spotId, long objectGeneration) {
        public UserSpotCreateTerminal {
            Objects.requireNonNull(result, "result");
            Objects.requireNonNull(spotId, "spotId");
            if (objectGeneration <= 0) {
                throw protocol("objectGeneration must be nonzero");
            }
        }
    }

    public record UserSpotCreateReply(
            long correlation,
            int terminalResult,
            int failureCode,
            UserSpotCreateTerminal success,
            ZLinkServiceM6AWireCodec.ApplicationPayload application) {}

    public record UserSpotCloseReply(
            long correlation, int terminalResult, int failureCode, Boolean closed) {}

    static ServiceWireV1.RelocationId protobufRelocationId(RelocationIdentity value) {
        return ServiceWireV1.RelocationId.newBuilder()
                .setHigh(value.high())
                .setLow(value.low())
                .build();
    }

    static RelocationIdentity projectRelocationId(ServiceWireV1.RelocationId value) {
        return new RelocationIdentity(value.getHigh(), value.getLow());
    }

    static ServiceWireV1.RelocationCoordinatorFence protobufCoordinator(
            RelocationCoordinatorFence value) {
        return ServiceWireV1.RelocationCoordinatorFence.newBuilder()
                .setCoordinatorOwnerId(value.ownerId())
                .setCoordinatorLeaseGeneration(value.leaseGeneration())
                .setCoordinatorNodeRid(ByteString.copyFrom(value.nodeRid().toBytes()))
                .setCoordinatorNodeGeneration(value.nodeGeneration())
                .setExpectedAuthorityStoreVersion(value.expectedAuthorityStoreVersion())
                .build();
    }

    static RelocationCoordinatorFence projectCoordinator(
            ServiceWireV1.RelocationCoordinatorFence value) {
        return new RelocationCoordinatorFence(
                value.getCoordinatorOwnerId(),
                value.getCoordinatorLeaseGeneration(),
                RoutingId.from(value.getCoordinatorNodeRid().toByteArray()),
                value.getCoordinatorNodeGeneration(),
                value.getExpectedAuthorityStoreVersion());
    }

    private static SessionOwnerFence projectSessionOwnerFence(
            ByteString nodeRid,
            long nodeGeneration,
            String ownerId,
            long leaseGeneration,
            ByteString sessionRid,
            long bindingGeneration) {
        return new SessionOwnerFence(
                RoutingId.from(nodeRid.toByteArray()),
                nodeGeneration,
                ownerId,
                leaseGeneration,
                RoutingId.from(sessionRid.toByteArray()),
                bindingGeneration);
    }

    private static ZLinkServiceWireException protocol(String message) {
        return new ZLinkServiceWireException(message);
    }
}
