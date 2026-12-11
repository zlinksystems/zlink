package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.WireFormat;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;
import zlink.framework.service.v1.ServiceWireV1.RequestTerminalResult;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Closed M6A codec for admission, Node/Channel messaging and reply records. */
public final class ZLinkServiceM6AWireCodec {
    public static final String BINARY_CONTENT_TYPE = "application/octet-stream";
    private static final int MAX_ENDPOINT_BYTES = 4096;
    private static final int APPLICATION_PREFIX_BYTES = 1 + Integer.BYTES;
    private static final byte[] FRAMEWORK_MULTIPART_PROFILE_FIELDS =
            applicationProfileFields(
                    ServiceWireConstants.FRAMEWORK_MULTIPART_PACKET_NAME,
                    ServiceWireConstants.FRAMEWORK_MULTIPART_CONTENT_TYPE);

    private static final WireStatuses<RequestTerminalResult> TERMINALS =
            new WireStatuses<>(Map.ofEntries(
                    Map.entry(RequestResult.OK.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_OK),
                    Map.entry(RequestResult.TIMED_OUT.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_TIMED_OUT),
                    Map.entry(RequestResult.NOT_FOUND.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_NOT_FOUND),
                    Map.entry(RequestResult.TERMINATED.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_TERMINATED),
                    Map.entry(RequestResult.PROTOCOL_ERROR.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR),
                    Map.entry(RequestResult.INTERNAL_ERROR.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                    Map.entry(RequestResult.REJECTED.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_REJECTED),
                    Map.entry(RequestResult.CONFLICT.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_CONFLICT),
                    Map.entry(RequestResult.BUSY.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_BUSY),
                    Map.entry(RequestResult.NOT_CONNECTED.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_NOT_CONNECTED),
                    Map.entry(RequestResult.INVALID_ARGUMENT.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_INVALID_ARGUMENT),
                    Map.entry(RequestResult.INVALID_STATE.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_INVALID_STATE),
                    Map.entry(RequestResult.NOT_SUPPORTED.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_NOT_SUPPORTED),
                    Map.entry(RequestResult.BACKPRESSURED.value(), RequestTerminalResult.REQUEST_TERMINAL_RESULT_BACKPRESSURED)));
    private static final WireStatuses<FrameworkErrorCode> FAILURES =
            new WireStatuses<>(Map.ofEntries(
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_ROUTE_NOT_FOUND,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_CREATE_FAILED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_ALREADY_EXISTS,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_TYPE_MISMATCH,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_CREATE_FAILED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_ROUTE_NOT_FOUND,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_TYPE_MISMATCH,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_SESSION_NOT_BOUND,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_HANDLER_NOT_FOUND,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ROUTE_HANDLER_NOT_FOUND,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_DISPATCH_HANDLER_NOT_FOUND,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_PAYLOAD_DECODE_FAILED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ROUTE_NOT_CONNECTED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_TARGET_NOT_FOUND,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_REJECTED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_REJECTED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_PROTOCOL_ERROR,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_FAILED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_WORKER_QUEUE_FULL,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_WORKER_TIMED_OUT,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_WORKER_FAILED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_FAILED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_LOCATION_STALE,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_CREATE_REJECTED,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_REJECTED),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_GENERATION_STALE,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_MOVING,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING),
                    Map.entry((int) ServiceWireConstants.FRAMEWORK_ERROR_RELOCATION_DATA_LOST,
                            FrameworkErrorCode.FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST)));

    private record WireStatuses<E>(Map<Integer, E> outbound, Map<E, Integer> inbound) {
        WireStatuses(Map<Integer, E> outbound) {
            this(outbound, reverse(outbound));
        }

        private static <E> Map<E, Integer> reverse(Map<Integer, E> outbound) {
            Map<E, Integer> inbound = new HashMap<>();
            outbound.forEach((code, value) -> inbound.put(value, code));
            return Map.copyOf(inbound);
        }

        E write(int code) {
            E value = outbound.get(code);
            if (value == null) throw protocol("unknown reply status " + code);
            return value;
        }

        int read(E value) {
            Integer code = inbound.get(value);
            if (code == null) throw protocol("unknown reply status " + value);
            return code;
        }
    }

    static RequestTerminalResult protobufTerminal(int code) {
        return TERMINALS.write(code);
    }

    public static FrameworkErrorCode protobufFailure(int code) {
        return FAILURES.write(code);
    }

    static int terminalResult(RequestTerminalResult value) {
        return TERMINALS.read(value);
    }

    public static int failureCode(FrameworkErrorCode value) {
        return FAILURES.read(value);
    }

    private volatile java.util.Map<String, byte[]> channelNames = java.util.Map.of();

    /** Prepares only the encoded names; topology remains the sole selection authority. */
    public void prepareChannelNames(java.util.Collection<String> names) {
        var previous = channelNames;
        var prepared = new java.util.HashMap<String, byte[]>();
        for (String name : names) {
            byte[] bytes = name == null ? null : previous.get(name);
            prepared.put(name, bytes == null ? Writer.text8Bytes(name, "channelName") : bytes);
        }
        channelNames = java.util.Map.copyOf(prepared);
    }

    public boolean hasPreparedChannelName(String name) {
        return name != null && channelNames.containsKey(name);
    }

    public byte[] encodeAdmission(int command, ZLinkServiceNodeDescriptor descriptor) {
        var channels = ServiceWireV1.ChannelVector.newBuilder();
        for (var channel : descriptor.channels()) {
            channels.addItems(ServiceWireV1.ChannelEntry.newBuilder()
                    .setChannelName(channel.name()).setWeight(channel.weight()));
        }
        var runtimeState = switch (descriptor.state()) {
            case PREPARING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_PREPARING;
            case SERVING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_SERVING;
            case RETIRING, DRAINING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_DRAINING;
            case STOPPED -> ServiceWireV1.RuntimeState.RUNTIME_STATE_STOPPED;
            case ERROR -> ServiceWireV1.RuntimeState.RUNTIME_STATE_ERROR;
        };
        var role = switch (descriptor.objectRole()) {
            case NONE -> ServiceWireV1.ObjectRole.OBJECT_ROLE_NONE;
            case CLIENT -> ServiceWireV1.ObjectRole.OBJECT_ROLE_CLIENT;
            case SERVER -> ServiceWireV1.ObjectRole.OBJECT_ROLE_SERVER;
        };
        var extension = ServiceWireV1.DescriptorExtension.newBuilder()
                .setRuntimeState(runtimeState)
                .setApplicationVersion(descriptor.applicationVersion())
                .setSpotTypes(ServiceWireV1.SortedText8Vector.getDefaultInstance())
                .setStatefulCapabilities(ServiceWireV1.StatefulCapabilityVector.getDefaultInstance())
                .setProtocolCapabilities(ServiceWireV1.SortedText8Vector.newBuilder()
                        .addAllItems(descriptor.protocolCapabilities()))
                .setObjectRole(role)
                .setPlacementWeight(descriptor.placementWeight())
                .setActiveCapacityLimit(descriptor.activeCapacityLimit())
                .setPendingCapacityLimit(descriptor.pendingCapacityLimit())
                .setActiveCapacityUsed(descriptor.activeCapacityUsed())
                .setPendingCapacityUsed(descriptor.pendingCapacityUsed());
        var admission = ServiceWireV1.ServiceAdmission.newBuilder()
                .setCase1(ServiceWireV1.ServiceAdmission.Case1.newBuilder()
                        .setRouteMesh(ServiceWireV1.RouteMeshAdmission.newBuilder()
                                .setMeshName(descriptor.meshName())
                                .setSecurityIdentity(descriptor.securityIdentity())
                                .setLifecycleGeneration(descriptor.lifecycleGeneration())
                                .setDescriptorRevision(descriptor.descriptorRevision())
                                .setAdvertisedEndpoint(descriptor.advertisedEndpoint())
                                .setChannels(channels)
                                .setExtension(extension)));
        var record = ServiceWireV1.ServiceRecord.newBuilder();
        var commandCase = ServiceWireV1.ServiceRecord.CommandCase.forNumber(command);
        if (commandCase == null) throw protocol("command is not an admission record");
        switch (commandCase) {
            case HELLO -> record.setHello(ServiceWireV1.Hello.newBuilder()
                    .setWireMajor((int) ServiceWireValidator.CONSTANTS.wireMajor)
                    .setAdmission(admission));
            case ADMIT ->
                    record.setAdmit(ServiceWireV1.Admit.newBuilder().setAdmission(admission));
            case UPDATE ->
                    record.setUpdate(ServiceWireV1.Update.newBuilder().setAdmission(admission));
            default -> throw protocol("command is not an admission record");
        }
        return encodeRecord(record.build());
    }

    public ZLinkServiceNodeDescriptor decodeAdmission(
            byte[] frame, int expectedCommand, RoutingId sourceRoutingId) {
        var record = parseRecord(ByteBuffer.wrap(frame));
        validateRecord(record, 1, -1);
        if (record.getCommandCase().getNumber() != expectedCommand) {
            throw protocol("unexpected admission command");
        }
        return projectAdmission(record, sourceRoutingId);
    }

    public ZLinkServiceNodeDescriptor projectAdmission(
            ServiceWireV1.ServiceRecord record, RoutingId sourceRoutingId) {
        var admission = switch (record.getCommandCase()) {
            case HELLO -> record.getHello().getAdmission();
            case ADMIT -> record.getAdmit().getAdmission();
            case UPDATE -> record.getUpdate().getAdmission();
            default -> throw protocol("command is not an admission record");
        };
        if (!admission.hasCase1()) {
            throw protocol("admission is not RouteMesh topology");
        }
        var route = admission.getCase1().getRouteMesh();
        var extension = route.getExtension();
        var state = switch (extension.getRuntimeState()) {
            case RUNTIME_STATE_PREPARING -> ZLinkServiceNodeDescriptor.State.PREPARING;
            case RUNTIME_STATE_SERVING -> ZLinkServiceNodeDescriptor.State.SERVING;
            case RUNTIME_STATE_DRAINING -> ZLinkServiceNodeDescriptor.State.DRAINING;
            case RUNTIME_STATE_STOPPED -> ZLinkServiceNodeDescriptor.State.STOPPED;
            case RUNTIME_STATE_ERROR -> ZLinkServiceNodeDescriptor.State.ERROR;
            default -> throw protocol("invalid runtime state");
        };
        var role = switch (extension.getObjectRole()) {
            case OBJECT_ROLE_NONE -> ZLinkServiceNodeDescriptor.ObjectRole.NONE;
            case OBJECT_ROLE_CLIENT -> ZLinkServiceNodeDescriptor.ObjectRole.CLIENT;
            case OBJECT_ROLE_SERVER -> ZLinkServiceNodeDescriptor.ObjectRole.SERVER;
            default -> throw protocol("invalid object role");
        };
        return new ZLinkServiceNodeDescriptor(
                route.getMeshName(), sourceRoutingId, route.getLifecycleGeneration(),
                route.getDescriptorRevision(), route.getAdvertisedEndpoint(),
                route.getChannels().getItemsList().stream()
                        .map(channel -> new ZLinkServiceNodeDescriptor.Channel(
                                channel.getChannelName(), channel.getWeight()))
                        .toList(),
                state, route.getSecurityIdentity(), extension.getApplicationVersion(),
                extension.getProtocolCapabilities().getItemsList(), role,
                extension.getPlacementWeight(), extension.getActiveCapacityLimit(),
                extension.getPendingCapacityLimit(), extension.getActiveCapacityUsed(),
                extension.getPendingCapacityUsed());
    }

    public static ServiceWireV1.ServiceRecord parseRecord(ByteBuffer head) {
        try {
            return ServiceWireV1.ServiceRecord.parseFrom(head);
        } catch (InvalidProtocolBufferException invalid) {
            throw protocol("invalid ServiceRecord: " + invalid.getMessage());
        }
    }

    /** Returns the nested FrozenRecord body spans from a validated relocation data head. */
    public static ByteString relocationFrozenField(ByteBuffer head) {
        var input = CodedInputStream.newInstance(head);
        var frozen = ByteString.EMPTY;
        try {
            for (int tag; (tag = input.readTag()) != 0; ) {
                int field = WireFormat.getTagFieldNumber(tag);
                if (WireFormat.getTagWireType(tag) != WireFormat.WIRETYPE_LENGTH_DELIMITED) {
                    input.skipField(tag);
                } else if (field == ServiceWireV1.ServiceRecord.RELOCATION_DATA_FIELD_NUMBER) {
                    int limit = input.pushLimit(input.readRawVarint32());
                    for (int nested; (nested = input.readTag()) != 0; ) {
                        if (WireFormat.getTagFieldNumber(nested)
                                        == ServiceWireV1.RelocationData.RECORD_FIELD_NUMBER
                                && WireFormat.getTagWireType(nested)
                                        == WireFormat.WIRETYPE_LENGTH_DELIMITED) {
                            frozen = frozen.concat(input.readBytes());
                        } else {
                            input.skipField(nested);
                        }
                    }
                    input.popLimit(limit);
                } else {
                    if (ServiceWireV1.ServiceRecord.CommandCase.forNumber(field) != null) {
                        frozen = ByteString.EMPTY;
                    }
                    input.skipField(tag);
                }
            }
            return frozen;
        } catch (IOException invalid) {
            throw protocol("invalid relocation data: " + invalid.getMessage());
        }
    }

    public static void validateRecord(ServiceWireV1.ServiceRecord record, int frameCount, long payloadBytes) {
        validateRecord(record, frameCount, payloadBytes, ServiceWireValidator.NO_CONTEXT);
    }

    public static void validateRecord(
            ServiceWireV1.ServiceRecord record, int frameCount, long payloadBytes, int operationKind) {
        var violation = recordViolation(record, frameCount, payloadBytes, operationKind);
        if (violation != null) {
            throw protocol(violation.rule() + " " + violation.field());
        }
    }

    public static ServiceWireValidator.ValidationError recordViolation(
            ServiceWireV1.ServiceRecord record, int frameCount, long payloadBytes, int operationKind) {
        return ServiceWireValidator.validate(record, new ServiceWireValidator.ValidatorContext(
                frameCount, payloadBytes, false, 0, operationKind, ServiceWireValidator.NO_CONTEXT));
    }

    public static byte[] encodeRecord(ServiceWireV1.ServiceRecord record) {
        validateRecord(record, 1, -1);
        return record.toByteArray();
    }

    private static final ServiceWireV1.RequestSpecificTail GENERIC_REPLY_TAIL =
            ServiceWireV1.RequestSpecificTail.newBuilder()
                    .setOtherwiseCase(ServiceWireV1.RequestSpecificTail.OtherwiseCase.getDefaultInstance())
                    .build();

    private static final ServiceWireV1.PayloadDescriptor MULTIPART_DESCRIPTOR =
            ServiceWireV1.PayloadDescriptor.newBuilder()
                    .setPacketName(ServiceWireConstants.FRAMEWORK_MULTIPART_PACKET_NAME)
                    .setContentType(ServiceWireConstants.FRAMEWORK_MULTIPART_CONTENT_TYPE)
                    .build();

    public static byte[] encodeGenericReply(long correlation, int terminal, int failure) {
        return encodeReplyRecord(correlation, terminal, failure, GENERIC_REPLY_TAIL, -1,
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE);
    }

    public static List<Message> encodeGenericReply(long correlation, List<Message> parts) {
        return encodeReplyParts(correlation, GENERIC_REPLY_TAIL,
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE, parts);
    }

    public static List<Message> encodeReplyParts(long correlation, ServiceWireV1.RequestSpecificTail tail,
            int operationKind, List<Message> parts) {
        // A null list denotes success without an application payload.
        int size = parts == null ? -1 : multipartSize(parts);
        byte[] head = encodeReplyRecord(correlation, 0, 0, tail, size, operationKind);
        Message headFrame = Message.from(head);
        if (parts == null) {
            return List.of(headFrame);
        }
        Message payloadFrame = null;
        try {
            payloadFrame = Message.allocate(size);
            writeMultipart(payloadFrame.mutableDataBuffer().order(ByteOrder.BIG_ENDIAN), parts);
            return List.of(headFrame, payloadFrame);
        } catch (RuntimeException | Error failure) {
            Message.closeAll(new Message[] {headFrame, payloadFrame});
            throw failure;
        }
    }

    static ServiceWireV1.RequestSpecificTail genericReplyTail() {
        return GENERIC_REPLY_TAIL;
    }

    private static byte[] encodeReplyRecord(long correlation, int terminal, int failure,
            ServiceWireV1.RequestSpecificTail tail, int payloadSize, int operationKind) {
        return encodeReplyRecord(correlation, terminal, failure, tail,
                payloadSize < 0 ? null : MULTIPART_DESCRIPTOR, payloadSize, operationKind);
    }

    static byte[] encodeReplyRecord(long correlation, int terminal, int failure,
            ServiceWireV1.RequestSpecificTail tail, ServiceWireV1.PayloadDescriptor descriptor,
            int payloadSize, int operationKind) {
        var reply = ServiceWireV1.Reply.newBuilder().setCorrelation(correlation)
                .setTerminalResult(protobufTerminal(terminal)).setTail(tail);
        if (failure != 0) reply.setFailureCode(protobufFailure(failure));
        if (descriptor != null) reply.setPayloadDescriptor(descriptor);
        var record = ServiceWireV1.ServiceRecord.newBuilder().setReply(reply).build();
        validateRecord(record, payloadSize < 0 ? 1 : 2, payloadSize, operationKind);
        return record.toByteArray();
    }

    public static ServiceWireV1.Reply readReply(
            ByteBuffer head, int frameCount, long payloadSize, int operationKind, long correlation) {
        var reply = readReply(head, frameCount, payloadSize, operationKind);
        if (reply.getCorrelation() != correlation) {
            throw protocol("unexpected reply correlation");
        }
        return reply;
    }

    static ServiceWireV1.Reply readReply(ByteBuffer head, int frameCount, long payloadSize, int operationKind) {
        var record = parseRecord(head);
        validateRecord(record, frameCount, payloadSize, operationKind);
        if (!record.hasReply()) {
            throw protocol("unexpected reply command");
        }
        return record.getReply();
    }

    public static Reply replyStatus(ServiceWireV1.Reply reply) {
        return new Reply(reply.getCorrelation(), terminalResult(reply.getTerminalResult()),
                reply.hasFailureCode() ? failureCode(reply.getFailureCode()) : 0);
    }

    public static List<Message> decodeBorrowedReplyPayload(
            ServiceWireV1.Reply reply, Message payload) {
        return decodeReplyPayload(reply, payload, false).detachAll();
    }

    public static ZLinkFrameworkMultipartView decodeReplyPayload(
            ServiceWireV1.Reply reply, Message payload, boolean ownsPayload) {
        var descriptor = reply.getPayloadDescriptor();
        try {
            return decodeMultipartView(descriptor.getPacketName(), descriptor.getContentType(),
                    Reader.view(payload.dataBuffer()), ownsPayload ? payload : null);
        } catch (RuntimeException | Error failure) {
            if (ownsPayload) payload.close();
            throw failure;
        }
    }

    public static ServiceWireV1.PayloadDescriptor multipartDescriptor() {
        return MULTIPART_DESCRIPTOR;
    }

    public static byte[] encodeMultipartPayloadBytes(List<Message> parts) {
        ByteBuffer payload = ByteBuffer.allocate(multipartSize(parts));
        writeMultipart(payload, parts);
        return payload.array();
    }

    static Message encodeMultipartPayload(List<Message> parts) {
        Message payload = Message.allocate(multipartSize(parts));
        try {
            writeMultipart(payload.mutableDataBuffer().order(ByteOrder.BIG_ENDIAN), parts);
            return payload;
        } catch (RuntimeException | Error failure) {
            payload.close();
            throw failure;
        }
    }

    static ZLinkFrameworkMultipartView decodeApplicationPayloadView(
            ServiceWireV1.PayloadDescriptor descriptor, ByteBuffer payload) {
        String packet = descriptor.getPacketName();
        String content = descriptor.getContentType();
        if (MULTIPART_DESCRIPTOR.getPacketName().equals(packet)
                && MULTIPART_DESCRIPTOR.getContentType().equals(content)) {
            return decodeMultipartView(packet, content, Reader.view(payload), null);
        }
        return new ZLinkFrameworkMultipartView(new Object[] {
                packet.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                payload.asReadOnlyBuffer(),
                systems.zlink.framework.runtime.channels.ZLinkChannelContentTypeFrame.encode(content)}, null);
    }

    public byte[] encodeApplicationPayload(ApplicationPayload payload) {
        Objects.requireNonNull(payload, "payload");
        ByteBuffer payloadBytes = payload.payloadForCodec();
        ByteBuffer result =
                applicationFrame(
                        payload.packetName(), payload.contentType(), payloadBytes.remaining());
        result.put(payloadBytes);
        return result.array();
    }

    private static ByteBuffer applicationFrame(String packet, String content, int payloadLength) {
        byte[] profileFields = applicationProfileFields(packet, content);
        ByteBuffer result = ByteBuffer.allocate(applicationFrameSize(profileFields, payloadLength));
        writeApplicationFrameHeader(result, profileFields, payloadLength);
        return result;
    }

    /**
     * Encodes the opaque framework message parts used by cross-node application delivery. The outer
     * packet and content type are fixed by the generated service-wire profile; application packet
     * metadata stays in the message parts themselves.
     */
    public static ApplicationPayload encodeFrameworkMultipart(List<Message> parts) {
        ByteBuffer multipart = ByteBuffer.allocate(multipartSize(parts));
        writeMultipart(multipart, parts);
        return new ApplicationPayload(
                ServiceWireConstants.FRAMEWORK_MULTIPART_PACKET_NAME,
                ServiceWireConstants.FRAMEWORK_MULTIPART_CONTENT_TYPE,
                multipart.flip());
    }

    /** Writes the complete application frame without an intermediate payload. */
    public static byte[] encodeFrameworkMultipartFrame(List<Message> parts) {
        int multipartSize = multipartSize(parts);
        ByteBuffer frame = ByteBuffer.allocate(frameworkMultipartFrameSize(multipartSize));
        writeFrameworkMultipartFrame(frame, parts, multipartSize);
        return frame.array();
    }

    /** Allocates and writes the complete application frame in native storage. */
    public static Message encodeFrameworkMultipartMessage(List<Message> parts) {
        int multipartSize = multipartSize(parts);
        Message frame = Message.allocate(frameworkMultipartFrameSize(multipartSize));
        boolean encoded = false;
        try {
            writeFrameworkMultipartFrame(
                    frame.mutableDataBuffer().order(ByteOrder.BIG_ENDIAN), parts, multipartSize);
            encoded = true;
            return frame;
        } finally {
            if (!encoded) {
                frame.close();
            }
        }
    }

    private static int frameworkMultipartFrameSize(int multipartSize) {
        return applicationFrameSize(FRAMEWORK_MULTIPART_PROFILE_FIELDS, multipartSize);
    }

    private static void writeFrameworkMultipartFrame(
            ByteBuffer target, List<Message> parts, int multipartSize) {
        writeApplicationFrameHeader(target, FRAMEWORK_MULTIPART_PROFILE_FIELDS, multipartSize);
        writeMultipart(target, parts);
    }

    private static int applicationFrameSize(byte[] profileFields, int payloadLength) {
        if (payloadLength < 0) {
            throw protocol("application payload length is invalid");
        }
        long frameSize =
                APPLICATION_PREFIX_BYTES + profileFields.length + Integer.BYTES + payloadLength;
        if (frameSize > Integer.MAX_VALUE) {
            throw protocol("application payload is too large");
        }
        return (int) frameSize;
    }

    private static void writeApplicationFrameHeader(
            ByteBuffer target, byte[] profileFields, int payloadLength) {
        int frameSize = applicationFrameSize(profileFields, payloadLength);
        target.put((byte) 1).putInt(frameSize - APPLICATION_PREFIX_BYTES);
        target.put(profileFields);
        target.putInt(payloadLength);
    }

    private static byte[] applicationProfileFields(String packet, String content) {
        byte[] packetName = Writer.text(packet, "packetName");
        byte[] contentType = Writer.text(content, "contentType");
        if (packetName.length > 0xff || contentType.length > 0xff) {
            throw protocol("application payload text exceeds text8");
        }
        return ByteBuffer.allocate(1 + packetName.length + 1 + contentType.length)
                .put((byte) packetName.length)
                .put(packetName)
                .put((byte) contentType.length)
                .put(contentType)
                .array();
    }

    private static int multipartSize(List<Message> parts) {
        Objects.requireNonNull(parts, "parts");
        if (parts.isEmpty()) {
            throw protocol("framework multipart requires at least one part");
        }
        long encodedSize = Integer.BYTES;
        for (int index = 0; index < parts.size(); index++) {
            encodedSize +=
                    Integer.BYTES + (long) ZLinkFrameworkMultipartView.partSize(parts, index);
            if (encodedSize > Integer.MAX_VALUE) {
                throw protocol("framework multipart payload is too large");
            }
        }
        return (int) encodedSize;
    }

    private static void writeMultipart(ByteBuffer target, List<Message> parts) {
        target.putInt(parts.size());
        for (int index = 0; index < parts.size(); index++) {
            target.putInt(ZLinkFrameworkMultipartView.partSize(parts, index));
            ZLinkFrameworkMultipartView.writePart(parts, index, target);
        }
    }

    /**
     * Decodes the generated framework multipart profile. The part-count bound is checked against
     * the remaining byte length before allocating the result list, and malformed inputs close parts
     * already created.
     */
    public static List<Message> decodeFrameworkMultipart(ApplicationPayload payload) {
        Objects.requireNonNull(payload, "payload");
        return decodeMultipartView(
                        payload.packetName(),
                        payload.contentType(),
                        Reader.view(payload.payloadForCodec()),
                        null)
                .detachAll();
    }

    /** Borrows the frame for decoding; returned parts own their binding storage. */
    public static List<Message> decodeFrameworkMultipartFrame(ByteBuffer frame) {
        return decodeFrameworkMultipartFrameView(frame).detachAll();
    }

    /**
     * Borrows one received frame and validates the multipart profile without copying its inner
     * parts. The caller must keep the frame owner alive until the returned view is closed.
     */
    public static ZLinkFrameworkMultipartView decodeFrameworkMultipartFrameView(ByteBuffer frame) {
        return decodeFrameworkMultipartFrameView(frame, null);
    }

    /**
     * Takes ownership of one received frame, which the returned view closes; the parts are read
     * from it in place. A malformed frame is closed before the protocol failure is thrown.
     */
    public static ZLinkFrameworkMultipartView decodeFrameworkMultipartFrameView(Message frame) {
        try {
            return decodeFrameworkMultipartFrameView(frame.dataBuffer(), frame);
        } catch (RuntimeException | Error failure) {
            frame.close();
            throw failure;
        }
    }

    private static ZLinkFrameworkMultipartView decodeFrameworkMultipartFrameView(
            ByteBuffer frame, Message owner) {
        ByteBuffer reader = Reader.view(frame);
        if (Reader.u8(reader, "version") != 1) {
            throw protocol("invalid application payload version");
        }
        if (Reader.u32(reader, "bodyLength") != reader.remaining()) {
            throw protocol("application payload body length mismatch");
        }
        String packetName;
        String contentType;
        // The generated profile's two text8 fields are fixed bytes; compare them in place and
        // decode text only for any other profile, which the view check then rejects.
        if (Reader.skipIfEquals(reader, FRAMEWORK_MULTIPART_PROFILE_FIELDS)) {
            packetName = ServiceWireConstants.FRAMEWORK_MULTIPART_PACKET_NAME;
            contentType = ServiceWireConstants.FRAMEWORK_MULTIPART_CONTENT_TYPE;
        } else {
            packetName = Reader.text8(reader, "packetName");
            contentType = Reader.text8(reader, "contentType");
        }
        if (Reader.intU32(reader, "payloadLength") != reader.remaining()) {
            throw protocol("application payload length mismatch");
        }
        return decodeMultipartView(packetName, contentType, reader, owner);
    }

    private static ZLinkFrameworkMultipartView decodeMultipartView(
            String packetName, String contentType, ByteBuffer reader, Message owner) {
        if (!ServiceWireConstants.FRAMEWORK_MULTIPART_PACKET_NAME.equals(packetName)
                || !ServiceWireConstants.FRAMEWORK_MULTIPART_CONTENT_TYPE.equals(contentType)) {
            throw protocol("framework application payload profile is unsupported");
        }

        long count = Reader.u32(reader, "frameworkMultipartPartCount");
        if (count == 0 || count > reader.remaining() / (long) Integer.BYTES) {
            throw protocol("framework multipart part count is invalid");
        }
        Object[] parts = new Object[(int) count];
        for (long index = 0; index < count; index++) {
            int size = Reader.intU32(reader, "frameworkMultipartPartLength");
            parts[(int) index] = Reader.buffer(reader, size, "frameworkMultipartPart");
        }
        Reader.end(reader);
        return new ZLinkFrameworkMultipartView(parts, owner);
    }

    public ApplicationPayload decodeApplicationPayload(byte[] frame) {
        return decodeApplicationPayload(ByteBuffer.wrap(frame.clone()));
    }

    /** Borrows the frame; its owner must outlive payload decoding or encoding. */
    public ApplicationPayload decodeApplicationPayload(ByteBuffer frame) {
        ByteBuffer reader = Reader.view(frame);
        if (Reader.u8(reader, "version") != 1) {
            throw protocol("invalid application payload version");
        }
        long bodyLength = Reader.u32(reader, "bodyLength");
        if (bodyLength != reader.remaining()) {
            throw protocol("application payload body length mismatch");
        }
        String packetName = Reader.text8(reader, "packetName");
        String contentType = Reader.text8(reader, "contentType");
        int payloadLength = Reader.intU32(reader, "payloadLength");
        if (payloadLength != reader.remaining()) {
            throw protocol("application payload length mismatch");
        }
        ByteBuffer payload = Reader.buffer(reader, payloadLength, "payload");
        Reader.end(reader);
        return new ApplicationPayload(packetName, contentType, payload);
    }

    public byte[] encodeReject(ServiceWireV1.RejectReason reason) {
        return encodeRecord(ServiceWireV1.ServiceRecord.newBuilder()
                .setReject(ServiceWireV1.Reject.newBuilder().setReason(reason))
                .build());
    }

    private static ZLinkServiceWireException protocol(String message) {
        return new ZLinkServiceWireException(message);
    }

    public record Reply(long correlation, int terminalResult, int failureCode) {}

    public static final class ApplicationPayload {
        private final String packetName;
        private final String contentType;
        private final ByteBuffer payload;

        public ApplicationPayload(String packetName, String contentType, byte[] payload) {
            this(
                    packetName,
                    contentType,
                    ByteBuffer.wrap(Objects.requireNonNull(payload, "payload").clone()));
        }

        ApplicationPayload(String packetName, String contentType, ByteBuffer payload) {
            if (packetName == null || packetName.isEmpty()) {
                throw new IllegalArgumentException("packetName is required");
            }
            if (contentType == null || contentType.isEmpty()) {
                throw new IllegalArgumentException("contentType is required");
            }
            this.packetName = packetName;
            this.contentType = contentType;
            this.payload = payload.slice().asReadOnlyBuffer();
        }

        public String packetName() {
            return packetName;
        }

        public String contentType() {
            return contentType;
        }

        public ServiceWireV1.PayloadDescriptor descriptor() {
            return ServiceWireV1.PayloadDescriptor.newBuilder()
                    .setPacketName(packetName)
                    .setContentType(contentType)
                    .build();
        }

        public byte[] payload() {
            byte[] result = new byte[payload.remaining()];
            payloadForCodec().get(result);
            return result;
        }

        public ByteBuffer payloadForCodec() {
            return payload.asReadOnlyBuffer();
        }
    }

    private static final class Writer {
        private final ByteArrayOutputStream output = new ByteArrayOutputStream();

        static byte[] bytes(Consumer consumer) {
            Writer writer = new Writer();
            consumer.accept(writer);
            return writer.toByteArray();
        }

        void u8(int value) {
            if (value < 0 || value > 0xff) {
                throw protocol("value exceeds u8");
            }
            output.write(value);
        }

        void u16(int value) {
            if (value < 0 || value > 0xffff) {
                throw protocol("value exceeds u16");
            }
            output.write(value >>> 8);
            output.write(value);
        }

        void u32(long value) {
            if (value < 0 || value > 0xffff_ffffL) {
                throw protocol("value exceeds u32");
            }
            output.write((int) (value >>> 24));
            output.write((int) (value >>> 16));
            output.write((int) (value >>> 8));
            output.write((int) value);
        }

        void u64(long value) {
            if (value < 0) {
                throw protocol("value exceeds supported u64 range");
            }
            opaqueU64(value);
        }

        /**
         * Writes the raw 64-bit pattern of an opaque `nonzero-u64` equality token (see {@link
         * Reader#opaqueNonzeroU64}). Fields that carry a magnitude use the range-checked {@link
         * #u64} instead.
         */
        void opaqueU64(long value) {
            for (int shift = Long.SIZE - Byte.SIZE; shift >= 0; shift -= Byte.SIZE) {
                output.write((int) (value >>> shift));
            }
        }

        void text8(String value, String field) {
            byte[] bytes = text8Bytes(value, field);
            u8(bytes.length);
            raw(bytes);
        }

        private static byte[] text8Bytes(String value, String field) {
            byte[] bytes = text(value, field);
            if (bytes.length > 0xff) {
                throw protocol(field + " exceeds text8");
            }
            return bytes;
        }

        void text16(String value, String field) {
            byte[] bytes = text(value, field);
            if (bytes.length > MAX_ENDPOINT_BYTES) {
                throw protocol(field + " exceeds endpoint bound");
            }
            u16(bytes.length);
            raw(bytes);
        }

        void tlv(int id, byte[] value) {
            u8(id);
            u32(value.length);
            raw(value);
        }

        void raw(byte[] value) {
            output.writeBytes(value);
        }

        int size() {
            return output.size();
        }

        byte[] toByteArray() {
            return output.toByteArray();
        }

        private static byte[] text(String value, String field) {
            if (value == null || value.isEmpty() || value.indexOf('\0') >= 0) {
                throw protocol(field + " must be non-empty text without NUL");
            }
            return value.getBytes(StandardCharsets.UTF_8);
        }

        @FunctionalInterface
        interface Consumer {
            void accept(Writer writer);
        }
    }

    private static final class Reader {
        private Reader() {}

        static ByteBuffer view(byte[] value) {
            return view(value, 0);
        }

        static ByteBuffer view(ByteBuffer value) {
            return Objects.requireNonNull(value, "value").slice().order(ByteOrder.BIG_ENDIAN);
        }

        static ByteBuffer view(byte[] value, int offset) {
            Objects.requireNonNull(value, "value");
            if (offset < 0 || offset > value.length) {
                throw protocol("invalid reader offset");
            }
            return ByteBuffer.wrap(value).order(ByteOrder.BIG_ENDIAN).position(offset);
        }

        static int u8(ByteBuffer input, String field) {
            require(input, 1, field);
            return Byte.toUnsignedInt(input.get());
        }

        static int u16(ByteBuffer input, String field) {
            require(input, 2, field);
            return Short.toUnsignedInt(input.getShort());
        }

        static long u32(ByteBuffer input, String field) {
            require(input, 4, field);
            return Integer.toUnsignedLong(input.getInt());
        }

        static int intU32(ByteBuffer input, String field) {
            long value = u32(input, field);
            if (value > Integer.MAX_VALUE) {
                throw protocol(field + " exceeds JVM integer range");
            }
            return (int) value;
        }

        static long nonzeroU64(ByteBuffer input, String field) {
            long value = nonnegativeU64(input, field);
            if (value == 0) {
                throw protocol(field + " must be non-zero");
            }
            return value;
        }

        /**
         * Reads a `nonzero-u64` whose value is an opaque equality token: the full unsigned 64-bit
         * range is valid and the raw bit pattern is kept in a long. Only fields that are compared
         * for ORDER (such as descriptorRevision) may use the range-checked {@link #nonzeroU64}.
         */
        static long opaqueNonzeroU64(ByteBuffer input, String field) {
            require(input, 8, field);
            long value = input.getLong();
            if (value == 0) {
                throw protocol(field + " must be non-zero");
            }
            return value;
        }

        static long nonnegativeU64(ByteBuffer input, String field) {
            require(input, 8, field);
            long value = input.getLong();
            if (value < 0) {
                throw protocol(field + " exceeds supported JVM u64 range");
            }
            return value;
        }

        static String text8(ByteBuffer input, String field) {
            if (!input.hasRemaining()) {
                throw protocol("truncated " + field + ".length");
            }
            int length = Byte.toUnsignedInt(input.get());
            if (length == 0) {
                throw protocol(field + " must be non-empty");
            }
            return decodeText(bytes(input, length, field), field);
        }

        static String text16(ByteBuffer input, String field) {
            if (input.remaining() < Short.BYTES) {
                throw protocol("truncated " + field + ".length");
            }
            int length = Short.toUnsignedInt(input.getShort());
            if (length == 0 || length > MAX_ENDPOINT_BYTES) {
                throw protocol(field + " has invalid length");
            }
            return decodeText(bytes(input, length, field), field);
        }

        /** Consumes {@code expected} when the next bytes equal it; otherwise reads nothing. */
        static boolean skipIfEquals(ByteBuffer input, byte[] expected) {
            int start = input.position();
            if (input.remaining() < expected.length) {
                return false;
            }
            for (int index = 0; index < expected.length; index++) {
                if (input.get(start + index) != expected[index]) {
                    return false;
                }
            }
            input.position(start + expected.length);
            return true;
        }

        static byte[] bytes(ByteBuffer input, int length, String field) {
            require(input, length, field);
            byte[] result = new byte[length];
            input.get(result);
            return result;
        }

        static ByteBuffer buffer(ByteBuffer input, int length, String field) {
            require(input, length, field);
            ByteBuffer result = input.slice(input.position(), length);
            input.position(input.position() + length);
            return result;
        }

        static void skipRemaining(ByteBuffer input) {
            input.position(input.limit());
        }

        static void end(ByteBuffer input) {
            if (input.hasRemaining()) {
                throw protocol("trailing bytes are forbidden");
            }
        }

        private static void require(ByteBuffer input, int length, String field) {
            if (length < 0 || input.remaining() < length) {
                throw protocol("truncated " + field);
            }
        }

        private static String decodeText(byte[] bytes, String field) {
            if (!isCanonicalUtf8WithoutNul(bytes)) {
                throw protocol(field + " is not canonical UTF-8");
            }
            return new String(bytes, StandardCharsets.UTF_8);
        }

        /**
         * Well-formed UTF-8 (RFC 3629: shortest form, no surrogates, at most U+10FFFF) and no NUL.
         * These are exactly the inputs that decode and re-encode to the same bytes.
         */
        private static boolean isCanonicalUtf8WithoutNul(byte[] bytes) {
            int index = 0;
            while (index < bytes.length) {
                int lead = bytes[index] & 0xff;
                if (lead < 0x80) {
                    if (lead == 0) return false;
                    index++;
                    continue;
                }
                int length;
                int minimum;
                if (lead >= 0xc2 && lead <= 0xdf) {
                    length = 2;
                    minimum = 0x80;
                } else if (lead >= 0xe0 && lead <= 0xef) {
                    length = 3;
                    minimum = 0x800;
                } else if (lead >= 0xf0 && lead <= 0xf4) {
                    length = 4;
                    minimum = 0x10000;
                } else {
                    return false;
                }
                if (index + length > bytes.length) return false;
                int codePoint = lead & (0xff >> (length + 1));
                for (int next = 1; next < length; next++) {
                    int continuation = bytes[index + next] & 0xff;
                    if ((continuation & 0xc0) != 0x80) return false;
                    codePoint = (codePoint << 6) | (continuation & 0x3f);
                }
                if (codePoint < minimum
                        || codePoint > 0x10ffff
                        || (codePoint >= 0xd800 && codePoint <= 0xdfff)) {
                    return false;
                }
                index += length;
            }
            return true;
        }
    }
}
