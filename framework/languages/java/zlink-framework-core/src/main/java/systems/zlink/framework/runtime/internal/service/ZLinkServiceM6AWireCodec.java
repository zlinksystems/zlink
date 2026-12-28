package systems.zlink.framework.runtime.internal.service;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.WireFormat;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator.CommandInfo;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator.CommandTransfer;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.RequestTerminalResult;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord.CommandCase;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/** Closed M6A codec for admission, Node/Channel messaging and reply records. */
public final class ZLinkServiceM6AWireCodec {
    public static final String BINARY_CONTENT_TYPE = "application/octet-stream";

    /** The packet name of every Actor and User Spot creation request (wire protocol section 7). */
    public static final String CREATION_REQUEST_PACKET_NAME = "ZLinkFrameworkCreationRequest";

    private static final int APPLICATION_PREFIX_BYTES = 1 + Integer.BYTES;
    private static final Map<CommandCase, CommandTransfer> COMMAND_TRANSFERS =
            ServiceWireValidator.COMMANDS.stream()
                    .collect(
                            Collectors.toUnmodifiableMap(
                                    command -> CommandCase.forNumber(command.id()),
                                    CommandInfo::transfer));

    public static CommandTransfer commandTransfer(CommandCase command) {
        return COMMAND_TRANSFERS.get(command);
    }

    private static final WireStatuses<RequestTerminalResult> TERMINALS =
            new WireStatuses<>(
                    Map.ofEntries(
                            Map.entry(
                                    RequestResult.OK.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_OK),
                            Map.entry(
                                    RequestResult.TIMED_OUT.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_TIMED_OUT),
                            Map.entry(
                                    RequestResult.NOT_FOUND.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_NOT_FOUND),
                            Map.entry(
                                    RequestResult.TERMINATED.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_TERMINATED),
                            Map.entry(
                                    RequestResult.PROTOCOL_ERROR.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR),
                            Map.entry(
                                    RequestResult.INTERNAL_ERROR.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                            Map.entry(
                                    RequestResult.REJECTED.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_REJECTED),
                            Map.entry(
                                    RequestResult.CONFLICT.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_CONFLICT),
                            Map.entry(
                                    RequestResult.BUSY.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_BUSY),
                            Map.entry(
                                    RequestResult.NOT_CONNECTED.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_NOT_CONNECTED),
                            Map.entry(
                                    RequestResult.INVALID_ARGUMENT.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_INVALID_ARGUMENT),
                            Map.entry(
                                    RequestResult.INVALID_STATE.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_INVALID_STATE),
                            Map.entry(
                                    RequestResult.NOT_SUPPORTED.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_NOT_SUPPORTED),
                            Map.entry(
                                    RequestResult.BACKPRESSURED.value(),
                                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_BACKPRESSURED)));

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

    public static boolean allowsBareTerminal(RequestResult result) {
        var candidate =
                ServiceWireV1.Reply.newBuilder()
                        .setCorrelation(1)
                        .setTerminalResult(protobufTerminal(result.value()))
                        .setTail(genericReplyTail())
                        .build();
        var context =
                new ServiceWireValidator.ValidatorContext(
                        0,
                        false,
                        0,
                        ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE,
                        ServiceWireValidator.NO_CONTEXT);
        return ServiceWireValidator.validate(candidate, context) == null;
    }

    public static int terminalResult(RequestTerminalResult value) {
        return TERMINALS.read(value);
    }

    private volatile java.util.Map<String, ByteString> channelNames = java.util.Map.of();

    /** Prepares only the encoded names; topology remains the sole selection authority. */
    public void prepareChannelNames(java.util.Collection<String> names) {
        var previous = channelNames;
        var prepared = new java.util.HashMap<String, ByteString>();
        for (String name : names) {
            ByteString bytes = name == null ? null : previous.get(name);
            prepared.put(name, bytes == null ? checkedChannelName(name) : bytes);
        }
        channelNames = java.util.Map.copyOf(prepared);
    }

    public boolean hasPreparedChannelName(String name) {
        return name != null && channelNames.containsKey(name);
    }

    public ByteString channelNameBytes(String name) {
        ByteString prepared = name == null ? null : channelNames.get(name);
        return prepared == null ? checkedChannelName(name) : prepared;
    }

    private static ByteString checkedChannelName(String name) {
        if (name == null || name.isBlank() || name.indexOf('\0') >= 0) {
            throw protocol("invalid channel name");
        }
        ByteString bytes = ByteString.copyFromUtf8(name);
        if (bytes.size() > ServiceWireValidator.BOUNDS.shortTextBytes) {
            throw protocol("channel name exceeds the generated size bound");
        }
        return bytes;
    }

    public byte[] encodeAdmission(int command, ZLinkServiceNodeDescriptor descriptor) {
        var channels = ServiceWireV1.ChannelVector.newBuilder();
        for (var channel : descriptor.channels()) {
            channels.addItems(
                    ServiceWireV1.ChannelEntry.newBuilder()
                            .setChannelName(channel.name())
                            .setWeight(channel.weight()));
        }
        var runtimeState =
                switch (descriptor.state()) {
                    case PREPARING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_PREPARING;
                    case SERVING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_SERVING;
                    case RETIRING, DRAINING -> ServiceWireV1.RuntimeState.RUNTIME_STATE_DRAINING;
                    case STOPPED -> ServiceWireV1.RuntimeState.RUNTIME_STATE_STOPPED;
                    case ERROR -> ServiceWireV1.RuntimeState.RUNTIME_STATE_ERROR;
                };
        var role =
                switch (descriptor.objectRole()) {
                    case NONE -> ServiceWireV1.ObjectRole.OBJECT_ROLE_NONE;
                    case CLIENT -> ServiceWireV1.ObjectRole.OBJECT_ROLE_CLIENT;
                    case SERVER -> ServiceWireV1.ObjectRole.OBJECT_ROLE_SERVER;
                };
        var extension =
                ServiceWireV1.DescriptorExtension.newBuilder()
                        .setRuntimeState(runtimeState)
                        .setApplicationVersion(descriptor.applicationVersion())
                        .setSpotTypes(ServiceWireV1.SortedText8Vector.getDefaultInstance())
                        .setStatefulCapabilities(
                                ServiceWireV1.StatefulCapabilityVector.getDefaultInstance())
                        .setProtocolCapabilities(
                                ServiceWireV1.SortedText8Vector.newBuilder()
                                        .addAllItems(descriptor.protocolCapabilities()))
                        .setObjectRole(role)
                        .setPlacementWeight(descriptor.placementWeight())
                        .setActiveCapacityLimit(descriptor.activeCapacityLimit())
                        .setPendingCapacityLimit(descriptor.pendingCapacityLimit())
                        .setActiveCapacityUsed(descriptor.activeCapacityUsed())
                        .setPendingCapacityUsed(descriptor.pendingCapacityUsed());
        var admission =
                ServiceWireV1.ServiceAdmission.newBuilder()
                        .setCase1(
                                ServiceWireV1.ServiceAdmission.Case1.newBuilder()
                                        .setRouteMesh(
                                                ServiceWireV1.RouteMeshAdmission.newBuilder()
                                                        .setMeshName(descriptor.meshName())
                                                        .setSecurityIdentity(
                                                                descriptor.securityIdentity())
                                                        .setLifecycleGeneration(
                                                                descriptor.lifecycleGeneration())
                                                        .setDescriptorRevision(
                                                                descriptor.descriptorRevision())
                                                        .setAdvertisedEndpoint(
                                                                descriptor.advertisedEndpoint())
                                                        .setChannels(channels)
                                                        .setExtension(extension)));
        var record = ServiceWireV1.ServiceRecord.newBuilder();
        var commandCase = ServiceWireV1.ServiceRecord.CommandCase.forNumber(command);
        if (commandCase == null) throw protocol("command is not an admission record");
        switch (commandCase) {
            case HELLO ->
                    record.setHello(
                            ServiceWireV1.Hello.newBuilder()
                                    .setWireMajor((int) ServiceWireValidator.CONSTANTS.wireMajor)
                                    .setAdmission(admission));
            case ADMIT -> record.setAdmit(ServiceWireV1.Admit.newBuilder().setAdmission(admission));
            case UPDATE ->
                    record.setUpdate(ServiceWireV1.Update.newBuilder().setAdmission(admission));
            default -> throw protocol("command is not an admission record");
        }
        return encodeRecord(record.build());
    }

    public ZLinkServiceNodeDescriptor projectAdmission(
            ServiceWireV1.ServiceRecord record, RoutingId sourceRoutingId) {
        var admission =
                switch (record.getCommandCase()) {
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
        var state =
                switch (extension.getRuntimeState()) {
                    case RUNTIME_STATE_PREPARING -> ZLinkServiceNodeDescriptor.State.PREPARING;
                    case RUNTIME_STATE_SERVING -> ZLinkServiceNodeDescriptor.State.SERVING;
                    case RUNTIME_STATE_DRAINING -> ZLinkServiceNodeDescriptor.State.DRAINING;
                    case RUNTIME_STATE_STOPPED -> ZLinkServiceNodeDescriptor.State.STOPPED;
                    case RUNTIME_STATE_ERROR -> ZLinkServiceNodeDescriptor.State.ERROR;
                    default -> throw protocol("invalid runtime state");
                };
        var role =
                switch (extension.getObjectRole()) {
                    case OBJECT_ROLE_NONE -> ZLinkServiceNodeDescriptor.ObjectRole.NONE;
                    case OBJECT_ROLE_CLIENT -> ZLinkServiceNodeDescriptor.ObjectRole.CLIENT;
                    case OBJECT_ROLE_SERVER -> ZLinkServiceNodeDescriptor.ObjectRole.SERVER;
                    default -> throw protocol("invalid object role");
                };
        return new ZLinkServiceNodeDescriptor(
                route.getMeshName(),
                sourceRoutingId,
                route.getLifecycleGeneration(),
                route.getDescriptorRevision(),
                route.getAdvertisedEndpoint(),
                route.getChannels().getItemsList().stream()
                        .map(
                                channel ->
                                        new ZLinkServiceNodeDescriptor.Channel(
                                                channel.getChannelName(), channel.getWeight()))
                        .toList(),
                state,
                route.getSecurityIdentity(),
                extension.getApplicationVersion(),
                extension.getProtocolCapabilities().getItemsList(),
                role,
                extension.getPlacementWeight(),
                extension.getActiveCapacityLimit(),
                extension.getPendingCapacityLimit(),
                extension.getActiveCapacityUsed(),
                extension.getPendingCapacityUsed());
    }

    public static ServiceWireV1.ServiceRecord parseRecord(ByteBuffer part) {
        var ranges = ZLinkRecordCodec.decode(part).requireKind(ZLinkRecordCodec.SERVICE);
        return parseHead(ranges.head());
    }

    public static ServiceWireV1.ServiceRecord decodeRecord(ByteBuffer part) {
        var ranges = ZLinkRecordCodec.decode(part).requireKind(ZLinkRecordCodec.SERVICE);
        var record = parseHead(ranges.head());
        validatePayload(record, ranges.payload().remaining(), ServiceWireValidator.NO_CONTEXT);
        return record;
    }

    public static ServiceWireV1.ServiceRecord parseHead(ByteBuffer head) {
        try {
            return ServiceWireV1.ServiceRecord.parseFrom(head);
        } catch (InvalidProtocolBufferException invalid) {
            throw protocol("invalid ServiceRecord: " + invalid.getMessage());
        }
    }

    /** Returns the nested FrozenRecord body spans from a validated relocation data head. */
    public static ByteString relocationFrozenField(ByteBuffer head) {
        var input = CodedInputStream.newInstance(head);
        input.enableAliasing(true);
        var frozen = ByteString.EMPTY;
        try {
            for (int tag; (tag = input.readTag()) != 0; ) {
                int field = WireFormat.getTagFieldNumber(tag);
                if (WireFormat.getTagWireType(tag) != WireFormat.WIRETYPE_LENGTH_DELIMITED) {
                    input.skipField(tag);
                } else if (field == ServiceWireV1.ServiceRecord.RELOCATION_DATA_FIELD_NUMBER) {
                    var data = CodedInputStream.newInstance(input.readByteBuffer());
                    for (int nested; (nested = data.readTag()) != 0; ) {
                        if (WireFormat.getTagFieldNumber(nested)
                                        == ServiceWireV1.RelocationData.RECORD_FIELD_NUMBER
                                && WireFormat.getTagWireType(nested)
                                        == WireFormat.WIRETYPE_LENGTH_DELIMITED) {
                            frozen = frozen.concat(data.readBytes());
                        } else {
                            data.skipField(nested);
                        }
                    }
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

    /** Retains relocation control data and the nested bytes used for boundary accounting. */
    public static final class CanonicalRelocationPacket {
        private final ServiceWireV1.ServiceRecord record;
        private final byte[] payload;
        private final ByteString frozenField;

        public CanonicalRelocationPacket(ServiceWireV1.ServiceRecord record, byte[] payload) {
            this.record = Objects.requireNonNull(record, "record");
            this.payload = payload;
            frozenField =
                    record.hasRelocationData()
                            ? record.getRelocationData().getRecord().toByteString()
                            : ByteString.EMPTY;
        }

        public ServiceWireV1.ServiceRecord record() {
            return record;
        }

        public byte[] payload() {
            return payload;
        }

        public ByteString frozenField() {
            return frozenField;
        }

        public Message message() {
            return encodeRecordMessage(
                    record, payload == null ? ByteBuffer.allocate(0) : ByteBuffer.wrap(payload));
        }
    }

    public static void validatePayload(
            ServiceWireV1.ServiceRecord record, long payloadBytes, int operationKind) {
        var violation = recordViolation(record, payloadBytes, operationKind);
        if (violation != null) throw protocol(violation.rule() + " " + violation.field());
    }

    private static final com.google.protobuf.Descriptors.OneofDescriptor COMMAND =
            ServiceWireV1.ServiceRecord.getDescriptor().getOneofs().getFirst();

    public static ServiceWireValidator.ValidatorContext validationContext(
            long payloadBytes, int operationKind) {
        return new ServiceWireValidator.ValidatorContext(
                payloadBytes, false, 0, operationKind, ServiceWireValidator.NO_CONTEXT);
    }

    public static boolean hasPayloadDescriptor(ServiceWireV1.ServiceRecord record) {
        if (record.hasRelocationData()) {
            var body = record.getRelocationData().getRecord().getBody();
            var active =
                    body.getOneofFieldDescriptor(
                            body.getDescriptorForType().getOneofs().getFirst());
            return active != null
                    && hasPayloadDescriptor((com.google.protobuf.Message) body.getField(active));
        }
        var command = record.getOneofFieldDescriptor(COMMAND);
        return command != null
                && hasPayloadDescriptor((com.google.protobuf.Message) record.getField(command));
    }

    private static boolean hasPayloadDescriptor(com.google.protobuf.Message message) {
        var descriptor = message.getDescriptorForType().findFieldByName("payload_descriptor");
        return descriptor != null && message.hasField(descriptor);
    }

    public static ServiceWireValidator.ValidationError recordViolation(
            ServiceWireV1.ServiceRecord record, long payloadBytes, int operationKind) {
        return ServiceWireValidator.validate(
                record, validationContext(payloadBytes, operationKind));
    }

    public static byte[] encodeRecord(ServiceWireV1.ServiceRecord record) {
        return encodeRecord(record, ByteBuffer.allocate(0));
    }

    public static byte[] encodeRecord(ServiceWireV1.ServiceRecord record, ByteBuffer payload) {
        validatePayload(record, payload.remaining(), ServiceWireValidator.NO_CONTEXT);
        return ZLinkRecordCodec.serviceBytes(record, payload);
    }

    public static Message encodeRecordMessage(
            ServiceWireV1.ServiceRecord record, ByteBuffer payload) {
        validatePayload(record, payload.remaining(), ServiceWireValidator.NO_CONTEXT);
        return ZLinkRecordCodec.serviceMessage(
                record, payload.remaining(), target -> target.put(payload.duplicate()));
    }

    static byte[] encodeMultipartRecord(ServiceWireV1.ServiceRecord record, List<Message> parts) {
        int size = multipartSize(parts);
        validatePayload(record, size, ServiceWireValidator.NO_CONTEXT);
        return ZLinkRecordCodec.serviceBytes(record, size, target -> writeMultipart(target, parts));
    }

    static Message encodeMultipartMessage(ServiceWireV1.ServiceRecord record, List<Message> parts) {
        int size = multipartSize(parts);
        validatePayload(record, size, ServiceWireValidator.NO_CONTEXT);
        return ZLinkRecordCodec.serviceMessage(
                record, size, target -> writeMultipart(target, parts));
    }

    private static final ServiceWireV1.RequestSpecificTail GENERIC_REPLY_TAIL =
            ServiceWireV1.RequestSpecificTail.newBuilder()
                    .setOtherwiseCase(
                            ServiceWireV1.RequestSpecificTail.OtherwiseCase.getDefaultInstance())
                    .build();

    // 06-wire-protocol.ko.md:207–208
    private static final ServiceWireV1.PayloadDescriptor MULTIPART_DESCRIPTOR =
            ServiceWireV1.PayloadDescriptor.newBuilder()
                    .setPacketName("ZLinkFrameworkMultipart")
                    .setContentType("application/x-zlink-multipart")
                    .build();

    public static byte[] encodeBoundSessionReplied(long correlation) {
        var tail =
                ServiceWireV1.RequestSpecificTail.newBuilder()
                        .setOtherwiseCase(
                                ServiceWireV1.RequestSpecificTail.OtherwiseCase.newBuilder()
                                        .setBoundSessionReplied(
                                                ServiceWireV1.BoundSessionReplied
                                                        .getDefaultInstance()))
                        .build();
        return encodeReplyRecord(
                correlation,
                RequestResult.OK.value(),
                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                tail,
                null,
                ByteBuffer.allocate(0),
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_REQUEST_VALUE);
    }

    public static boolean boundSessionReplied(ServiceWireV1.Reply reply) {
        return reply.getTail().getOtherwiseCase().hasBoundSessionReplied();
    }

    public static byte[] encodeBoundSessionReply(
            ZLinkServiceM6BWireCodec.ActorMessage request,
            List<Message> parts,
            int terminal,
            int failure) {
        var session = Objects.requireNonNull(request.boundSession());
        if (parts != null && parts.size() != 1) {
            throw new IllegalArgumentException("bound reply requires one STREAM frame");
        }
        var body =
                ServiceWireV1.BoundSessionReply.newBuilder()
                        .setOperation(
                                ServiceWireV1.OperationId.newBuilder()
                                        .setHigh(request.operationHigh())
                                        .setLow(request.operationLow()))
                        .setSourceBindingGeneration(session.sourceBindingGeneration())
                        .setSourceSessionSequence(session.sourceSessionSequence())
                        .setTerminalResult(protobufTerminal(terminal));
        if (failure != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) body.setFailureCodeValue(failure);
        if (parts != null) body.setPayloadDescriptor(MULTIPART_DESCRIPTOR);
        var record = ServiceWireV1.ServiceRecord.newBuilder().setBoundSessionReply(body).build();
        return parts == null
                ? encodeRecord(record, ByteBuffer.allocate(0))
                : encodeMultipartRecord(record, parts);
    }

    public static byte[] encodeGenericReply(long correlation, int terminal, int failure) {
        return encodeReplyRecord(
                correlation,
                terminal,
                failure,
                GENERIC_REPLY_TAIL,
                null,
                ByteBuffer.allocate(0),
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE);
    }

    public static List<Message> encodeGenericReply(long correlation, List<Message> parts) {
        return encodeReplyParts(
                correlation,
                GENERIC_REPLY_TAIL,
                ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE,
                parts);
    }

    public static List<Message> encodeReplyParts(
            long correlation,
            ServiceWireV1.RequestSpecificTail tail,
            int operationKind,
            List<Message> parts) {
        int size = parts == null ? 0 : multipartSize(parts);
        var record =
                replyRecord(
                        correlation,
                        RequestResult.OK.value(),
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                        tail,
                        parts == null ? null : MULTIPART_DESCRIPTOR);
        validatePayload(record, size, operationKind);
        return List.of(
                ZLinkRecordCodec.serviceMessage(
                        record,
                        size,
                        target -> {
                            if (parts != null) writeMultipart(target, parts);
                        }));
    }

    static ServiceWireV1.RequestSpecificTail genericReplyTail() {
        return GENERIC_REPLY_TAIL;
    }

    static byte[] encodeReplyRecord(
            long correlation,
            int terminal,
            int failure,
            ServiceWireV1.RequestSpecificTail tail,
            ServiceWireV1.PayloadDescriptor descriptor,
            ByteBuffer payload,
            int operationKind) {
        var record = replyRecord(correlation, terminal, failure, tail, descriptor);
        validatePayload(record, payload.remaining(), operationKind);
        return ZLinkRecordCodec.serviceBytes(record, payload);
    }

    private static ServiceWireV1.ServiceRecord replyRecord(
            long correlation,
            int terminal,
            int failure,
            ServiceWireV1.RequestSpecificTail tail,
            ServiceWireV1.PayloadDescriptor descriptor) {
        var reply =
                ServiceWireV1.Reply.newBuilder()
                        .setCorrelation(correlation)
                        .setTerminalResult(protobufTerminal(terminal))
                        .setTail(tail);
        if (failure != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) reply.setFailureCodeValue(failure);
        if (descriptor != null) reply.setPayloadDescriptor(descriptor);
        return ServiceWireV1.ServiceRecord.newBuilder().setReply(reply).build();
    }

    public static ZLinkRecordCodec.Ranges serviceBytes(List<byte[]> parts) {
        return ZLinkRecordCodec.bytes(parts).requireKind(ZLinkRecordCodec.SERVICE);
    }

    public static ZLinkRecordCodec.Ranges serviceMessages(List<Message> parts) {
        return ZLinkRecordCodec.messages(parts).requireKind(ZLinkRecordCodec.SERVICE);
    }

    public static ServiceWireV1.Reply readReply(
            ZLinkRecordCodec.Ranges ranges, int operationKind, long correlation) {
        var reply = readReply(ranges, operationKind);
        if (reply.getCorrelation() != correlation) throw protocol("unexpected reply correlation");
        return reply;
    }

    static ServiceWireV1.Reply readReply(ZLinkRecordCodec.Ranges ranges, int operationKind) {
        var record = parseHead(ranges.head());
        validatePayload(record, ranges.payload().remaining(), operationKind);
        if (!record.hasReply()) throw protocol("unexpected reply command");
        return record.getReply();
    }

    public static ServiceWireV1.Reply readReply(
            ByteBuffer part, int operationKind, long correlation) {
        return readReply(
                ZLinkRecordCodec.decode(part).requireKind(ZLinkRecordCodec.SERVICE),
                operationKind,
                correlation);
    }

    static ServiceWireV1.Reply readReply(ByteBuffer part, int operationKind) {
        return readReply(
                ZLinkRecordCodec.decode(part).requireKind(ZLinkRecordCodec.SERVICE), operationKind);
    }

    public static Reply replyStatus(ServiceWireV1.Reply reply) {
        return new Reply(
                reply.getCorrelation(),
                terminalResult(reply.getTerminalResult()),
                reply.getFailureCodeValue());
    }

    public static List<Message> decodeBorrowedReplyPayload(
            ServiceWireV1.Reply reply, ByteBuffer payload) {
        return decodeReplyPayload(reply, payload, null).detachAll();
    }

    public static List<Message> decodeBorrowedReplyPayload(
            ServiceWireV1.Reply reply, Message payload) {
        return decodeReplyPayload(reply, payload.dataBuffer(), null).detachAll();
    }

    public static ZLinkFrameworkMultipartView decodeReplyPayload(
            ServiceWireV1.Reply reply, ByteBuffer payload, AutoCloseable owner) {
        var descriptor = reply.getPayloadDescriptor();
        return decodeMultipartView(
                descriptor.getPacketName(),
                descriptor.getContentType(),
                Reader.view(payload),
                owner);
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
        return decodeApplicationPayloadView(descriptor, payload, null);
    }

    static ZLinkFrameworkMultipartView decodeApplicationPayloadView(
            ServiceWireV1.PayloadDescriptor descriptor, ByteBuffer payload, AutoCloseable owner) {
        String packet = descriptor.getPacketName();
        String content = descriptor.getContentType();
        if (MULTIPART_DESCRIPTOR.getPacketName().equals(packet)
                && MULTIPART_DESCRIPTOR.getContentType().equals(content)) {
            return decodeMultipartView(packet, content, Reader.view(payload), owner);
        }
        return new ZLinkFrameworkMultipartView(
                new Object[] {
                    packet.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    payload.asReadOnlyBuffer(),
                    systems.zlink.framework.runtime.channels.ZLinkChannelContentTypeFrame.encode(
                            content)
                },
                owner);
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
                MULTIPART_DESCRIPTOR.getPacketName(),
                MULTIPART_DESCRIPTOR.getContentType(),
                multipart.flip());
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
        byte[] packetName = text(packet, "packetName");
        byte[] contentType = text(content, "contentType");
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
        return viewFrameworkMultipart(payload).detachAll();
    }

    public static ZLinkFrameworkMultipartView viewFrameworkMultipart(ApplicationPayload payload) {
        Objects.requireNonNull(payload, "payload");
        return decodeMultipartView(
                payload.packetName(),
                payload.contentType(),
                Reader.view(payload.payloadForCodec()),
                null);
    }

    private static ZLinkFrameworkMultipartView decodeMultipartView(
            String packetName, String contentType, ByteBuffer reader, AutoCloseable owner) {
        if (!MULTIPART_DESCRIPTOR.getPacketName().equals(packetName)
                || !MULTIPART_DESCRIPTOR.getContentType().equals(contentType)) {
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

    public static ApplicationPayload decodeApplicationPayload(byte[] frame) {
        return decodeApplicationPayload(ByteBuffer.wrap(frame.clone()));
    }

    /** Borrows the frame; its owner must outlive payload decoding or encoding. */
    public static ApplicationPayload decodeApplicationPayload(ByteBuffer frame) {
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
        return encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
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

    private static byte[] text(String value, String field) {
        if (value == null || value.isEmpty() || value.indexOf('\0') >= 0) {
            throw protocol(field + " must be non-empty text without NUL");
        }
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static final class Reader {
        private Reader() {}

        static ByteBuffer view(ByteBuffer value) {
            return Objects.requireNonNull(value, "value").slice().order(ByteOrder.BIG_ENDIAN);
        }

        static int u8(ByteBuffer input, String field) {
            require(input, 1, field);
            return Byte.toUnsignedInt(input.get());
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
