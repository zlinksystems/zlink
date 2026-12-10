package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;

public record ZLinkStreamHeader(
        ZLinkStreamMessageKind kind,
        ZLinkStreamCodec codec,
        EnumSet<ZLinkStreamHeaderFlag> flags,
        Optional<Long> requestSequence,
        String name,
        Map<String, String> metadata,
        // First-class correlation id (flag 0x08, wire layout: after metadata, u8 length +
        // UTF-8 bytes). Client-generated, server-echoed. Empty = absent.
        Optional<String> correlationId,
        Optional<String> flowId,
        Optional<ZLinkFlowOrigin> flowOrigin,
        Optional<Integer> actorSlot,
        // Present on an unreliable one-way packet carried as wire kind 6 (stream-connector spec 4.2).
        // The model kind stays SEND: a received kind 6 packet goes to the Send handler.
        Optional<Unreliable> unreliable) {
    static final int MAX_PACKET_NAME_BYTES = 255;
    static final int MAX_UNRELIABLE_CHANNEL = 255;
    static final int MAX_BINDING_GENERATION = 0xffff;

    /** Channel and binding generation of a kind 6 packet (spec 4.2). */
    public record Unreliable(int channel, int bindingGeneration) {
        public Unreliable {
            if (channel < 0 || channel > MAX_UNRELIABLE_CHANNEL) {
                throw new IllegalArgumentException("STREAM unreliable channel must be 0..255");
            }
            if (bindingGeneration < 0 || bindingGeneration > MAX_BINDING_GENERATION) {
                throw new IllegalArgumentException(
                        "STREAM binding generation must be 0..65535");
            }
        }
    }

    public static final ZLinkStreamHeader HEARTBEAT_PING = control("$zlink.heartbeat.ping");
    public static final ZLinkStreamHeader HEARTBEAT_PONG = control("$zlink.heartbeat.pong");

    static ZLinkStreamHeader control(String packetName) {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.CONTROL,
                ZLinkStreamCodec.RAW,
                null,
                Optional.empty(),
                packetName,
                Map.of(),
                Optional.empty());
    }

    public ZLinkStreamHeader {
        if (kind == null) {
            throw new IllegalArgumentException("kind is required");
        }
        if (codec == null) {
            throw new IllegalArgumentException("codec is required");
        }
        EnumSet<ZLinkStreamHeaderFlag> normalizedFlags =
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class);
        if (flags != null) {
            normalizedFlags.addAll(flags);
        }
        flags = normalizedFlags;
        requestSequence = requestSequence == null ? Optional.empty() : requestSequence;
        if (requestSequence.isPresent()) {
            flags.add(ZLinkStreamHeaderFlag.HAS_REQUEST_SEQUENCE);
        } else {
            flags.remove(ZLinkStreamHeaderFlag.HAS_REQUEST_SEQUENCE);
        }
        if (name == null || (!isReplyKind(kind) && name.isBlank())) {
            throw new IllegalArgumentException("name is required");
        }
        if (name.getBytes(StandardCharsets.UTF_8).length > MAX_PACKET_NAME_BYTES) {
            throw new IllegalArgumentException("STREAM packet name is too long");
        }
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
        if (metadata.isEmpty()) {
            flags.remove(ZLinkStreamHeaderFlag.HAS_METADATA);
        } else {
            flags.add(ZLinkStreamHeaderFlag.HAS_METADATA);
        }
        correlationId = correlationId == null ? Optional.empty() : correlationId;
        if (correlationId.isPresent() && !correlationId.get().isEmpty()) {
            flags.add(ZLinkStreamHeaderFlag.HAS_CORRELATION_ID);
        } else {
            correlationId = Optional.empty();
            flags.remove(ZLinkStreamHeaderFlag.HAS_CORRELATION_ID);
        }
        flowId = flowId == null ? Optional.empty() : flowId;
        flowOrigin = flowOrigin == null ? Optional.empty() : flowOrigin;
        if (flowId.isPresent() != flowOrigin.isPresent()) {
            throw new IllegalArgumentException(
                    "STREAM flow id and origin must be present together");
        }
        if (flowId.isPresent()) {
            validateFlowId(flowId.get());
            flags.add(ZLinkStreamHeaderFlag.HAS_FLOW_ID);
        } else {
            flags.remove(ZLinkStreamHeaderFlag.HAS_FLOW_ID);
        }
        actorSlot = actorSlot == null ? Optional.empty() : actorSlot;
        if (actorSlot.isPresent()) {
            if (actorSlot.get() <= 0 || actorSlot.get() > 0xffff) {
                throw new IllegalArgumentException("STREAM actor slot must be in 1..65535");
            }
            flags.add(ZLinkStreamHeaderFlag.HAS_ACTOR_SLOT);
        } else {
            flags.remove(ZLinkStreamHeaderFlag.HAS_ACTOR_SLOT);
        }
        unreliable = unreliable == null ? Optional.empty() : unreliable;
        validateKindRules(
                kind, codec, flags, requestSequence, metadata, correlationId, flowId, actorSlot);
        validateUnreliable(kind, flags, actorSlot, unreliable);
    }

    public ZLinkStreamHeader(
            ZLinkStreamMessageKind kind,
            ZLinkStreamCodec codec,
            EnumSet<ZLinkStreamHeaderFlag> flags,
            Optional<Long> requestSequence,
            String name,
            Map<String, String> metadata,
            Optional<String> correlationId,
            Optional<String> flowId,
            Optional<ZLinkFlowOrigin> flowOrigin,
            Optional<Integer> actorSlot) {
        this(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                correlationId,
                flowId,
                flowOrigin,
                actorSlot,
                Optional.empty());
    }

    public ZLinkStreamHeader(
            ZLinkStreamMessageKind kind,
            ZLinkStreamCodec codec,
            EnumSet<ZLinkStreamHeaderFlag> flags,
            Optional<Long> requestSequence,
            String name,
            Map<String, String> metadata,
            Optional<String> correlationId,
            Optional<String> flowId,
            Optional<ZLinkFlowOrigin> flowOrigin) {
        this(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                correlationId,
                flowId,
                flowOrigin,
                Optional.empty());
    }

    public ZLinkStreamHeader(
            ZLinkStreamMessageKind kind,
            ZLinkStreamCodec codec,
            EnumSet<ZLinkStreamHeaderFlag> flags,
            Optional<Long> requestSequence,
            String name,
            Map<String, String> metadata,
            Optional<String> correlationId) {
        this(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                correlationId,
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    // Back-compat 6-arg constructor (no correlation id).
    public ZLinkStreamHeader(
            ZLinkStreamMessageKind kind,
            ZLinkStreamCodec codec,
            EnumSet<ZLinkStreamHeaderFlag> flags,
            Optional<Long> requestSequence,
            String name,
            Map<String, String> metadata) {
        this(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    public ZLinkStreamHeader(
            String packetName, Map<String, String> metadata, Optional<Long> requestSequence) {
        this(
                requestSequence != null && requestSequence.isPresent()
                        ? ZLinkStreamMessageKind.REQUEST
                        : ZLinkStreamMessageKind.SEND,
                ZLinkStreamCodec.RAW,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                requestSequence,
                packetName,
                metadata,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    @Override
    public EnumSet<ZLinkStreamHeaderFlag> flags() {
        return flags.clone();
    }

    int wireFlags() {
        int value = 0;
        for (ZLinkStreamHeaderFlag flag : flags) {
            value |= flag.value();
        }
        return value;
    }

    boolean hasFlag(ZLinkStreamHeaderFlag flag) {
        return flags.contains(flag);
    }

    public String packetName() {
        return name;
    }

    public static ZLinkStreamHeader createResponse(
            ZLinkStreamHeader requestHeader,
            ZLinkStreamCodec codec,
            EnumSet<ZLinkStreamHeaderFlag> flags,
            String packetName,
            Map<String, String> metadata) {
        if (requestHeader == null) {
            throw new IllegalArgumentException("requestHeader is required");
        }
        //  Spec 27 §4/§7: the reply carries the request's correlation id, but
        //  flow fields come from the ambient flow context at encode time
        //  (ZLinkStreamHeaderCodec.encode). The context only exists while
        //  tracing is on, so an Off host adds no flow fields to the reply.
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.RESPONSE,
                codec,
                flags,
                requestHeader.requestSequence(),
                "",
                metadata,
                requestHeader.correlationId(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    public static ZLinkStreamHeader createErrorResponse(
            ZLinkStreamHeader requestHeader, String packetName) {
        return errorResponse(requestHeader, Map.of());
    }

    static ZLinkStreamHeader errorResponse(
            ZLinkStreamHeader requestHeader, Map<String, String> metadata) {
        if (requestHeader == null) {
            throw new IllegalArgumentException("requestHeader is required");
        }
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.ERROR,
                ZLinkStreamCodec.JSON,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                requestHeader.requestSequence(),
                "",
                metadata,
                requestHeader.correlationId(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    // Returns a copy of this header carrying the given correlation id (for echoing the
    // request corr onto a reply, or stamping a generated corr on an outbound packet).
    public ZLinkStreamHeader withCorrelationId(String correlationId) {
        return new ZLinkStreamHeader(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                correlationId == null ? Optional.empty() : Optional.of(correlationId),
                flowId,
                flowOrigin,
                actorSlot,
                unreliable);
    }

    public ZLinkStreamHeader withFlow(String id, ZLinkFlowOrigin origin) {
        return new ZLinkStreamHeader(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                correlationId,
                Optional.ofNullable(id),
                Optional.ofNullable(origin),
                actorSlot,
                unreliable);
    }

    /**
     * The kind 6 form of a Send header for one connection that carries unreliable sends as a
     * packet header (stream-connector spec 4.2, 5.1). Callers build it once, before the single
     * encode.
     */
    public ZLinkStreamHeader asUnreliable(int channel, int bindingGeneration) {
        if (kind != ZLinkStreamMessageKind.SEND || unreliable.isPresent()) {
            throw new IllegalArgumentException("Only a Send packet can be sent unreliably.");
        }
        return new ZLinkStreamHeader(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                correlationId,
                flowId,
                flowOrigin,
                actorSlot,
                Optional.of(new Unreliable(channel, bindingGeneration)));
    }

    public ZLinkStreamHeader withActorSlot(int slot) {
        return new ZLinkStreamHeader(
                kind,
                codec,
                flags,
                requestSequence,
                name,
                metadata,
                correlationId,
                flowId,
                flowOrigin,
                Optional.of(slot),
                unreliable);
    }

    private static void validateKindRules(
            ZLinkStreamMessageKind kind,
            ZLinkStreamCodec codec,
            EnumSet<ZLinkStreamHeaderFlag> flags,
            Optional<Long> requestSequence,
            Map<String, String> metadata,
            Optional<String> correlationId,
            Optional<String> flowId,
            Optional<Integer> actorSlot) {
        if (requestSequence.isPresent() && requestSequence.get() == 0) {
            throw new IllegalArgumentException("STREAM request sequence must not be zero");
        }
        if (kind == ZLinkStreamMessageKind.SEND && requestSequence.isPresent()) {
            throw new IllegalArgumentException(
                    "STREAM send packet must not contain a request sequence");
        }
        if ((kind == ZLinkStreamMessageKind.REQUEST || kind == ZLinkStreamMessageKind.RESPONSE)
                && requestSequence.isEmpty()) {
            throw new IllegalArgumentException(
                    "STREAM request and response packets must contain a request sequence");
        }
        if (kind == ZLinkStreamMessageKind.ERROR && codec != ZLinkStreamCodec.JSON) {
            throw new IllegalArgumentException("STREAM error packet must use the JSON codec");
        }
        if (kind == ZLinkStreamMessageKind.CONTROL
                && (codec != ZLinkStreamCodec.RAW
                        || !flags.isEmpty()
                        || requestSequence.isPresent()
                        || !metadata.isEmpty()
                        || correlationId.isPresent()
                        || flowId.isPresent()
                        || actorSlot.isPresent())) {
            throw new IllegalArgumentException(
                    "STREAM control packet must use raw codec and must not contain flags");
        }
    }

    private static void validateUnreliable(
            ZLinkStreamMessageKind kind,
            EnumSet<ZLinkStreamHeaderFlag> flags,
            Optional<Integer> actorSlot,
            Optional<Unreliable> unreliable) {
        if (unreliable.isEmpty()) {
            return;
        }
        if (kind != ZLinkStreamMessageKind.SEND) {
            throw new IllegalArgumentException("Only a Send packet can be sent unreliably.");
        }
        if (flags.contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED)) {
            throw new IllegalArgumentException(
                    "STREAM unreliable packet must not be compressed");
        }
        if (actorSlot.isPresent() != (unreliable.get().bindingGeneration() != 0)) {
            throw new IllegalArgumentException(
                    "STREAM unreliable binding generation must be set exactly with an actor slot");
        }
    }

    private static boolean isReplyKind(ZLinkStreamMessageKind kind) {
        return kind == ZLinkStreamMessageKind.RESPONSE || kind == ZLinkStreamMessageKind.ERROR;
    }

    private static void validateFlowId(String value) {
        if (!value.matches("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")) {
            throw new IllegalArgumentException("STREAM flow id must be a canonical UUIDv7");
        }
    }
}
