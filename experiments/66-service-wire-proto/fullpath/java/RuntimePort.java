package systems.zlink.framework.runtime.internal.service;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;

/**
 * Faithful port of the Java runtime's receive-time decode functions (p66c main 5a5ee62607). The real classes cannot be
 * linked into the harness build: the transitive closure of ZLinkServiceM6AWireCodec / ZLinkServiceM6BWireCodec /
 * RoutingId (ContractAccess, Message) pulls in the whole binding (netty, native contracts, jspecify/slf4j modules).
 * Every function below names its runtime origin (paths under framework/languages/java/zlink-framework-core/src/main/
 * java/systems/zlink/framework/runtime/); statements are kept in the runtime's order. RoutingId (bindings RoutingId.java
 * :46-50, :122) is modelled as a byte[] holder with the same copy-in (from) and copy-out (toBytes).
 */
final class RuntimePort {
    private RuntimePort() {}

    static final int PREFIX_BYTES = 5; // internal/service/ZLinkServiceWireCodec.java:22
    private static final int MAX_HOP_COUNT = 8; // internal/service/ZLinkServiceMessageFollowWireCodec.java:23

    record Rid(byte[] value) {
        static Rid from(byte[] v) { return new Rid(Arrays.copyOf(v, v.length)); } // RoutingId.from
        byte[] toBytes() { return value.clone(); } // RoutingId.toBytes
    }
    record Header(int command, int flags) {}
    record Reply(long correlation, int terminalResult, int failureCode) {}
    record ActorRef(Rid nodeRid, String actorId, long generation) {}
    record ActorRouteFence(ActorRef actor, long targetNodeGeneration, long authorityOwnerGeneration, long ownerLeaseGeneration) {}
    record ActorMessage(Long correlation, long operationHigh, long operationLow, ActorRouteFence target) {}

    private static IllegalArgumentException protocol(String message) { return new IllegalArgumentException(message); }

    // internal/service/ZLinkServiceM6AWireCodec.decodeHeader / decodeHeaderFields / requirePrefix (:645-683), called
    // from claimRecord (binding/ZLinkJavaRawMeshNode.java:6407-6409).
    static Header decodeHeader(byte[] frame) {
        if ((frame == null ? 0 : frame.length) < PREFIX_BYTES) throw protocol("truncated service wire prefix");
        if (Byte.toUnsignedInt(frame[0]) != ServiceWireConstants.MAGIC_0 || Byte.toUnsignedInt(frame[1]) != ServiceWireConstants.MAGIC_1)
            throw protocol("invalid service wire magic");
        if (Byte.toUnsignedInt(frame[2]) != ServiceWireConstants.WIRE_MAJOR) throw protocol("unsupported service wire major");
        int id = Byte.toUnsignedInt(frame[3]);
        if (!isKnownCommand(id)) throw protocol("unknown service command: " + id);
        int header = (id << Byte.SIZE) | Byte.toUnsignedInt(frame[4]);
        return new Header(header >>> Byte.SIZE, header & 0xff);
    }

    // internal/service/ZLinkServiceM6AWireCodec.decodeReplyHeader(ByteBuffer) (:386-408) + validateReply (:749-759).
    static Reply decodeReplyHeader(ByteBuffer frame) {
        if (frame.remaining() < PREFIX_BYTES) throw protocol("truncated service wire prefix");
        int offset = frame.position();
        if (Byte.toUnsignedInt(frame.get(offset)) != ServiceWireConstants.MAGIC_0 || Byte.toUnsignedInt(frame.get(offset + 1)) != ServiceWireConstants.MAGIC_1)
            throw protocol("invalid service wire magic");
        if (Byte.toUnsignedInt(frame.get(offset + 2)) != ServiceWireConstants.WIRE_MAJOR) throw protocol("unsupported service wire major");
        int id = Byte.toUnsignedInt(frame.get(offset + 3));
        if (!isKnownCommand(id)) throw protocol("unknown service command: " + id);
        int header = (id << Byte.SIZE) | Byte.toUnsignedInt(frame.get(offset + 4));
        if ((header >>> Byte.SIZE) != ServiceWireConstants.COMMAND_REPLY || (header & 0xff) != 0) throw protocol("invalid reply header");
        ByteBuffer reader = frame.slice().order(ByteOrder.BIG_ENDIAN).position(PREFIX_BYTES);
        if (reader.remaining() < 8) throw protocol("truncated correlation");
        long correlation = reader.getLong();
        if (correlation == 0) throw protocol("correlation must be non-zero");
        if (reader.remaining() < 4) throw protocol("truncated terminalResult");
        long terminalWide = Integer.toUnsignedLong(reader.getInt());
        if (terminalWide > Integer.MAX_VALUE) throw protocol("terminalResult exceeds JVM integer range");
        if (reader.remaining() < 4) throw protocol("truncated failureCode");
        long failureWide = Integer.toUnsignedLong(reader.getInt());
        if (failureWide > Integer.MAX_VALUE) throw protocol("failureCode exceeds JVM integer range");
        int terminal = (int) terminalWide, failure = (int) failureWide;
        if (!ServiceWireConstants.validTerminalFailure(terminal, failure)) throw protocol("invalid reply terminal fields");
        return new Reply(correlation, terminal, failure);
    }

    // internal/service/ZLinkServiceM6BWireCodec.decodeActorHeader (:219-273); Reader at :2488-2680.
    // Header only: no payload envelope, no metadata frame.
    static ActorMessage decodeActorHeader(byte[] frame) {
        Reader reader = new Reader(frame);
        Header header = reader.prefix();
        boolean request;
        if (header.command() == ServiceWireConstants.COMMAND_ACTOR_SEND) request = false;
        else if (header.command() == ServiceWireConstants.COMMAND_ACTOR_REQUEST) request = true;
        else throw protocol("command is not an Actor message");
        int boundFlags = ServiceWireConstants.FLAG_BOUND_SESSION | ServiceWireConstants.FLAG_SOURCE_SPOT_ID;
        if ((header.flags() & ~(ServiceWireConstants.FLAG_METADATA | boundFlags)) != 0
            || ((header.flags() & boundFlags) != 0 && (header.flags() & boundFlags) != boundFlags))
            throw protocol("unsupported Actor message flags");
        Long correlation = request ? reader.nonzeroU64("correlation") : null;
        long operationHigh = reader.bits64("operation.high");
        long operationLow = reader.bits64("operation.low");
        if (operationHigh == 0 && operationLow == 0) throw protocol("Actor operation id is zero");
        int hop = reader.u8("messageFollowHopCount");
        if (hop > MAX_HOP_COUNT) throw protocol("Actor Message Follow hop count exceeds its bound");
        String sourceActorId = reader.optionalText8("sourceActorId");
        if (sourceActorId != null) {
            long sourceGeneration = reader.nonzeroU64("sourceActorGeneration");
            if (sourceActorId.isBlank() || sourceGeneration <= 0) throw protocol("invalid Actor identity"); // ActorIdentity :1728
        }
        String targetActorId = reader.text8("targetActorId");
        long targetActorGeneration = reader.nonzeroU64("targetActorGeneration");
        Rid targetNodeRid = reader.rid("targetNodeRid");
        long tng = reader.nonzeroU64("targetNodeGeneration");
        long auth = reader.nonzeroU64("authorityOwnerGeneration");
        long lease = reader.nonzeroU64("expectedOwnerLeaseGeneration");
        // ActorRouteFence compact constructor (:1651-1665)
        if (targetActorGeneration <= 0 || tng == 0 || auth <= 0 || lease <= 0) throw protocol("Actor route fence generations must be nonzero");
        if ((header.flags() & boundFlags) == boundFlags) {
            reader.rid("sourceSessionRid");
            reader.nonzeroU64("sourceBindingGeneration");
            reader.nonzeroU64("sourceSessionSequence");
        }
        reader.end();
        return new ActorMessage(correlation, operationHigh, operationLow,
            new ActorRouteFence(new ActorRef(targetNodeRid, targetActorId, targetActorGeneration), tng, auth, lease));
    }

    // internal/service/ZLinkServiceWireCodec.decode(List.of(head)) (:45-72), used by validateCanonicalRelocationControl
    // (binding/ZLinkJavaRawMeshNode.java:9764-9770). The liveness-body check (:97-110) applies to liveness commands only.
    static void validateCanonicalRelocationControl(byte[] head) {
        List<byte[]> multipart = List.of(head);
        byte[] first = multipart.getFirst();
        if (first.length < PREFIX_BYTES || Byte.toUnsignedInt(first[0]) != ServiceWireConstants.MAGIC_0
            || Byte.toUnsignedInt(first[1]) != ServiceWireConstants.MAGIC_1) throw protocol("invalid service record prefix");
        int major = Byte.toUnsignedInt(first[2]);
        if (major != ServiceWireConstants.WIRE_MAJOR) throw protocol("unsupported service wire major: " + major);
        int command = Byte.toUnsignedInt(first[3]);
        int flags = Byte.toUnsignedInt(first[4]);
        if (!isKnownCommand(command)) throw protocol("unknown service command: " + command);
        int knownFlags = ServiceWireConstants.FLAG_METADATA | ServiceWireConstants.FLAG_BOUND_SESSION
            | ServiceWireConstants.FLAG_SOURCE_SPOT_ID | ServiceWireConstants.FLAG_EXTENSION;
        if ((flags & ~knownFlags) != 0) throw protocol("service record contains an unknown flag");
        if ((flags & ServiceWireConstants.FLAG_METADATA) != 0 && first.length - PREFIX_BYTES == 0) throw protocol("metadata flag requires a body frame");
        List<byte[]> body = first.length == PREFIX_BYTES ? List.of() : List.of(Arrays.copyOfRange(first, PREFIX_BYTES, first.length));
        if (body.size() > 1) throw protocol("unreachable");
        // isCanonicalRelocationControl(decoded.command()) (ZLinkJavaRawMeshNode.java:9784-9791)
        if (!(command == ServiceWireConstants.COMMAND_RELOCATION_READY || command == ServiceWireConstants.COMMAND_RELOCATION_FAILED
            || command == ServiceWireConstants.COMMAND_RELOCATION_DATA || command == ServiceWireConstants.COMMAND_RELOCATION_PREPARE
            || command == ServiceWireConstants.COMMAND_RELOCATION_CUTOVER || command == ServiceWireConstants.COMMAND_RELOCATION_STATE))
            throw new IllegalArgumentException("record is not a canonical relocation control command");
    }

    static boolean isKnownCommand(int command) { // internal/service/ZLinkServiceWireCodec.java:113-157
        return switch (command) {
            case ServiceWireConstants.COMMAND_HELLO, ServiceWireConstants.COMMAND_ADMIT, ServiceWireConstants.COMMAND_REJECT,
                ServiceWireConstants.COMMAND_UPDATE, ServiceWireConstants.COMMAND_LIVENESS_PROBE, ServiceWireConstants.COMMAND_LIVENESS_ACK,
                ServiceWireConstants.COMMAND_NODE_SEND, ServiceWireConstants.COMMAND_NODE_REQUEST, ServiceWireConstants.COMMAND_CHANNEL_SEND,
                ServiceWireConstants.COMMAND_CHANNEL_REQUEST, ServiceWireConstants.COMMAND_REPLY, ServiceWireConstants.COMMAND_SPOT_SEND,
                ServiceWireConstants.COMMAND_SPOT_REQUEST, ServiceWireConstants.COMMAND_LOGICAL_MULTICAST, ServiceWireConstants.COMMAND_ACTOR_SEND,
                ServiceWireConstants.COMMAND_ACTOR_REQUEST, ServiceWireConstants.COMMAND_ACTOR_LOOKUP, ServiceWireConstants.COMMAND_ACTOR_DESTROY,
                ServiceWireConstants.COMMAND_ACTOR_JOIN, ServiceWireConstants.COMMAND_ACTOR_LEFT, ServiceWireConstants.COMMAND_RELOCATION_READY,
                ServiceWireConstants.COMMAND_RELOCATION_FAILED, ServiceWireConstants.COMMAND_RELOCATION_DATA, ServiceWireConstants.COMMAND_REPLY_RELAY,
                ServiceWireConstants.COMMAND_RELOCATION_CUTOVER, ServiceWireConstants.COMMAND_RELOCATION_STATE, ServiceWireConstants.COMMAND_BOUND_SESSION_SEND,
                ServiceWireConstants.COMMAND_ACTOR_JOINED, ServiceWireConstants.COMMAND_BOUND_SESSION_BIND, ServiceWireConstants.COMMAND_INSTANCE_SPOT,
                ServiceWireConstants.COMMAND_RELOCATION_PREPARE, ServiceWireConstants.COMMAND_SESSION_RELOCATION_SEAL,
                ServiceWireConstants.COMMAND_SESSION_RELOCATION_SEALED, ServiceWireConstants.COMMAND_SESSION_RELOCATION_ROUTE,
                ServiceWireConstants.COMMAND_REPLY_RELAY_ACK, ServiceWireConstants.COMMAND_USER_SPOT_CREATE, ServiceWireConstants.COMMAND_USER_SPOT_CLOSE,
                ServiceWireConstants.COMMAND_ACTOR_CREATE, ServiceWireConstants.COMMAND_MESSAGE_FOLLOW, ServiceWireConstants.COMMAND_BOUND_SESSION_REPLACED,
                ServiceWireConstants.COMMAND_BOUND_SESSION_CLOSE, ServiceWireConstants.COMMAND_INSTANCE_SPOT_FOLLOW -> true;
            default -> false;
        };
    }

    // internal/service/ZLinkServiceM6BWireCodec.Reader (:2488-2680), the methods decodeActorHeader uses.
    private static final class Reader {
        private final ByteBuffer input;
        Reader(byte[] value) { input = ByteBuffer.wrap(value).order(ByteOrder.BIG_ENDIAN); }
        Header prefix() {
            if (input.remaining() < PREFIX_BYTES || u8("magic0") != ServiceWireConstants.MAGIC_0
                || u8("magic1") != ServiceWireConstants.MAGIC_1 || u8("major") != ServiceWireConstants.WIRE_MAJOR)
                throw protocol("invalid service wire prefix");
            return new Header(u8("command"), u8("flags"));
        }
        int u8(String field) { require(1, field); return Byte.toUnsignedInt(input.get()); }
        long nonzeroU64(String field) {
            require(Long.BYTES, field);
            long value = input.getLong();
            if (value == 0) throw protocol(field + " must be nonzero");
            return value;
        }
        long bits64(String field) { require(Long.BYTES, field); return input.getLong(); }
        Rid rid(String field) {
            int length = u8(field + ".length");
            if (length == 0) throw protocol(field + " must not be empty");
            byte[] bytes = new byte[length];
            require(length, field);
            input.get(bytes);
            return Rid.from(bytes);
        }
        String optionalText8(String field) { int length = u8(field + ".length"); return length == 0 ? null : text(length, field); }
        String text8(String field) {
            int length = u8(field + ".length");
            if (length == 0) throw protocol(field + " must not be empty");
            return text(length, field);
        }
        void end() { if (input.hasRemaining()) throw protocol("trailing bytes are forbidden"); }
        private void require(int length, String field) { if (input.remaining() < length) throw protocol("truncated " + field); }
        private String text(int length, String field) {
            byte[] bytes = new byte[length];
            require(length, field);
            input.get(bytes);
            try {
                String value = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
                if (value.indexOf('\0') >= 0 || !Arrays.equals(bytes, value.getBytes(StandardCharsets.UTF_8)))
                    throw protocol(field + " is not canonical UTF-8");
                return value;
            } catch (CharacterCodingException failure) {
                throw protocol(field + " is not canonical UTF-8");
            }
        }
    }

    // ---- spots/ZLinkCanonicalRelocationProtocol.decodePrepare (:43-61) ----
    record Prepare(UUID id, long targetAttemptGeneration, String coordinatorOwnerId, long coordinatorLeaseGeneration,
                   Rid coordinatorNodeRid, long coordinatorNodeGeneration, Rid targetNodeRid, long targetNodeGeneration,
                   long targetOwnerLeaseGeneration, int initiatorRole, String objectId, long objectGeneration,
                   long expectedAuthorityOwnerGeneration, Rid sourceNodeRid, long sourceNodeGeneration) {}

    static Prepare decodePrepare(byte[] encoded) {
        PReader reader = new PReader(encoded);
        if (reader.u8() != ServiceWireConstants.MAGIC_0 || reader.u8() != ServiceWireConstants.MAGIC_1
            || reader.u8() != ServiceWireConstants.WIRE_MAJOR || reader.u8() != ServiceWireConstants.COMMAND_RELOCATION_PREPARE
            || reader.u8() != 0) throw pinvalid("prefix");
        UUID id = reader.uuid();
        long attempt = reader.nonzero();
        // coordinator(reader) :238-241, compact constructor :311-317
        String ownerId = reader.text8(); long ownerLease = reader.nonzero(); Rid coordRid = reader.rid(); long coordGen = reader.nonzero();
        String storeVersion = reader.text16();
        requireText(ownerId); requireText(storeVersion);
        // target(reader) :250-252, :321-327
        Rid targetRid = reader.rid(); long targetGen = reader.nonzero(); String targetOwner = reader.text8(); long targetLease = reader.nonzero();
        requireText(targetOwner);
        int role = reader.role();
        // object(reader) :272-295, compact constructor :336-356
        int kind = reader.u8();
        PReader selected = reader.slice(reader.u16());
        String objectId; String stableType = ""; long objectGeneration; long authority;
        if (kind == 1 || kind == 2) { objectId = selected.text8(); objectGeneration = selected.nonzero(); authority = selected.nonzero(); }
        else if (kind == 3) { stableType = selected.text8(); objectId = selected.text8(); objectGeneration = selected.nonzero(); authority = 0; }
        else throw pinvalid("object kind");
        selected.end();
        requireText(objectId);
        if (kind == 3) requireText(stableType); else if (!stableType.isEmpty()) throw pinvalid("stateful object stable type");
        Rid sourceRid = reader.rid(); long sourceGen = reader.nonzero();
        // manifest(reader) :297-299, :362-372
        long totalLength = reader.u64(); int chunkCount = (int) reader.u32Unsigned(); long crc = reader.u32Unsigned();
        if (totalLength < 0 || totalLength > 274_877_906_944L) throw pinvalid("payload total length");
        if (chunkCount < 0 || chunkCount > 4_096) throw pinvalid("payload chunk count");
        if (crc < 0 || crc > 0xffff_ffffL) throw pinvalid("payload checksum");
        reader.u64(); // applicationVersion
        long deadline = reader.nonzero();
        reader.end();
        // Prepare compact constructor :390-408
        if (id.getMostSignificantBits() == 0 && id.getLeastSignificantBits() == 0) throw pinvalid("relocation id");
        if (role != 1) throw pinvalid("prepare sender role");
        if (deadline == 0) throw pinvalid("deadlineUnixMs");
        return new Prepare(id, attempt, ownerId, ownerLease, coordRid, coordGen, targetRid, targetGen, targetLease, role,
            objectId, objectGeneration, authority, sourceRid, sourceGen);
    }
    private static IllegalArgumentException pinvalid(String field) { return new IllegalArgumentException("invalid canonical relocation " + field); }
    private static void requireText(String value) { if (value == null || value.isBlank() || value.indexOf('\0') >= 0) throw pinvalid("text"); }

    // spots/ZLinkCanonicalRelocationProtocol.Reader (:633-740)
    private static final class PReader {
        private final ByteBuffer input;
        PReader(byte[] value) { input = ByteBuffer.wrap(value).order(ByteOrder.BIG_ENDIAN); }
        private PReader(ByteBuffer value) { input = value.order(ByteOrder.BIG_ENDIAN); }
        int u8() { require(1); return Byte.toUnsignedInt(input.get()); }
        int u16() { require(2); return Short.toUnsignedInt(input.getShort()); }
        long u32Unsigned() { require(4); return Integer.toUnsignedLong(input.getInt()); }
        long u64() { require(8); return input.getLong(); }
        long nonzero() { long value = u64(); if (value == 0) throw pinvalid("nonzero u64"); return value; }
        int role() { int value = u8(); if (value < 1 || value > 3) throw pinvalid("role"); return value; }
        UUID uuid() {
            UUID value = new UUID(u64(), u64());
            if (value.getMostSignificantBits() == 0 && value.getLeastSignificantBits() == 0) throw pinvalid("relocation id");
            return value;
        }
        Rid rid() { int length = u8(); if (length == 0) throw pinvalid("rid"); return Rid.from(bytes(length)); }
        String text8() { return text(u8()); }
        String text16() { return text(u16()); }
        PReader slice(int length) {
            require(length);
            ByteBuffer selected = input.slice();
            selected.limit(length);
            input.position(input.position() + length);
            return new PReader(selected);
        }
        byte[] bytes(int length) { require(length); byte[] value = new byte[length]; input.get(value); return value; }
        void end() { if (input.hasRemaining()) throw pinvalid("trailing bytes"); }
        private String text(int length) {
            if (length == 0) throw pinvalid("text");
            try {
                return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes(length))).toString();
            } catch (CharacterCodingException failure) { throw pinvalid("utf8"); }
        }
        private void require(int length) { if (length < 0 || input.remaining() < length) throw pinvalid("truncated"); }
    }
}
