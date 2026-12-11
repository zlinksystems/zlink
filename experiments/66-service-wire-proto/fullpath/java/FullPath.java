package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import java.io.IOException;
import com.google.protobuf.UnsafeByteOperations;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import zlink.framework.service.v1.ServiceWireV1.*;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;
import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec;
import static systems.zlink.framework.runtime.internal.service.Rules.*;

final class FullPath {
    private record Fence(String id, ByteString node, long generation, long nodeGeneration, long authority, long lease) {}
    private record Projection(int command, int connection, byte[] payload, long correlation,
                              long high, long low, long attempt, Fence first, Fence second) {}
    private record Peer(ByteString rid, long generation, int serial) {}
    private record Fixture(String label, List<byte[]> today, List<byte[]> pass, ByteString rid, long generation) {}

    private static final ServiceWireCodec.DecoderContext CONTEXT = new ServiceWireCodec.DecoderContext(
        ServiceWireCodec.MeshOperationKind.ACTOR_REQUEST, null, null, 65536L, 65000L);
    private static final HexFormat HEX = HexFormat.of();

    static void check(boolean ok, String rule) {
        if (!ok) throw new IllegalArgumentException(rule);
    }
    // UTF-8 length by scanning chars, no allocation (as a generated validator would). Matches
    // String.getBytes(UTF_8).length: surrogate pair = 4 bytes, lone surrogate = 1 byte ('?').
    static boolean text(String value, int min, int max) {
        int count = 0;
        boolean nul = false;
        for (int i = 0, n = value.length(); i < n; ++i) {
            char c = value.charAt(i);
            if (c < 0x80) {
                nul |= c == 0;
                count += 1;
            } else if (c < 0x800) {
                count += 2;
            } else if (Character.isHighSurrogate(c)) {
                if (i + 1 < n && Character.isLowSurrogate(value.charAt(i + 1))) {
                    ++i;
                    count += 4;
                } else {
                    count += 1;
                }
            } else if (Character.isLowSurrogate(c)) {
                count += 1;
            } else {
                count += 3;
            }
        }
        return count >= min && count <= max && !nul;
    }
    static boolean rid(ByteString value) { return !value.isEmpty() && value.size() <= 255; }
    static boolean nz(long value) { return value > 0; }
    static boolean small(int value, int max) { return value >= 0 && value <= max; }
    static boolean nonzeroPair(long high, long low) { return (high | low) != 0; }
    static boolean logicalLength(long value) { return value >= 0 && value <= 274877906944L; }
    static boolean applicationVersion(long value) { return value >= 0; }
    private static final int[] TERMINAL_BY_FAILURE = {0, 102, 105, 107, 107, 105, 102, 107, 102, 102,
        102, 102, 104, 105, 102, 106, 104, 105, 106, 105, 105, 107, 106};
    static boolean terminalFailure(int terminal, int failure) {
        int t = terminal - 1, f = failure - 1;
        return switch (t) {
            case 0, 101, 103, 108, 109, 110, 111, 112, 113 -> f == 0;
            default -> (f == 33 || f == 34 ? 107 : f == 35 ? 105 : TERMINAL_BY_FAILURE[f]) == t;
        };
    }
    static void validateMetadata(MetadataFrame value) {
        check(value.getSerializedSize() <= 1024 && value.getItemsCount() <= 255, "metadata-frame");
        var keys = new HashSet<String>();
        for (var item : value.getItemsList()) {
            check(text(item.getKey(), 1, 255), "text8");
            check(item.hasValue() && text(item.getValue(), 0, 1024), "metadata-value");
            check(keys.add(item.getKey()), "metadata-frame");
        }
    }

    private static Fence copy(ActorRouteFence f) {
        return new Fence(f.getActorId(), ByteString.copyFrom(f.getTargetNodeRid().asReadOnlyByteBuffer()),
            f.getActorObjectGeneration(), f.getTargetNodeGeneration(), f.getExpectedAuthorityOwnerGeneration(), f.getExpectedOwnerLeaseGeneration());
    }
    private static Fence copy(SpotRouteFence f) {
        return new Fence(f.getSpotId(), ByteString.copyFrom(f.getTargetNodeRid().asReadOnlyByteBuffer()),
            f.getSpotObjectGeneration(), f.getTargetNodeGeneration(), f.getExpectedAuthorityOwnerGeneration(), f.getExpectedOwnerLeaseGeneration());
    }
    // Runtime head decode result (RuntimePort.ActorRouteFence = ZLinkServiceM6BWireCodec.ActorRouteFence, decoded at
    // ZLinkJavaRawMeshNode.java:6564). RoutingId.toBytes() is the one owning copy of the node rid; unsafeWrap adds none.
    private static Fence copy(RuntimePort.ActorRouteFence f) {
        var a = f.actor();
        return new Fence(a.actorId(), UnsafeByteOperations.unsafeWrap(a.nodeRid().toBytes()), a.generation(),
            f.targetNodeGeneration(), f.authorityOwnerGeneration(), f.ownerLeaseGeneration());
    }
    // Runtime join decode result (ServiceWirePilotCodec.Fence, decodeActorJoin28 at ZLinkJavaRawMeshNode.java:8540).
    private static Fence copy(ServiceWirePilotCodec.Fence f) {
        return new Fence(f.id(), ByteString.copyFrom(f.targetNodeRid()), f.generation(),
            f.targetNodeGeneration(), f.expectedAuthorityOwnerGeneration(), f.expectedOwnerLeaseGeneration());
    }
    private static boolean matches(Peer peer, ByteString id, long generation) {
        return generation == peer.generation() && id.equals(peer.rid());
    }
    private static Projection actor(int command, Peer peer, byte[] payload, long correlation, long high, long low, Fence target) {
        check(matches(peer, target.node(), target.nodeGeneration()), "target-node-fence");
        return new Projection(command, peer.serial(), payload, correlation, high, low, 0, target, null);
    }
    private static Projection join(Peer peer, byte[] payload, long correlation, Fence actor, Fence spot) {
        check(matches(peer, actor.node(), actor.nodeGeneration()), "admitted-source-fence");
        return new Projection(28, peer.serial(), payload, correlation, 0, 0, 0, actor, spot);
    }
    private static Projection reply(Peer peer, byte[] payload, long correlation, long terminal, long failure) {
        check(correlation == 3, "reply-correlation");
        check((terminal == 0) == (payload != null), "reply-payload");
        return new Projection(20, peer.serial(), payload, correlation, terminal, failure, 0, null, null);
    }
    private static Projection receivePass(List<byte[]> frames, Peer peer) throws IOException {
        var record = ServiceRecord.parseFrom(frames.getFirst());
        byte[] payload = frames.size() == 2 ? frames.get(1) : null;
        return switch (record.getCommandCase()) {
            case ACTOR_SEND -> {
                check(frames.size() == 2, "actorSend");
                var v = record.getActorSend();
                validateActorSend(v);
                yield actor(24, peer, payload, 0, v.getOperation().getHigh(), v.getOperation().getLow(), copy(v.getTargetActor()));
            }
            case ACTOR_REQUEST -> {
                check(frames.size() == 2, "actorRequest");
                var v = record.getActorRequest();
                validateActorRequest(v);
                yield actor(25, peer, payload, v.getCorrelation(), v.getOperation().getHigh(), v.getOperation().getLow(), copy(v.getTargetActor()));
            }
            case ACTOR_JOIN -> {
                check(frames.size() <= 2, "actorJoin");
                var v = record.getActorJoin();
                validateActorJoin(v);
                // Same payload work as the runtime join receive (the pilot codec decodes the payload
                // envelope of frames[1]): decode it with the generated envelope decoder, result discarded
                // apart from presence (today's join.payload() == null test).
                var envelope = frames.size() == 2 ? ServiceWireCodec.decodeApplicationPayloadEnvelopeV1(frames.get(1), CONTEXT) : null;
                yield join(peer, envelope == null ? null : payload, v.getCorrelation(), copy(v.getActor()), copy(v.getTargetSpot()));
            }
            case REPLY -> {
                check(frames.size() <= 2, "reply");
                var v = record.getReply();
                validateReply(v);
                var projected = reply(peer, payload, v.getCorrelation(), v.getTerminalResultValue() - 1, v.getFailureCodeValue() - 1);
                if (payload != null) scanReplyEnvelope(ByteBuffer.wrap(payload));
                yield projected;
            }
            case RELOCATION_PREPARE -> {
                check(frames.size() == 1, "relocationPrepare");
                var v = record.getRelocationPrepare();
                validateRelocationPrepare(v);
                var t = v.getTarget();
                var c = v.getCoordinator();
                var o = v.getObject();
                String id;
                long generation, authority;
                if (o.hasCase1()) {
                    id = o.getCase1().getActorId();
                    generation = o.getCase1().getActorObjectGeneration();
                    authority = o.getCase1().getExpectedAuthorityOwnerGeneration();
                } else if (o.hasCase2()) {
                    id = o.getCase2().getSpotId();
                    generation = o.getCase2().getSpotObjectGeneration();
                    authority = o.getCase2().getExpectedAuthorityOwnerGeneration();
                } else {
                    id = o.getCase3().getSpotId();
                    generation = o.getCase3().getObjectGeneration();
                    authority = 0;
                }
                check(switch (v.getInitiatorRoleValue()) {
                    case 3 -> matches(peer, t.getTargetNodeRid(), t.getTargetNodeGeneration());
                    case 4 -> matches(peer, c.getCoordinatorNodeRid(), c.getCoordinatorNodeGeneration());
                    default -> matches(peer, v.getSourceNodeRid(), v.getSourceNodeGeneration());
                }, "admitted-source-fence");
                var first = new Fence(id, ByteString.copyFrom(t.getTargetNodeRid().asReadOnlyByteBuffer()),
                    generation, t.getTargetNodeGeneration(), authority, t.getTargetOwnerLeaseGeneration());
                var second = new Fence(c.getCoordinatorOwnerId(), ByteString.copyFrom(c.getCoordinatorNodeRid().asReadOnlyByteBuffer()),
                    c.getCoordinatorLeaseGeneration(), c.getCoordinatorNodeGeneration(), 0, 0);
                yield new Projection(40, peer.serial(), null, 0, v.getRelocation().getHigh(),
                    v.getRelocation().getLow(), v.getTargetAttemptGeneration(), first, second);
            }
            default -> throw new IllegalArgumentException("ServiceRecord");
        };
    }
    // Runtime receive-time decode, mirrored (p66c main 5a5ee62607). Frame-count checks stay as in pass 4.
    // Common claim step for every record: wire.decodeHeader(head) (ZLinkJavaRawMeshNode.java:6407-6409).

    // Port of ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrameView(ByteBuffer) up to the part table
    // (ZLinkServiceM6AWireCodec.java:574-596, 1055-1160): envelope header scan, no payload copy. The fixture reply
    // payload carries the fixture profile, not the framework-multipart profile, so the runtime's profile check
    // and part-table walk (:600-625) are not reproduced (미확인: cost of the part walk for real multipart replies).
    // Called by both sides on the reply payload frame.
    static void scanReplyEnvelope(ByteBuffer frame) {
        ByteBuffer reader = frame.slice().order(java.nio.ByteOrder.BIG_ENDIAN);
        if (scanU8(reader) != 1) throw new IllegalArgumentException("invalid application payload version");
        if (scanU32(reader) != reader.remaining()) throw new IllegalArgumentException("application payload body length mismatch");
        scanText8(reader);
        scanText8(reader);
        if (scanU32(reader) != reader.remaining()) throw new IllegalArgumentException("application payload length mismatch");
    }
    private static int scanU8(ByteBuffer input) {
        if (input.remaining() < 1) throw new IllegalArgumentException("truncated");
        return Byte.toUnsignedInt(input.get());
    }
    private static long scanU32(ByteBuffer input) {
        if (input.remaining() < 4) throw new IllegalArgumentException("truncated");
        return Integer.toUnsignedLong(input.getInt());
    }
    // Reader.text8 + decodeText (ZLinkServiceM6AWireCodec.java:1055-1062, 1122-1127: byte[] copy, canonical UTF-8
    // check without NUL, new String).
    private static String scanText8(ByteBuffer input) {
        if (!input.hasRemaining()) throw new IllegalArgumentException("truncated length");
        int length = Byte.toUnsignedInt(input.get());
        if (length == 0 || input.remaining() < length) throw new IllegalArgumentException("text8");
        byte[] bytes = new byte[length];
        input.get(bytes);
        if (!canonicalUtf8WithoutNul(bytes)) throw new IllegalArgumentException("not canonical UTF-8");
        return new String(bytes, StandardCharsets.UTF_8);
    }
    // ZLinkServiceM6AWireCodec.java:1133-1171.
    private static boolean canonicalUtf8WithoutNul(byte[] bytes) {
        int index = 0;
        while (index < bytes.length) {
            int lead = bytes[index] & 0xff;
            if (lead < 0x80) {
                if (lead == 0) return false;
                index++;
                continue;
            }
            int length, minimum;
            if (lead >= 0xc2 && lead <= 0xdf) { length = 2; minimum = 0x80; }
            else if (lead >= 0xe0 && lead <= 0xef) { length = 3; minimum = 0x800; }
            else if (lead >= 0xf0 && lead <= 0xf4) { length = 4; minimum = 0x10000; }
            else return false;
            if (index + length > bytes.length) return false;
            int codePoint = lead & (0xff >> (length + 1));
            for (int next = 1; next < length; next++) {
                int continuation = bytes[index + next] & 0xff;
                if ((continuation & 0xc0) != 0x80) return false;
                codePoint = (codePoint << 6) | (continuation & 0x3f);
            }
            if (codePoint < minimum || codePoint > 0x10ffff || (codePoint >= 0xd800 && codePoint <= 0xdfff)) return false;
            index += length;
        }
        return true;
    }

    private static Projection receiveToday(List<byte[]> frames, Peer peer) throws IOException {
        byte[] head = frames.getFirst();
        var header = RuntimePort.decodeHeader(head); // ZLinkJavaRawMeshNode.java:6407-6409
        switch (header.command()) {
            case ServiceWireConstants.COMMAND_ACTOR_SEND, ServiceWireConstants.COMMAND_ACTOR_REQUEST -> {
                // Head-only decode at receive: statefulWire.decodeActorHeader(head) (ZLinkJavaRawMeshNode.java:6564,
                // ZLinkServiceM6BWireCodec.java:219). The payload envelope is consumer work after dispatch.
                boolean request = header.command() == ServiceWireConstants.COMMAND_ACTOR_REQUEST;
                check(frames.size() == 2, request ? "actorRequest" : "actorSend");
                var v = RuntimePort.decodeActorHeader(head);
                return actor(request ? 25 : 24, peer, frames.getLast(), request ? v.correlation() : 0,
                    v.operationHigh(), v.operationLow(), copy(v.target()));
            }
            case ServiceWireConstants.COMMAND_ACTOR_JOIN -> {
                // Receive-time decode: ServiceWirePilotCodec.decodeActorJoin28(frames), payload envelope included
                // (ZLinkJavaRawMeshNode.java:8540; frame-count check :8531-8535).
                check(frames.size() <= 2, "actorJoin");
                var v = ServiceWirePilotCodec.decodeActorJoin28(frames);
                return join(peer, v.payload() == null ? null : frames.getLast(), v.correlation(), copy(v.actor()), copy(v.targetSpot()));
            }
            case ServiceWireConstants.COMMAND_REPLY -> {
                // Generic reply completion (ZLinkJavaRawMeshNode.java:5815-5850): frame count 1..2, 21-byte head
                // rule, decodeReplyHeader, terminal/payload-count check, then the payload envelope scan.
                check(frames.size() <= 2, "reply");
                check(head.length == 21, "reply-head");
                var v = RuntimePort.decodeReplyHeader(ByteBuffer.wrap(head));
                if ((v.terminalResult() == 0) != (frames.size() == 2)) throw new IllegalArgumentException("reply-payload");
                if (v.terminalResult() == 0) scanReplyEnvelope(ByteBuffer.wrap(frames.getLast()));
                return reply(peer, v.terminalResult() == 0 ? frames.getLast() : null, v.correlation(), v.terminalResult(), v.failureCode());
            }
            case ServiceWireConstants.COMMAND_RELOCATION_PREPARE -> {
                // Receive-time decode of the prepare record: validateCanonicalRelocationControl(head) then
                // ZLinkCanonicalRelocationProtocol.decodePrepare(head) (ZLinkJavaRawMeshNode.java:6456-6462, 9764;
                // ZLinkCanonicalRelocationStateMachine.java:1138); ported in RuntimePort.
                check(frames.size() == 1, "relocationPrepare");
                RuntimePort.validateCanonicalRelocationControl(head);
                var v = RuntimePort.decodePrepare(head);
                var targetRid = UnsafeByteOperations.unsafeWrap(v.targetNodeRid().toBytes());
                var coordinatorRid = UnsafeByteOperations.unsafeWrap(v.coordinatorNodeRid().toBytes());
                check(matches(peer, UnsafeByteOperations.unsafeWrap(v.sourceNodeRid().toBytes()), v.sourceNodeGeneration()),
                    "admitted-source-fence");
                var first = new Fence(v.objectId(), targetRid, v.objectGeneration(), v.targetNodeGeneration(),
                    v.expectedAuthorityOwnerGeneration(), v.targetOwnerLeaseGeneration());
                var second = new Fence(v.coordinatorOwnerId(), coordinatorRid, v.coordinatorLeaseGeneration(),
                    v.coordinatorNodeGeneration(), 0, 0);
                return new Projection(40, peer.serial(), null, 0, v.id().getMostSignificantBits(), v.id().getLeastSignificantBits(),
                    v.targetAttemptGeneration(), first, second);
            }
            default -> throw new IllegalArgumentException("header");
        }
    }
    private static long touchFence(Fence f) {
        return f == null ? 0 : f.id().length() ^ f.id().charAt(0) ^ f.node().byteAt(0)
            ^ f.generation() ^ f.nodeGeneration() ^ f.authority() ^ f.lease();
    }
    private static long touch(Projection value) {
        return value.command() ^ value.connection() ^ value.correlation() ^ value.high()
            ^ value.low() ^ value.attempt() ^ touchFence(value.first()) ^ touchFence(value.second())
            ^ (value.payload() == null ? 0 : value.payload().length);
    }

    private static long mailbox(Fixture row, boolean today, int connections, int iterations, boolean measure)
        throws IOException, InterruptedException {
        final int capacity = 256;
        var peers = IntStream.range(0, connections).mapToObj(i -> new Peer(row.rid(), row.generation(), i)).toArray(Peer[]::new);
        var queue = new Projection[capacity];
        var offered = new AtomicInteger();
        var consumed = new AtomicInteger();
        var ready = new CountDownLatch(1);
        var checksum = new long[1];
        var consumer = new Thread(() -> {
            ready.countDown();
            for (int i = 0; i < iterations; ++i) {
                int available;
                while ((available = offered.getAcquire()) <= i) {
                    if (Thread.currentThread().isInterrupted()) return;
                    Thread.yield();
                }
                int slot = i % capacity;
                checksum[0] += touch(queue[slot]);
                queue[slot] = null;
                consumed.setRelease(i + 1);
            }
        });
        consumer.start();
        ready.await();
        long start = measure ? System.nanoTime() : 0;
        boolean published = false;
        try {
            for (int i = 0; i < iterations; ++i) {
                var peer = peers[i % connections];
                var record = today ? receiveToday(row.today(), peer) : receivePass(row.pass(), peer);
                while (i - consumed.getAcquire() >= capacity) Thread.yield();
                queue[i % capacity] = record;
                offered.setRelease(i + 1);
            }
            published = true;
        } finally {
            if (!published) consumer.interrupt();
            consumer.join();
        }
        if (measure) {
            double seconds = (System.nanoTime() - start) / 1e9;
            System.out.printf(Locale.ROOT, "%s %s %d %.2f %.4f %s%n", row.label(), today ? "today" : "pass4",
                connections, iterations / seconds, seconds * 1e6 / iterations, Long.toUnsignedString(checksum[0]));
        }
        return checksum[0];
    }
    // Time-based warmup, identical for both sides: repeat the same mailbox call until >= 1.0 s of wall time.
    private static void warmup(Fixture row, boolean today, int connections, int iterations)
        throws IOException, InterruptedException {
        long deadline = System.nanoTime() + 1_000_000_000L;
        int chunk = Math.min(10000, iterations);
        do mailbox(row, today, connections, chunk, false);
        while (System.nanoTime() < deadline);
    }
    private static Fixture fixture(String line) {
        String[] fields = line.split("\t");
        var today = Arrays.stream(fields[2].split(",")).map(HEX::parseHex).toList();
        byte[] head = HEX.parseHex(fields[3]);
        var pass = today.size() > 1 ? List.of(head, today.getLast()) : List.of(head);
        return new Fixture(fields[0] + " " + fields[1], today, pass,
            ByteString.copyFrom(HEX.parseHex(fields[4])), Long.parseLong(fields[5]));
    }
    public static void main(String[] args) throws Exception {
        var fixtures = Files.readAllLines(Path.of("fixtures.tsv")).stream().map(FullPath::fixture).toList();
        check(fixtures.size() == 9, "fixtures");
        if (args.length == 4 && args[0].equals("--measure")) {
            int count = Integer.parseInt(args[1]), iterations = Integer.parseInt(args[2]);
            boolean todayFirst = args[3].equals("today-first");
            for (var row : fixtures)
                for (boolean today : new boolean[]{todayFirst, !todayFirst}) {
                    warmup(row, today, count, iterations);
                    mailbox(row, today, count, iterations, true);
                }
            return;
        }
        check(args.length == 0, "arguments");
        for (var row : fixtures) {
            var peer = new Peer(row.rid(), row.generation(), 0);
            var today = receiveToday(row.today(), peer);
            var pass = receivePass(row.pass(), peer);
            check(today.equals(pass) && (row.pass().size() == 1 || pass.payload() == row.pass().get(1)), "projection");
            check(Arrays.equals(ServiceRecord.parseFrom(row.pass().getFirst()).toByteArray(), row.pass().getFirst()), "protobuf round-trip");
            var legacy = ServiceWireCodec.decodeCommand(row.today(), CONTEXT);
            var reencoded = ServiceWireCodec.encodeCommandFrames(legacy, CONTEXT);
            check(reencoded.size() == row.today().size(), "today round-trip frame count");
            for (int i = 0; i < reencoded.size(); ++i) check(Arrays.equals(reencoded.get(i), row.today().get(i)), "today round-trip bytes");
            for (int count : new int[]{1, 4})
                check(mailbox(row, true, count, 513, false) == mailbox(row, false, count, 513, false), "mailbox");
            System.out.println("round-trip " + row.label());
        }
        var negatives = Files.readAllLines(Path.of("invalid.tsv"));
        check(!negatives.isEmpty(), "negative fixtures");
        for (String line : negatives) {
            String[] f = line.split("\t", -1);
            var row = fixtures.get(Integer.parseInt(f[0]));
            byte[] head = HEX.parseHex(f[1]);
            var frames = f[3].equals("1") ? List.of(head, row.pass().get(1)) : List.of(head);
            boolean rejected = false;
            try { receivePass(frames, new Peer(row.rid(), row.generation(), 0)); }
            catch (IllegalArgumentException error) { rejected = error.getMessage().equals(f[2]); }
            check(rejected, f[2]);
            System.out.println("reject " + f[2]);
        }
    }
}
