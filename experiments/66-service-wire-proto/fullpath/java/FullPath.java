package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;
import java.io.IOException;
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
    static boolean text(String value, int min, int max) {
        int count = value.getBytes(StandardCharsets.UTF_8).length;
        return count >= min && count <= max && value.indexOf('\0') < 0;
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
    private static Fence copy(ServiceWireCodec.ActorRouteFence f) {
        return new Fence(f.actor().actorId().value(), ByteString.copyFrom(f.targetNodeRid().value()),
            f.actor().objectGeneration().value(), f.targetNodeGeneration().value(),
            f.expectedAuthorityOwnerGeneration().value(), f.expectedOwnerLeaseGeneration().value());
    }
    private static Fence copy(ServiceWireCodec.SpotRouteFence f) {
        return new Fence(f.spot().spotId().value(), ByteString.copyFrom(f.targetNodeRid().value()),
            f.spot().objectGeneration().value(), f.targetNodeGeneration().value(),
            f.expectedAuthorityOwnerGeneration().value(), f.expectedOwnerLeaseGeneration().value());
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
                yield join(peer, payload, v.getCorrelation(), copy(v.getActor()), copy(v.getTargetSpot()));
            }
            case REPLY -> {
                check(frames.size() <= 2, "reply");
                var v = record.getReply();
                validateReply(v);
                yield reply(peer, payload, v.getCorrelation(), v.getTerminalResultValue() - 1, v.getFailureCodeValue() - 1);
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
    private static Projection receiveToday(List<byte[]> frames, Peer peer) throws IOException {
        var command = ServiceWireCodec.decodeCommand(frames, CONTEXT);
        return switch (command) {
            case ServiceWireCodec.ActorSendCommand v ->
                actor(24, peer, frames.getLast(), 0, v.operation().high().value(), v.operation().low().value(), copy(v.targetActor()));
            case ServiceWireCodec.ActorRequestCommand v ->
                actor(25, peer, frames.getLast(), v.correlation().value(), v.operation().high().value(), v.operation().low().value(), copy(v.targetActor()));
            case ServiceWireCodec.ActorJoinCommand v ->
                join(peer, v.payload() == null ? null : frames.getLast(), v.correlation().value(), copy(v.actor()), copy(v.targetSpot()));
            case ServiceWireCodec.ReplyCommand v ->
                reply(peer, v.payload() == null ? null : frames.getLast(), v.correlation().value(), v.terminalResult().wire, v.failureCode().wire);
            case ServiceWireCodec.RelocationPrepareCommand v -> {
                var t = v.target();
                var c = v.coordinator();
                String id;
                long generation, authority;
                switch (v.object()) {
                    case ServiceWireCodec.RelocationObjectIdentityActor a -> {
                        id = a.actor().actorId().value();
                        generation = a.actor().objectGeneration().value();
                        authority = a.expectedAuthorityOwnerGeneration().value();
                    }
                    case ServiceWireCodec.RelocationObjectIdentityUserSpot s -> {
                        id = s.spot().spotId().value();
                        generation = s.spot().objectGeneration().value();
                        authority = s.expectedAuthorityOwnerGeneration().value();
                    }
                    case ServiceWireCodec.RelocationObjectIdentityInstanceSpot s -> {
                        id = s.spotId().value();
                        generation = s.objectGeneration().value();
                        authority = 0;
                    }
                }
                var targetRid = ByteString.copyFrom(t.targetNodeRid().value());
                var coordinatorRid = ByteString.copyFrom(c.coordinatorNodeRid().value());
                check(switch (v.initiatorRole()) {
                    case TARGET -> matches(peer, targetRid, t.targetNodeGeneration().value());
                    case COORDINATOR -> matches(peer, coordinatorRid, c.coordinatorNodeGeneration().value());
                    case SOURCE -> matches(peer, ByteString.copyFrom(v.sourceNodeRid().value()), v.sourceNodeGeneration().value());
                }, "admitted-source-fence");
                var first = new Fence(id, targetRid, generation, t.targetNodeGeneration().value(), authority, t.targetOwnerLeaseGeneration().value());
                var second = new Fence(c.coordinatorOwnerId().value(), coordinatorRid, c.coordinatorLeaseGeneration().value(),
                    c.coordinatorNodeGeneration().value(), 0, 0);
                yield new Projection(40, peer.serial(), null, 0, v.relocation().high().value(), v.relocation().low().value(),
                    v.targetAttemptGeneration().value(), first, second);
            }
            default -> throw new IllegalArgumentException("header");
        };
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
                    mailbox(row, today, count, Math.min(10000, iterations), false);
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
