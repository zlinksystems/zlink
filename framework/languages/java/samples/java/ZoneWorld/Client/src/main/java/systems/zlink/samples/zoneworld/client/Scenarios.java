package systems.zlink.samples.zoneworld.client;

import static systems.zlink.samples.zoneworld.client.ScenarioSupport.*;

import systems.zlink.samples.zoneworld.shared.Messages;
import systems.zlink.samples.zoneworld.shared.ZoneWorldNames;
import systems.zlink.samples.zoneworld.shared.ZoneWorldSpec;
import systems.zlink.stream.connector.ZLinkStreamMessage;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class Scenarios {
    @FunctionalInterface
    interface Scenario {
        void run(ClientOptions options) throws Exception;
    }

    private static final Duration TOPOLOGY_SETTLE_TIMEOUT = Duration.ofSeconds(5);

    private Scenarios() {}

    static Map<String, Scenario> clientDriven() {
        Map<String, Scenario> all = new LinkedHashMap<>();
        all.put("ZW-A1", Scenarios::a1);
        all.put("ZW-A2", Scenarios::a2);
        all.put("ZW-A3", Scenarios::a3);
        all.put("ZW-A4", Scenarios::a4);
        all.put("ZW-A5", Scenarios::a5);
        all.put("ZW-B1", Scenarios::b1);
        all.put("ZW-B2", Scenarios::b2);
        all.put("ZW-B3", Scenarios::b3);
        all.put("ZW-B5", Scenarios::b5);
        all.put("ZW-B6", Scenarios::b6);
        all.put("ZW-B7", Scenarios::b7);
        all.put("ZW-C1", Scenarios::c1);
        all.put("ZW-C4", Scenarios::c4);
        all.put("ZW-D1", Scenarios::d1);
        all.put("ZW-E1", Scenarios::e1);
        all.put("ZW-E2", Scenarios::e2);
        all.put("ZW-E3", Scenarios::e3);
        all.put("ZW-E4", Scenarios::e4);
        all.put("ZW-E6", Scenarios::e6);
        all.put("ZW-F1", Scenarios::f1);
        all.put("ZW-F3", Scenarios::f3);
        all.put("ZW-F4", Scenarios::f4);
        return all;
    }

    static Map<String, Scenario> runnerDriven() {
        Map<String, Scenario> all = new LinkedHashMap<>();
        all.put("LAYOUT", Scenarios::layout);
        all.put("ZW-B4", Scenarios::b4);
        all.put("ZW-B8", Scenarios::b8);
        all.put("ZW-C2", Scenarios::c2);
        all.put("ZW-C3", Scenarios::c3);
        all.put("ZW-E5-arm", Scenarios::e5Arm);
        all.put("ZW-E5", Scenarios::e5);
        all.put("ZW-G2", Scenarios::g2);
        all.put("ZW-G4", Scenarios::g4);
        all.put("ZW-G3-fresh", Scenarios::g3Fresh);
        all.put("ZW-G4-fresh", Scenarios::g4Fresh);
        return all;
    }

    private static void a1(ClientOptions options) {
        try (Game player = new Game(options, unique("a1"))) {
            Messages.JoinWorldNotify join = player.join();
            ensure(join.error() == null, "target admission completes before JoinWorldNotify");
            ensure(
                    "zone-nw".equals(join.zoneId()) && join.x() == 25 && join.y() == 25,
                    "canonical spawn is zone-nw (25,25)");
        }
    }

    private static void a2(ClientOptions options) {
        try (Game player = new Game(options, unique("a2"))) {
            ensure(player.join().error() == null, "JoinWorld succeeds");
            player.moveTo(28, 27);
        }
    }

    private static void a3(ClientOptions options) {
        try (Game player = new Game(options, unique("a3"));
                Probes probes = new Probes(options);
                Ops ops = new Ops(options)) {
            ensure(player.join().error() == null, "JoinWorld succeeds");
            reject(player, -1, 25, "OutOfRange");
            reject(player, 31, 25, "TooFar");
            player.moveTo(49, 49);
            reject(player, 50, 50, "DiagonalCrossing");
            resetMaintenance(ops);
            Messages.RelocationPairRes pair = probes.pair();
            ensure(pair.error() == null, "cross-owner pair exists");
            Edge edge = edge(pair.sourceZoneId(), pair.targetZoneId());
            player.moveTo(edge.source().x(), edge.source().y());
            String node = nodeOwning(ops.watch(), pair.targetZoneId());
            ops.maintenance(node, true);
            try {
                reject(player, edge.target().x(), edge.target().y(), "ZoneMaintenance");
            } finally {
                ops.maintenance(node, false);
            }
        }
    }

    private static void a4(ClientOptions options) {
        try (Game first = new Game(options, unique("a4-b"));
                Game second = new Game(options, unique("a4-a"))) {
            ensure(first.join().error() == null, "first JoinWorld succeeds");
            ensure(second.join().error() == null, "second JoinWorld succeeds");
            for (Game client : List.of(first, second)) {
                Messages.ZoneStateNotify state =
                        waitFor(
                                        client.connector,
                                        Messages.ZoneStateNotify.class,
                                        value ->
                                                has(value, first.playerId)
                                                        && has(value, second.playerId),
                                        Duration.ofSeconds(20))
                                .toCompletableFuture()
                                .join()
                                .payload();
                ensure(
                        has(state, first.playerId) && has(state, second.playerId),
                        "both clients observe both same-zone players");
            }
        }
    }

    private static void a5(ClientOptions options) {
        String firstId = unique("a5-\uE000");
        String secondId = unique("a5-\uD800\uDC00");
        try (Game first = new Game(options, firstId);
                Game second = new Game(options, secondId)) {
            ensure(first.join().error() == null, "first JoinWorld succeeds");
            ensure(second.join().error() == null, "second JoinWorld succeeds");
            Messages.ZoneStateNotify state =
                    waitFor(
                                    first.connector,
                                    Messages.ZoneStateNotify.class,
                                    value -> has(value, firstId) && has(value, secondId),
                                    Duration.ofSeconds(20))
                            .toCompletableFuture()
                            .join()
                            .payload();
            List<String> ids = state.players().stream().map(Messages.PlayerView::playerId).toList();
            ensure(
                    ids.equals(ids.stream().sorted(ZoneWorldSpec.UTF8_ORDER).toList()),
                    "Players are UTF-8 byte ordered");
            ensure(
                    state.players().stream()
                                            .filter(value -> firstId.equals(value.playerId()))
                                            .count()
                                    == 1
                            && state.zoneId()
                                    .equals(
                                            state.players().stream()
                                                    .filter(
                                                            value ->
                                                                    firstId.equals(
                                                                            value.playerId()))
                                                    .findFirst()
                                                    .orElseThrow()
                                                    .zoneId()),
                    "resident value wins over border copy");
        }
    }

    private static void b1(ClientOptions options) {
        try (Game west = new Game(options, unique("b1-w"));
                Game east = new Game(options, unique("b1-e"))) {
            ensure(west.join().error() == null, "west JoinWorld succeeds");
            ensure(east.join().error() == null, "east JoinWorld succeeds");
            east.moveTo(55, 25);
            CompletionStage<ZLinkStreamMessage<Messages.ZoneStateNotify>> visible =
                    waitFor(
                            east.connector,
                            Messages.ZoneStateNotify.class,
                            value -> "zone-ne".equals(value.zoneId()) && has(value, west.playerId),
                            Duration.ofSeconds(30));
            west.moveTo(45, 45);
            Messages.ZoneStateNotify neighbor = visible.toCompletableFuture().join().payload();
            Messages.PlayerView view =
                    neighbor.players().stream()
                            .filter(value -> west.playerId.equals(value.playerId()))
                            .findFirst()
                            .orElseThrow();
            ensure(
                    "zone-nw".equals(view.zoneId()) && view.x() >= 40,
                    "adjacent zone sees the border-band player");
            east.moveTo(55, 55);
            for (int i = 0; i < ZoneWorldSpec.BORDER_EXPIRY_TICKS * 2; i++) {
                Messages.ZoneStateNotify state =
                        waitFor(
                                        east.connector,
                                        Messages.ZoneStateNotify.class,
                                        value -> "zone-se".equals(value.zoneId()),
                                        Duration.ofSeconds(30))
                                .toCompletableFuture()
                                .join()
                                .payload();
                ensure(!has(state, west.playerId), "diagonal zone never sees border snapshot");
            }
        }
    }

    private static void b2(ClientOptions options) {
        String id = unique("b2");
        try (Probes probes = new Probes(options);
                Game player = new Game(options, id)) {
            Messages.RelocationPairRes pair = requiredPair(probes);
            ensure(player.join().error() == null, "JoinWorld succeeds");
            player.moveTo(center(pair.sourceZoneId()).x(), center(pair.sourceZoneId()).y());
            Messages.ActorLocationProbeRes before = probes.actor(id);
            player.moveTo(center(pair.targetZoneId()).x(), center(pair.targetZoneId()).y());
            Messages.ActorLocationProbeRes after = probes.actor(id);
            ensure(
                    before.ownerNodeRid().equals(pair.sourceOwnerNodeRid())
                            && after.ownerNodeRid().equals(pair.targetOwnerNodeRid())
                            && !before.ownerNodeRid().equals(after.ownerNodeRid()),
                    "actor crosses owners");
            Point target = center(pair.targetZoneId());
            player.moveTo(target.x() + (target.x() < 50 ? 1 : -1), target.y());
        }
        try (Game resumed = new Game(options, id)) {
            ensure(resumed.join().error() == null, "relocated identity rebinds");
        }
    }

    private static void b3(ClientOptions options) {
        String id = unique("b3");
        try (Probes probes = new Probes(options);
                Game player = new Game(options, id)) {
            Messages.RelocationPairRes pair = requiredPair(probes);
            ensure(player.join().error() == null, "JoinWorld succeeds");
            Point source = center(pair.sourceZoneId()), target = center(pair.targetZoneId());
            player.moveTo(source.x(), source.y());
            Messages.ActorLocationProbeRes before = probes.actor(id);
            player.moveTo(target.x(), target.y());
            Messages.ActorLocationProbeRes after = probes.actor(id);
            ensure(
                    before.actorId().equals(after.actorId())
                            && before.objectGeneration() == after.objectGeneration()
                            && !before.ownerNodeRid().equals(after.ownerNodeRid()),
                    "relocation preserves actor identity and advances owner");
        }
    }

    private static Follow preparedFollow(String prefix, ClientOptions options) {
        Probes probes = new Probes(options);
        Game player = new Game(options, unique(prefix));
        Messages.RelocationPairRes pair = requiredPair(probes);
        ensure(player.join().error() == null, "JoinWorld succeeds");
        Point source = center(pair.sourceZoneId()), target = center(pair.targetZoneId());
        player.moveTo(source.x(), source.y());
        Messages.ActorLocationProbeRes before = probes.actor(player.playerId);
        byte[] prime = "route-prime".getBytes(StandardCharsets.UTF_8);
        Messages.MessageFollowProbeRes primed =
                probes.probe(player.playerId, "prime-" + player.playerId, prime);
        ensure(Arrays.equals(prime, primed.payload()), "old owner route is primed");
        player.moveTo(target.x(), target.y());
        Messages.ActorLocationProbeRes after = probes.actor(player.playerId);
        ensure(
                after.objectGeneration() == before.objectGeneration()
                        && !after.ownerNodeRid().equals(before.ownerNodeRid()),
                "probe actor relocated");
        return new Follow(probes, player, after.objectGeneration());
    }

    private static void b5(ClientOptions options) {
        Follow value = preparedFollow("b5", options);
        Probes probes = value.probes();
        Game player = value.player();
        try (probes;
                player) {
            String id = "one-way-" + unique("b5");
            value.probes()
                    .sendProbe(
                            value.player().playerId,
                            id,
                            "one-way-payload".getBytes(StandardCharsets.UTF_8));
            System.out.println(
                    "message-follow-one-way completed actor="
                            + value.player().playerId
                            + " probe="
                            + id
                            + " generation="
                            + value.generation());
        }
    }

    private static void b6(ClientOptions options) {
        Follow value = preparedFollow("b6", options);
        Probes probes = value.probes();
        Game player = value.player();
        try (probes;
                player) {
            String id = "request-" + unique("b6");
            byte[] payload = "request-payload".getBytes(StandardCharsets.UTF_8);
            Messages.MessageFollowProbeRes reply =
                    value.probes().probe(value.player().playerId, id, payload);
            ensure(
                    id.equals(reply.probeId()) && Arrays.equals(payload, reply.payload()),
                    "followed request preserves payload and reply route");
            System.out.println(
                    "message-follow-request completed actor="
                            + value.player().playerId
                            + " request="
                            + id
                            + " generation="
                            + value.generation());
        }
    }

    private static void b7(ClientOptions options) {
        String id = unique("b7");
        try (Probes probes = new Probes(options);
                Game player = new Game(options, id)) {
            Messages.RelocationPairRes pair = requiredPair(probes);
            ensure(player.join().error() == null, "JoinWorld succeeds");
            Point source = center(pair.sourceZoneId()), target = center(pair.targetZoneId());
            player.moveTo(source.x(), source.y());
            Messages.ActorLocationProbeRes home = probes.actor(id);
            player.moveTo(target.x(), target.y());
            Messages.ActorLocationProbeRes away = probes.actor(id);
            Messages.ZoneChangedNotify returned = player.moveTo(source.x(), source.y());
            player.moveTo(source.x(), source.y() + 3);
            Messages.ActorLocationProbeRes back = probes.actor(id);
            ensure(
                    returned != null
                            && id.equals(returned.playerId())
                            && home.objectGeneration() == away.objectGeneration()
                            && home.objectGeneration() == back.objectGeneration()
                            && home.ownerNodeRid().equals(back.ownerNodeRid()),
                    "A-B-A identity and binding survive");
        }
    }

    private static void layout(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            var observed = ops.watch();
            var nodes = observed.nodes();
            var zones = nodes.stream().flatMap(node -> node.zones().stream()).toList();
            ensure(
                    nodes.size() == 2
                            && zones.size() == ZoneWorldSpec.zones().size()
                            && new java.util.HashSet<>(zones)
                                    .equals(new java.util.HashSet<>(ZoneWorldSpec.zones())),
                    "Ops must report every ZoneId exactly once");
            for (var node : nodes)
                System.out.println(
                        "ops-zone-owner node="
                                + node.nodeId()
                                + " zones="
                                + String.join(",", node.zones()));
            for (var sourceZone : ZoneWorldSpec.zones()) {
                if (!ZoneWorldSpec.isWest(sourceZone)) continue;
                for (var targetZone : ZoneWorldSpec.adjacentZones(sourceZone)) {
                    if (ZoneWorldSpec.isNorth(sourceZone) != ZoneWorldSpec.isNorth(targetZone))
                        continue;
                    String source = nodeOwning(observed, sourceZone);
                    String target = nodeOwning(observed, targetZone);
                    if (!source.equals(target)) {
                        var bot =
                                ZoneWorldSpec.bots().stream()
                                        .filter(
                                                value ->
                                                        value.dirX() > 0
                                                                && ZoneWorldSpec.zoneOf(
                                                                                value.x(),
                                                                                value.y())
                                                                        .equals(sourceZone))
                                        .findFirst()
                                        .orElseThrow();
                        System.out.println(
                                "ops-bot-boundary bot="
                                        + bot.id()
                                        + " source="
                                        + source
                                        + " target="
                                        + target);
                        return;
                    }
                }
            }
            throw new IllegalStateException("Ops layout has no cross-owner X boundary");
        }
    }

    private static void c1(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            Messages.WatchNodesRes nodes = ops.watch();
            ensure(
                    nodes.nodes().stream()
                                    .filter(value -> value.registered() && value.connected())
                                    .count()
                            >= 2,
                    "two ZoneNodes are independently registered and connected");
        }
    }

    private static void c4(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            CompletionStage<ZLinkStreamMessage<Messages.NodeAlertNotify>> alert =
                    waitFor(
                            ops.connector,
                            Messages.NodeAlertNotify.class,
                            value -> "TimerHandlerFailed".equals(value.kind()),
                            Duration.ofSeconds(40));
            ops.watch();
            Messages.NodeAlertNotify observed = alert.toCompletableFuture().join().payload();
            ensure(
                    ops.watch().nodes().stream()
                            .anyMatch(value -> value.nodeId().equals(observed.nodeId())),
                    "timer failure alert names a current node");
        }
    }

    private static void d1(ClientOptions options) {
        List<Game> players = new ArrayList<>();
        try {
            for (String zone : ZoneWorldSpec.zones()) {
                Game player =
                        new Game(options, unique(ZoneWorldNames.d1ScenarioPlayerIdPrefix(zone)));
                players.add(player);
                ensure(player.join().error() == null, "JoinWorld succeeds");
                Point point = center(zone);
                player.moveTo(point.x(), point.y());
            }
            if (!options.testD1SourceLeaveFile().isBlank()) {
                waitForRunnerFile(
                        Path.of(options.testD1SourceLeaveFile()),
                        "ZW-D1 source Spot did not hold the resident removal");
            }
            List<CompletionStage<ZLinkStreamMessage<Messages.WorldAnnounceNotify>>> waits =
                    players.stream()
                            .map(
                                    player ->
                                            waitFor(
                                                    player.connector,
                                                    Messages.WorldAnnounceNotify.class,
                                                    value -> true,
                                                    REQUEST_TIMEOUT))
                            .toList();
            try (Ops ops = new Ops(options)) {
                Messages.AnnounceWorldRes published =
                        request(
                                ops.connector,
                                new Messages.AnnounceWorldReq("maintenance in 10 minutes"),
                                Messages.AnnounceWorldRes.class);
                for (CompletionStage<ZLinkStreamMessage<Messages.WorldAnnounceNotify>> wait : waits)
                    ensure(
                            published
                                    .announcementId()
                                    .equals(
                                            wait.toCompletableFuture()
                                                    .join()
                                                    .payload()
                                                    .announcementId()),
                            "every zone client receives the same announcement");
                for (Game player : players)
                    player.connector
                            .expectNone(Messages.WorldAnnounceNotify.class)
                            .within(Duration.ofSeconds(3))
                            .submit()
                            .toCompletableFuture()
                            .join();
            }
        } finally {
            players.forEach(Game::close);
        }
    }

    private static void waitForRunnerFile(Path path, String failure) {
        for (int attempt = 0; !Files.exists(path); attempt++) {
            if (attempt >= 200) throw new IllegalStateException(failure);
            delay(Duration.ofMillis(50));
        }
    }

    private static void e1(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            resetMaintenance(ops);
            Messages.WatchNodesRes before = ops.watch();
            Messages.NodeView target =
                    before.nodes().stream()
                            .filter(Messages.NodeView::registered)
                            .max(Comparator.comparing(Messages.NodeView::nodeId))
                            .orElseThrow();
            Map<String, Boolean> others =
                    before.nodes().stream()
                            .filter(value -> !value.nodeId().equals(target.nodeId()))
                            .collect(
                                    java.util.stream.Collectors.toMap(
                                            Messages.NodeView::nodeId,
                                            Messages.NodeView::maintenance));
            Messages.SetMaintenanceRes set = ops.maintenance(target.nodeId(), true);
            try {
                ensure(set.error() == null && set.enabled(), "target desired state is stored");
                Messages.WatchNodesRes after = ops.watch();
                ensure(
                        after.nodes().stream()
                                .filter(value -> value.nodeId().equals(target.nodeId()))
                                .findFirst()
                                .orElseThrow()
                                .maintenance(),
                        "target alone enters maintenance");
                for (var entry : others.entrySet())
                    ensure(
                            after.nodes().stream()
                                            .filter(value -> value.nodeId().equals(entry.getKey()))
                                            .findFirst()
                                            .orElseThrow()
                                            .maintenance()
                                    == entry.getValue(),
                            "non-target maintenance is unchanged");
            } finally {
                ops.maintenance(target.nodeId(), false);
            }
        }
    }

    private static void e2(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            resetMaintenance(ops);
            String node = nodeOwning(ops.watch(), "zone-nw");
            ops.maintenance(node, true);
            try (Game player = new Game(options, unique("e2"))) {
                ensure(
                        "ZoneMaintenance".equals(player.join().error()),
                        "target OnActorJoin rejects a new entry");
            } finally {
                ops.maintenance(node, false);
            }
        }
    }

    private static void e3(ClientOptions options) {
        try (Ops ops = new Ops(options);
                Game player = new Game(options, unique("e3"))) {
            resetMaintenance(ops);
            ensure(player.join().error() == null, "JoinWorld succeeds");
            String node = nodeOwning(ops.watch(), "zone-nw");
            ops.maintenance(node, true);
            try {
                player.moveTo(30, 30);
            } finally {
                ops.maintenance(node, false);
            }
        }
    }

    private static void e4(ClientOptions options) {
        try (Ops ops = new Ops(options);
                Game player = new Game(options, unique("e4"))) {
            resetMaintenance(ops);
            List<List<String>> pairs =
                    List.of(
                            List.of("zone-nw", "zone-ne"),
                            List.of("zone-nw", "zone-sw"),
                            List.of("zone-ne", "zone-se"),
                            List.of("zone-sw", "zone-se"));
            // Read the current Ops roster until the initial reports have settled.
            long deadline = System.nanoTime() + TOPOLOGY_SETTLE_TIMEOUT.toNanos();
            Messages.WatchNodesRes nodes;
            List<String> selected;
            while (true) {
                Messages.WatchNodesRes observed = ops.watch();
                selected =
                        pairs.stream()
                                .filter(
                                        pair ->
                                                observed.nodes().stream()
                                                        .anyMatch(
                                                                node ->
                                                                        node.registered()
                                                                                && node.zones()
                                                                                        .containsAll(
                                                                                                pair)))
                                .findFirst()
                                .orElse(null);
                if (selected != null) {
                    nodes = observed;
                    break;
                }
                ensure(
                        System.nanoTime() - deadline < 0,
                        "ZW-E4 requires two adjacent zones currently owned by the same ZoneNode");
                delay(Duration.ofMillis(100));
            }
            List<String> pair = selected;
            String node =
                    nodes.nodes().stream()
                            .filter(value -> value.registered() && value.zones().containsAll(pair))
                            .findFirst()
                            .orElseThrow()
                            .nodeId();
            Edge edge = edge(pair.get(0), pair.get(1));
            ensure(player.join().error() == null, "JoinWorld succeeds");
            player.moveTo(edge.source().x(), edge.source().y());
            ops.maintenance(node, true);
            try {
                reject(player, edge.target().x(), edge.target().y(), "ZoneMaintenance");
            } finally {
                ops.maintenance(node, false);
            }
        }
    }

    private static void e6(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            Messages.NodeView target =
                    ops.watch().nodes().stream()
                            .filter(Messages.NodeView::registered)
                            .findFirst()
                            .orElseThrow();
            Messages.NodeDiagnosticsRes result =
                    request(
                            ops.connector,
                            new Messages.NodeDiagnosticsReq(target.nodeId()),
                            Messages.NodeDiagnosticsRes.class);
            ensure(
                    result.error() == null
                            && result.nodeId().equals(target.nodeId())
                            && !result.zones().isEmpty()
                            && result.playerCount() >= 0,
                    "diagnostics returns current zones, count and maintenance");
        }
    }

    private static void f1(ClientOptions options) {
        try (Game player = new Game(options, unique("f1"))) {
            CompletionStage<ZLinkStreamMessage<Messages.ZoneStateNotify>> first =
                    waitFor(
                            player.connector,
                            Messages.ZoneStateNotify.class,
                            value -> value.players().stream().anyMatch(Messages.PlayerView::isBot),
                            Duration.ofSeconds(30));
            ensure(player.join().error() == null, "JoinWorld succeeds");
            Messages.ZoneStateNotify state = first.toCompletableFuture().join().payload();
            Map<String, Point> bots = new java.util.HashMap<>();
            state.players().stream()
                    .filter(Messages.PlayerView::isBot)
                    .forEach(value -> bots.put(value.playerId(), new Point(value.x(), value.y())));
            waitFor(
                            player.connector,
                            Messages.ZoneStateNotify.class,
                            value ->
                                    value.players().stream()
                                            .anyMatch(
                                                    bot ->
                                                            bot.isBot()
                                                                    && bots.containsKey(
                                                                            bot.playerId())
                                                                    && (bots.get(bot.playerId()).x()
                                                                                    != bot.x()
                                                                            || bots.get(
                                                                                                    bot
                                                                                                            .playerId())
                                                                                            .y()
                                                                                    != bot.y())),
                            Duration.ofSeconds(30))
                    .toCompletableFuture()
                    .join();
        }
    }

    private static void f3(ClientOptions options) {
        try (Ops ops = new Ops(options);
                Game player = new Game(options, unique("f3"))) {
            resetMaintenance(ops);
            Messages.JoinWorldNotify join = player.join();
            ensure(join.error() == null, "JoinWorld failed: " + join.error());
            waitFor(
                            player.connector,
                            Messages.ZoneStateNotify.class,
                            state ->
                                    state.players().stream()
                                            .anyMatch(
                                                    bot ->
                                                            "bot-nw-x".equals(bot.playerId())
                                                                    && "zone-nw"
                                                                            .equals(bot.zoneId())
                                                                    && bot.x() >= 25
                                                                    && bot.x() <= 35),
                            Duration.ofSeconds(45))
                    .toCompletableFuture()
                    .join();
            String node = nodeOwning(ops.watch(), "zone-ne");
            ops.maintenance(node, true);
            try {
                Messages.ZoneStateNotify boundary =
                        waitFor(
                                        player.connector,
                                        Messages.ZoneStateNotify.class,
                                        value -> {
                                            Messages.PlayerView candidate = aboutToCross(value);
                                            return candidate != null
                                                    && "bot-nw-x".equals(candidate.playerId())
                                                    && "zone-nw".equals(candidate.zoneId());
                                        },
                                        Duration.ofSeconds(45))
                                .toCompletableFuture()
                                .join()
                                .payload();
                Messages.PlayerView bot = aboutToCross(boundary);
                int initial = bot.x();
                Messages.ZoneStateNotify reversed =
                        waitFor(
                                        player.connector,
                                        Messages.ZoneStateNotify.class,
                                        value ->
                                                value.players().stream()
                                                        .anyMatch(
                                                                candidate ->
                                                                        candidate
                                                                                        .playerId()
                                                                                        .equals(
                                                                                                bot
                                                                                                        .playerId())
                                                                                && candidate.x()
                                                                                        < initial),
                                        Duration.ofSeconds(45))
                                .toCompletableFuture()
                                .join()
                                .payload();
                ensure(
                        reversed.players().stream()
                                .anyMatch(value -> value.playerId().equals(bot.playerId())),
                        "rejected bot reverses direction");
            } finally {
                ops.maintenance(node, false);
            }
        }
    }

    private static void f4(ClientOptions options) {
        try (Game player = new Game(options, unique("f4"));
                Ops ops = new Ops(options)) {
            ensure(player.join().error() == null, "JoinWorld succeeds");
            request(
                    ops.connector,
                    new Messages.AnnounceWorldReq("bots receive nothing"),
                    Messages.AnnounceWorldRes.class);
            reject(player, -40, player.y, "OutOfRange");
            ensure(
                    waitFor(
                                    player.connector,
                                    Messages.ZoneStateNotify.class,
                                    value ->
                                            value.players().stream()
                                                    .anyMatch(Messages.PlayerView::isBot),
                                    Duration.ofSeconds(20))
                            .toCompletableFuture()
                            .join()
                            .payload()
                            .players()
                            .stream()
                            .anyMatch(Messages.PlayerView::isBot),
                    "no-push traffic runs alongside bots");
        }
    }

    private static void b4(ClientOptions options) {
        try (Probes probes = new Probes(options);
                Ops ops = new Ops(options)) {
            Messages.RelocationPairRes pair = requiredPair(probes);
            Edge edge = edge(pair.sourceZoneId(), pair.targetZoneId());
            try (Game source = new Game(options, unique("b4-source"));
                    Game target = new Game(options, unique("b4-target"))) {
                ensure(source.join().error() == null, "source JoinWorld succeeds");
                ensure(target.join().error() == null, "target JoinWorld succeeds");
                source.moveTo(edge.source().x(), edge.source().y());
                CompletionStage<ZLinkStreamMessage<Messages.ZoneStateNotify>> visible =
                        waitFor(
                                source.connector,
                                Messages.ZoneStateNotify.class,
                                value ->
                                        value.zoneId().equals(pair.sourceZoneId())
                                                && value.players().stream()
                                                        .anyMatch(
                                                                player ->
                                                                        player.playerId()
                                                                                        .equals(
                                                                                                target.playerId)
                                                                                && player.zoneId()
                                                                                        .equals(
                                                                                                pair
                                                                                                        .targetZoneId())),
                                Duration.ofSeconds(30));
                target.moveTo(edge.target().x(), edge.target().y());
                visible.toCompletableFuture().join();
                String node = nodeOwning(ops.watch(), pair.targetZoneId());
                CompletionStage<ZLinkStreamMessage<Messages.NodeStatusNotify>> dropped =
                        waitFor(
                                ops.connector,
                                Messages.NodeStatusNotify.class,
                                value -> value.nodeId().equals(node) && !value.connected(),
                                Duration.ofSeconds(60));
                System.out.println("scenario ZW-B4 armed node=" + node);
                dropped.toCompletableFuture().join();
                CompletionStage<ZLinkStreamMessage<Messages.ZoneStateNotify>> expired =
                        waitFor(
                                source.connector,
                                Messages.ZoneStateNotify.class,
                                value ->
                                        value.zoneId().equals(pair.sourceZoneId())
                                                && !has(value, target.playerId),
                                Duration.ofSeconds(60));
                expired.toCompletableFuture().join();
            }
        }
    }

    private static void c2(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            String node =
                    ops.watch().nodes().stream()
                            .filter(Messages.NodeView::connected)
                            .max(Comparator.comparing(Messages.NodeView::nodeId))
                            .orElseThrow()
                            .nodeId();
            CompletionStage<ZLinkStreamMessage<Messages.NodeStatusNotify>> dropped =
                    waitFor(
                            ops.connector,
                            Messages.NodeStatusNotify.class,
                            value -> value.nodeId().equals(node) && !value.connected(),
                            Duration.ofSeconds(60));
            System.out.println("scenario ZW-C2 armed node=" + node);
            ensure(
                    !dropped.toCompletableFuture().join().payload().connected(),
                    "runtime event reports disconnect");
        }
    }

    private static void c3(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            String node =
                    ops.watch().nodes().stream()
                            .filter(Messages.NodeView::registered)
                            .max(Comparator.comparing(Messages.NodeView::nodeId))
                            .orElseThrow()
                            .nodeId();
            CompletionStage<ZLinkStreamMessage<Messages.NodeStatusNotify>> expired =
                    waitFor(
                            ops.connector,
                            Messages.NodeStatusNotify.class,
                            value -> value.nodeId().equals(node) && !value.registered(),
                            Duration.ofSeconds(60));
            System.out.println("scenario ZW-C3 armed node=" + node);
            ensure(
                    !expired.toCompletableFuture().join().payload().registered(),
                    "report expires after TTL");
        }
    }

    private static void e5Arm(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            String node = "zone-node-2";
            Messages.SetMaintenanceRes result = ops.maintenance(node, true);
            ensure(result.enabled(), "maintenance is stored before restart");
            System.out.println("scenario ZW-E5-arm armed node=" + node);
        }
    }

    private static void e5(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            String nodeId = "zone-node-2";
            // Consume status in arrival order so readiness before the stop cannot be reused.
            ops.watch();
            Duration observationTimeout = Duration.ofSeconds(20);
            long deadline = System.nanoTime() + observationTimeout.toNanos();
            CompletionStage<ZLinkStreamMessage<Messages.NodeStatusNotify>> targetStopped =
                    ops.connector
                            .waitFor(Messages.NodeStatusNotify.class)
                            .timeout(observationTimeout)
                            .submit(Messages.NodeStatusNotify.class);
            System.out.println("scenario ZW-E5 restore armed");
            for (; ; ) {
                Messages.NodeStatusNotify node =
                        targetStopped.toCompletableFuture().join().payload();
                if (node.nodeId().equals(nodeId) && !node.connected()) break;
                long remaining = deadline - System.nanoTime();
                ensure(remaining > 0, "E5 stopped status observation timed out");
                targetStopped =
                        ops.connector
                                .waitFor(Messages.NodeStatusNotify.class)
                                .timeout(Duration.ofNanos(remaining))
                                .submit(Messages.NodeStatusNotify.class);
            }
            deadline = System.nanoTime() + observationTimeout.toNanos();
            CompletionStage<ZLinkStreamMessage<Messages.NodeStatusNotify>> replacementReady =
                    ops.connector
                            .waitFor(Messages.NodeStatusNotify.class)
                            .timeout(observationTimeout)
                            .submit(Messages.NodeStatusNotify.class);
            System.out.println("scenario ZW-E5 replacement waiting");
            for (; ; ) {
                Messages.NodeStatusNotify node =
                        replacementReady.toCompletableFuture().join().payload();
                if (node.nodeId().equals(nodeId) && node.registered() && node.connected()) break;
                long remaining = deadline - System.nanoTime();
                ensure(remaining > 0, "E5 replacement status observation timed out");
                replacementReady =
                        ops.connector
                                .waitFor(Messages.NodeStatusNotify.class)
                                .timeout(Duration.ofNanos(remaining))
                                .submit(Messages.NodeStatusNotify.class);
            }
            Messages.NodeDiagnosticsRes diagnostics =
                    request(
                            ops.connector,
                            new Messages.NodeDiagnosticsReq(nodeId),
                            Messages.NodeDiagnosticsRes.class);
            try {
                ensure(
                        diagnostics.error() == null && diagnostics.maintenance(),
                        "restart restores stored maintenance");
            } finally {
                ops.maintenance(nodeId, false);
            }
        }
    }

    private static void g2(ClientOptions options) {
        try (Ops ops = new Ops(options)) {
            Messages.NodeView node =
                    ops.watch().nodes().stream()
                            .filter(value -> value.registered() && value.connected())
                            .findFirst()
                            .orElseThrow();
            resetMaintenance(ops);
            ops.maintenance(node.nodeId(), true);
            try {
                Messages.NodeDiagnosticsRes diagnostics =
                        request(
                                ops.connector,
                                new Messages.NodeDiagnosticsReq(node.nodeId()),
                                Messages.NodeDiagnosticsRes.class);
                ensure(
                        diagnostics.error() == null && diagnostics.nodeId().equals(node.nodeId()),
                        "reverse-started node accepts operations");
            } finally {
                ops.maintenance(node.nodeId(), false);
            }
        }
    }

    private static void g4(ClientOptions options) {
        try (Ops ops = new Ops(options);
                Probes probes = new Probes(options)) {
            // The runner crashes zone-node-2, so the pending join must target a zone that node
            // owns. The probe pair spans the two owners; the side zone-node-2 owns is the target.
            Messages.NodeView east =
                    ops.watch().nodes().stream()
                            .filter(value -> value.nodeId().equals("zone-node-2"))
                            .findFirst()
                            .orElseThrow();
            Messages.RelocationPairRes observed = requiredPair(probes);
            Messages.RelocationPairRes pair;
            if (east.zones().contains(observed.targetZoneId())) {
                pair = observed;
            } else if (east.zones().contains(observed.sourceZoneId())) {
                pair =
                        new Messages.RelocationPairRes(
                                observed.targetZoneId(),
                                observed.sourceZoneId(),
                                observed.targetOwnerNodeRid(),
                                observed.sourceOwnerNodeRid(),
                                null);
            } else {
                throw new IllegalStateException(
                        "zone-node-2 owns neither probed zone: zones=" + east.zones());
            }
            Edge edge = edge(pair.sourceZoneId(), pair.targetZoneId());
            try (Game player = new Game(options, unique("g4-crash"))) {
                ensure(player.join().error() == null, "JoinWorld succeeds");
                player.moveTo(edge.source().x(), edge.source().y());
                // The join stays pending until the owner dies, so its first terminal result is the
                // crash verdict: Unavailable from the crash, DeadlineExceeded when nothing crashed.
                CompletionStage<ZLinkStreamMessage<Messages.CrashRelocationProbeRes>> failed =
                        waitFor(
                                player.connector,
                                Messages.CrashRelocationProbeRes.class,
                                value -> true,
                                Duration.ofSeconds(60));
                player.connector
                        .send(
                                new Messages.CrashRelocationProbeMsg(
                                        edge.target().x(), edge.target().y()))
                        .submit()
                        .toCompletableFuture()
                        .join();
                System.out.println(
                        "scenario ZW-G4 armed node=zone-node-2 zone=" + pair.targetZoneId());
                Messages.CrashRelocationProbeRes terminal =
                        failed.toCompletableFuture().join().payload();
                ensure(
                        "Unavailable".equals(terminal.error()),
                        "crashed Ready owner terminates in-flight operation Unavailable, got "
                                + terminal.error());
            }
        }
    }

    private static void g3Fresh(ClientOptions options) {
        replacementFresh(options, "g3");
    }

    private static void g4Fresh(ClientOptions options) {
        replacementFresh(options, "g4");
    }

    private static void replacementFresh(ClientOptions options, String scenario) {
        try (Probes probes = new Probes(options)) {
            for (int i = 0; i < 16; i++) {
                Messages.FreshActorProbeRes created = probes.fresh(unique(scenario + "-fresh"));
                ensure(
                        created.error() == null && created.objectGeneration() > 0,
                        "replacement accepts a fresh actor");
                System.out.println(
                        "scenario ZW-"
                                + scenario.toUpperCase()
                                + "-fresh owner="
                                + created.ownerNodeRid()
                                + " actor="
                                + created.actorId());
            }
        }
    }

    private static void b8(ClientOptions options) throws Exception {
        try (Probes probes = new Probes(options)) {
            Messages.RelocationPairRes pair = requiredPair(probes);
            Edge edge = edge(pair.sourceZoneId(), pair.targetZoneId());
            String id = unique("b8-seal");
            try (Game player = new Game(options, id)) {
                ensure(player.join().error() == null, "JoinWorld succeeds");
                player.moveTo(edge.source().x(), edge.source().y());
                CompletableFuture<String> disconnected = new CompletableFuture<>();
                player.connector.onDisconnected(
                        event -> {
                            disconnected.complete(event.closeReason().toString());
                            return CompletableFuture.completedFuture(null);
                        });
                System.out.println(
                        "scenario ZW-B8 armed actor=" + id + " target=" + pair.targetZoneId());
                Path arm = Path.of(options.faultArmFile());
                waitForRunnerFile(arm, "runner did not arm command 44 block");
                player.move(edge.target().x(), edge.target().y());
                String reason =
                        disconnected.orTimeout(60, java.util.concurrent.TimeUnit.SECONDS).join();
                System.out.println("scenario ZW-B8 disconnected reason=" + reason);
                for (int i = 0; Files.exists(arm); i++) {
                    if (i >= 600)
                        throw new IllegalStateException(
                                "ZW-B8 precondition unmet: runner did not prove command-44"
                                        + " interception and target relocation commit");
                    delay(Duration.ofMillis(100));
                }
                player.connector.connect().submit().toCompletableFuture().join();
                Messages.JoinWorldNotify rebound = player.join();
                ensure(rebound.error() == null, "reconnect JoinWorld failed: " + rebound.error());
                ensure(id.equals(rebound.playerId()), "reconnect preserves the PlayerId");
                ensure(
                        pair.targetZoneId().equals(rebound.zoneId()),
                        "reconnect rebinds the existing relocated actor at the target zone");
            }
        }
    }

    private static Messages.RelocationPairRes requiredPair(Probes probes) {
        Messages.RelocationPairRes pair = probes.pair();
        ensure(pair.error() == null, "probe discovers a cross-owner adjacent pair");
        return pair;
    }

    private static String nodeOwning(Messages.WatchNodesRes nodes, String zone) {
        return nodes.nodes().stream()
                .filter(value -> value.zones().contains(zone))
                .findFirst()
                .orElseThrow()
                .nodeId();
    }

    private static void resetMaintenance(Ops ops) {
        for (Messages.NodeView node : ops.watch().nodes())
            if (node.registered()) ops.maintenance(node.nodeId(), false);
    }

    private static void reject(Game player, int x, int y, String reason) {
        CompletionStage<ZLinkStreamMessage<Messages.MoveRejectedNotify>> waiting =
                waitFor(
                        player.connector,
                        Messages.MoveRejectedNotify.class,
                        value -> true,
                        Duration.ofSeconds(20));
        int beforeX = player.x, beforeY = player.y;
        player.move(x, y);
        Messages.MoveRejectedNotify rejected = waiting.toCompletableFuture().join().payload();
        ensure(
                reason.equals(rejected.reason())
                        && rejected.x() == beforeX
                        && rejected.y() == beforeY,
                "rejection reason/order and unchanged coordinate: " + reason);
    }

    private static boolean has(Messages.ZoneStateNotify state, String playerId) {
        return state.players().stream().anyMatch(value -> playerId.equals(value.playerId()));
    }

    private static Messages.PlayerView aboutToCross(Messages.ZoneStateNotify state) {
        return state.players().stream()
                .filter(
                        value ->
                                value.isBot()
                                        && value.playerId().endsWith("-x")
                                        && (("zone-nw".equals(value.zoneId())
                                                        && value.x() + ZoneWorldSpec.BOT_STEP >= 50)
                                                || ("zone-ne".equals(value.zoneId())
                                                        && value.x() - ZoneWorldSpec.BOT_STEP
                                                                < 50)))
                .findFirst()
                .orElse(null);
    }

    private record Follow(Probes probes, Game player, long generation) {}
}
