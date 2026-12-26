package systems.zlink.samples.zoneworld.server.zone.spots;

import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.samples.zoneworld.dynamic.BorderSubscriptionHandlers;
import systems.zlink.samples.zoneworld.server.configuration.NodeCensus;
import systems.zlink.samples.zoneworld.server.configuration.NodeMaintenanceState;
import systems.zlink.samples.zoneworld.server.configuration.SampleTopology;
import systems.zlink.samples.zoneworld.server.zone.actors.PlayerActor;
import systems.zlink.samples.zoneworld.shared.Messages;
import systems.zlink.samples.zoneworld.shared.ZoneWorldNames;
import systems.zlink.samples.zoneworld.shared.ZoneWorldSpec;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** The authoritative state holder for one logical Zone Spot. */
public final class ZoneSpot implements ZLinkSpot<PlayerActor> {
    private final ZLinkSpotContext context;
    private final NodeMaintenanceState maintenance;
    private final NodeCensus census;
    private final ZLinkActorClient actorClient;
    private final SampleTopology topology;
    final Map<String, PlayerActor> residents = new HashMap<>();
    // Projection copy for rendering and border sync. PlayerActor owns the authoritative position.
    private final Map<String, Messages.PlayerView> positions = new HashMap<>();
    private final Map<String, Messages.EnterZoneReq> pendingJoins = new HashMap<>();
    private final Map<String, BorderSnapshot> borderSnapshots = new HashMap<>();
    private ZLinkTimer tickTimer;
    private ZLinkTimer botTimer;
    private long tick;
    private PlayerActor testD1LeavingPlayer;

    public ZoneSpot(
            ZLinkSpotContext context,
            NodeMaintenanceState maintenance,
            NodeCensus census,
            ZLinkActorClient actorClient,
            SampleTopology topology) {
        this.context = context;
        this.maintenance = maintenance;
        this.census = census;
        this.actorClient = actorClient;
        this.topology = topology;
    }

    @Override
    public ZLinkSpotContext context() {
        return context;
    }

    @Override
    public void configure() {
        // The topic selects the two incoming routes for this Zone Spot, so payload handling
        // does not repeat that routing decision by filtering on its destination zone.
        for (String fromZoneId : ZoneWorldSpec.adjacentZones(context.spotId())) {
            context.handlers()
                    .addHandler(BorderSubscriptionHandlers.forRoute(fromZoneId, context.spotId()));
        }
    }

    @Override
    public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
        return CompletableFuture.completedFuture(ZLinkSpotCreateResponse.accept());
    }

    @Override
    public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
            String actorId, ZLinkMessage request) {
        Messages.EnterZoneReq join = request.decode(Messages.EnterZoneReq.class);
        String zone = context.spotId();
        if (!actorId.equals(join.playerId())
                || !zone.equals(ZoneWorldSpec.zoneOf(join.x(), join.y()))) {
            return CompletableFuture.completedFuture(
                    ZLinkSpotActorJoinResult.reject(
                            new Messages.EnterZoneRes(zone, "InvalidZone")));
        }
        // --8<-- [start:doc-zw-admission]
        if (maintenance.rejectsArrival(topology.nodeId(), zone, join.fromZoneId())) {
            return CompletableFuture.completedFuture(
                    ZLinkSpotActorJoinResult.reject(
                            new Messages.EnterZoneRes(zone, "ZoneMaintenance")));
        }
        if (join.crashBoundaryProbe()) {
            System.out.println("crash-boundary join pending zone=" + zone + " actor=" + actorId);
            return new CompletableFuture<>();
        }
        pendingJoins.put(actorId, join);
        return CompletableFuture.completedFuture(
                ZLinkSpotActorJoinResult.accept(new Messages.EnterZoneRes(zone, null)));
        // --8<-- [end:doc-zw-admission]
    }

    @Override
    public CompletionStage<Void> onJoinedActor(PlayerActor actor) {
        Messages.EnterZoneReq join = pendingJoins.remove(actor.actorId());
        if (join == null) {
            return CompletableFuture.completedFuture(null);
        }
        actor.applyAtZone(join.x(), join.y(), context.spotId(), join.isBot());
        residents.put(actor.actorId(), actor);
        positions.put(
                actor.actorId(),
                new Messages.PlayerView(
                        actor.actorId(), join.x(), join.y(), context.spotId(), join.isBot()));
        census.record(context.spotId(), residents.size());
        System.out.println(
                "zone actor joined zone="
                        + context.spotId()
                        + " actor="
                        + actor.actorId()
                        + " generation="
                        + actor.context().objectGeneration()
                        + " player="
                        + actor.actorId()
                        + ", bot="
                        + actor.isBot()
                        + ", initial="
                        + join.initialEntry());
        if (actor.isBot()) return CompletableFuture.completedFuture(null);
        if (!join.initialEntry()) {
            return actor.send(new Messages.ZoneChangedNotify(actor.actorId(), context.spotId()));
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> onLeaveActor(PlayerActor actor) {
        String markerFile = topology.testD1SourceLeaveFile();
        // NW and NE share an owner in this lane. Retain the NW resident through the announcement.
        if (markerFile != null
                && !markerFile.isBlank()
                && context.spotId().equals("zone-nw")
                && actor.actorId()
                        .startsWith(ZoneWorldNames.d1ScenarioPlayerIdPrefix("zone-ne") + "-")) {
            testD1LeavingPlayer = actor;
            try {
                Files.writeString(Path.of(markerFile), actor.actorId());
            } catch (IOException error) {
                removeLeavingActor(actor);
                return CompletableFuture.failedFuture(error);
            }
            System.out.println(
                    "ZW-D1 test held source leave zone="
                            + context.spotId()
                            + " actor="
                            + actor.actorId());
        } else {
            removeLeavingActor(actor);
        }
        return CompletableFuture.completedFuture(null);
    }

    private void removeLeavingActor(PlayerActor actor) {
        if (actor == testD1LeavingPlayer) testD1LeavingPlayer = null;
        if (residents.remove(actor.actorId(), actor)) {
            positions.remove(actor.actorId());
        }
        census.record(context.spotId(), residents.size());
        System.out.println(
                "zone actor left zone=" + context.spotId() + " actor=" + actor.actorId());
    }

    @Override
    public CompletionStage<Void> onDisconnectActor(PlayerActor actor) {
        if (residents.remove(actor.actorId(), actor)) {
            positions.remove(actor.actorId());
        }
        census.record(context.spotId(), residents.size());
        System.out.println(
                "zone actor disconnected zone=" + context.spotId() + " actor=" + actor.actorId());
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> onInitialize() {
        census.hostZone(context.spotId());
        CompletionStage<ZLinkTimer> tick =
                context.addTimer(
                        "zone-tick",
                        Duration.ofMillis(ZoneWorldSpec.TICK_PERIOD_MS),
                        ZoneTickHandler.class,
                        null);
        CompletionStage<ZLinkTimer> bots =
                context.addTimer(
                        "zone-bot-tick",
                        Duration.ofMillis(ZoneWorldSpec.BOT_TICK_PERIOD_MS),
                        ZoneBotTickHandler.class,
                        null);
        return tick.thenCombine(
                bots,
                (first, second) -> {
                    tickTimer = first;
                    botTimer = second;
                    return (Void) null;
                });
    }

    @Override
    public CompletionStage<Void> onClosing() {
        census.releaseZone(context.spotId());
        CompletionStage<Void> first =
                tickTimer == null ? CompletableFuture.completedFuture(null) : tickTimer.cancel();
        CompletionStage<Void> second =
                botTimer == null ? CompletableFuture.completedFuture(null) : botTimer.cancel();
        return first.thenCombine(second, (ignored, alsoIgnored) -> (Void) null);
    }

    public CompletionStage<Void> tick() {
        tick++;
        borderSnapshots
                .entrySet()
                .removeIf(
                        entry ->
                                tick - entry.getValue().receivedAtTick()
                                        >= ZoneWorldSpec.BORDER_EXPIRY_TICKS);
        return publishBorders()
                .thenCompose(
                        ignored -> {
                            List<Messages.PlayerView> players = statePlayers();
                            CompletionStage<Void> sends = CompletableFuture.completedFuture(null);
                            for (PlayerActor actor : List.copyOf(residents.values())) {
                                if (!actor.isBot()) {
                                    sends =
                                            sends.thenCompose(
                                                    sent ->
                                                            actorClient
                                                                    .sendToActor(
                                                                            actor.actorId(),
                                                                            new Messages
                                                                                    .DeliverZoneStateMsg(
                                                                                    context
                                                                                            .spotId(),
                                                                                    tick,
                                                                                    players))
                                                                    .submit());
                                }
                            }
                            return sends.exceptionally(
                                    error -> {
                                        System.out.println(
                                                "zone tick delivery error zone="
                                                        + context.spotId()
                                                        + " detail="
                                                        + error.getMessage());
                                        return null;
                                    });
                        });
    }

    public CompletionStage<Void> botTick() {
        CompletionStage<Void> sends = CompletableFuture.completedFuture(null);
        for (PlayerActor actor : List.copyOf(residents.values())) {
            if (actor.isBot() && !actor.pendingJoin()) {
                sends =
                        sends.thenCompose(
                                ignored ->
                                        actorClient
                                                .sendToActor(
                                                        actor.actorId(), new Messages.BotTickMsg())
                                                .submit());
            }
        }
        return sends;
    }

    public CompletionStage<Void> move(PlayerActor actor, int targetX, int targetY) {
        // --8<-- [start:doc-zw-move]
        ZoneWorldSpec.MoveDecision decision =
                ZoneWorldSpec.validateMove(actor.x(), actor.y(), targetX, targetY);
        if (!decision.accepted()) {
            if (!actor.isBot()) {
                return actor.send(
                        new Messages.MoveRejectedNotify(decision.reason(), actor.x(), actor.y()));
            }
            return CompletableFuture.completedFuture(null);
        }
        String targetZone = ZoneWorldSpec.zoneOf(targetX, targetY);
        if (!decision.zoneChanged()) {
            actor.updatePosition(targetX, targetY);
            census.record(context.spotId(), residents.size());
            CompletionStage<Void> submitted =
                    context.outbound()
                            .sendToSpot(
                                    context.spotId(),
                                    new Messages.UpdatePositionMsg(
                                            actor.actorId(), targetX, targetY, actor.isBot()))
                            .submit();
            if (actor.isBot()) return submitted;
            return submitted.thenCompose(
                    ignored ->
                            actor.send(
                                    new Messages.ZoneStateNotify(
                                            context.spotId(), tick, statePlayers())));
        }
        // --8<-- [end:doc-zw-move]

        // --8<-- [start:doc-zw-zone-change]
        actor.prepareMove(targetX, targetY, targetZone);
        actor.context()
                .joinSpot(
                        targetZone,
                        new Messages.EnterZoneReq(
                                actor.actorId(),
                                targetX,
                                targetY,
                                actor.isBot(),
                                false,
                                actor.zoneId(),
                                false))
                .timeout(Duration.ofSeconds(10))
                .defer();
        // --8<-- [end:doc-zw-zone-change]
        System.out.println(
                "zone transfer requested actor="
                        + actor.actorId()
                        + " from="
                        + context.spotId()
                        + " to="
                        + targetZone
                        + " node="
                        + topology.nodeId());
        return CompletableFuture.completedFuture(null);
    }

    public CompletionStage<Void> crashProbe(PlayerActor actor, int targetX, int targetY) {
        ZoneWorldSpec.MoveDecision decision =
                ZoneWorldSpec.validateMove(actor.x(), actor.y(), targetX, targetY);
        if (!decision.accepted() || !decision.zoneChanged()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Crash probe requires one legal cross-zone move"));
        }
        String targetZone = ZoneWorldSpec.zoneOf(targetX, targetY);
        actor.prepareCrashProbe(targetX, targetY, targetZone);
        actor.context()
                .joinSpot(
                        targetZone,
                        new Messages.EnterZoneReq(
                                actor.actorId(),
                                targetX,
                                targetY,
                                actor.isBot(),
                                false,
                                actor.zoneId(),
                                true))
                .timeout(Duration.ofSeconds(30))
                .defer();
        return CompletableFuture.completedFuture(null);
    }

    public void applyPosition(Messages.UpdatePositionMsg update) {
        positions.computeIfPresent(
                update.playerId(),
                (playerId, existing) ->
                        new Messages.PlayerView(
                                playerId,
                                update.x(),
                                update.y(),
                                context.spotId(),
                                update.isBot()));
    }

    public CompletionStage<Void> deliverState(
            PlayerActor actor, Messages.DeliverZoneStateMsg message) {
        if (residents.get(actor.actorId()) != actor) {
            return CompletableFuture.completedFuture(null);
        }
        return actor.send(
                new Messages.ZoneStateNotify(message.zoneId(), message.tick(), message.players()));
    }

    public void applyBorder(Messages.ZoneBorderEvent event) {
        BorderSnapshot current = borderSnapshots.get(event.fromZoneId());
        if (current == null || event.tick() > current.tick()) {
            borderSnapshots.put(
                    event.fromZoneId(),
                    new BorderSnapshot(event.tick(), tick, List.copyOf(event.players())));
        }
    }

    public CompletionStage<Void> deliverAnnouncement(Messages.DeliverAnnounceMsg message) {
        String zoneId = context.spotId();
        System.out.println(
                "zone spot: announcement delivered zone="
                        + zoneId
                        + " id="
                        + message.announcementId());
        var delivery =
                new Messages.DeliverWorldAnnounceMsg(
                        message.announcementId(), message.text(), zoneId);
        CompletionStage<Void> sends = CompletableFuture.completedFuture(null);
        for (String actorId : List.copyOf(residents.keySet())) {
            sends =
                    sends.thenCompose(
                            ignored -> {
                                var send = actorClient.sendToActor(actorId, delivery).submit();
                                return send.exceptionally(
                                        error -> {
                                            System.out.println(
                                                    "zone announcement delivery error zone="
                                                            + zoneId
                                                            + " actor="
                                                            + actorId
                                                            + " detail="
                                                            + error);
                                            return null;
                                        });
                            });
        }
        return sends.whenComplete(
                (ignored, error) -> {
                    if (testD1LeavingPlayer != null) removeLeavingActor(testD1LeavingPlayer);
                });
    }

    public int playerCount() {
        return residents.size();
    }

    public List<Messages.PlayerView> statePlayers() {
        Map<String, Messages.PlayerView> players = new HashMap<>(positions);
        for (BorderSnapshot snapshot : borderSnapshots.values()) {
            for (Messages.PlayerView player : snapshot.players()) {
                players.putIfAbsent(player.playerId(), player);
            }
        }
        return players.values().stream()
                .sorted(
                        Comparator.comparing(
                                Messages.PlayerView::playerId, ZoneWorldSpec.UTF8_ORDER))
                .toList();
    }

    private CompletionStage<Void> publishBorders() {
        // --8<-- [start:doc-zw-border-publish]
        CompletionStage<Void> published = CompletableFuture.completedFuture(null);
        for (String target : ZoneWorldSpec.adjacentZones(context.spotId())) {
            List<Messages.PlayerView> border =
                    positions.values().stream()
                            .filter(
                                    player ->
                                            ZoneWorldSpec.inBorderBand(
                                                    player.x(),
                                                    player.y(),
                                                    context.spotId(),
                                                    target))
                            .sorted(
                                    Comparator.comparing(
                                            Messages.PlayerView::playerId,
                                            ZoneWorldSpec.UTF8_ORDER))
                            .toList();
            Messages.ZoneBorderEvent event =
                    new Messages.ZoneBorderEvent(context.spotId(), target, tick, border);
            published =
                    published.thenCompose(
                            ignored ->
                                    context.outbound()
                                            .publish(
                                                    ZoneWorldNames.ZONE_CHANNEL,
                                                    ZoneWorldNames.borderTopic(
                                                            context.spotId(), target),
                                                    event)
                                            .submit());
        }
        return published;
        // --8<-- [end:doc-zw-border-publish]
    }

    private record BorderSnapshot(
            long tick, long receivedAtTick, List<Messages.PlayerView> players) {}
}
