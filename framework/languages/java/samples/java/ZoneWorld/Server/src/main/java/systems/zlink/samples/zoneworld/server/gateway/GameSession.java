package systems.zlink.samples.zoneworld.server.gateway;

import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.samples.zoneworld.shared.Messages;
import systems.zlink.samples.zoneworld.shared.ZoneWorldNames;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class GameSession implements ZLinkSession {
    private final ZLinkSessionContext context;
    private volatile String lastBoundActorId = "-";
    private final ZLinkActorManager actors;
    private final ZLinkActorClient actorClient;
    private final RelocationProbeService probes;

    public GameSession(
            ZLinkSessionContext context,
            ZLinkActorManager actors,
            ZLinkActorClient actorClient,
            RelocationProbeService probes) {
        this.context = context;
        this.actors = actors;
        this.actorClient = actorClient;
        this.probes = probes;
    }

    @Override
    public ZLinkSessionContext context() {
        return context;
    }

    private void logSession(String event, ZLinkStreamError error) {
        recordBoundActorId();
        System.err.println(
                "gateway utc="
                        + Instant.now()
                        + " event="
                        + event
                        + " sessionId="
                        + context.sessionId()
                        + " lastBoundActorId="
                        + lastBoundActorId
                        + (error == null
                                ? ""
                                : " errorCode="
                                        + error.error()
                                        + " disconnectReason="
                                        + error.disconnectReason()
                                        + " message="
                                        + error.message()));
    }

    private void recordBoundActorId() {
        var bound = context.actors().bound();
        if (!bound.isEmpty()) lastBoundActorId = bound.get(0).actorId();
    }

    @Override
    public CompletionStage<Void> onConnected() {
        logSession("connected", null);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> onDisconnected() {
        logSession("disconnected", null);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> onError(ZLinkStreamError error) {
        logSession("error", error);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> onDispatch(
            ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
        if ("RelocationPairReq".equals(dispatch.packetName())) {
            return probes.selectPair().thenCompose(value -> context.client().reply(value).submit());
        }
        if ("ActorLocationProbeReq".equals(dispatch.packetName())) {
            Messages.ActorLocationProbeReq request =
                    payload.decode(Messages.ActorLocationProbeReq.class);
            return probes.findActor(request.actorId())
                    .thenCompose(value -> context.client().reply(value).submit());
        }
        if ("FreshActorProbeReq".equals(dispatch.packetName())) {
            Messages.FreshActorProbeReq request = payload.decode(Messages.FreshActorProbeReq.class);
            return probes.createFresh(request.actorId())
                    .thenCompose(value -> context.client().reply(value).submit());
        }
        if ("MessageFollowProbeReq".equals(dispatch.packetName())) {
            Messages.MessageFollowProbeReq request =
                    payload.decode(Messages.MessageFollowProbeReq.class);
            return actorClient
                    .requestToActor(request.actorId(), request)
                    .submit(Messages.MessageFollowProbeRes.class)
                    .thenCompose(value -> context.client().reply(value).submit());
        }
        if ("MessageFollowProbeMsg".equals(dispatch.packetName())) {
            Messages.MessageFollowProbeMsg message =
                    payload.decode(Messages.MessageFollowProbeMsg.class);
            return actorClient.sendToActor(message.actorId(), message).submit();
        }
        if ("JoinWorldMsg".equals(dispatch.packetName())) {
            return join(dispatch, payload).thenRun(this::recordBoundActorId);
        }
        if (context.actors().bound().size() != 1) {
            throw new IllegalStateException("JoinWorldMsg must bind an actor before game traffic");
        }
        var actor = context.actors().bound().get(0);
        lastBoundActorId = actor.actorId();
        return actor.relay(dispatch, payload);
    }

    private CompletionStage<Void> join(ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
        Messages.JoinWorldMsg request = payload.decode(Messages.JoinWorldMsg.class);
        // --8<-- [start:doc-zw-session-bind]
        return actors.getOrCreate(request.playerId(), ZoneWorldNames.PLAYER_ACTOR_TYPE)
                .inMesh(ZoneWorldNames.MESH)
                .request(ZLinkMessage.empty())
                .submit()
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkActorCreateResult.Rejected rejected) {
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                rejected.reply().isEmpty()
                                                        ? "Player actor creation rejected"
                                                        : rejected.reply()
                                                                .decode(
                                                                        Messages.EnterWorldRes
                                                                                .class)
                                                                .error()));
                            }
                            ActorRef actorRef =
                                    result instanceof ZLinkActorCreateResult.Created created
                                            ? created.actor()
                                            : ((ZLinkActorCreateResult.Existing) result).actor();
                            return context.actors()
                                    .bindOrGet(actorRef)
                                    .thenCompose(actor -> actor.relay(dispatch, payload));
                        });
        // --8<-- [end:doc-zw-session-bind]
    }
}
