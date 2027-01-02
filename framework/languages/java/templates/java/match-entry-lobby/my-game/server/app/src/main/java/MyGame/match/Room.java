package MyGame.match;

import MyGame.*;

import systems.zlink.framework.actors.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.spots.*;

import java.util.concurrent.*;

public final class Room implements ZLinkSpot<Player> {
    private final ZLinkSpotContext context;
    private final StartupSummary startup;
    private final ZLinkActorClient actors;
    RoomState state = new RoomState();

    public Room(ZLinkSpotContext context, StartupSummary startup, ZLinkActorClient actors) {
        this.context = context;
        this.startup = startup;
        this.actors = actors;
    }

    public ZLinkSpotContext context() {
        return context;
    }

    public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(String id, ZLinkMessage payload) {
        var admission = payload.decode(RoomAdmission.class);
        if (!id.equals(admission.playerId()) || !context.spotId().equals(admission.roomId()))
            throw new IllegalArgumentException("Room identity mismatch");
        return CompletableFuture.completedFuture(
                state.admit(id)
                        ? ZLinkSpotActorJoinResult.accept()
                        : ZLinkSpotActorJoinResult.reject());
    }

    public CompletionStage<Void> onJoinedActor(Player actor) {
        System.out.println("Player entered Room " + context.spotId());
        var view = view();
        return actors.sendToActor(actor.context().actorId(), new MatchFound(context.spotId()))
                .submit()
                .thenCompose(ignored -> broadcast(view));
    }

    public CompletionStage<Void> onLeaveActor(Player actor) {
        System.out.println("Player left " + context.spotId());
        return CompletableFuture.completedFuture(null);
    }

    private RoomView view() {
        return new RoomView(
                context.spotId(), startup.nodeId(), state.phase(), state.winner(), state.view());
    }

    public CompletionStage<Void> sendView(Player actor) {
        return reply(actor, view());
    }

    public CompletionStage<Void> move(Player actor, MoveRequest request) {
        var rejection = state.move(actor.context().actorId(), request);
        if (rejection != null) return reply(actor, rejection);
        var player =
                state.view().stream()
                        .filter(candidate -> candidate.playerId().equals(actor.context().actorId()))
                        .findFirst()
                        .orElseThrow(() -> new IllegalStateException("Unknown room player"));
        return reply(actor, new MoveResult(player.x(), player.y(), request.sequence()))
                .thenCompose(ignored -> broadcast(view()));
    }

    public CompletionStage<Void> shoot(Player actor, ShootRequest request) {
        var rejection = state.shoot(actor.context().actorId(), request);
        if (rejection != null) return reply(actor, rejection);
        var ended = state.winner() == null ? null : new MatchEnded(state.winner());
        return reply(actor, new ShotResult("hit", request.targetId(), request.sequence()))
                .thenCompose(ignored -> broadcast(view()))
                .thenCompose(
                        ignored ->
                                ended == null
                                        ? CompletableFuture.completedFuture(null)
                                        : broadcast(ended));
    }

    private CompletionStage<Void> broadcast(Object message) {
        if (message instanceof MatchEnded ended)
            System.out.println("Match ended in " + context.spotId() + ", winner " + ended.winner());
        CompletionStage<Void> sends = CompletableFuture.completedFuture(null);
        for (var player : state.playerIds())
            sends = sends.thenCompose(ignored -> actors.sendToActor(player, message).submit());
        return sends;
    }

    static CompletionStage<Void> reply(Player actor, Object message) {
        return actor.context().boundSession().send(message).submit();
    }
}
