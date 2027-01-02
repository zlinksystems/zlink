package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.*;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

final class ZLinkDeferredJoinActorIngressTest {
    private static final String ACTOR_ID = "joining-player";
    private static final String ROOM_ID = "joining-room";
    private static final int COMPLETION_SECONDS = 3;

    private static DefaultZLinkFrameworkOptions options() {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh("game")
                        .listen("inproc://deferred-join-ingress-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        return options;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void spotRouteReplyEncodingDeterminesJoinActivation(boolean immediate) throws Exception {
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options())) {
            runtime.spotManager()
                    .getOrCreate(ROOM_ID, "room")
                    .submit()
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            runtime.actorManager()
                    .create(ACTOR_ID, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var player = (Player) spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var entry = (Entry) spots.localActorSpotSurface(player);
            entry.player = player;
            var activation = spots.entrySpotActivationFor(entry.context().spotId());
            var dispatchErrors = ZLinkSpotRuntimeTestAccess.dispatchErrors(spots);
            var replies = new AtomicInteger();
            var encoding =
                    routeRequest(
                            activation,
                            parts -> {
                                parts.forEach(Message::close);
                                replies.incrementAndGet();
                            });
            entry.reply.complete(new RouteReply(null));
            var error =
                    assertThrows(
                            ExecutionException.class,
                            () -> encoding.get(COMPLETION_SECONDS, TimeUnit.SECONDS));
            Throwable cause = error.getCause();
            while (cause.getCause() != null) cause = cause.getCause();
            assertEquals("route value", cause.getMessage());
            assertEquals(1, replies.get());
            ZLinkFrameworkRuntimeTestAccess.actors(runtime)
                    .awaitDrainBarrier()
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            assertFalse(player.joined.isDone());

            entry.routeStarted = new CompletableFuture<>();
            entry.reply = new RouteReplyFuture(entry.routeStarted);
            var value = new RouteReply("scheduled");
            if (immediate) entry.reply.complete(value);
            Throwable transport =
                    immediate
                            ? new IllegalStateException("route submission")
                            : new AssertionError("route submission");
            var dispatchErrorsBeforeDelivery = dispatchErrors.reportedCount();
            var delivery =
                    routeRequest(
                            activation,
                            parts -> {
                                parts.forEach(Message::close);
                                replies.incrementAndGet();
                                if (transport instanceof Error err) throw err;
                                throw (RuntimeException) transport;
                            });
            entry.routeStarted.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            if (!immediate) entry.reply.complete(value);
            var submitted =
                    assertThrows(
                            ExecutionException.class,
                            () -> delivery.get(COMPLETION_SECONDS, TimeUnit.SECONDS));
            assertSame(transport, submitted.getCause());
            assertEquals(2, replies.get());
            assertEquals(dispatchErrorsBeforeDelivery + 1, dispatchErrors.reportedCount());
            assertInstanceOf(
                    ZLinkActorJoinCompletion.Accepted.class,
                    player.joined.get(COMPLETION_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(Room.class, spots.localActorSpotSurface(player));
        }
    }

    private static CompletableFuture<Void> routeRequest(
            EntrySpotActivation activation, Consumer<List<Message>> submit) {
        var header =
                ZLinkChannelEnvelope.create(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "game",
                        "RouteJoin",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null);
        var body = Message.from("{}");
        var received =
                new ZLinkBackendReceived(
                        Optional.empty(), Optional.empty(), Optional.of(1L), List.of(body), submit);
        activation.trackRouteReceived(received);
        return activation
                .dispatchSpotRouteHandler(received, new ParsedPacket("RouteJoin", body, header))
                .toCompletableFuture();
    }

    @Test
    void entryWithoutRoomViewHandlerAcceptsPayloadBehindDeferredJoinBarrier() throws Exception {
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options())) {
            runtime.spotManager()
                    .getOrCreate(ROOM_ID, "room")
                    .submit()
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            runtime.actorManager()
                    .create(ACTOR_ID, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(COMPLETION_SECONDS, TimeUnit.SECONDS);
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var actor = (Player) spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var entry = (Entry) spots.localActorSpotSurface(actor);
            var joinReply =
                    runtime.actorClient()
                            .requestToActor(ACTOR_ID, new JoinRoom())
                            .timeout(Duration.ofSeconds(COMPLETION_SECONDS))
                            .submit(String.class)
                            .toCompletableFuture();
            try {
                entry.registered.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                var ref = spots.actorSessions().runtime().currentRef(actor);
                var admission = new CompletableFuture<Void>();
                CompletableFuture<Void> dispatched;
                try (var header =
                                new ZLinkBackendActorReceived(
                                        ref,
                                        ref.nodeRid(),
                                        null,
                                        Optional.empty(),
                                        0,
                                        0,
                                        Message.from(
                                                ZLinkStreamHeaderCodec.encode(
                                                        new ZLinkStreamHeader(
                                                                ZLinkStreamMessageKind.SEND,
                                                                ZLinkStreamCodec.JSON,
                                                                EnumSet.noneOf(
                                                                        ZLinkStreamHeaderFlag
                                                                                .class),
                                                                Optional.empty(),
                                                                "RoomView",
                                                                Map.of()))),
                                        true,
                                        null,
                                        "application/json");
                        var body =
                                new ZLinkBackendActorReceived(
                                        ref,
                                        ref.nodeRid(),
                                        null,
                                        Optional.empty(),
                                        0,
                                        0,
                                        Message.from("{\"roster\":7}"),
                                        false,
                                        null,
                                        "application/json")) {
                    dispatched =
                            spots.dispatchLocalActorPacket(
                                            (SpotDispatchLine) entry.context(),
                                            actor,
                                            ActorPacketFrames.decode(header),
                                            header,
                                            body,
                                            false,
                                            admission)
                                    .toCompletableFuture();
                    assertFalse(
                            dispatched.isDone(),
                            "RoomView must be accepted by the Actor queue behind Deferred Join");
                    admission.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                    assertFalse(actor.roomView.isDone());
                }
                entry.release.complete(null);
                assertEquals("scheduled", joinReply.get(COMPLETION_SECONDS, TimeUnit.SECONDS));
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class,
                        actor.joined.get(COMPLETION_SECONDS, TimeUnit.SECONDS));
                dispatched.get(COMPLETION_SECONDS, TimeUnit.SECONDS);
                assertEquals(7, actor.roomView.get(COMPLETION_SECONDS, TimeUnit.SECONDS).roster());
                assertInstanceOf(Room.class, spots.localActorSpotSurface(actor));
            } finally {
                entry.release.complete(null);
                joinReply.handle((value, error) -> null).join();
            }
        }
    }

    public record JoinRoom() {}

    public record RouteJoin() {}

    public record RouteReply(String value) {
        public String value() {
            if (value == null) throw new IllegalStateException("route value");
            return value;
        }
    }

    public record RoomView(int roster) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;
        final CompletableFuture<RoomView> roomView = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> joined = new CompletableFuture<>();

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            joined.complete(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;
        final CompletableFuture<Void> registered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        Player player;
        CompletableFuture<RouteReply> reply = new CompletableFuture<>();
        CompletableFuture<Void> routeStarted = new CompletableFuture<>();

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
            context.handlers().addHandler(RouteJoinHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RoomViewHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RouteJoinHandler
            implements ZLinkSpotRequestHandler<Entry, RouteJoin, RouteReply> {
        @Override
        public CompletionStage<RouteReply> handle(Entry spot, RouteJoin request) {
            spot.player.context().joinSpot(ROOM_ID).defer();
            return spot.reply;
        }
    }

    private static final class RouteReplyFuture extends CompletableFuture<RouteReply> {
        private final CompletableFuture<Void> registration;

        private RouteReplyFuture(CompletableFuture<Void> registration) {
            this.registration = registration;
        }

        @Override
        public <U> CompletableFuture<U> thenApply(
                Function<? super RouteReply, ? extends U> function) {
            CompletableFuture<U> result = super.thenApply(function);
            registration.complete(null);
            return result;
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, JoinRoom, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, JoinRoom request) {
            actor.context().joinSpot(ROOM_ID).defer();
            spot.registered.complete(null);
            return spot.release.thenApply(ignored -> "scheduled");
        }
    }

    public static final class RoomViewHandler
            implements ZLinkSpotActorSendHandler<Room, Player, RoomView> {
        @Override
        public CompletionStage<Void> handle(
                Room spot, Player actor, ZLinkMessageContext context, RoomView message) {
            actor.roomView.complete(message);
            return CompletableFuture.completedFuture(null);
        }
    }
}
