package systems.zlink.framework.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkClientServerRuntime;
import systems.zlink.framework.monitoring.ZLinkClientServerStatus;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationResult;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotManager;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;

import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

final class SingleProcessContractTest {
    private static final Duration STEP_TIMEOUT = Duration.ofSeconds(10);
    private static final CompletionStage<Void> DONE = CompletableFuture.completedFuture(null);

    @Test
    void singleProcessHostSupportsConnectJoinRoomApiCallLeaveAndShutdown() throws Exception {
        SingleProcessProbe probe = new SingleProcessProbe();
        try (AnnotationConfigApplicationContext context = startHost(probe)) {
            ZLinkFrameworkRuntime runtime = context.getBean(ZLinkFrameworkRuntime.class);
            ZLinkClientServerRuntime monitoring = context.getBean(ZLinkClientServerRuntime.class);
            awaitClientServerReady(monitoring, "api");

            URI streamEndpoint =
                    URI.create(
                            runtime.listenerStatus(ZLinkListenerKind.STREAM, "players").endpoint());
            ZLinkStreamConnector client =
                    ZLinkStreamConnectorFactory.create(
                            new ZLinkStreamConnectorOptions(
                                    streamEndpoint,
                                    ZLinkStreamDispatchMode.IMMEDIATE,
                                    Duration.ofSeconds(30),
                                    3,
                                    STEP_TIMEOUT,
                                    false,
                                    Duration.ofSeconds(1),
                                    STEP_TIMEOUT,
                                    false,
                                    Duration.ofMillis(250),
                                    STEP_TIMEOUT,
                                    2.0));

            CompletableFuture<RoomJoinedNotice> joinedNotice = new CompletableFuture<>();
            CompletableFuture<RoomLeftNotice> leftNotice = new CompletableFuture<>();
            try (AutoCloseable joinedSub =
                            client.on(
                                    RoomJoinedNotice.class,
                                    message -> {
                                        joinedNotice.complete(message.payload());
                                        return DONE;
                                    });
                    AutoCloseable leftSub =
                            client.on(
                                    RoomLeftNotice.class,
                                    message -> {
                                        leftNotice.complete(message.payload());
                                        return DONE;
                                    })) {
                // 1. Connect
                await(client.connect().submit());
                ConnectReply connectReply =
                        await(
                                client.request(new ConnectRequest("player-1"))
                                        .timeout(STEP_TIMEOUT)
                                        .submit(ConnectReply.class));
                assertEquals("player-1", connectReply.playerId());

                // 2. Join room
                JoinRoomAccepted joinAccepted =
                        await(
                                client.request(new JoinRoomRequest("room-1"))
                                        .timeout(STEP_TIMEOUT)
                                        .submit(JoinRoomAccepted.class));
                assertEquals("room-1", joinAccepted.roomId());

                RoomJoinedNotice joined = await(joinedNotice);
                assertEquals("room-1", joined.roomId());
                assertEquals(1, joined.memberCount());

                // 3. API call (in-process ClientServer client -> local ClientServer server)
                FetchProfileReply profile =
                        await(
                                client.request(new FetchProfileRequest("player-1"))
                                        .timeout(STEP_TIMEOUT)
                                        .submit(FetchProfileReply.class));
                assertEquals("player-1", profile.playerId());
                assertEquals("room-1", profile.roomId());
                assertEquals("hello:player-1@room-1", profile.greeting());

                // 4. Leave room
                LeaveRoomAccepted leaveAccepted =
                        await(
                                client.request(new LeaveRoomRequest("room-1"))
                                        .timeout(STEP_TIMEOUT)
                                        .submit(LeaveRoomAccepted.class));
                assertEquals("room-1", leaveAccepted.roomId());

                RoomLeftNotice left = await(leftNotice);
                assertEquals("room-1", left.roomId());
                assertEquals(0, await(probe.roomLeftMemberCount));
            } finally {
                await(client.close().submit());
            }

            await(probe.actorDisconnected);
            await(probe.sessionDisconnected);

            // 5. Shutdown
            ZLinkFrameworkTerminationResult termination = await(runtime.shutdown(STEP_TIMEOUT));
            assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, termination.outcome());
            assertEquals(ZLinkFrameworkTerminationReason.NONE, termination.reason());
        }
    }

    private static AnnotationConfigApplicationContext startHost(SingleProcessProbe probe) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(SingleProcessProbe.class, () -> probe);
        context.registerBean(
                ZLinkFrameworkConfigurer.class,
                () ->
                        options -> {
                            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
                            options.addLocationStore(new ZLinkInMemoryLocationStore());

                            var objects =
                                    options.addRouteMesh("game")
                                            .listen("tcp://127.0.0.1:0")
                                            .objects()
                                            .server();
                            objects.addEntrySpot(LobbySpot.class);
                            objects.addActorFactory(
                                    "player",
                                    PlayerActor.class,
                                    PlayerActorFactory.class,
                                    factory -> factory.disableRelocation());
                            objects.addSpotFactory(
                                    "room",
                                    RoomSpot.class,
                                    factory ->
                                            factory.executionMode(
                                                            ZLinkUserSpotExecutionMode.SPOT_WIDE)
                                                    .disableRelocation());

                            options.addClientServerChannel("api")
                                    .server()
                                    .setBindHost("127.0.0.1")
                                    .setAdvertiseHost("127.0.0.1")
                                    .listen(0)
                                    .addRequestHandler(
                                            ProfileApiHandler.class,
                                            ProfileApiRequest.class,
                                            ProfileApiReply.class);
                            options.addClientServerChannel("api").client();

                            options.addStreamNode("players")
                                    .bind("ws://127.0.0.1:0")
                                    .enableActorDispatch()
                                    .registerSession(PlayerSession.class);
                        });
        context.register(EnabledFramework.class);
        context.refresh();
        return context;
    }

    private static void awaitClientServerReady(
            ZLinkClientServerRuntime monitoring, String channelName) throws Exception {
        if (monitoring.snapshot(channelName).isReady()) {
            return;
        }
        CompletableFuture<Void> ready = new CompletableFuture<>();
        AtomicReference<Flow.Subscription> subscription = new AtomicReference<>();
        monitoring
                .observe(channelName, 16)
                .subscribe(
                        new Flow.Subscriber<>() {
                            @Override
                            public void onSubscribe(Flow.Subscription s) {
                                subscription.set(s);
                                s.request(Long.MAX_VALUE);
                            }

                            @Override
                            public void onNext(
                                    ZLinkObservedStatus<ZLinkClientServerStatus> observed) {
                                if (observed.status().isReady()) {
                                    ready.complete(null);
                                }
                            }

                            @Override
                            public void onError(Throwable failure) {
                                ready.completeExceptionally(failure);
                            }

                            @Override
                            public void onComplete() {
                                ready.completeExceptionally(
                                        new AssertionError("monitoring stopped before readiness"));
                            }
                        });
        try {
            await(ready);
        } finally {
            Flow.Subscription s = subscription.get();
            if (s != null) {
                s.cancel();
            }
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(STEP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Configuration
    @EnableZLinkFramework
    static class EnabledFramework {}

    static final class SingleProcessProbe {
        final CompletableFuture<Integer> roomLeftMemberCount = new CompletableFuture<>();
        final CompletableFuture<Void> actorDisconnected = new CompletableFuture<>();
        final CompletableFuture<Void> sessionDisconnected = new CompletableFuture<>();
    }

    public record ConnectRequest(String playerId) {}

    public record ConnectReply(String playerId) {}

    public record JoinRoomRequest(String roomId) {}

    public record JoinRoomAccepted(String roomId) {}

    public record RoomJoinedNotice(String roomId, int memberCount) {}

    public record FetchProfileRequest(String playerId) {}

    public record FetchProfileReply(String playerId, String roomId, String greeting) {}

    public record ProfileApiRequest(String playerId, String roomId) {}

    public record ProfileApiReply(String playerId, String roomId, String greeting) {}

    public record LeaveRoomRequest(String roomId) {}

    public record LeaveRoomAccepted(String roomId) {}

    public record RoomLeftNotice(String roomId) {}

    public static final class ProfileApiHandler
            implements ZLinkRequestHandler<ProfileApiRequest, ProfileApiReply> {
        @Override
        public CompletionStage<ProfileApiReply> handle(
                ProfileApiRequest request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(
                    new ProfileApiReply(
                            request.playerId(),
                            request.roomId(),
                            "hello:" + request.playerId() + "@" + request.roomId()));
        }
    }

    public static final class PlayerActor implements ZLinkActor {
        private final ZLinkActorContext context;
        String activeRoomId;

        public PlayerActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class PlayerActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new PlayerActor(context));
        }
    }

    public static final class PlayerSession implements ZLinkSession {
        private final ZLinkSessionContext context;
        private final ZLinkActorManager actors;
        private final SingleProcessProbe probe;

        public PlayerSession(
                ZLinkSessionContext context, ZLinkActorManager actors, SingleProcessProbe probe) {
            this.context = context;
            this.actors = actors;
            this.probe = probe;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            if ("ConnectRequest".equals(dispatch.packetName())) {
                ConnectRequest request = message.decode(ConnectRequest.class);
                return actors.getOrCreate(request.playerId(), "player")
                        .inMesh("game")
                        .submit()
                        .thenCompose(
                                created -> {
                                    var actorRef =
                                            switch (created) {
                                                case ZLinkActorCreateResult.Created c -> c.actor();
                                                case ZLinkActorCreateResult.Existing e -> e.actor();
                                                default ->
                                                        throw new IllegalStateException(
                                                                "PlayerActor creation failed");
                                            };
                                    return context.actors().bind(actorRef);
                                })
                        .thenCompose(
                                ignored ->
                                        context.client()
                                                .reply(new ConnectReply(request.playerId()))
                                                .submit());
            }
            return context.actors().bound().getFirst().relay(dispatch, message);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            probe.sessionDisconnected.complete(null);
            return DONE;
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return DONE;
        }
    }

    public static final class LobbySpot implements ZLinkEntrySpot<PlayerActor> {
        private final ZLinkEntrySpotContext context;
        private final SingleProcessProbe probe;

        public LobbySpot(ZLinkEntrySpotContext context, SingleProcessProbe probe) {
            this.context = context;
            this.probe = probe;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinRoomHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(PlayerActor actor) {
            String roomId = actor.activeRoomId;
            if (roomId != null) {
                actor.activeRoomId = null;
                return actor.context().boundSession().send(new RoomLeftNotice(roomId)).submit();
            }
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(PlayerActor actor) {
            probe.actorDisconnected.complete(null);
            return DONE;
        }

        @Override
        public CompletionStage<Void> onLeaveActor(PlayerActor actor) {
            return DONE;
        }
    }

    public static final class JoinRoomHandler
            implements ZLinkEntrySpotActorRequestHandler<
                    LobbySpot, PlayerActor, JoinRoomRequest, JoinRoomAccepted> {
        private final ZLinkSpotManager spots;

        public JoinRoomHandler(ZLinkSpotManager spots) {
            this.spots = spots;
        }

        @Override
        public CompletionStage<JoinRoomAccepted> handle(
                LobbySpot spot,
                PlayerActor actor,
                ZLinkMessageContext context,
                JoinRoomRequest request) {
            return spots.getOrCreate(request.roomId(), "room")
                    .inMesh("game")
                    .submit()
                    .thenApply(
                            ignored -> {
                                actor.context().joinSpot(request.roomId()).defer();
                                return new JoinRoomAccepted(request.roomId());
                            });
        }
    }

    public static final class RoomSpot implements ZLinkSpot<PlayerActor> {
        private final ZLinkSpotContext context;
        private final SingleProcessProbe probe;
        private final Set<String> members = new HashSet<>();

        public RoomSpot(ZLinkSpotContext context, SingleProcessProbe probe) {
            this.context = context;
            this.probe = probe;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(FetchProfileHandler.class);
            context.handlers().addHandler(LeaveRoomHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(PlayerActor actor) {
            members.add(actor.context().actorId());
            actor.activeRoomId = context.spotId();
            return actor.context()
                    .boundSession()
                    .send(new RoomJoinedNotice(context.spotId(), members.size()))
                    .submit();
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(PlayerActor actor) {
            members.remove(actor.context().actorId());
            probe.actorDisconnected.complete(null);
            return DONE;
        }

        @Override
        public CompletionStage<Void> onLeaveActor(PlayerActor actor) {
            members.remove(actor.context().actorId());
            probe.roomLeftMemberCount.complete(members.size());
            return DONE;
        }
    }

    public static final class FetchProfileHandler
            implements ZLinkSpotActorRequestHandler<
                    RoomSpot, PlayerActor, FetchProfileRequest, FetchProfileReply> {
        private final ZLinkRouteClient routeClient;

        public FetchProfileHandler(ZLinkRouteClient routeClient) {
            this.routeClient = routeClient;
        }

        @Override
        public CompletionStage<FetchProfileReply> handle(
                RoomSpot spot,
                PlayerActor actor,
                ZLinkMessageContext context,
                FetchProfileRequest request) {
            return routeClient
                    .requestToChannel(
                            "api",
                            new ProfileApiRequest(request.playerId(), spot.context().spotId()))
                    .timeout(STEP_TIMEOUT)
                    .submit(ProfileApiReply.class)
                    .thenApply(
                            reply ->
                                    new FetchProfileReply(
                                            reply.playerId(), reply.roomId(), reply.greeting()));
        }
    }

    public static final class LeaveRoomHandler
            implements ZLinkSpotActorRequestHandler<
                    RoomSpot, PlayerActor, LeaveRoomRequest, LeaveRoomAccepted> {
        @Override
        public CompletionStage<LeaveRoomAccepted> handle(
                RoomSpot spot,
                PlayerActor actor,
                ZLinkMessageContext context,
                LeaveRoomRequest request) {
            actor.context().joinEntrySpot().defer();
            return CompletableFuture.completedFuture(new LeaveRoomAccepted(request.roomId()));
        }
    }
}
