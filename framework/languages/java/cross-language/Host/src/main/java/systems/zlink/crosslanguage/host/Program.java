package systems.zlink.crosslanguage.host;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.crosslanguage.host.EntryRelocationContracts.CrossLangActorCreateReq;
import systems.zlink.crosslanguage.host.EntryRelocationContracts.CrossLangProbeReq;
import systems.zlink.crosslanguage.host.EntryRelocationContracts.CrossLangProbeRes;
import systems.zlink.crosslanguage.host.SpotPublishContracts.TestHostProfileSend;
import systems.zlink.crosslanguage.host.SpotPublishContracts.TestHostPublishedEvent;
import systems.zlink.crosslanguage.host.SpotRouteContracts.TestHostSpotRouteFailRequest;
import systems.zlink.crosslanguage.host.SpotRouteContracts.TestHostSpotRouteMissingRequest;
import systems.zlink.crosslanguage.host.SpotRouteContracts.TestHostSpotRouteReply;
import systems.zlink.crosslanguage.host.SpotRouteContracts.TestHostSpotRouteRequest;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.BeginEntrySpotJoinReq;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.BeginUserSpotJoinReq;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.UserSpotCreateReq;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.UserSpotDiscoveryProbeReq;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.UserSpotDiscoveryProbeRes;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.UserSpotJoinRes;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.UserSpotLateSend;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.UserSpotProbeReq;
import systems.zlink.crosslanguage.host.UserSpotJoinContracts.UserSpotProbeRes;
import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationStore;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationStore;
import systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkRouteMeshRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.spots.ZLinkSpotCreateResult;
import systems.zlink.framework.spots.ZLinkSpotManager;
import systems.zlink.framework.spots.ZLinkSpotPublisherClient;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;
import systems.zlink.framework.spring.internal.runtime.ZLinkFrameworkLifecycle;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Java cross-language peer host (mirrors cross_language_host.cpp, node_peer_host.js, and the .NET
 * TestHost): one Spring Boot process with a mode argument that speaks the shared JSON channel
 * envelope for the cross-language spot route wire scenario. Modes: spot-route-server — hosts a
 * route-mesh channel with the (a)/(c) request handlers; (b) is a packet no handler is ever
 * registered for. spot-route-client — connects to a peer and runs the common (a)/(b)/(c) scenario,
 * recording markers to the event file.
 */
@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
public final class Program {
    private static final String ENTRY_RELOCATION_ACTOR_TYPE = "cross-lang-relocation-actor-type";
    private static final Duration START_FILE_TIMEOUT = Duration.ofSeconds(60);

    private Program() {}

    public static void main(String[] args) throws Exception {
        HostArgs parsed = new HostArgs(args);
        if ("login-admission-queue-connector".equals(parsed.mode())) {
            LoginAdmissionQueue.connect(
                    parsed.require("stream-endpoint"), parsed.require("peer-stream-endpoint"));
            return;
        }
        if ("login-admission-connector".equals(parsed.mode())) {
            LoginAdmission.connect(parsed.require("stream-endpoint"));
            return;
        }
        ConfigurableApplicationContext context =
                new SpringApplicationBuilder(Program.class)
                        .web(WebApplicationType.NONE)
                        .initializers(
                                applicationContext ->
                                        applicationContext
                                                .getBeanFactory()
                                                .registerSingleton("hostArgs", parsed))
                        .run();
        if (ActorDestroyScenario.enabled(parsed)) {
            try (context) {
                var store = (ActorDestroyStore) context.getBean(ZLinkLocationStore.class);
                var scenario = new ActorDestroyScenario(parsed, context, store);
                awaitServing(context.getBean(ZLinkFrameworkLifecycle.class).runtimeBean());
                store.events().emit("hostReady", "pid", ProcessHandle.current().pid());
                writeReadyFile(parsed);
                scenario.run();
            }
            return;
        }
        writeReadyFile(parsed);
        watchStopFile(parsed, context);
    }

    private static void writeReadyFile(HostArgs args) {
        String readyFile = args.option("ready-file", null);
        if (readyFile == null || readyFile.isBlank()) {
            return;
        }
        try {
            Files.writeString(Path.of(readyFile), "ready\n", StandardCharsets.UTF_8);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Blocks the main thread until the stop file appears, then closes the context — the same
     * graceful-stop contract the .NET TestHost uses.
     */
    private static void watchStopFile(HostArgs args, ConfigurableApplicationContext context) {
        String stopFile = args.option("stop-file", null);
        if (stopFile == null || stopFile.isBlank()) {
            return;
        }
        Path path = Path.of(stopFile);
        try {
            while (!Files.exists(path)) {
                Thread.sleep(100);
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        } finally {
            context.close();
        }
    }

    @Bean
    EventSink eventSink(HostArgs args) {
        return new EventSink(args.option("event-file", null));
    }

    @Bean
    SealedJoinObservation sealedJoinObservation(HostArgs args, EventSink sink) {
        return new SealedJoinObservation(args, sink);
    }

    @Bean
    ZLinkLocationStore relocationLocationStore(HostArgs args, EventSink sink) {
        String redisEndpoint =
                ActorDestroyScenario.enabled(args)
                        ? args.require("redis-endpoint")
                        : args.option("redis-endpoint", null);
        if (redisEndpoint == null || redisEndpoint.isBlank()) {
            return null;
        }
        ZLinkRedisLocationStore redis =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(redisEndpoint)
                                .setKeyPrefix(
                                        args.option("redis-key-prefix", "zlink-cross-relocation")
                                                + ":location"));
        if (ActorDestroyScenario.enabled(args)) return new ActorDestroyStore(redis, args, sink);
        if (args.option("outage-control-prefix", null) == null) return redis;
        return new CrossLanguageOutageStore(
                redis,
                args.require("mesh-name"),
                args.require("node-rid"),
                args.option("actor-id", "cross-lang-user-spot-actor"));
    }

    @Bean
    ZLinkRedisRelocationStore relocationRelocationStore(HostArgs args) {
        String redisEndpoint = args.option("redis-endpoint", null);
        if (redisEndpoint == null || redisEndpoint.isBlank()) {
            return null;
        }
        return new ZLinkRedisRelocationStore(
                new ZLinkRedisRelocationOptions()
                        .setConnectionString(redisEndpoint)
                        .setKeyPrefix(
                                args.option("redis-key-prefix", "zlink-cross-relocation")
                                        + ":relocation"));
    }

    @Bean
    ZLinkFrameworkConfigurer crossLanguageFramework(
            HostArgs args,
            SealedJoinObservation sealedJoin,
            ObjectProvider<ZLinkLocationStore> locationStoreProvider,
            ObjectProvider<ZLinkRedisRelocationStore> relocationStoreProvider) {
        // The store beans are null in modes without --redis-endpoint
        // (spot-route, channel); ObjectProvider keeps them optional so those
        // modes can still wire this configurer.
        ZLinkLocationStore locationStore = locationStoreProvider.getIfAvailable();
        ZLinkRedisRelocationStore relocationStore = relocationStoreProvider.getIfAvailable();
        return options -> {
            if (args.option("outage-control-prefix", null) != null) {
                var locations = options.configureLocations();
                locations.setOwnerLeaseTtl(OutageLeaseProfile.duration("ttlMs"));
                locations.setOwnerLeaseRenewInterval(
                        OutageLeaseProfile.duration("renewIntervalMs"));
                locations.setOwnerLeaseFencingMargin(
                        OutageLeaseProfile.duration("fencingMarginMs"));
                locations.setOwnerLeaseRenewTimeout(OutageLeaseProfile.duration("renewTimeoutMs"));
                locations.setStoreFailureGrace(OutageLeaseProfile.duration("storeFailureGraceMs"));
            }
            String mode = args.mode();
            if (ActorDestroyScenario.enabled(args)) {
                ActorDestroyScenario.configure(options, args, locationStore);
                return;
            }
            if ("login-admission-server".equals(mode)) {
                options.addStreamNode("stream.login-admission")
                        .bind(args.require("stream-endpoint"))
                        .registerSession(LoginAdmission.Session.class)
                        .authenticationPacketName(LoginAdmission.setting("ZLINK_LOGIN_PACKET"))
                        .maxConcurrentAuthentications(LoginAdmission.number("ZLINK_LOGIN_LIMIT"))
                        .authenticationRetryDelay(
                                Duration.ofMillis(LoginAdmission.number("ZLINK_LOGIN_RETRY_MS")));
                return;
            }
            if ("login-admission-queue-server".equals(mode)) {
                LoginAdmissionQueue.configure(options, args, locationStore, relocationStore);
                return;
            }
            if ("entry-spot-source".equals(mode) || "entry-spot-target".equals(mode)) {
                String meshName = args.require("mesh-name");
                String nodeRid = args.require("node-rid");
                if (locationStore != null) {
                    options.addLocationStore(locationStore);
                }
                if (relocationStore != null) {
                    options.addRelocationStore(relocationStore);
                }
                // Pure automatic discovery, no manual PeerConnections.connect
                // anywhere: confirmed by direct repro against a .NET peer
                // that RelocateAsync explicitly rejects a manually-connected
                // topology (ZLinkFrameworkRelocationReason.ManualTopologyUnsupported),
                // and .NET's Object-role MeshNode cannot even declare a fixed
                // own routing id. Java's own e2e (SpotActorTransfer
                // Program.java) already runs relocation this way when
                // config.automaticTopology() is set -- Java, unlike .NET,
                // tolerates a fixed routing id alongside auto-discovery, so
                // it is kept here for the owner-before/probe assertions
                // below, but no peer connection is ever manually declared.
                var mesh =
                        options.addRouteMesh(meshName)
                                .listen(args.require("bind-endpoint"))
                                .setRoutingId(RoutingId.from(nodeRid))
                                // Force deterministic placement: the source always wins
                                // actor creation, so the pre-relocation owner assertion
                                // is meaningful rather than an accident of placement.
                                .setPlacementWeight("entry-spot-source".equals(mode) ? 100 : 0);
                mesh.channelName(meshName).server();
                mesh.objects().client();
                var objects = mesh.objects().server();
                objects.addEntrySpot(RelocationEntrySpot.class);
                objects.addActorFactory(
                        ENTRY_RELOCATION_ACTOR_TYPE,
                        RelocationActor.class,
                        RelocationActorFactory.class,
                        factory -> factory.preserveStateWith(RelocationActorAdapter.class));
                return;
            }
            if ("user-spot-source".equals(mode) || "user-spot-target".equals(mode)) {
                // User-Spot JoinSpot (spec 15 section 4.2): an Actor created
                // through the local Entry Spot joins a fixed User Spot owned
                // by the foreign peer. The runtime alone decides whether the
                // admission leg travels as canonical command 28 (spec 51
                // section 9) -- this host never selects the transport.
                boolean target = "user-spot-target".equals(mode);
                String meshName = args.require("mesh-name");
                // Framework message flow is emitted through SLF4J. The sealed
                // Join observer captures it; Java does not log the wire command.
                options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
                if (locationStore != null) {
                    options.addLocationStore(locationStore);
                }
                if (relocationStore != null) {
                    options.addRelocationStore(relocationStore);
                }
                var mesh =
                        options.addRouteMesh(meshName)
                                .listen(args.require("bind-endpoint"))
                                .setRoutingId(RoutingId.from(args.require("node-rid")))
                                // The target drops to zero once its fixed Spot exists, so
                                // the source always wins the Actor's initial placement.
                                .setPlacementWeight(100);
                mesh.channelName(meshName).server();
                mesh.objects().client();
                if (!target && System.getenv("ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS") != null) {
                    return;
                }
                mesh.addRouteRequestHandler(
                        UserSpotDiscoveryProbeHandler.class,
                        UserSpotDiscoveryProbeReq.class,
                        UserSpotDiscoveryProbeRes.class);
                var objects = mesh.objects().server();
                // The target registers an Entry Spot too: without it the
                // arriving Actor has no local Entry Spot placement path.
                objects.addEntrySpot(RelocationEntrySpot.class);
                objects.addActorFactory(
                        ENTRY_RELOCATION_ACTOR_TYPE,
                        RelocationActor.class,
                        RelocationActorFactory.class,
                        factory -> factory.preserveStateWith(RelocationActorAdapter.class));
                if (target) {
                    objects.addSpotFactory(
                            RelocationUserSpot.SPOT_TYPE,
                            RelocationUserSpot.class,
                            factory -> factory.disableRelocation());
                }
                return;
            }
            if ("spot-route-server".equals(mode)) {
                String channel = args.require("channel-name");
                var mesh =
                        options.addRouteMesh(channel)
                                .listen(args.require("server-endpoint"))
                                .setRoutingId(
                                        RoutingId.from(args.option("node-rid", "java-spot-route")));
                mesh.channelName(channel).server();
                mesh.addRouteRequestHandler(
                        SpotRouteRequestHandler.class,
                        TestHostSpotRouteRequest.class,
                        TestHostSpotRouteReply.class);
                mesh.addRouteRequestHandler(
                        SpotRouteFailRequestHandler.class,
                        TestHostSpotRouteFailRequest.class,
                        TestHostSpotRouteReply.class);
                return;
            }
            if ("spot-route-client".equals(mode)) {
                String channel = args.require("channel-name");
                String bindEndpoint = args.option("bind-endpoint", null);
                var mesh =
                        bindEndpoint == null || bindEndpoint.isBlank()
                                ? options.addRouteMesh(channel).listen()
                                : options.addRouteMesh(channel).listen(bindEndpoint);
                // A direct node request names the peer RID. Declare that
                // same RID here so the pre-send classifier retains the
                // configured route while native admission is completing;
                // endpoint-only intents can otherwise remain unaddressable
                // when their monitor edge has not supplied a remote RID.
                mesh.setRoutingId(
                        RoutingId.from(args.option("node-rid", "java-spot-route-client")));
                mesh.channelName(channel).client();
                mesh.peerConnections()
                        .connect(
                                RoutingId.from(args.require("peer-rid")),
                                args.require("server-endpoint"));
            }
        };
    }

    @Bean
    SpotRouteRequestHandler spotRouteRequestHandler(EventSink sink) {
        return new SpotRouteRequestHandler(sink);
    }

    @Bean
    SpotRouteFailRequestHandler spotRouteFailRequestHandler() {
        return new SpotRouteFailRequestHandler();
    }

    @Bean
    UserSpotJoinObserver userSpotJoinObserver() {
        return new UserSpotJoinObserver();
    }

    @Bean
    NodeIdentity nodeIdentity(HostArgs args) {
        return new NodeIdentity(args.option("node-rid", ""));
    }

    @Bean
    UserSpotDiscoveryProbeHandler userSpotDiscoveryProbeHandler(NodeIdentity identity) {
        return new UserSpotDiscoveryProbeHandler(identity);
    }

    @Bean(name = "userSpotJoinRunner")
    ApplicationRunner userSpotJoinRunner(
            HostArgs args,
            EventSink sink,
            UserSpotJoinObserver observer,
            ObjectProvider<ZLinkSpotManager> spotsProvider,
            ObjectProvider<ZLinkActorManager> actorsProvider,
            ObjectProvider<ZLinkActorClient> actorClientProvider,
            ObjectProvider<ZLinkRouteClient> routeClientProvider,
            ObjectProvider<ZLinkSpotPublisherClient> publisherProvider,
            ObjectProvider<ZLinkRouteMeshRuntime> meshRuntimeProvider,
            ObjectProvider<ZLinkRouteMeshRuntimeOptions> runtimeOptionsProvider,
            ObjectProvider<ZLinkLocationStore> locationStoreProvider,
            ObjectProvider<ZLinkFrameworkLifecycle> lifecycleProvider) {
        return applicationArguments -> {
            String mode = args.mode();
            if ("user-spot-source".equals(mode)) {
                Thread worker =
                        new Thread(
                                () ->
                                        runUserSpotSource(
                                                args,
                                                sink,
                                                actorsProvider.getObject(),
                                                actorClientProvider.getObject(),
                                                routeClientProvider.getObject(),
                                                publisherProvider.getObject(),
                                                meshRuntimeProvider.getObject(),
                                                locationStoreProvider.getIfAvailable(),
                                                lifecycleProvider.getObject()),
                                "user-spot-source");
                worker.setDaemon(true);
                worker.start();
                return;
            }
            if ("user-spot-target".equals(mode)) {
                runUserSpotTarget(
                        args,
                        locationStoreProvider.getIfAvailable(),
                        sink,
                        observer,
                        lifecycleProvider.getObject().runtimeBean(),
                        spotsProvider.getObject(),
                        actorClientProvider.getObject(),
                        routeClientProvider.getObject(),
                        meshRuntimeProvider.getObject(),
                        runtimeOptionsProvider.getObject());
                if (locationStoreProvider.getIfAvailable()
                        instanceof CrossLanguageOutageStore outageStore) {
                    startDaemon(
                            "user-spot-outage-target",
                            () ->
                                    new OutageScenario(
                                                    args,
                                                    sink,
                                                    outageStore,
                                                    actorsProvider.getObject(),
                                                    actorClientProvider.getObject(),
                                                    lifecycleProvider.getObject().runtimeBean())
                                            .run());
                }
            }
        };
    }

    private static void runUserSpotSource(
            HostArgs args,
            EventSink sink,
            ZLinkActorManager actors,
            ZLinkActorClient actorClient,
            ZLinkRouteClient routes,
            ZLinkSpotPublisherClient publisher,
            ZLinkRouteMeshRuntime meshRuntime,
            ZLinkLocationStore locationStore,
            ZLinkFrameworkLifecycle lifecycle) {
        String meshName = args.require("mesh-name");
        String actorId = args.option("actor-id", "cross-lang-user-spot-actor");
        String targetSpotId = args.require("spot-id");
        try {
            long discoveryDeadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (meshRuntime.snapshot(meshName).readyPeerCount() == 0) {
                if (System.nanoTime() >= discoveryDeadline) {
                    sink.append("user-spot-source-peer-ready|ready=false|reason=discovery-timeout");
                    return;
                }
                sleepQuietly(100);
            }
            sink.append("user-spot-source-peer-ready|ready=true");

            // Optional reciprocal barrier: the harness touches this file once
            // BOTH sides have observed the peer, matching the Node source.
            String startFile = args.option("start-file", null);
            if (startFile != null
                    && !startFile.isBlank()
                    && !awaitFile(Path.of(startFile), START_FILE_TIMEOUT)) {
                sink.append("user-spot-source-start-timeout|file=" + startFile);
                return;
            }

            String publishTopic = args.option("publish-topic", null);
            if (publishTopic != null) {
                publishToSpots(sink, publisher, routes, meshName, publishTopic, targetSpotId);
                return;
            }

            String timeout = System.getenv("ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS");
            if (timeout != null) {
                probeSealedActor(
                        sink, actorClient, actorId, timeout, Path.of(startFile + ".request"));
                return;
            }

            ZLinkActorCreateResult created = createJoinActor(actors, meshName, actorId);
            String createStatus =
                    switch (created) {
                        case ZLinkActorCreateResult.Created ignored -> "created";
                        case ZLinkActorCreateResult.Existing ignored -> "existing";
                        case ZLinkActorCreateResult.Rejected ignored -> "rejected";
                    };
            String ownerNode =
                    switch (created) {
                        case ZLinkActorCreateResult.Created value ->
                                value.actor().nodeRid().toString();
                        case ZLinkActorCreateResult.Existing value ->
                                value.actor().nodeRid().toString();
                        default -> "none";
                    };
            sink.append(
                    "user-spot-source-actor-created|status=" + createStatus + "|node=" + ownerNode);

            if (locationStore instanceof CrossLanguageOutageStore outageStore) {
                new OutageScenario(
                                args,
                                sink,
                                outageStore,
                                actors,
                                actorClient,
                                lifecycle.runtimeBean())
                        .run();
                return;
            }

            requestUserSpotJoin(sink, actorClient, actorId, targetSpotId);
            if (isEntryJoinScenario(args)) {
                String restartActorId = restartActorId(actorId);
                ZLinkActorCreateResult second = createJoinActor(actors, meshName, restartActorId);
                sink.append(
                        "entry-join-restart-actor-created|status="
                                + (second instanceof ZLinkActorCreateResult.Created
                                        ? "created"
                                        : "other"));
                requestUserSpotJoin(sink, actorClient, restartActorId, targetSpotId);
            }
        } catch (ExecutionException | TimeoutException error) {
            sink.append("user-spot-source-error|" + describe(error));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Each round is one publish and one Spot send to the subscribing Spot. A later marker that
     * arrives without the publish proves the publish was lost.
     */
    private static void publishToSpots(
            EventSink sink,
            ZLinkSpotPublisherClient publisher,
            ZLinkRouteClient routes,
            String channelName,
            String topic,
            String spotId)
            throws InterruptedException, TimeoutException {
        for (int round = 1; round <= 3; round++) {
            String value = Integer.toString(round);
            observeSend(
                    sink,
                    "spot-publish-sent|" + value,
                    publisher
                            .publish(channelName, topic, new TestHostPublishedEvent(value))
                            .metadata("spot-publish-key", "spot-publish-value")
                            .submit());
            Thread.sleep(200);
            observeSend(
                    sink,
                    "spot-publish-marker-sent|" + value,
                    routes.sendToSpot(spotId, new TestHostProfileSend(value)).submit());
        }
    }

    private static void observeSend(EventSink sink, String marker, CompletionStage<Void> send)
            throws InterruptedException, TimeoutException {
        try {
            send.toCompletableFuture().get(20, TimeUnit.SECONDS);
            sink.append(marker + "|ok");
        } catch (ExecutionException error) {
            sink.append(marker + "|" + describe(error));
        }
    }

    private static boolean isEntryJoinScenario(HostArgs args) {
        return "1".equals(args.option("entry-join", "0"));
    }

    private static String restartActorId(String actorId) {
        return actorId + "-restart";
    }

    private static ZLinkActorCreateResult createJoinActor(
            ZLinkActorManager actors, String meshName, String actorId)
            throws InterruptedException, ExecutionException, TimeoutException {
        return actors.getOrCreate(actorId, ENTRY_RELOCATION_ACTOR_TYPE)
                .inMesh(meshName)
                .request(new CrossLangActorCreateReq(7, 4))
                .timeout(Duration.ofSeconds(15))
                .submit()
                .toCompletableFuture()
                .get(20, TimeUnit.SECONDS);
    }

    private static void requestUserSpotJoin(
            EventSink sink, ZLinkActorClient actorClient, String actorId, String targetSpotId)
            throws InterruptedException, ExecutionException, TimeoutException {
        UserSpotJoinRes reply =
                actorClient
                        .requestToActor(
                                actorId, new BeginUserSpotJoinReq(targetSpotId, "canonical-28"))
                        .timeout(Duration.ofSeconds(45))
                        .submit(UserSpotJoinRes.class)
                        .toCompletableFuture()
                        .get(50, TimeUnit.SECONDS);
        sink.append(
                "user-spot-join-request-reply|accepted="
                        + reply.accepted()
                        + "|actor="
                        + reply.actorId()
                        + "|spot="
                        + reply.spotId());
    }

    private static void runUserSpotTarget(
            HostArgs args,
            ZLinkLocationStore locationStore,
            EventSink sink,
            UserSpotJoinObserver observer,
            ZLinkFrameworkRuntime runtime,
            ZLinkSpotManager spots,
            ZLinkActorClient actorClient,
            ZLinkRouteClient routes,
            ZLinkRouteMeshRuntime meshRuntime,
            ZLinkRouteMeshRuntimeOptions runtimeOptions) {
        String meshName = args.require("mesh-name");
        String spotId = args.require("spot-id");
        String actorId = args.option("actor-id", "cross-lang-user-spot-actor");
        String sourceNodeRid = args.option("peer-rid", null);
        try {
            awaitServing(runtime);
            ZLinkSpotCreateResult created =
                    spots.getOrCreate(spotId, RelocationUserSpot.SPOT_TYPE)
                            .inMesh(meshName)
                            .request(new UserSpotCreateReq("cross-language-user-spot"))
                            .timeout(Duration.ofSeconds(15))
                            .submit()
                            .toCompletableFuture()
                            .get(20, TimeUnit.SECONDS);
            String targetNodeRid = created.spot().nodeRid().toString();
            // The fixed target Spot exists now. Exclude this node from the
            // source Actor's Entry-Spot placement so the join is a real
            // cross-node admission rather than a local self-join. A cell that
            // wants the create itself to travel here passes
            // --placement-weight 100 and gives the source 0 instead.
            int placementWeight = Integer.parseInt(args.option("placement-weight", "0"));
            runtimeOptions.mesh(meshName).setPlacementWeight(placementWeight);
            // The publisher writes the change on its own schedule; the source
            // starts after the ready file, so wait until the Store carries it.
            awaitPublishedPlacementWeight(
                    locationStore, meshName, args.require("node-rid"), placementWeight);
            sink.append(
                    "user-spot-created|spot="
                            + created.spot().spotId()
                            + "|nodeRid="
                            + targetNodeRid
                            + "|state="
                            + created.state().name()
                            + "|endpoint="
                            + runtime.listenerStatus(ZLinkListenerKind.ROUTE_MESH, meshName)
                                    .endpoint());
            // ApplicationRunners run before main() writes the ready file, and
            // the source only starts after it appears; write it here.
            writeReadyFile(args);
            if (sourceNodeRid != null && !sourceNodeRid.isBlank()) {
                startDaemon(
                        "user-spot-target-discovery",
                        () ->
                                observeSourcePeer(
                                        sink, routes, meshRuntime, meshName, sourceNodeRid));
            }
            if (args.option("outage-control-prefix", null) == null
                    && !SealedJoinObservation.injectsCompletionFailure()) {
                startDaemon(
                        "user-spot-target-probe",
                        () -> {
                            if (probeJoinedActor(
                                            sink, observer, actorClient, actorId, targetNodeRid)
                                    && isEntryJoinScenario(args)) {
                                joinEntrySpotBeforeAndAfterRestart(
                                        Path.of(args.require("restart-file")),
                                        sink,
                                        actorClient,
                                        actorId,
                                        targetNodeRid);
                            }
                        });
            }
        } catch (ExecutionException | TimeoutException error) {
            sink.append("user-spot-target-error|" + describe(error));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * A runtime placement-weight change reaches the Location Store through the publisher, not
     * before the setter returns. Test code reads the row through the internal repository, like the
     * Java unit tests do.
     */
    private static void awaitPublishedPlacementWeight(
            ZLinkLocationStore store, String meshName, String nodeRid, int weight)
            throws InterruptedException, ExecutionException, TimeoutException {
        var repository = new ZLinkProviderLocationRepository(store);
        var rid = RoutingId.from(nodeRid);
        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadlineNanos) {
            var rows =
                    repository
                            .listMeshNodes(meshName, ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .items();
            if (rows.stream()
                    .anyMatch(row -> rid.equals(row.rid()) && row.placementWeight() == weight)) {
                return;
            }
            Thread.sleep(25);
        }
        throw new TimeoutException("placement weight " + weight + " was not published");
    }

    private static void awaitServing(ZLinkFrameworkRuntime runtime)
            throws InterruptedException, ExecutionException {
        var serving = new java.util.concurrent.CompletableFuture<Void>();
        runtime.observe()
                .subscribe(
                        new Flow.Subscriber<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>>() {
                            private Flow.Subscription subscription;

                            @Override
                            public void onSubscribe(Flow.Subscription value) {
                                subscription = value;
                                value.request(Long.MAX_VALUE);
                            }

                            @Override
                            public void onNext(
                                    ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus> observed) {
                                var state = observed.status().state();
                                if (state == ZLinkFrameworkRuntimeState.SERVING) {
                                    serving.complete(null);
                                    subscription.cancel();
                                } else if (state == ZLinkFrameworkRuntimeState.ERROR
                                        || state == ZLinkFrameworkRuntimeState.STOPPED) {
                                    serving.completeExceptionally(
                                            new IllegalStateException(
                                                    "Framework runtime reached "
                                                            + state
                                                            + " before serving"));
                                    subscription.cancel();
                                }
                            }

                            @Override
                            public void onError(Throwable failure) {
                                serving.completeExceptionally(failure);
                            }

                            @Override
                            public void onComplete() {
                                serving.completeExceptionally(
                                        new IllegalStateException(
                                                "Framework runtime observation ended before serving"));
                            }
                        });
        serving.get();
    }

    private static void observeSourcePeer(
            EventSink sink,
            ZLinkRouteClient routes,
            ZLinkRouteMeshRuntime meshRuntime,
            String meshName,
            String sourceNodeRid) {
        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        while (System.nanoTime() < deadlineNanos) {
            int readyPeers = meshRuntime.snapshot(meshName).readyPeerCount();
            if (readyPeers > 0) {
                try {
                    UserSpotDiscoveryProbeRes reply =
                            routes.requestToNode(
                                            meshName,
                                            RoutingId.from(sourceNodeRid),
                                            new UserSpotDiscoveryProbeReq("reciprocal-discovery"))
                                    .timeout(Duration.ofSeconds(2))
                                    .submit(UserSpotDiscoveryProbeRes.class)
                                    .toCompletableFuture()
                                    .get(4, TimeUnit.SECONDS);
                    if (sourceNodeRid.equals(reply.nodeRid())) {
                        sink.append("user-spot-source-peer-ready|ready=true|peers=" + readyPeers);
                        return;
                    }
                } catch (ExecutionException | TimeoutException ignored) {
                    // Peer edge not admitted in both directions yet.
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            sleepQuietly(100);
        }
        sink.append("user-spot-source-peer-ready|ready=false|reason=probe-timeout");
    }

    private static boolean probeJoinedActor(
            EventSink sink,
            UserSpotJoinObserver observer,
            ZLinkActorClient actorClient,
            String actorId,
            String targetNodeRid) {
        try {
            observer.joined().get(75, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException error) {
            sink.append(
                    "user-spot-probe-timeout|targetRid="
                            + targetNodeRid
                            + "|failure=join-not-observed");
            return false;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
        // One request right after joined: a retry loop would hide a first request that fails
        // (#4743).
        String failure;
        try {
            UserSpotProbeRes reply =
                    actorClient
                            .requestToActor(actorId, new UserSpotProbeReq("target-owner-probe"))
                            .timeout(Duration.ofSeconds(5))
                            .submit(UserSpotProbeRes.class)
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            if (targetNodeRid.equals(reply.nodeRid())) {
                sink.append(
                        "user-spot-probe|nodeRid="
                                + reply.nodeRid()
                                + "|targetRid="
                                + targetNodeRid
                                + "|actor="
                                + reply.actorId()
                                + "|stateVersion="
                                + reply.stateVersion());
                return true;
            }
            failure = "unexpected-owner:" + reply.nodeRid();
        } catch (ExecutionException | TimeoutException error) {
            failure = describe(error);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
        sink.append("user-spot-probe-timeout|targetRid=" + targetNodeRid + "|failure=" + failure);
        return false;
    }

    private static void joinEntrySpotBeforeAndAfterRestart(
            Path restartFile,
            EventSink sink,
            ZLinkActorClient actorClient,
            String actorId,
            String ownNodeRid) {
        try {
            beginEntryJoin(sink, actorClient, actorId, "join");
            observeRemoteEntryOwner(sink, actorClient, actorId, ownNodeRid);
            // The harness signals after the second Actor joins our User Spot
            // and the replacement node publishes its descriptor.
            if (!awaitFile(restartFile, Duration.ofSeconds(180))) {
                sink.append("entry-join-restart-file-timeout");
                return;
            }
            beginEntryJoin(sink, actorClient, restartActorId(actorId), "restart");
        } catch (ExecutionException | TimeoutException error) {
            sink.append("entry-join-error|" + describe(error));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    private static void beginEntryJoin(
            EventSink sink, ZLinkActorClient actorClient, String id, String phase)
            throws InterruptedException, ExecutionException, TimeoutException {
        UserSpotJoinRes reply =
                actorClient
                        .requestToActor(id, new BeginEntrySpotJoinReq(phase))
                        .timeout(Duration.ofSeconds(45))
                        .submit(UserSpotJoinRes.class)
                        .toCompletableFuture()
                        .get(50, TimeUnit.SECONDS);
        sink.append(
                "entry-join-request-reply|phase="
                        + phase
                        + "|accepted="
                        + reply.accepted()
                        + "|actor="
                        + reply.actorId());
    }

    private static void observeRemoteEntryOwner(
            EventSink sink, ZLinkActorClient actorClient, String id, String ownNodeRid)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        String last = "none";
        while (System.nanoTime() < deadline) {
            try {
                UserSpotProbeRes reply =
                        actorClient
                                .requestToActor(id, new UserSpotProbeReq("entry-join-probe"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(UserSpotProbeRes.class)
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                last = reply.nodeRid();
                if (!ownNodeRid.equals(last)) {
                    sink.append(
                            "entry-join-probe|actor="
                                    + id
                                    + "|nodeRid="
                                    + last
                                    + "|originRid="
                                    + ownNodeRid);
                    return;
                }
            } catch (ExecutionException | TimeoutException error) {
                last = describe(error);
            }
            sleepQuietly(500);
        }
        sink.append("entry-join-probe-timeout|actor=" + id + "|last=" + last);
    }

    private static void startDaemon(String name, Runnable body) {
        Thread thread = new Thread(body, name);
        thread.setDaemon(true);
        thread.start();
    }

    @Bean(name = "entryRelocationRunner")
    ApplicationRunner entryRelocationRunner(
            HostArgs args,
            EventSink sink,
            ObjectProvider<ZLinkActorManager> actorsProvider,
            ObjectProvider<ZLinkActorClient> actorClientProvider,
            ObjectProvider<ZLinkRouteMeshRuntimeOptions> runtimeOptionsProvider,
            ZLinkFrameworkLifecycle lifecycle) {
        // Actor beans only exist in the entry-spot modes (the framework
        // exposes them when actor factories are registered); keep them
        // optional so the spot-route/channel modes can still boot.
        return applicationArguments -> {
            String mode = args.mode();
            if ("entry-spot-source".equals(mode)) {
                runEntryRelocationSource(args, sink, actorsProvider.getObject(), lifecycle);
            } else if ("entry-spot-target".equals(mode)) {
                runEntryRelocationTarget(
                        args,
                        sink,
                        actorClientProvider.getObject(),
                        runtimeOptionsProvider.getObject(),
                        lifecycle);
            }
        };
    }

    private static void runEntryRelocationSource(
            HostArgs args,
            EventSink sink,
            ZLinkActorManager actors,
            ZLinkFrameworkLifecycle lifecycle) {
        String actorId = args.option("actor-id", "cross-lang-relocation-actor");
        int payloadBytes = Integer.parseInt(args.option("payload-bytes", "100000"));
        try {
            awaitServing(lifecycle.runtimeBean());
            ZLinkActorCreateResult created =
                    actors.getOrCreate(actorId, ENTRY_RELOCATION_ACTOR_TYPE)
                            .request(new CrossLangActorCreateReq(1, payloadBytes))
                            .submit()
                            .toCompletableFuture()
                            .get(15, TimeUnit.SECONDS);
            String createStatus =
                    switch (created) {
                        case ZLinkActorCreateResult.Created ignored -> "created";
                        case ZLinkActorCreateResult.Existing ignored -> "existing";
                        case ZLinkActorCreateResult.Rejected ignored -> "rejected";
                    };
            sink.append("entry-spot-create|status=" + createStatus);
            String ownerBefore =
                    switch (created) {
                        case ZLinkActorCreateResult.Created c -> c.actor().nodeRid().toString();
                        case ZLinkActorCreateResult.Existing e -> e.actor().nodeRid().toString();
                        default -> "none";
                    };
            sink.append("entry-spot-owner-before|node=" + ownerBefore);

            // No manual peerConnections().connect() means no readiness
            // signal to wait on before relocating -- give automatic
            // discovery (Location Store polling on both ends) time to
            // converge, retrying relocate() itself since an early attempt
            // can observe zero eligible peers yet (matches the retry loop
            // in node_peer_host.js's entrySpotRelocate()).
            ZLinkFrameworkRelocationResult relocation = null;
            for (int attempt = 0; attempt < 6; attempt++) {
                sleepQuietly(5000);
                relocation =
                        lifecycle
                                .relocate(
                                        new ZLinkFrameworkRelocationOptions(
                                                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                                null,
                                                Duration.ofSeconds(30)))
                                .toCompletableFuture()
                                .get(35, TimeUnit.SECONDS);
                sink.append(
                        "relocate-attempt|attempt="
                                + attempt
                                + "|outcome="
                                + relocation.outcome().name()
                                + "|reason="
                                + relocation.reason().name());
                if (relocation.outcome()
                        == systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome
                                .RELOCATED) {
                    break;
                }
            }
            sink.append(
                    "relocate-result|outcome="
                            + relocation.outcome().name()
                            + "|reason="
                            + relocation.reason().name());
        } catch (ExecutionException | TimeoutException error) {
            sink.append("entry-spot-source-error|" + describe(error));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    private static void runEntryRelocationTarget(
            HostArgs args,
            EventSink sink,
            ZLinkActorClient actorClient,
            ZLinkRouteMeshRuntimeOptions runtimeOptions,
            ZLinkFrameworkLifecycle lifecycle)
            throws ExecutionException, InterruptedException {
        // ApplicationRunners execute inside SpringApplication.run(), BEFORE
        // main() writes the ready file. Wait until the Framework runtime is
        // Serving before the harness starts the source side.
        awaitServing(lifecycle.runtimeBean());
        writeReadyFile(args);
        String actorId = args.option("actor-id", "cross-lang-relocation-actor");
        String nodeRid = args.require("node-rid");
        // Keep the target out of the source's initial create turn, then make
        // it eligible before the source's first five-second relocation
        // attempt. Waiting for a routed probe to do this deadlocks when the
        // foreign source correctly excludes a zero-weight target.
        sleepQuietly(3000);
        runtimeOptions.mesh(args.require("mesh-name")).setPlacementWeight(100);
        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        CrossLangProbeRes lastReply = null;
        while (System.nanoTime() < deadlineNanos) {
            try {
                lastReply =
                        actorClient
                                .requestToActor(
                                        actorId, new CrossLangProbeReq("post-relocate-probe"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(CrossLangProbeRes.class)
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                if (nodeRid.equals(lastReply.nodeRid())) {
                    break;
                }
            } catch (ExecutionException | TimeoutException error) {
                // Actor may still be mid-relocation or not yet created; keep polling.
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return;
            }
            sleepQuietly(500);
        }
        if (lastReply == null || !nodeRid.equals(lastReply.nodeRid())) {
            sink.append(
                    "entry-spot-probe-timeout|last="
                            + (lastReply == null ? "none" : lastReply.nodeRid()));
            return;
        }
        sink.append(
                "entry-spot-probe|nodeRid="
                        + lastReply.nodeRid()
                        + "|stateVersion="
                        + lastReply.stateVersion()
                        + "|applicationStateBytes="
                        + lastReply.applicationStateBytes());
    }

    @Bean(name = "spotRouteClientRunner")
    ApplicationRunner spotRouteClientRunner(
            HostArgs args,
            EventSink sink,
            ZLinkRouteClient client,
            ZLinkRouteMeshRuntime meshRuntime) {
        return applicationArguments -> {
            if (!"spot-route-client".equals(args.mode())) {
                return;
            }
            Thread worker =
                    new Thread(
                            () -> runSpotRouteClientScenario(args, sink, client, meshRuntime),
                            "spot-route-client");
            worker.setDaemon(true);
            worker.start();
        };
    }

    private static void runSpotRouteClientScenario(
            HostArgs args,
            EventSink sink,
            ZLinkRouteClient client,
            ZLinkRouteMeshRuntime meshRuntime) {
        String channel = args.require("channel-name");
        RoutingId target = RoutingId.from(args.require("peer-rid"));
        String value = args.option("value", "java-spot-route");
        while (meshRuntime.snapshot(channel).readyPeerCount() == 0) {
            sleepQuietly(50);
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
        }
        TestHostSpotRouteReply reply;
        try {
            reply =
                    client.requestToNode(channel, target, new TestHostSpotRouteRequest(value))
                            .timeout(Duration.ofSeconds(5))
                            .submit(TestHostSpotRouteReply.class)
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException error) {
            ZLinkFrameworkException framework = unwrap(error);
            sink.append(
                    "spot-route-error|"
                            + (framework != null
                                    ? framework.kind().toString().toLowerCase()
                                    : "unknown")
                            + "|"
                            + describe(error));
            return;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return;
        }
        sink.append("spot-route-reply|" + reply.value());

        recordFailure(
                sink,
                client,
                channel,
                target,
                "spot-route-missing",
                new TestHostSpotRouteMissingRequest(value));
        recordFailure(
                sink,
                client,
                channel,
                target,
                "spot-route-app-error",
                new TestHostSpotRouteFailRequest(value));
    }

    private static void recordFailure(
            EventSink sink,
            ZLinkRouteClient client,
            String channel,
            RoutingId target,
            String marker,
            Object request) {
        try {
            client.requestToNode(channel, target, request)
                    .timeout(Duration.ofSeconds(5))
                    .submit(TestHostSpotRouteReply.class)
                    .toCompletableFuture()
                    .get(7, TimeUnit.SECONDS);
            sink.append(marker + "|unexpected-success");
        } catch (ExecutionException | TimeoutException error) {
            ZLinkFrameworkException framework = unwrap(error);
            String kind = framework != null ? framework.kind().toString().toLowerCase() : "unknown";
            String origin =
                    framework != null
                                    && "framework".equals(framework.metadata().get("zlink.origin"))
                            ? "framework"
                            : framework != null ? "application" : "unspecified";
            sink.append(marker + "|kind=" + kind + "|origin=" + origin);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    private static ZLinkFrameworkException unwrap(Throwable error) {
        Throwable cause = error;
        while (cause != null) {
            if (cause instanceof ZLinkFrameworkException framework) {
                return framework;
            }
            cause = cause.getCause();
        }
        return null;
    }

    private static boolean awaitFile(Path path, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!Files.exists(path)) {
            if (System.nanoTime() >= deadline) {
                return false;
            }
            Thread.sleep(25);
        }
        return true;
    }

    private static void probeSealedActor(
            EventSink sink,
            ZLinkActorClient actors,
            String actorId,
            String timeoutMs,
            Path requestFile)
            throws InterruptedException, TimeoutException {
        try {
            actors.sendToActor(actorId, new UserSpotLateSend("late-send"))
                    .submit()
                    .toCompletableFuture()
                    .get();
            sink.append("late-actor-send|submitted=true");
        } catch (ExecutionException failure) {
            sink.append("late-actor-send|submitted=false|message=" + describe(failure));
        }

        if (!awaitFile(requestFile, START_FILE_TIMEOUT)) {
            throw new TimeoutException("Timed out waiting for " + requestFile);
        }
        Duration timeout = Duration.ofMillis(Long.parseLong(timeoutMs));
        long started = System.nanoTime();
        String kind = "success";
        String message = "";
        try {
            actors.requestToActor(actorId, new UserSpotProbeReq("late-request"))
                    .timeout(timeout)
                    .submit(UserSpotProbeRes.class)
                    .toCompletableFuture()
                    .get();
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            kind =
                    cause instanceof ZLinkFrameworkException frameworkFailure
                            ? frameworkFailure.kind().name().toLowerCase(Locale.ROOT)
                            : cause.getClass().getSimpleName();
            message = describe(failure);
        }
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        sink.append(
                "late-actor-request|kind="
                        + kind
                        + "|elapsedMs="
                        + elapsed
                        + "|message="
                        + message);
    }

    private static String describe(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null
                && (cause instanceof ExecutionException || cause instanceof CompletionException)) {
            cause = cause.getCause();
        }
        return cause.getMessage() == null ? cause.toString() : cause.getMessage();
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }
}
