/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRecordCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamActor;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Integration checks for remembered peer owner values (§4.1) and route retention (§7.3). */
final class RememberedPeerOwnerIntegrationTest {
    private static final String MESH = "game";
    private static final String STREAM = "clients";
    private static final String ACTOR_TYPE = "player";
    private static final String SPOT_TYPE = "room";
    private static final String INSTANCE_TYPE = "instance";
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Duration SHORT_POLL = Duration.ofMillis(20);
    private static final Duration LONG_POLL = Duration.ofSeconds(30);
    private static final Duration SHORT_CACHE = Duration.ofMillis(40);
    private static final Duration LONG_CACHE = Duration.ofSeconds(15);

    private static final AtomicReference<ZLinkEntrySpotContext> callerEntry =
            new AtomicReference<>();
    private static final BlockingQueue<String> actorTells = new LinkedBlockingQueue<>();
    private static final BlockingQueue<String> spotTells = new LinkedBlockingQueue<>();
    private static final BlockingQueue<String> instanceTells = new LinkedBlockingQueue<>();
    private static final BlockingQueue<String> sessionTells = new LinkedBlockingQueue<>();
    private static final BlockingQueue<GatewaySession> connectedSessions =
            new LinkedBlockingQueue<>();

    private static volatile Actor currentActor;
    private static volatile ZLinkActorManager sessionActorManager;
    private static volatile ActorRef preCreatedActor;
    private static volatile CompletableFuture<Void> actorHoldEntered = new CompletableFuture<>();
    private static volatile CompletableFuture<Void> actorHoldRelease = new CompletableFuture<>();
    private static volatile CompletableFuture<Void> spotHoldEntered = new CompletableFuture<>();
    private static volatile CompletableFuture<Void> spotHoldRelease = new CompletableFuture<>();

    @BeforeEach
    void setUp() {
        Zlink.version();
        callerEntry.set(null);
        actorTells.clear();
        spotTells.clear();
        instanceTells.clear();
        sessionTells.clear();
        connectedSessions.clear();
        currentActor = null;
        sessionActorManager = null;
        preCreatedActor = null;
        actorHoldEntered = new CompletableFuture<>();
        actorHoldRelease = new CompletableFuture<>();
        spotHoldEntered = new CompletableFuture<>();
        spotHoldRelease = new CompletableFuture<>();
    }

    @Test
    void connectedPeerActorSpotInstanceAndSessionMessagesUseRememberedOwnerValues()
            throws Exception {
        String id = suffix();
        String actorId = "actor-" + id;
        String spotId = "spot-" + id;
        String instId = "inst-" + id;
        String sessionActorId = "sess-" + id;
        var store = new ControllableStore();
        try (var owner = startOwner("owner-" + id, store, SHORT_POLL, Duration.ofSeconds(5));
                var caller =
                        startCaller("caller-" + id, store, owner, SHORT_POLL, LONG_CACHE, true)) {
            awaitReady(caller, "owner-" + id);
            await(owner.actorManager().create(actorId, ACTOR_TYPE).submit());
            await(owner.spotManager().getOrCreate(spotId, SPOT_TYPE).submit());
            assertEquals(
                    "actor:w",
                    await(
                            caller.actorClient()
                                    .requestToActor(actorId, new Ask("w"))
                                    .submit(String.class)));
            assertEquals(
                    "spot:w",
                    await(
                            callerEntry
                                    .get()
                                    .outbound()
                                    .requestToSpot(spotId, new Ask("w"))
                                    .submit(String.class)));
            assertEquals(
                    "inst:w",
                    await(
                            callerEntry
                                    .get()
                                    .outbound()
                                    .requestToSpot(instId, new Ask("w"))
                                    .instanceSpot(INSTANCE_TYPE)
                                    .inMesh(MESH)
                                    .submit(String.class)));
            await(
                    callerEntry
                            .get()
                            .outbound()
                            .sendToSpot(instId, new Tell("w"))
                            .instanceSpot(INSTANCE_TYPE)
                            .inMesh(MESH)
                            .submit());
            assertEquals("w", instanceTells.poll(3, TimeUnit.SECONDS));
            sessionActorManager = caller.actorManager();
            try (var client = connect(caller)) {
                assertNotNull(connectedSessions.poll(3, TimeUnit.SECONDS));
                assertEquals(
                        sessionActorId,
                        await(
                                client.connector()
                                        .request(new Enter(sessionActorId))
                                        .submit(String.class)));
                ZLinkStreamActor boundActor = await(client.bound);
                assertEquals(
                        "actor:w", await(boundActor.request(new Ask("w")).submit(String.class)));

                try {
                    store.resetScanCounts();
                    store.failAll(true);
                    store.awaitFailedScans(3);
                    store.resetCounts();

                    assertEquals(
                            "actor:a",
                            await(
                                    caller.actorClient()
                                            .requestToActor(actorId, new Ask("a"))
                                            .submit(String.class)));
                    await(caller.actorClient().sendToActor(actorId, new Tell("a")).submit());
                    assertEquals("a", actorTells.poll(2, TimeUnit.SECONDS));

                    assertEquals(
                            "spot:a",
                            await(
                                    callerEntry
                                            .get()
                                            .outbound()
                                            .requestToSpot(spotId, new Ask("a"))
                                            .submit(String.class)));
                    await(callerEntry.get().outbound().sendToSpot(spotId, new Tell("a")).submit());
                    assertEquals("a", spotTells.poll(2, TimeUnit.SECONDS));

                    assertEquals(
                            "inst:a",
                            await(
                                    callerEntry
                                            .get()
                                            .outbound()
                                            .requestToSpot(instId, new Ask("a"))
                                            .instanceSpot(INSTANCE_TYPE)
                                            .inMesh(MESH)
                                            .submit(String.class)));
                    await(
                            callerEntry
                                    .get()
                                    .outbound()
                                    .sendToSpot(instId, new Tell("a"))
                                    .instanceSpot(INSTANCE_TYPE)
                                    .inMesh(MESH)
                                    .submit());
                    assertEquals("a", instanceTells.poll(2, TimeUnit.SECONDS));

                    assertEquals(
                            "actor:a",
                            await(boundActor.request(new Ask("a")).submit(String.class)));
                    await(boundActor.send(new Note("a")).submit());
                    assertEquals("a", sessionTells.poll(2, TimeUnit.SECONDS));
                    await(currentActor.context().boundSession().send("push-a").submit());
                    assertEquals("push-a", client.pushes.poll(2, TimeUnit.SECONDS));

                    assertEquals(0, store.reads.get());
                } finally {
                    store.failAll(false);
                }
            }
        }
    }

    @Test
    void silentAutomaticAndManualPeersProceedWithoutMessageTriggeredReads() throws Exception {
        String id = suffix();
        String actorId = "silent-actor-" + id;
        String freshActorId = "fresh-actor-" + id;
        var store = new ControllableStore();
        var ownerStore = new OwnerStore(store);
        try (var owner = startOwner("owner-" + id, ownerStore, SHORT_POLL, Duration.ofSeconds(5));
                var autoCaller =
                        startCaller(
                                "auto-" + id, store, owner, SHORT_POLL, LONG_CACHE, false, false);
                var manualCaller =
                        startCaller(
                                "manual-" + id, store, owner, SHORT_POLL, LONG_CACHE, false, true);
                var silentPeer =
                        startCaller(
                                "silent-" + id,
                                store,
                                owner,
                                SHORT_POLL,
                                LONG_CACHE,
                                false,
                                true)) {
            awaitReady(autoCaller, "owner-" + id);
            awaitReady(manualCaller, "owner-" + id);
            awaitReady(silentPeer, "owner-" + id);
            await(owner.actorManager().create(actorId, ACTOR_TYPE).submit());
            await(owner.actorManager().create(freshActorId, ACTOR_TYPE).submit());
            // Warm sender route caches without sending any message from silentPeer to owner.
            assertNotNull(
                    await(
                            ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(autoCaller)
                                    .resolveActor(actorId)));
            assertNotNull(
                    await(
                            ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(manualCaller)
                                    .resolveActor(actorId)));
            assertNotNull(
                    await(
                            ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(silentPeer)
                                    .resolveActor(freshActorId)));
            // No caller sends a warm-up message. Observe the receiving host alone.
            ownerStore.awaitPeerLeases(autoCaller, manualCaller, silentPeer);

            try {
                store.resetScanCounts();
                store.failAll(true);
                store.awaitFailedScans(3);
                store.resetCounts();

                assertEquals(
                        "actor:a",
                        await(
                                autoCaller
                                        .actorClient()
                                        .requestToActor(actorId, new Ask("a"))
                                        .submit(String.class)));
                assertEquals(
                        "actor:m",
                        await(
                                manualCaller
                                        .actorClient()
                                        .requestToActor(actorId, new Ask("m"))
                                        .submit(String.class)));
                assertEquals(
                        "actor:ok",
                        await(
                                silentPeer
                                        .actorClient()
                                        .requestToActor(freshActorId, new Ask("ok"))
                                        .submit(String.class)));
                assertEquals(0, store.reads.get());
            } finally {
                store.failAll(false);
            }
        }
    }

    @Test
    void messagesDoNotWaitForDelayedStoreReads() throws Exception {
        String id = suffix();
        String actorId = "actor-delay-" + id;
        String spotId = "spot-delay-" + id;
        var store = new ControllableStore();
        try (var owner = startOwner("owner-" + id, store, SHORT_POLL, Duration.ofMillis(400));
                var caller =
                        startCaller("caller-" + id, store, owner, SHORT_POLL, LONG_CACHE, false)) {
            awaitReady(caller, "owner-" + id);
            await(owner.actorManager().create(actorId, ACTOR_TYPE).submit());
            await(owner.spotManager().getOrCreate(spotId, SPOT_TYPE).submit());
            assertEquals(
                    "actor:w",
                    await(
                            caller.actorClient()
                                    .requestToActor(actorId, new Ask("w"))
                                    .submit(String.class)));
            assertEquals(
                    "spot:w",
                    await(
                            callerEntry
                                    .get()
                                    .outbound()
                                    .requestToSpot(spotId, new Ask("w"))
                                    .submit(String.class)));

            try {
                store.resetScanCounts();
                store.holdAll(true);
                store.awaitHeldOperations(1);
                store.resetCounts();

                assertEquals(
                        "actor:d",
                        await(
                                caller.actorClient()
                                        .requestToActor(actorId, new Ask("d"))
                                        .timeout(Duration.ofSeconds(2))
                                        .submit(String.class)));
                assertEquals(
                        "spot:d",
                        await(
                                callerEntry
                                        .get()
                                        .outbound()
                                        .requestToSpot(spotId, new Ask("d"))
                                        .timeout(Duration.ofMillis(400))
                                        .submit(String.class)));
                assertEquals(0, store.reads.get());
            } finally {
                store.holdAll(false);
            }
        } finally {
            store.holdAll(false);
        }
    }

    @Test
    void selfMessagesAndBindUseHeldLeaseWithoutStoreReads() throws Exception {
        String id = suffix();
        String actorId = "self-actor-" + id;
        var store = new ControllableStore();
        try (var owner =
                startOwnerWithStream("owner-" + id, store, LONG_POLL, Duration.ofSeconds(5))) {
            var created =
                    (ZLinkActorCreateResult.Created)
                            await(owner.actorManager().create(actorId, ACTOR_TYPE).submit());
            preCreatedActor = created.actor();
            // Warm only the Actor authority route cache so the request exercises owner lookup.
            assertNotNull(
                    await(
                            ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(owner)
                                    .resolveActor(actorId)));
            sessionActorManager = owner.actorManager();

            store.failAll(true);
            store.resetCounts();
            try (var client = connect(owner)) {
                assertNotNull(connectedSessions.poll(3, TimeUnit.SECONDS));
                assertEquals(
                        "actor:self",
                        await(
                                owner.actorClient()
                                        .requestToActor(actorId, new Ask("self"))
                                        .submit(String.class)));
                assertEquals(
                        actorId,
                        await(client.connector().request(new Enter(actorId)).submit(String.class)));
                assertEquals(0, store.reads.get());
            } finally {
                store.failAll(false);
            }
        }
    }

    @Test
    void inFlightRepliesCompleteAndExpiredRouteCacheRetainsKnownTargets() throws Exception {
        String id = suffix();
        String actorId = "actor-cache-" + id;
        String spotId = "spot-cache-" + id;
        var store = new ControllableStore();
        try (var owner = startOwner("owner-" + id, store, LONG_POLL, Duration.ofSeconds(5));
                var caller =
                        startCaller("caller-" + id, store, owner, LONG_POLL, SHORT_CACHE, false)) {
            awaitReady(caller, "owner-" + id);
            await(owner.actorManager().create(actorId, ACTOR_TYPE).submit());
            await(owner.spotManager().getOrCreate(spotId, SPOT_TYPE).submit());
            assertEquals(
                    "actor:w",
                    await(
                            caller.actorClient()
                                    .requestToActor(actorId, new Ask("w"))
                                    .submit(String.class)));
            assertEquals(
                    "spot:w",
                    await(
                            callerEntry
                                    .get()
                                    .outbound()
                                    .requestToSpot(spotId, new Ask("w"))
                                    .submit(String.class)));

            var actorFuture =
                    caller.actorClient()
                            .requestToActor(actorId, new Hold("actor-ok"))
                            .submit(String.class)
                            .toCompletableFuture();
            var spotFuture =
                    callerEntry
                            .get()
                            .outbound()
                            .requestToSpot(spotId, new Hold("spot-ok"))
                            .submit(String.class)
                            .toCompletableFuture();
            actorHoldEntered.get(3, TimeUnit.SECONDS);
            spotHoldEntered.get(3, TimeUnit.SECONDS);

            try {
                store.failAll(true);
                long cacheExpiryDeadline = System.nanoTime() + SHORT_CACHE.toNanos() * 2;
                while (System.nanoTime() < cacheExpiryDeadline) {
                    Thread.sleep(5);
                }

                actorHoldRelease.complete(null);
                spotHoldRelease.complete(null);
                assertEquals("actor-ok", actorFuture.get(2, TimeUnit.SECONDS));
                assertEquals("spot-ok", spotFuture.get(2, TimeUnit.SECONDS));

                store.resetCounts();
                assertEquals(
                        "actor:e",
                        await(
                                caller.actorClient()
                                        .requestToActor(actorId, new Ask("e"))
                                        .submit(String.class)));
                assertEquals(
                        "spot:e",
                        await(
                                callerEntry
                                        .get()
                                        .outbound()
                                        .requestToSpot(spotId, new Ask("e"))
                                        .submit(String.class)));
                assertTrue(
                        store.failedReads.get() > 0,
                        "expired route cache must attempt a Store read before retaining");

                // During ongoing outage, consecutive one-ways must keep their send order even
                // when a background retry read is held open.
                store.failAll(false);
                store.holdAll(true);
                actorTells.clear();
                for (int i = 1; i <= 5; i++) {
                    await(caller.actorClient().sendToActor(actorId, new Tell("seq-" + i)).submit());
                }
                for (int i = 1; i <= 5; i++) {
                    assertEquals("seq-" + i, actorTells.poll(2, TimeUnit.SECONDS));
                }
                store.holdAll(false);
                store.failAll(true);

                var unknownError =
                        unwrap(
                                assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                caller.actorClient()
                                                        .requestToActor(
                                                                "unknown-" + id, new Ask("x"))
                                                        .submit(String.class)
                                                        .toCompletableFuture()
                                                        .get(2, TimeUnit.SECONDS)));
                assertTrue(unknownError instanceof ZLinkFrameworkException);
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        ((ZLinkFrameworkException) unknownError).kind());
            } finally {
                store.failAll(false);
            }
        } finally {
            actorHoldRelease.complete(null);
            spotHoldRelease.complete(null);
        }
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String suffix() {
        return Long.toUnsignedString(System.nanoTime(), 36);
    }

    private static ZLinkFrameworkRuntime startOwner(
            String rid,
            ZLinkLocationStore store,
            Duration pollingInterval,
            Duration defaultRequestTimeout) {
        var options = ownerOptions(rid, store, pollingInterval, defaultRequestTimeout);
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkFrameworkRuntime startOwnerWithStream(
            String rid,
            ControllableStore store,
            Duration pollingInterval,
            Duration defaultRequestTimeout) {
        var options = ownerOptions(rid, store, pollingInterval, defaultRequestTimeout);
        options.addStreamNode(STREAM)
                .bind("tcp://127.0.0.1:0")
                .enableActorDispatch()
                .heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(10))
                .registerSession(GatewaySession.class);
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static DefaultZLinkFrameworkOptions ownerOptions(
            String rid,
            ZLinkLocationStore store,
            Duration pollingInterval,
            Duration defaultRequestTimeout) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.setDefaultRequestTimeout(defaultRequestTimeout);
        options.configureLocations().setPollingInterval(pollingInterval);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid));
        mesh.objects()
                .server()
                .addEntrySpot(OwnerEntry.class)
                .addActorFactory(
                        ACTOR_TYPE,
                        Actor.class,
                        ActorFactory.class,
                        factory -> factory.disableRelocation())
                .addSpotFactory(SPOT_TYPE, Room.class, factory -> factory.disableRelocation())
                .addInstanceSpotFactory(
                        INSTANCE_TYPE, InstanceRoom.class, factory -> factory.disableRelocation());
        return options;
    }

    private static ZLinkFrameworkRuntime startCaller(
            String rid,
            ControllableStore store,
            ZLinkFrameworkRuntime owner,
            Duration pollingInterval,
            Duration routeCacheMaxAge,
            boolean withStream) {
        return startCaller(rid, store, owner, pollingInterval, routeCacheMaxAge, withStream, true);
    }

    private static ZLinkFrameworkRuntime startCaller(
            String rid,
            ControllableStore store,
            ZLinkFrameworkRuntime owner,
            Duration pollingInterval,
            Duration routeCacheMaxAge,
            boolean withStream,
            boolean manualPeer) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setPollingInterval(pollingInterval);
        options.configureLocations().setRouteCacheMaxAge(routeCacheMaxAge);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid));
        mesh.objects().client();
        mesh.objects().server().addEntrySpot(CallerEntry.class);
        if (manualPeer) {
            mesh.peerConnections()
                    .connect(owner.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint());
        }
        if (withStream) {
            options.addStreamNode(STREAM)
                    .bind("tcp://127.0.0.1:0")
                    .enableActorDispatch()
                    .heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(10))
                    .registerSession(GatewaySession.class);
        }
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static void awaitReady(ZLinkFrameworkRuntime caller, String ownerRid) throws Exception {
        RoutingId target = RoutingId.from(ownerRid);
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (caller.routeMeshRuntime().snapshot(MESH).peers().stream()
                .noneMatch(
                        peer ->
                                peer.nodeRid().equals(target)
                                        && peer.state() == ZLinkPeerState.READY)) {
            assertTrue(System.nanoTime() < deadline, "peer not ready: " + ownerRid);
            Thread.sleep(5);
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static Client connect(ZLinkFrameworkRuntime runtime) throws Exception {
        var connector =
                ZLinkStreamConnectorFactory.create(
                        new ZLinkStreamConnectorOptions(
                                URI.create(
                                        runtime.listenerStatus(ZLinkListenerKind.STREAM, STREAM)
                                                .endpoint()),
                                ZLinkStreamDispatchMode.IMMEDIATE,
                                TIMEOUT,
                                3,
                                TIMEOUT,
                                false,
                                Duration.ofSeconds(1),
                                TIMEOUT,
                                false,
                                Duration.ofMillis(250),
                                TIMEOUT,
                                2.0));
        var client = new Client(connector, new CompletableFuture<>(), new LinkedBlockingQueue<>());
        connector.onActorBound(
                actor -> {
                    client.bound.complete(actor);
                    return CompletableFuture.completedFuture(null);
                });
        connector.on(
                "String",
                String.class,
                message -> {
                    client.pushes.add(message.payload());
                    return CompletableFuture.completedFuture(null);
                });
        await(connector.connect().submit());
        return client;
    }

    private record Client(
            ZLinkStreamConnector connector,
            CompletableFuture<ZLinkStreamActor> bound,
            BlockingQueue<String> pushes)
            implements AutoCloseable {
        @Override
        public void close() throws Exception {
            await(connector.close().submit());
        }
    }

    private static final class OwnerStore implements ZLinkLocationStore {
        private final ControllableStore store;
        private final ConcurrentHashMap<ZLinkStoreKey, CompletableFuture<Void>> reads =
                new ConcurrentHashMap<>();

        OwnerStore(ControllableStore store) {
            this.store = store;
        }

        private CompletableFuture<Void> observed(ZLinkStoreKey key) {
            return reads.computeIfAbsent(key, ignored -> new CompletableFuture<>());
        }

        void awaitPeerLeases(ZLinkFrameworkRuntime... callers) throws Exception {
            var ready = new CompletableFuture<?>[callers.length];
            for (int i = 0; i < callers.length; i++) {
                String ownerId =
                        ZLinkFrameworkRuntimeTestAccess.locationRuntime(callers[i]).ownerId();
                ready[i] = observed(ZLinkOwnerLeaseRecordCodec.key(ownerId));
            }
            await(CompletableFuture.allOf(ready));
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            var read = store.read(key, cancellation);
            read.thenAccept(
                    result -> {
                        if (result instanceof ZLinkStoreReadFound) observed(key).complete(null);
                    });
            return read;
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return store.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return store.scan(request, cancellation);
        }
    }

    private static final class ControllableStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationRepository();
        private final AtomicBoolean fail = new AtomicBoolean();
        private final AtomicBoolean hold = new AtomicBoolean();
        private final AtomicReference<CompletableFuture<Void>> gate =
                new AtomicReference<>(CompletableFuture.completedFuture(null));
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger failedReads = new AtomicInteger();
        private final AtomicInteger failedScans = new AtomicInteger();
        private final AtomicInteger heldOperations = new AtomicInteger();

        void failAll(boolean value) {
            fail.set(value);
        }

        void holdAll(boolean value) {
            if (value) {
                gate.set(new CompletableFuture<>());
                hold.set(true);
            } else {
                hold.set(false);
                gate.get().complete(null);
            }
        }

        void resetCounts() {
            reads.set(0);
            failedReads.set(0);
        }

        void resetScanCounts() {
            failedScans.set(0);
            heldOperations.set(0);
        }

        void awaitFailedScans(int min) throws InterruptedException {
            awaitCount(failedScans, min, "failed scans");
        }

        void awaitHeldOperations(int min) throws InterruptedException {
            awaitCount(heldOperations, min, "held operations");
        }

        private static void awaitCount(AtomicInteger counter, int min, String label)
                throws InterruptedException {
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (counter.get() < min) {
                assertTrue(System.nanoTime() < deadline, "timed out waiting for " + label);
                Thread.sleep(5);
            }
        }

        private static ZLinkFrameworkException unavailable() {
            return new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE, "store unavailable");
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            reads.incrementAndGet();
            if (fail.get()) {
                failedReads.incrementAndGet();
                return CompletableFuture.failedFuture(unavailable());
            }
            if (hold.get()) {
                heldOperations.incrementAndGet();
                return gate.get().thenCompose(ignored -> inner.read(key, cancellation));
            }
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (fail.get()) return CompletableFuture.failedFuture(unavailable());
            if (hold.get()) {
                heldOperations.incrementAndGet();
                return gate.get().thenCompose(ignored -> inner.write(request, cancellation));
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            if (fail.get()) {
                failedScans.incrementAndGet();
                return CompletableFuture.failedFuture(unavailable());
            }
            if (hold.get()) {
                heldOperations.incrementAndGet();
                return gate.get().thenCompose(ignored -> inner.scan(request, cancellation));
            }
            return inner.scan(request, cancellation);
        }
    }

    public record Ask(String value) {}

    public record Tell(String value) {}

    public record Note(String value) {}

    public record Hold(String value) {}

    public record Enter(String actorId) {}

    public static final class Actor implements ZLinkActor {
        private final ZLinkActorContext context;

        Actor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class ActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            Actor created = new Actor(context);
            currentActor = created;
            return CompletableFuture.completedFuture(created);
        }
    }

    public static final class ActorAskHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<String> handle(Actor actor, Ask request) {
            return CompletableFuture.completedFuture("actor:" + request.value());
        }
    }

    public static final class ActorTellHandler {
        @ZLinkSpotActorSend
        public CompletionStage<Void> handle(Actor actor, Tell message) {
            actorTells.add(message.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ActorNoteHandler {
        @ZLinkSpotActorSend
        public CompletionStage<Void> handle(Actor actor, Note message) {
            sessionTells.add(message.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ActorHoldHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<String> handle(Actor actor, Hold request) {
            actorHoldEntered.complete(null);
            return actorHoldRelease.thenApply(ignored -> request.value());
        }
    }

    public static final class OwnerEntry implements ZLinkEntrySpot<Actor> {
        private final ZLinkEntrySpotContext context;

        public OwnerEntry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(ActorAskHandler.class);
            context.handlers().addHandler(ActorTellHandler.class);
            context.handlers().addHandler(ActorNoteHandler.class);
            context.handlers().addHandler(ActorHoldHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class CallerEntry implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        public CallerEntry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            callerEntry.set(context);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Room implements ZLinkSpot<Actor> {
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
            context.handlers().addHandler(RoomAskHandler.class);
            context.handlers().addHandler(RoomTellHandler.class);
            context.handlers().addHandler(RoomHoldHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }

    public static final class RoomAskHandler implements ZLinkSpotRequestHandler<Room, Ask, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Ask request) {
            return CompletableFuture.completedFuture("spot:" + request.value());
        }
    }

    public static final class RoomTellHandler implements ZLinkSpotPacketHandler<Room, Tell> {
        @Override
        public CompletionStage<Void> handle(Room spot, Tell message) {
            spotTells.add(message.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomHoldHandler
            implements ZLinkSpotRequestHandler<Room, Hold, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Hold request) {
            spotHoldEntered.complete(null);
            return spotHoldRelease.thenApply(ignored -> request.value());
        }
    }

    public static final class InstanceRoom implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public InstanceRoom(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(InstanceAskHandler.class);
            context.handlers().addPacket(InstanceTellHandler.class);
        }
    }

    public static final class InstanceAskHandler
            implements ZLinkSpotRequestHandler<InstanceRoom, Ask, String> {
        @Override
        public CompletionStage<String> handle(InstanceRoom spot, Ask request) {
            return CompletableFuture.completedFuture("inst:" + request.value());
        }
    }

    public static final class InstanceTellHandler
            implements ZLinkSpotPacketHandler<InstanceRoom, Tell> {
        @Override
        public CompletionStage<Void> handle(InstanceRoom spot, Tell message) {
            instanceTells.add(message.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class GatewaySession implements ZLinkSession {
        private final ZLinkSessionContext context;

        public GatewaySession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            connectedSessions.add(this);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            if (dispatch.actor() != null) return dispatch.actor().relay(dispatch, message);
            String actorId = message.decode(Enter.class).actorId();
            if (preCreatedActor != null && preCreatedActor.actorId().equals(actorId)) {
                return context.actors()
                        .bindOrGet(preCreatedActor)
                        .thenCompose(bound -> context.client().reply(bound.actorId()).submit());
            }
            return sessionActorManager
                    .getOrCreate(actorId, ACTOR_TYPE)
                    .submit()
                    .thenCompose(
                            result ->
                                    context.actors()
                                            .bindOrGet(
                                                    switch (result) {
                                                        case ZLinkActorCreateResult.Created c ->
                                                                c.actor();
                                                        case ZLinkActorCreateResult.Existing e ->
                                                                e.actor();
                                                        case ZLinkActorCreateResult.Rejected r ->
                                                                throw new IllegalStateException(
                                                                        String.valueOf(r.reply()));
                                                    })
                                            .thenCompose(
                                                    bound ->
                                                            context.client()
                                                                    .reply(bound.actorId())
                                                                    .submit()));
        }
    }
}
