package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotCreateResult;
import systems.zlink.framework.spots.ZLinkSpotCreateState;
import systems.zlink.framework.spots.ZLinkSpotTimerHandler;
import systems.zlink.framework.spots.ZLinkTimerTick;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class SpotManagerTest {
    @Test
    void entrySpotDirectRawRequestUsesRegisteredLocalAdmission() throws Exception {
        Zlink.version();
        DirectEntrySpot.context.set(null);
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        RoutingId targetRid = RoutingId.from("entry-direct-" + suffix);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        options.addRouteMesh("game")
                .listen("inproc://entry-direct-" + suffix)
                .setRoutingId(targetRid)
                .objects()
                .server()
                .addEntrySpot(DirectEntrySpot.class);
        try (ZLinkFrameworkRuntime runtime =
                RuntimeTestSupport.startFixedRidFramework(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            var node =
                    systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTesting.primaryNode(
                            runtime);
            ZLinkBackendSpot entry = node.entrySpot();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
                            return;
                        }
                        try (var received = entry.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
                                var response =
                                        systems.zlink.contracts.messaging.Message.from(
                                                "entry:hello")) {
                            received.reply(java.util.List.of(response));
                        }
                    });
            var caller = node.operationRegistry();
            var operation =
                    ZLinkServiceOperationRegistry.<ZLinkBackendReceived>prepareOperation(
                            ZLinkServiceOperationIds.next());
            try (var request = systems.zlink.contracts.messaging.Message.from("hello");
                    var response =
                            caller.submit(
                                            operation,
                                            Duration.ofSeconds(5),
                                            () ->
                                                    entry.requestToSpot(
                                                            targetRid,
                                                            entry.spotId(),
                                                            entry.lifecycleGeneration(),
                                                            node.localNodeGeneration(),
                                                            MetadataFrame.getDefaultInstance(),
                                                            java.util.List.of(request),
                                                            caller,
                                                            operation,
                                                            Function.identity(),
                                                            null),
                                            ZLinkBackendReceived::close)
                                    .get(5, TimeUnit.SECONDS)) {
                assertEquals("entry:hello", response.parts().getFirst().toUtf8String());
            }
        }
    }

    @Test
    void spotManager_createWaitsForFixedPeerAdmissionAfterManualReplacement() throws Exception {
        Zlink.version();
        RemoteCreateSpot.reset();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        RoutingId targetRid = RoutingId.from("remote-create-target-" + suffix);
        var store = new ZLinkInMemoryLocationRepository();

        var targetOptions = new DefaultZLinkFrameworkOptions();
        targetOptions.addLocationStore(store);
        targetOptions.configureLocations().setPollingInterval(Duration.ofMillis(20));
        var targetNode = targetOptions.addRouteMesh("game");
        targetNode.listen("tcp://127.0.0.1:0").setRoutingId(targetRid);
        targetNode
                .objects()
                .server()
                .addSpotFactory(
                        "RemoteCreateSpot",
                        RemoteCreateSpot.class,
                        factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime target =
                RuntimeTestSupport.startFixedRidFramework(
                        targetOptions, new ZLinkJavaBackendAdapterFactory())) {
            String targetEndpoint =
                    target.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game").endpoint();
            var sourceOptions = new DefaultZLinkFrameworkOptions();
            sourceOptions.addLocationStore(store);
            sourceOptions.configureLocations().setPollingInterval(Duration.ofMillis(20));
            var sourceNode = sourceOptions.addRouteMesh("game");
            sourceNode
                    .listen("tcp://127.0.0.1:0")
                    .setRoutingId(RoutingId.from("remote-create-source-" + suffix));
            sourceNode.objects().client();
            // This deliberately begins as the generic endpoint peer which the
            // User-Spot route replaces with the descriptor-fenced RID peer.
            sourceNode.peerConnections().connect(targetEndpoint);

            try (ZLinkFrameworkRuntime source =
                    RuntimeTestSupport.startFixedRidFramework(
                            sourceOptions, new ZLinkJavaBackendAdapterFactory())) {
                waitForPeer(source, targetRid, 3_000);

                ZLinkSpotCreateResult created =
                        source.spotManager()
                                .create("RemoteCreateSpot")
                                .request(ZLinkMessage.of("remote-create"))
                                .submit()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);

                assertEquals(ZLinkSpotCreateState.CREATED, created.state());
                assertEquals(1, RemoteCreateSpot.createCalls.get());
                assertEquals("remote-create", RemoteCreateSpot.request.get());
            }
        }
    }

    @Test
    void spotManager_createListCloseAndPublish_workThroughFrameworkRuntime() {
        Zlink.version();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        {
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-manager-router-" + suffix)
                    .setRoutingId(RoutingId.from("spot-manager-node-" + suffix));
            node.objects()
                    .server()
                    .addSpotFactory(
                            "GameSpot", GameSpot.class, factory -> factory.disableRelocation());
        }
        try (ZLinkFrameworkRuntime runtime =
                RuntimeTestSupport.startFixedRidFramework(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            ZLinkSpotCreateResult created =
                    runtime.spotManager().create("GameSpot").submit().toCompletableFuture().join();
            assertEquals(ZLinkSpotCreateState.CREATED, created.state());
            assertEquals(
                    created.spot(),
                    runtime.spotManager()
                            .find(created.spot().spotId())
                            .toCompletableFuture()
                            .join()
                            .orElseThrow());
            assertTrue(runtime.spotManager().close(created.spot()).toCompletableFuture().join());
        }
    }

    @Test
    void userCloseReleaseFailureRetainsClosingAndResumesOnReentry() throws Exception {
        Zlink.version();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        var backing = new ZLinkInMemoryLocationRepository();
        var closingSpotId = new AtomicReference<String>();
        var deleteFailures = new AtomicInteger();
        var secondFailure = new CompletableFuture<Void>();
        var heldSecondDelete =
                new CompletableFuture<
                        systems.zlink.framework.locationprovider.ZLinkStoreWriteResult>();
        systems.zlink.framework.locationprovider.ZLinkLocationStore store =
                (systems.zlink.framework.locationprovider.ZLinkLocationStore)
                        java.lang.reflect.Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {
                                    systems.zlink.framework.locationprovider.ZLinkLocationStore
                                            .class
                                },
                                (proxy, method, args) -> {
                                    if (method.getName().equals("write")
                                            && closingSpotId.get() != null) {
                                        var request =
                                                (systems.zlink.framework.locationprovider
                                                                .ZLinkStoreWriteRequest)
                                                        args[0];
                                        boolean targetDelete =
                                                request.mutations().stream()
                                                        .filter(
                                                                systems.zlink.framework
                                                                                .locationprovider
                                                                                .ZLinkStoreDelete
                                                                                .class
                                                                        ::isInstance)
                                                        .map(
                                                                systems.zlink.framework
                                                                                .locationprovider
                                                                                .ZLinkStoreDelete
                                                                                .class
                                                                        ::cast)
                                                        .anyMatch(
                                                                delete ->
                                                                        delete.key()
                                                                                .value()
                                                                                .equals(
                                                                                        "authority\0spot\0"
                                                                                                + closingSpotId
                                                                                                        .get()));
                                        if (targetDelete && deleteFailures.incrementAndGet() == 2) {
                                            secondFailure.complete(null);
                                            return heldSecondDelete;
                                        }
                                        if (targetDelete && deleteFailures.get() == 1) {
                                            return CompletableFuture.failedFuture(
                                                    new IllegalStateException(
                                                            "injected User authority release"
                                                                    + " failure"));
                                        }
                                    }
                                    try {
                                        return method.invoke(backing, args);
                                    } catch (java.lang.reflect.InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRouteMesh("game")
                .listen("inproc://user-close-resume-" + suffix)
                .setRoutingId(RoutingId.from("user-close-resume-" + suffix))
                .objects()
                .server()
                .addSpotFactory("GameSpot", GameSpot.class, factory -> factory.disableRelocation());
        GameSpot.closingCalls.set(0);
        try (ZLinkFrameworkRuntime runtime =
                RuntimeTestSupport.startFixedRidFramework(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            var created =
                    runtime.spotManager()
                            .create("GameSpot")
                            .submit()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            closingSpotId.set(created.spot().spotId());
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () ->
                            runtime.spotManager()
                                    .close(created.spot())
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            CompletionStage<Boolean> resumed = runtime.spotManager().close(created.spot());
            secondFailure.get(5, TimeUnit.SECONDS);
            CompletableFuture<Boolean> backgroundAttempt =
                    systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTesting
                            .retainedCloseAttempt(runtime);
            assertTrue(backgroundAttempt != null && !backgroundAttempt.isDone());
            heldSecondDelete.completeExceptionally(
                    new IllegalStateException("injected second User authority release failure"));
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> resumed.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertTrue(backgroundAttempt.isCompletedExceptionally());
            assertTrue(
                    runtime.spotManager()
                            .close(created.spot())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertEquals(1, GameSpot.closingCalls.get());
            assertEquals(3, deleteFailures.get());
        }
    }

    @Test
    void spotManager_getOrCreate_createsOnceAndReusesExistingSpot() {
        Zlink.version();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        {
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-once-router-" + suffix)
                    .setRoutingId(RoutingId.from("spot-once-node-" + suffix));
            node.objects()
                    .server()
                    .addSpotFactory(
                            "GameSpot", GameSpot.class, factory -> factory.disableRelocation());
        }
        String spotId = "game-once-" + suffix;

        try (ZLinkFrameworkRuntime runtime =
                RuntimeTestSupport.startFixedRidFramework(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            assertEquals(
                    ZLinkSpotCreateState.CREATED,
                    runtime.spotManager()
                            .getOrCreate(spotId, "GameSpot")
                            .submit()
                            .toCompletableFuture()
                            .join()
                            .state());
            assertEquals(
                    ZLinkSpotCreateState.EXISTING,
                    runtime.spotManager()
                            .getOrCreate(spotId, "GameSpot")
                            .submit()
                            .toCompletableFuture()
                            .join()
                            .state());
        }
    }

    @Test
    void spotManager_getOrCreate_concurrentCallReturnsExistingAndUsesFirstRequest()
            throws Exception {
        Zlink.version();
        SlowCreateSpot.reset();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        {
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-concurrent-router-" + suffix)
                    .setRoutingId(RoutingId.from("spot-concurrent-node-" + suffix));
            node.objects()
                    .server()
                    .addSpotFactory(
                            "SlowCreateSpot",
                            SlowCreateSpot.class,
                            factory -> factory.disableRelocation());
        }
        String spotId = "game-concurrent-" + suffix;

        try (ZLinkFrameworkRuntime runtime =
                RuntimeTestSupport.startFixedRidFramework(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            CompletionStage<ZLinkSpotCreateResult> first =
                    runtime.spotManager()
                            .getOrCreate(spotId, "SlowCreateSpot")
                            .request(ZLinkMessage.of("first"))
                            .submit();
            assertTrue(SlowCreateSpot.createStarted.await(3, TimeUnit.SECONDS));

            CompletionStage<ZLinkSpotCreateResult> second =
                    runtime.spotManager()
                            .getOrCreate(spotId, "SlowCreateSpot")
                            .request(ZLinkMessage.of("second"))
                            .submit();
            SlowCreateSpot.release.complete(null);

            ZLinkSpotCreateState firstState =
                    first.toCompletableFuture().get(3, TimeUnit.SECONDS).state();
            ZLinkSpotCreateState secondState =
                    second.toCompletableFuture().get(3, TimeUnit.SECONDS).state();

            assertEquals(ZLinkSpotCreateState.CREATED, firstState);
            assertEquals(ZLinkSpotCreateState.EXISTING, secondState);
            assertEquals(1, SlowCreateSpot.createCalls.get());
            assertEquals("first", SlowCreateSpot.createRequest.get());
        }
    }

    @Test
    void spot_publishTimerAndClose_stopCallbacksWork() throws InterruptedException {
        Zlink.version();
        PublishingSpot.reset();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        {
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-timer-router-" + suffix)
                    .setRoutingId(RoutingId.from("spot-timer-router-node-" + suffix));
            node.objects()
                    .server()
                    .addSpotFactory(
                            "PublishingSpot",
                            PublishingSpot.class,
                            factory -> factory.disableRelocation());
        }
        try (ZLinkFrameworkRuntime runtime =
                RuntimeTestSupport.startFixedRidFramework(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            ZLinkSpotCreateResult created =
                    runtime.spotManager()
                            .create("PublishingSpot")
                            .submit()
                            .toCompletableFuture()
                            .join();
            assertEquals(ZLinkSpotCreateState.CREATED, created.state());
            assertTrue(PublishingSpot.initializedOnVirtualThread.get());
            assertTrue(PublishingSpot.timerPublished.await(3, TimeUnit.SECONDS));
            assertTrue(PublishingSpot.timerOnVirtualThread.get());

            assertTrue(runtime.spotManager().close(created.spot()).toCompletableFuture().join());
            assertTrue(PublishingSpot.closed.await(1, TimeUnit.SECONDS));
            assertTrue(PublishingSpot.closedOnVirtualThread.get());

            int ticksAtRemove = PublishingSpot.ticks.get();
            PublishingSpot.removed.set(true);
            assertFalse(PublishingSpot.afterRemoveTick.await(100, TimeUnit.MILLISECONDS));
            assertEquals(ticksAtRemove, PublishingSpot.ticks.get());
        }
    }

    @Test
    void logicalMulticastUsesReadyTargetsAtPublishStart() throws Exception {
        Zlink.version();
        DiagnosticPublishingSpot.createdContext.set(null);
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        RoutingId targetRid = RoutingId.from("multicast-target-" + suffix);
        var store = new ZLinkInMemoryLocationRepository();

        DefaultZLinkFrameworkOptions targetOptions = new DefaultZLinkFrameworkOptions();
        targetOptions.addLocationStore(store);
        var targetNode = targetOptions.addRouteMesh("game");
        targetNode.listen("tcp://127.0.0.1:0").setRoutingId(targetRid);
        targetNode.channelName("events").server().setWeight(10_000);
        targetNode.objects().server();

        try (ZLinkFrameworkRuntime target =
                RuntimeTestSupport.startFixedRidFramework(
                        targetOptions, new ZLinkJavaBackendAdapterFactory())) {
            String targetEndpoint =
                    target.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game").endpoint();
            DefaultZLinkFrameworkOptions sourceOptions = new DefaultZLinkFrameworkOptions();
            sourceOptions.addLocationStore(store);
            var sourceNode = sourceOptions.addRouteMesh("game");
            sourceNode
                    .listen("tcp://127.0.0.1:0")
                    .setRoutingId(RoutingId.from("multicast-source-" + suffix));
            sourceNode.channelName("events").server().setWeight(10_000);
            sourceNode.peerConnections().connect(targetEndpoint);
            sourceNode
                    .objects()
                    .server()
                    .addSpotFactory(
                            "DiagnosticPublishingSpot",
                            DiagnosticPublishingSpot.class,
                            factory -> factory.disableRelocation());

            try (ZLinkFrameworkRuntime source =
                    RuntimeTestSupport.startFixedRidFramework(
                            sourceOptions, new ZLinkJavaBackendAdapterFactory())) {
                waitForPeer(source, targetRid, 3_000);
                ZLinkSpotCreateResult created =
                        source.spotManager()
                                .create("DiagnosticPublishingSpot")
                                .submit()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS);
                target.close();
                waitForPeerNotReady(source, targetRid, 3_000);

                // The publish snapshot has no ready remote target now. A prior
                // ready snapshot cannot make this publish report a stale target.
                DiagnosticPublishingSpot.createdContext
                        .get()
                        .outbound()
                        .publish("events", "orders", "gone-target")
                        .submit()
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                assertTrue(source.spotManager().close(created.spot()).toCompletableFuture().join());
            }
        }
    }

    @Test
    void spotManager_create_returnsRejectedAndDoesNotRegisterSpotWhenOnCreateRejects() {
        Zlink.version();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        {
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-reject-router-" + suffix)
                    .setRoutingId(RoutingId.from("spot-reject-node-" + suffix));
            node.objects()
                    .server()
                    .addSpotFactory(
                            "RejectingSpot",
                            RejectingSpot.class,
                            factory -> factory.disableRelocation());
        }
        try (ZLinkFrameworkRuntime runtime =
                RuntimeTestSupport.startFixedRidFramework(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            var rejected =
                    runtime.spotManager()
                            .create("RejectingSpot")
                            .request(ZLinkMessage.of("closed"))
                            .submit()
                            .toCompletableFuture()
                            .join();

            assertEquals(ZLinkSpotCreateState.REJECTED, rejected.state());
            assertEquals("reject:closed", rejected.reply().decode(String.class));
            assertTrue(
                    runtime.spotManager()
                            .find(rejected.spot().spotId())
                            .toCompletableFuture()
                            .join()
                            .isEmpty());
        }
    }

    public static final class GameSpot implements ZLinkSpot<ZLinkActor> {
        static final AtomicInteger closingCalls = new AtomicInteger();
        private final ZLinkSpotContext context;

        public GameSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onClosing() {
            closingCalls.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class DirectEntrySpot implements ZLinkEntrySpot<ZLinkActor> {
        static final AtomicReference<ZLinkEntrySpotContext> context = new AtomicReference<>();

        public DirectEntrySpot(ZLinkEntrySpotContext context) {
            DirectEntrySpot.context.set(context);
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context.get();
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

    public static final class DiagnosticPublishingSpot implements ZLinkSpot<ZLinkActor> {
        static final AtomicReference<ZLinkSpotContext> createdContext = new AtomicReference<>();
        private final ZLinkSpotContext context;

        public DiagnosticPublishingSpot(ZLinkSpotContext context) {
            this.context = context;
            createdContext.set(context);
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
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

    public static final class RemoteCreateSpot implements ZLinkSpot<ZLinkActor> {
        static final AtomicInteger createCalls = new AtomicInteger();
        static final AtomicReference<String> request = new AtomicReference<>();
        private final ZLinkSpotContext context;

        public RemoteCreateSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        static void reset() {
            createCalls.set(0);
            request.set(null);
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage message) {
            createCalls.incrementAndGet();
            request.set(message.decode(String.class));
            return CompletableFuture.completedFuture(ZLinkSpotCreateResponse.accept());
        }
    }

    private static void waitForPeer(
            ZLinkFrameworkRuntime runtime, RoutingId targetRid, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadline) {
            boolean ready =
                    runtime.routeMeshRuntime().snapshot("game").peers().stream()
                            .anyMatch(
                                    peer ->
                                            peer.nodeRid().equals(targetRid)
                                                    && peer.state() == ZLinkPeerState.READY);
            if (ready) return;
            Thread.onSpinWait();
        }
        throw new AssertionError("generic peer never reached READY before replacement");
    }

    private static void waitForPeerNotReady(
            ZLinkFrameworkRuntime runtime, RoutingId targetRid, long timeoutMillis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadline) {
            boolean ready =
                    runtime.routeMeshRuntime().snapshot("game").peers().stream()
                            .anyMatch(
                                    peer ->
                                            peer.nodeRid().equals(targetRid)
                                                    && peer.state() == ZLinkPeerState.READY);
            if (!ready) return;
            Thread.onSpinWait();
        }
        throw new AssertionError("closed peer stayed READY");
    }

    public static final class PublishingSpot implements ZLinkSpot<ZLinkActor> {
        static final AtomicInteger ticks = new AtomicInteger();
        static final AtomicBoolean removed = new AtomicBoolean();
        static final AtomicBoolean initializedOnVirtualThread = new AtomicBoolean();
        static final AtomicBoolean timerOnVirtualThread = new AtomicBoolean();
        static final AtomicBoolean closedOnVirtualThread = new AtomicBoolean();
        static CountDownLatch timerPublished;
        static CountDownLatch closed;
        static CountDownLatch afterRemoveTick;

        private final ZLinkSpotContext context;

        public PublishingSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        static void reset() {
            ticks.set(0);
            removed.set(false);
            initializedOnVirtualThread.set(false);
            timerOnVirtualThread.set(false);
            closedOnVirtualThread.set(false);
            timerPublished = new CountDownLatch(1);
            closed = new CountDownLatch(1);
            afterRemoveTick = new CountDownLatch(1);
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            initializedOnVirtualThread.set(Thread.currentThread().isVirtual());
            return context.addTimer(
                            "heartbeat", Duration.ofMillis(10), HeartbeatTimerHandler.class, null)
                    .thenApply(timer -> null);
        }

        @Override
        public CompletionStage<Void> onClosing() {
            closedOnVirtualThread.set(Thread.currentThread().isVirtual());
            closed.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RejectingSpot implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public RejectingSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            return CompletableFuture.completedFuture(
                    ZLinkSpotCreateResponse.reject("reject:" + request.decode(String.class)));
        }
    }

    public static final class SlowCreateSpot implements ZLinkSpot<ZLinkActor> {
        private static final AtomicInteger createCalls = new AtomicInteger();
        private static final AtomicReference<String> createRequest = new AtomicReference<>();
        private static CountDownLatch createStarted;
        private static CompletableFuture<Void> release;

        private final ZLinkSpotContext context;

        public SlowCreateSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        static void reset() {
            createCalls.set(0);
            createRequest.set(null);
            createStarted = new CountDownLatch(1);
            release = new CompletableFuture<>();
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            createCalls.incrementAndGet();
            createRequest.set(request.decode(String.class));
            createStarted.countDown();
            return release.thenApply(ignored -> ZLinkSpotCreateResponse.accept());
        }
    }

    public static final class HeartbeatTimerHandler
            implements ZLinkSpotTimerHandler<PublishingSpot> {
        @Override
        public CompletionStage<Void> handle(PublishingSpot spot, ZLinkTimerTick tick) {
            PublishingSpot.timerOnVirtualThread.set(Thread.currentThread().isVirtual());
            if (PublishingSpot.removed.get()) {
                PublishingSpot.afterRemoveTick.countDown();
            }
            PublishingSpot.ticks.incrementAndGet();
            spot.context().outbound().publish("game", "heartbeat", "tick").submit();
            PublishingSpot.timerPublished.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }
}
