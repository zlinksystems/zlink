package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.ZLinkHandlerFilterContext;
import systems.zlink.framework.ZLinkHandlerFilterNext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateState;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** #1710: fresh requester READY and Existing lookup are not peer readiness barriers. */
final class ZLinkRemoteSpotFirstRequestTest {
    static final AtomicInteger CALLS = new AtomicInteger();

    @Test
    void newObjectClientRequestsExistingRemoteSpotWithoutPeerWarmup() throws Exception {
        CALLS.set(0);
        var locations = new ZLinkInMemoryLocationRepository();
        var stores =
                ZLinkRegisteredLocationStores.fromUnified(
                        new ZLinkProviderLocationRepository(locations));
        try (var owner = start(options(locations, "owner", true), stores)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(owner)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(owner)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertTrue(owner.isReady(), "fixed-RID owner must be serving before remote lookup");
            var created =
                    owner.spotManager()
                            .getOrCreate("first-request-spot", "echo")
                            .inMesh("first-request")
                            .submit()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            try (var requester = start(options(locations, "requester", false), stores)) {
                ZLinkFrameworkRuntimeTestAccess.startupCompletion(requester)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                assertTrue(
                        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(requester)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
                assertTrue(
                        requester.isReady(),
                        "fixed-RID requester must be serving before the first remote request");
                var existing =
                        requester
                                .spotManager()
                                .getOrCreate("first-request-spot", "echo")
                                .inMesh("first-request")
                                .submit()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkSpotCreateState.EXISTING, existing.state());
                assertEquals(created.spot(), existing.spot());
                var terminal =
                        requester
                                .route()
                                .requestToSpot("first-request-spot", new Probe("first"))
                                .inMesh("first-request")
                                .timeout(Duration.ofSeconds(5))
                                .submit(String.class)
                                .handle(Reply::new)
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS);
                assertNull(
                        terminal.failure(), "first remote request failed: " + terminal.failure());
                assertEquals("first", terminal.value());
                assertEquals(1, CALLS.get(), "first logical request reaches the handler once");
            }
        }
    }

    @Test
    void realMeshRepliesReleasePermitBeforeRouterSubmission() throws Exception {
        for (int scenario = 0; scenario < 5; scenario++) {
            Class<? extends ZLinkHandlerFilter> filter =
                    scenario == 2
                            ? SynchronousFailureFilter.class
                            : scenario == 3 ? AsynchronousFailureFilter.class : null;
            boolean handlerRegistered = scenario != 1;
            CALLS.set(0);
            var locations = new ZLinkInMemoryLocationRepository();
            var stores =
                    ZLinkRegisteredLocationStores.fromUnified(
                            new ZLinkProviderLocationRepository(locations));
            var ownerOptions = new DefaultZLinkFrameworkOptions();
            ownerOptions.configureInboundDispatch().setMaxQueuedApplicationJobs(1);
            if (filter != null) ownerOptions.useFilter(filter);
            var ownerRid = RoutingId.from("owner-permit");
            var ownerMesh =
                    ownerOptions
                            .addRouteMesh("first-request")
                            .setRoutingId(ownerRid)
                            .listen("tcp://127.0.0.1:0");
            if (handlerRegistered) {
                ownerMesh.addRouteRequestHandler(RouteEchoHandler.class, Probe.class, String.class);
            }
            ownerMesh.addRouteSendHandler(RouteSendHandler.class, Probe.class);
            try (var owner = start(ownerOptions, stores)) {
                ZLinkFrameworkRuntimeTestAccess.startupCompletion(owner)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                assertTrue(
                        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(owner)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
                var ownerNode = ZLinkFrameworkRuntimeTestAccess.meshNode(owner, "first-request");
                var requesterOptions = new DefaultZLinkFrameworkOptions();
                requesterOptions
                        .addRouteMesh("first-request")
                        .setRoutingId(RoutingId.from("requester-permit"))
                        .listen("tcp://127.0.0.1:0")
                        .peerConnections()
                        .connect(ownerRid, ownerNode.advertisedEndpoint());
                try (var requester = start(requesterOptions, stores)) {
                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(requester)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
                    assertTrue(
                            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(requester)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
                    var queue = ownerOptions.registration().applicationJobQueue();
                    var atReply = new AtomicReference<Long>();
                    var replied = new java.util.concurrent.CountDownLatch(1);
                    final PendingFilterStage pendingFailure =
                            scenario == 3 ? new PendingFilterStage() : null;
                    if (pendingFailure != null) {
                        AsynchronousFailureFilter.install(pendingFailure);
                    }
                    try (var observer =
                            new ZLinkJavaRawMeshNodeTestAccess.ReplyObserver(
                                    ownerNode,
                                    () -> {
                                        atReply.set(queue.snapshot().permitsInUse());
                                        replied.countDown();
                                    })) {
                        if (scenario == 4) {
                            var mesh =
                                    ZLinkFrameworkRuntimeTestAccess.meshNode(
                                            requester, "first-request");
                            long admissionDeadline =
                                    System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (mesh.peers().stream()
                                    .noneMatch(
                                            peer ->
                                                    peer.routingId().equals(ownerRid)
                                                            && peer.state()
                                                                    == MeshPeerState.ADMITTED)) {
                                assertTrue(
                                        System.nanoTime() < admissionDeadline,
                                        "owner must be admitted before one-way send");
                                Thread.onSpinWait();
                            }
                            requester
                                    .route()
                                    .sendToNode("first-request", ownerRid, new Probe("send"))
                                    .submit()
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                            while (CALLS.get() == 0 && System.nanoTime() < deadline) {
                                Thread.sleep(1);
                            }
                            assertEquals(1, CALLS.get(), "one-way MeshNode handler ran once");
                            assertEquals(0L, queue.snapshot().permitsInUse());
                            assertFalse(replied.await(100, TimeUnit.MILLISECONDS));
                            continue;
                        }
                        var terminalFuture =
                                requester
                                        .route()
                                        .requestToNode(
                                                "first-request",
                                                ownerRid,
                                                scenario == 1
                                                        ? new MissingProbe("missing")
                                                        : new Probe("permit"))
                                        .submit(String.class)
                                        .handle(Reply::new)
                                        .toCompletableFuture();
                        if (scenario == 3) {
                            assertTrue(
                                    pendingFailure.downstreamAttached.await(2, TimeUnit.SECONDS),
                                    "filter future has its downstream continuation");
                            assertEquals(1L, queue.snapshot().permitsInUse());
                            Thread completionThread =
                                    new Thread(
                                            () ->
                                                    pendingFailure.completeExceptionally(
                                                            new IllegalStateException(
                                                                    "asynchronous handler filter failure")),
                                            "route-filter-failure-completion");
                            completionThread.start();
                            completionThread.join(TimeUnit.SECONDS.toMillis(2));
                            assertFalse(completionThread.isAlive(), "filter completion returned");
                        }
                        var terminal = terminalFuture.get(6, TimeUnit.SECONDS);
                        assertTrue(
                                replied.await(2, TimeUnit.SECONDS), "MeshNode reply was submitted");
                        assertEquals(
                                0L,
                                atReply.get(),
                                "permit is free at real router reply submission, scenario="
                                        + scenario);
                        assertEquals(0L, queue.snapshot().permitsInUse());
                        if (scenario == 0) {
                            assertNull(terminal.failure());
                            assertEquals("permit", terminal.value());
                        } else {
                            assertNotNull(terminal.failure());
                            assertEquals(
                                    0,
                                    CALLS.get(),
                                    "missing handler and filter failures do not enter the handler");
                        }
                    }
                }
            }
        }
    }

    private static DefaultZLinkFrameworkOptions options(
            ZLinkInMemoryLocationRepository locations, String rid, boolean server) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        var mesh =
                options.addRouteMesh("first-request")
                        .setRoutingId(RoutingId.from(rid))
                        .listen("tcp://127.0.0.1:0");
        if (server)
            mesh.objects()
                    .server()
                    .addSpotFactory("echo", Echo.class, factory -> factory.disableRelocation());
        else mesh.objects().client();
        return options;
    }

    private static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options, ZLinkRegisteredLocationStores stores) {
        return ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                options,
                new systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory(),
                systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                        .reflection(),
                null,
                new ZLinkFrameworkRuntimeTestAccess.Construction().locationStores(stores));
    }

    private record Reply(String value, Throwable failure) {}

    public record Probe(String value) {}

    public record MissingProbe(String value) {}

    public static final class Echo implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public Echo(ZLinkSpotContext context) {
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
        public void configure() {
            context.handlers().addHandler(EchoHandler.class);
        }
    }

    public static final class EchoHandler implements ZLinkSpotRequestHandler<Echo, Probe, String> {
        @Override
        public CompletionStage<String> handle(Echo spot, Probe request) {
            CALLS.incrementAndGet();
            return CompletableFuture.completedFuture(request.value());
        }
    }

    public static final class RouteEchoHandler
            implements systems.zlink.framework.channels.ZLinkRequestHandler<Probe, String> {
        @Override
        public CompletionStage<String> handle(
                Probe request, systems.zlink.framework.ZLinkMessageContext context) {
            CALLS.incrementAndGet();
            return CompletableFuture.completedFuture(request.value());
        }
    }

    public static final class RouteSendHandler
            implements systems.zlink.framework.channels.ZLinkSendHandler<Probe> {
        @Override
        public CompletionStage<Void> handle(
                Probe request, systems.zlink.framework.ZLinkMessageContext context) {
            CALLS.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class SynchronousFailureFilter implements ZLinkHandlerFilter {
        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            throw new IllegalStateException("synchronous handler filter failure");
        }
    }

    public static final class AsynchronousFailureFilter implements ZLinkHandlerFilter {
        private static final AtomicReference<PendingFilterStage> PENDING = new AtomicReference<>();

        static void install(PendingFilterStage stage) {
            PENDING.set(stage);
        }

        @SuppressWarnings("unchecked")
        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            return (CompletionStage<T>) PENDING.getAndSet(null);
        }
    }

    static final class PendingFilterStage extends CompletableFuture<Object> {
        final java.util.concurrent.CountDownLatch downstreamAttached =
                new java.util.concurrent.CountDownLatch(1);

        @Override
        public <U> CompletableFuture<U> newIncompleteFuture() {
            downstreamAttached.countDown();
            return new CompletableFuture<>();
        }
    }
}
