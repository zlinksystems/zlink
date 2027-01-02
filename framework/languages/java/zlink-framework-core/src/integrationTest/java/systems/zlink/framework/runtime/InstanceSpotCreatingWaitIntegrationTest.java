package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.locations.ZLinkDescriptorWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class InstanceSpotCreatingWaitIntegrationTest {
    // A caller that still waits after this window did not take a new placement.
    private static final long CREATING_WAIT_OBSERVATION_MILLIS = 100;

    @Test
    void requestObservedDuringInstanceCreationWaitsForTheSameAttempt() throws Exception {
        Zlink.version();
        GatedCreationSpot.entered = new CompletableFuture<>();
        GatedCreationSpot.release = new CompletableFuture<>();
        GatedCreationSpot.initializations.set(0);
        CreationEntrySpotOne.start = new CompletableFuture<>();
        CreationEntrySpotOne.reply = new CompletableFuture<>();
        CreationEntrySpotTwo.start = new CompletableFuture<>();
        CreationEntrySpotTwo.reply = new CompletableFuture<>();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        var store = new ZLinkInMemoryLocationRepository();
        var firstOptions = gatedCreationNode(store, "creating-first-" + suffix, true);
        var secondOptions = gatedCreationNode(store, "creating-second-" + suffix, false);

        try (ZLinkFrameworkRuntime first =
                        RuntimeTestSupport.startFixedRidFramework(
                                firstOptions, new ZLinkJavaBackendAdapterFactory());
                ZLinkFrameworkRuntime second =
                        RuntimeTestSupport.startFixedRidFramework(
                                secondOptions, new ZLinkJavaBackendAdapterFactory())) {
            awaitPeersReady(first, second, "creating-first-" + suffix, "creating-second-" + suffix);
            String spotId = "creating-" + suffix;
            CreationEntrySpotOne.spotId = spotId;
            try {
                CreationEntrySpotOne.start.complete(null);
                GatedCreationSpot.entered.get(5, TimeUnit.SECONDS);
                CreationEntrySpotTwo.spotId = spotId;
                CreationEntrySpotTwo.start.complete(null);
                Thread.sleep(CREATING_WAIT_OBSERVATION_MILLIS);
                assertFalse(
                        CreationEntrySpotTwo.reply.isDone(),
                        "the caller that observed Creating must wait for the active attempt");
            } finally {
                GatedCreationSpot.release.complete(null);
            }
            assertEquals("ready", CreationEntrySpotOne.reply.get(5, TimeUnit.SECONDS));
            assertEquals("ready", CreationEntrySpotTwo.reply.get(5, TimeUnit.SECONDS));
            assertEquals(1, GatedCreationSpot.initializations.get());
        }
    }

    @Test
    void oneWaySendObservedDuringInstanceCreationWaitsPastActivationDeadline() throws Exception {
        Zlink.version();
        GatedCreationSpot.entered = new CompletableFuture<>();
        GatedCreationSpot.release = new CompletableFuture<>();
        GatedCreationSpot.initializations.set(0);
        GatedCreationSpot.sendReceived = new CompletableFuture<>();
        CreationEntrySpotOne.start = new CompletableFuture<>();
        CreationEntrySpotOne.reply = new CompletableFuture<>();
        CreationSendEntrySpot.start = new CompletableFuture<>();
        CreationSendEntrySpot.submitted = new CompletableFuture<>();
        CreationSendEntrySpot.requestKind = new CompletableFuture<>();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        String firstRid = "creating-send-first-" + suffix;
        String secondRid = "creating-send-second-" + suffix;
        var store = new ZLinkInMemoryLocationRepository();
        var repository = new ZLinkProviderLocationRepository(store);
        var firstOptions = gatedCreationNode(store, firstRid, true);
        firstOptions.setDefaultRequestTimeout(Duration.ofSeconds(10));
        var secondOptions = gatedCreationSendNode(store, secondRid);
        secondOptions.setDefaultRequestTimeout(Duration.ofMillis(250));

        try (ZLinkFrameworkRuntime first =
                        RuntimeTestSupport.startFixedRidFramework(
                                firstOptions, new ZLinkJavaBackendAdapterFactory());
                ZLinkFrameworkRuntime second =
                        RuntimeTestSupport.startFixedRidFramework(
                                secondOptions, new ZLinkJavaBackendAdapterFactory())) {
            awaitPeersReady(first, second, firstRid, secondRid);
            String spotId = "creating-send-" + suffix;
            CreationEntrySpotOne.spotId = spotId;
            CreationSendEntrySpot.spotId = spotId;
            CreationEntrySpotOne.start.complete(null);
            GatedCreationSpot.entered.get(5, TimeUnit.SECONDS);

            var descriptors =
                    repository
                            .listMeshNodes("game", new ZLinkPageRequest(100, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items();
            var descriptor =
                    descriptors.stream()
                            .filter(row -> row.rid().equals(RoutingId.from(firstRid)))
                            .findFirst()
                            .orElseThrow(() -> new AssertionError(descriptors.toString()));
            repository
                    .removeMeshNode(
                            new ZLinkMeshNodeDescriptorKey("game", descriptor.rid()),
                            new ZLinkLocationOwnerToken(
                                    descriptor.ownerId(), descriptor.leaseGeneration()))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            CreationSendEntrySpot.start.complete(null);
            Thread.sleep(600);
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    CreationSendEntrySpot.requestKind.get(5, TimeUnit.SECONDS));
            assertFalse(
                    CreationSendEntrySpot.submitted.isDone(),
                    "one-way send must keep waiting after its activation deadline");
            repository
                    .updateMeshNode(
                            descriptor,
                            ZLinkDescriptorWriteIntent.FixedRidNewClaim.FIXED_RID_NEW_CLAIM)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            GatedCreationSpot.release.complete(null);
            assertEquals("ready", CreationEntrySpotOne.reply.get(5, TimeUnit.SECONDS));
            CreationSendEntrySpot.submitted.get(5, TimeUnit.SECONDS);
            GatedCreationSpot.sendReceived.get(5, TimeUnit.SECONDS);
            assertEquals(1, GatedCreationSpot.initializations.get());
        }
    }

    @Test
    void oneWaySendWaitingForCreatingEndsWhenRuntimeCloses() throws Exception {
        Zlink.version();
        GatedCreationSpot.entered = new CompletableFuture<>();
        GatedCreationSpot.release = new CompletableFuture<>();
        CreationEntrySpotOne.start = new CompletableFuture<>();
        CreationEntrySpotOne.reply = new CompletableFuture<>();
        CreationSendEntrySpot.start = new CompletableFuture<>();
        CreationSendEntrySpot.submitted = new CompletableFuture<>();
        CreationSendEntrySpot.requestKind = new CompletableFuture<>();
        CreationSendEntrySpot.sendKind = new CompletableFuture<>();
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        String firstRid = "creating-close-first-" + suffix;
        String secondRid = "creating-close-second-" + suffix;
        var store = new ZLinkInMemoryLocationRepository();
        var repository = new ZLinkProviderLocationRepository(store);
        var first =
                RuntimeTestSupport.startFixedRidFramework(
                        gatedCreationNode(store, firstRid, true),
                        new ZLinkJavaBackendAdapterFactory());
        var second =
                RuntimeTestSupport.startFixedRidFramework(
                        gatedCreationSendNode(store, secondRid),
                        new ZLinkJavaBackendAdapterFactory());
        ZLinkMeshNodeDescriptor removed = null;
        try {
            awaitPeersReady(first, second, firstRid, secondRid);
            String spotId = "creating-close-" + suffix;
            CreationEntrySpotOne.spotId = spotId;
            CreationSendEntrySpot.spotId = spotId;
            CreationEntrySpotOne.start.complete(null);
            GatedCreationSpot.entered.get(5, TimeUnit.SECONDS);
            var descriptor =
                    repository
                            .listMeshNodes("game", new ZLinkPageRequest(100, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .stream()
                            .filter(row -> row.rid().equals(RoutingId.from(firstRid)))
                            .findFirst()
                            .orElseThrow();
            repository
                    .removeMeshNode(
                            new ZLinkMeshNodeDescriptorKey("game", descriptor.rid()),
                            new ZLinkLocationOwnerToken(
                                    descriptor.ownerId(), descriptor.leaseGeneration()))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            removed = descriptor;
            CreationSendEntrySpot.start.complete(null);
            assertFalse(CreationSendEntrySpot.submitted.isDone());
            second.close();
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    CreationSendEntrySpot.sendKind.get(5, TimeUnit.SECONDS));
        } finally {
            try {
                if (removed != null) {
                    repository
                            .updateMeshNode(
                                    removed,
                                    ZLinkDescriptorWriteIntent.FixedRidNewClaim.FIXED_RID_NEW_CLAIM)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
                }
            } finally {
                GatedCreationSpot.release.complete(null);
                first.close();
                second.close();
            }
        }
    }

    private static DefaultZLinkFrameworkOptions gatedCreationNode(
            ZLinkInMemoryLocationRepository store, String rid, boolean first) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setPollingInterval(Duration.ofMillis(20));
        var mesh =
                options.addRouteMesh("game")
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid))
                        .objects();
        var server = mesh.server();
        server.addInstanceSpotFactory(
                "GatedCreationSpot",
                GatedCreationSpot.class,
                factory -> factory.disableRelocation());
        server.addEntrySpot(first ? CreationEntrySpotOne.class : CreationEntrySpotTwo.class);
        return options;
    }

    private static DefaultZLinkFrameworkOptions gatedCreationSendNode(
            ZLinkInMemoryLocationRepository store, String rid) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setPollingInterval(Duration.ofSeconds(2));
        var mesh =
                options.addRouteMesh("game")
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid))
                        .objects();
        mesh.server().addEntrySpot(CreationSendEntrySpot.class);
        return options;
    }

    private record GatedCreationRequest() {}

    private record GatedCreationSend() {}

    public static final class GatedCreationSpot implements ZLinkInstanceSpot {
        static volatile CompletableFuture<Void> entered = new CompletableFuture<>();
        static volatile CompletableFuture<Void> release = new CompletableFuture<>();
        static final AtomicInteger initializations = new AtomicInteger();
        static volatile CompletableFuture<Void> sendReceived = new CompletableFuture<>();
        private final ZLinkInstanceSpotContext context;

        public GatedCreationSpot(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(GatedCreationHandler.class);
            context.handlers().addPacket(GatedCreationSendHandler.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            initializations.incrementAndGet();
            entered.complete(null);
            return release;
        }
    }

    public static final class GatedCreationHandler
            implements ZLinkSpotRequestHandler<GatedCreationSpot, GatedCreationRequest, String> {
        @Override
        public CompletionStage<String> handle(
                GatedCreationSpot spot, GatedCreationRequest request) {
            return CompletableFuture.completedFuture("ready");
        }
    }

    public static final class GatedCreationSendHandler
            implements ZLinkSpotPacketHandler<GatedCreationSpot, GatedCreationSend> {
        @Override
        public CompletionStage<Void> handle(GatedCreationSpot spot, GatedCreationSend request) {
            GatedCreationSpot.sendReceived.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class CreationSendEntrySpot implements ZLinkEntrySpot<ZLinkActor> {
        static volatile CompletableFuture<Void> start = new CompletableFuture<>();
        static volatile CompletableFuture<Void> submitted = new CompletableFuture<>();
        static volatile CompletableFuture<ZLinkFrameworkErrorKind> requestKind =
                new CompletableFuture<>();
        static volatile CompletableFuture<ZLinkFrameworkErrorKind> sendKind =
                new CompletableFuture<>();
        static volatile String spotId;
        private final ZLinkEntrySpotContext context;

        public CreationSendEntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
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
            start.thenRun(
                    () -> {
                        context.outbound()
                                .requestToSpot(spotId, new GatedCreationRequest())
                                .instanceSpot("GatedCreationSpot")
                                .inMesh("game")
                                .timeout(Duration.ofMillis(100))
                                .submit(String.class)
                                .whenComplete(
                                        (ignored, failure) -> {
                                            Throwable cause = failure;
                                            while ((cause instanceof CompletionException
                                                            || cause instanceof ExecutionException)
                                                    && cause.getCause() != null) {
                                                cause = cause.getCause();
                                            }
                                            if (cause instanceof ZLinkFrameworkException error) {
                                                requestKind.complete(error.kind());
                                            } else if (cause != null) {
                                                requestKind.completeExceptionally(cause);
                                            } else {
                                                requestKind.completeExceptionally(
                                                        new AssertionError(
                                                                "request unexpectedly completed"));
                                            }
                                        });
                        context.outbound()
                                .sendToSpot(spotId, new GatedCreationSend())
                                .instanceSpot("GatedCreationSpot")
                                .inMesh("game")
                                .submit()
                                .whenComplete(
                                        (ignored, failure) -> {
                                            if (failure == null) submitted.complete(null);
                                            else {
                                                Throwable cause = failure;
                                                while ((cause instanceof CompletionException
                                                                || cause
                                                                        instanceof
                                                                        ExecutionException)
                                                        && cause.getCause() != null) {
                                                    cause = cause.getCause();
                                                }
                                                if (cause
                                                        instanceof ZLinkFrameworkException error) {
                                                    sendKind.complete(error.kind());
                                                } else {
                                                    sendKind.completeExceptionally(cause);
                                                }
                                                submitted.completeExceptionally(failure);
                                            }
                                        });
                    });
            return CompletableFuture.completedFuture(null);
        }
    }

    private abstract static class CreationEntrySpotBase implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        CreationEntrySpotBase(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        abstract CompletableFuture<Void> startSignal();

        abstract CompletableFuture<String> reply();

        abstract String spotId();

        @Override
        public ZLinkEntrySpotContext context() {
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
            startSignal()
                    .thenCompose(
                            ignored ->
                                    context.outbound()
                                            .requestToSpot(spotId(), new GatedCreationRequest())
                                            .instanceSpot("GatedCreationSpot")
                                            .inMesh("game")
                                            .timeout(Duration.ofSeconds(10))
                                            .submit(String.class))
                    .whenComplete(
                            (value, failure) -> {
                                if (failure == null) {
                                    reply().complete(value);
                                } else {
                                    reply().completeExceptionally(failure);
                                }
                            });
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class CreationEntrySpotOne extends CreationEntrySpotBase {
        static volatile CompletableFuture<Void> start = new CompletableFuture<>();
        static volatile CompletableFuture<String> reply = new CompletableFuture<>();
        static volatile String spotId;

        public CreationEntrySpotOne(ZLinkEntrySpotContext context) {
            super(context);
        }

        @Override
        CompletableFuture<Void> startSignal() {
            return start;
        }

        @Override
        CompletableFuture<String> reply() {
            return reply;
        }

        @Override
        String spotId() {
            return spotId;
        }
    }

    public static final class CreationEntrySpotTwo extends CreationEntrySpotBase {
        static volatile CompletableFuture<Void> start = new CompletableFuture<>();
        static volatile CompletableFuture<String> reply = new CompletableFuture<>();
        static volatile String spotId;

        public CreationEntrySpotTwo(ZLinkEntrySpotContext context) {
            super(context);
        }

        @Override
        CompletableFuture<Void> startSignal() {
            return start;
        }

        @Override
        CompletableFuture<String> reply() {
            return reply;
        }

        @Override
        String spotId() {
            return spotId;
        }
    }

    private static void awaitPeersReady(
            ZLinkFrameworkRuntime source,
            ZLinkFrameworkRuntime target,
            String sourceRid,
            String targetRid)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!peerReady(source, targetRid) || !peerReady(target, sourceRid)) {
            if (System.nanoTime() > deadline) {
                throw new java.util.concurrent.TimeoutException(
                        "RouteMesh peers never became ready");
            }
            Thread.sleep(2);
        }
    }

    private static boolean peerReady(ZLinkFrameworkRuntime runtime, String peerRid) {
        RoutingId rid = RoutingId.from(peerRid);
        return runtime.routeMeshRuntime().snapshot("game").peers().stream()
                .anyMatch(
                        peer ->
                                peer.nodeRid().equals(rid)
                                        && peer.state()
                                                == systems.zlink.framework.monitoring.ZLinkPeerState
                                                        .READY);
    }
}
