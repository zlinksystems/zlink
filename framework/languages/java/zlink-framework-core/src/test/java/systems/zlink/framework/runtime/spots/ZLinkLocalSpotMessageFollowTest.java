package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.spots.ZLinkRelocatedWorkFixture.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess.PendingRelay;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess.ReplyObserver;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRelocationAdapter;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;

import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class ZLinkLocalSpotMessageFollowTest {
    private static final String MESH = "local-spot-follow";
    private static final String SPOT = "moving-room";
    private static final String INSTANCE_SPOT = "moving-instance";
    private static final String ACTOR = "moving-player";
    private static final String STATE = "written on the source";
    private static final String SOURCE = "follow-source";
    private static final String TARGET = "follow-target";
    private static final String OTHER = "follow-other";

    /** Per-host observation bag injected through {@link ZLinkHandlerActivator}. */
    public static final class Recorder {
        final ConcurrentHashMap<String, CompletableFuture<Held>> oneWays =
                new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, AtomicInteger> executions = new ConcurrentHashMap<>();
        final List<String> order = new CopyOnWriteArrayList<>();
        volatile ZLinkEntrySpotContext entry;
        volatile CompletableFuture<String> heldReply;
        volatile CompletableFuture<Void> holdPreGate;
        final CompletableFuture<Void> preGateEntered = new CompletableFuture<>();
        volatile CompletableFuture<Void> holdCapture;
        final CompletableFuture<Void> captureEntered = new CompletableFuture<>();
        volatile CompletableFuture<Void> holdClosing;
        final CompletableFuture<Void> closingEntered = new CompletableFuture<>();

        CompletableFuture<Held> oneWay(String value) {
            return oneWays.computeIfAbsent(value, ignored -> new CompletableFuture<>());
        }

        void record(String node, String value) {
            executions.computeIfAbsent(value, ignored -> new AtomicInteger()).incrementAndGet();
            order.add(value);
            oneWay(value).complete(new Held(node, value));
        }

        int count(String value) {
            var counter = executions.get(value);
            return counter == null ? 0 : counter.get();
        }
    }

    /** Counts Store reads and optionally holds source settlement reads after target commit. */
    private static final class ObservedStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final String watchedKeyFragment;
        private final ConcurrentHashMap<String, AtomicInteger> reads = new ConcurrentHashMap<>();
        private final AtomicReference<CompletableFuture<Void>> holdAfterTargetWrite =
                new AtomicReference<>();
        private final AtomicBoolean heldFirstRead = new AtomicBoolean();
        final CompletableFuture<Void> settlementReadHeld = new CompletableFuture<>();

        ObservedStore(ZLinkLocationStore delegate, String watchedKeyFragment) {
            this.delegate = delegate;
            this.watchedKeyFragment = watchedKeyFragment;
        }

        void resetReads() {
            reads.clear();
        }

        int readsMatching(String fragment) {
            return reads.entrySet().stream()
                    .filter(entry -> entry.getKey().contains(fragment))
                    .mapToInt(entry -> entry.getValue().get())
                    .sum();
        }

        void holdReadsAfterCommit(CompletableFuture<Void> release) {
            holdAfterTargetWrite.set(release);
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            reads.computeIfAbsent(key.value(), ignored -> new AtomicInteger()).incrementAndGet();
            var gate = holdAfterTargetWrite.get();
            if (gate != null
                    && key.value().contains(watchedKeyFragment)
                    && !gate.isDone()
                    && heldFirstRead.compareAndSet(false, true)) {
                settlementReadHeld.complete(null);
                return gate.thenCompose(ignored -> delegate.read(key, cancellation));
            }
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    @Test
    void localRequestAndOneWayInvalidatedAfterUserSpotRelocation() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, SPOT);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        try (var source =
                host(options(SOURCE, sourceStore, Duration.ofSeconds(30)), sourceRecorder)) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            assertEquals(new Held(SOURCE, STATE), ask(source, SPOT, false, new Write(STATE)));
            try (var target =
                    host(
                            options(TARGET, backing, Duration.ofSeconds(30), source),
                            targetRecorder)) {
                awaitPeers(source, 1);
                assertRelocated(relocate(source));
                assertEquals(0, source.activeSpotCount(MESH));

                sourceStore.resetReads();
                assertEquals(new Held(TARGET, STATE), ask(source, SPOT, false, new Write("")));
                assertTrue(
                        sourceStore.readsMatching(SPOT) >= 1,
                        "source cache must be invalidated at commit so the first request reads the"
                                + " Store");
                await(
                        source.route()
                                .sendToSpot(SPOT, new WriteOneWay("from-source-one-way"))
                                .inMesh(MESH)
                                .submit());
                assertEquals(
                        new Held(TARGET, "from-source-one-way"),
                        await(targetRecorder.oneWay("from-source-one-way")));
                assertEquals(1, targetRecorder.count("from-source-one-way"));
                assertEquals(0, sourceRecorder.count("from-source-one-way"));
            }
        }
    }

    @Test
    void userSpotMemberActorCacheInvalidatedOnRelocation() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, ACTOR);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        try (var source =
                host(options(SOURCE, sourceStore, Duration.ofSeconds(30)), sourceRecorder)) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            await(source.actorManager().getOrCreate(ACTOR, "player").submit());
            await(source.actorClient().requestToActor(ACTOR, new Join(SPOT)).submit(String.class));
            await(sourceRecorder.oneWay("actor-joined"));
            assertEquals(
                    SOURCE,
                    await(
                            source.actorClient()
                                    .requestToActor(ACTOR, new Probe())
                                    .submit(String.class)));
            try (var target =
                    host(
                            options(TARGET, backing, Duration.ofSeconds(30), source),
                            targetRecorder)) {
                awaitPeers(source, 1);
                assertRelocated(relocate(source));
                assertEquals(0, source.activeSpotCount(MESH));

                sourceStore.resetReads();
                assertEquals(
                        TARGET,
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR, new Probe())
                                        .submit(String.class)));
                assertTrue(
                        sourceStore.readsMatching(ACTOR) >= 1,
                        "member Actor cache must be invalidated on source commit confirmation");
            }
        }
    }

    @Test
    void userSpotGapBetweenCommitAndCacheInvalidationRunsExactlyOnce() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, SPOT);
        var releaseSettlement = new CompletableFuture<Void>();
        var targetCommit =
                new ZLinkRelocatedWorkFixture.TargetCommit(
                        () -> sourceStore.holdReadsAfterCommit(releaseSettlement));
        var targetConstruction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .aggregateRelocationAuthorityStoreDecorator(targetCommit::hold);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        try (var source =
                host(options(SOURCE, sourceStore, Duration.ofSeconds(30)), sourceRecorder)) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            assertEquals(new Held(SOURCE, STATE), ask(source, SPOT, false, new Write(STATE)));
            try (var target =
                    host(
                            options(TARGET, backing, Duration.ofSeconds(30), source),
                            targetRecorder,
                            node -> node,
                            targetConstruction)) {
                try {
                    awaitPeers(source, 1);
                    var relocating =
                            source.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    Duration.ofSeconds(30)))
                                    .toCompletableFuture();
                    await(targetCommit.reached);
                    targetCommit.release.complete(null);
                    await(targetCommit.settled);
                    await(sourceStore.settlementReadHeld);

                    var gapReq = ask(source, SPOT, false, new Write("gap-req"));
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("gap-one-way"))
                                    .inMesh(MESH)
                                    .submit());
                    assertEquals(new Held(TARGET, "gap-req"), gapReq);
                    assertEquals(
                            new Held(TARGET, "gap-one-way"),
                            await(targetRecorder.oneWay("gap-one-way")));

                    releaseSettlement.complete(null);
                    assertRelocated(relocating.get(40, TimeUnit.SECONDS));
                    assertEquals(1, targetRecorder.count("gap-req"));
                    assertEquals(1, targetRecorder.count("gap-one-way"));
                    assertEquals(0, sourceRecorder.count("gap-req"));
                    assertEquals(0, sourceRecorder.count("gap-one-way"));
                } finally {
                    targetCommit.release.complete(null);
                    releaseSettlement.complete(null);
                }
            }
        }
    }

    @Test
    void localAndCrossNodeTerminalFailuresPreserveKindAndRunOnce() throws Exception {
        verifyForwardedRequests(false, null);
    }

    @Test
    void localAndCrossNodeWireTerminalsPreserveSpotAndActorFailureCodes() throws Exception {
        verifyForwardedRequests(true, null);
    }

    @Test
    void disconnectAfterForwardingPreservesUnavailableForSpotAndActor() throws Exception {
        verifyForwardedRequests(false, RequestResult.NOT_CONNECTED);
    }

    @Test
    void expiryAfterForwardingPreservesDeadlineForSpotAndActor() throws Exception {
        verifyForwardedRequests(false, RequestResult.TIMED_OUT);
    }

    private static void verifyForwardedRequests(boolean rejectBeforeDispatch, RequestResult result)
            throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, SPOT);
        var releaseSettlement = new CompletableFuture<Void>();
        var targetCommit =
                new ZLinkRelocatedWorkFixture.TargetCommit(
                        () -> sourceStore.holdReadsAfterCommit(releaseSettlement));
        var targetProgressRead = new AtomicBoolean();
        var targetConstruction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .aggregateRelocationAuthorityStoreDecorator(
                                store -> {
                                    var held = targetCommit.hold(store);
                                    return result == null
                                            ? held
                                            : observeTargetProgress(
                                                    held, targetCommit, targetProgressRead);
                                });
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        try (var source =
                host(options(SOURCE, sourceStore, Duration.ofSeconds(30)), sourceRecorder)) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            await(source.actorManager().getOrCreate(ACTOR, "player").submit());
            await(source.actorClient().requestToActor(ACTOR, new Join(SPOT)).submit(String.class));
            await(sourceRecorder.oneWay("actor-joined"));
            var entry = sourceRecorder.entry;
            var local = assertFollowFailure(relayFailure(entry, "local"));
            assertEquals("spot-route-unavailable", local.getMessage());
            assertEquals(1, sourceRecorder.count("failed-local"));
            try (var other =
                            host(
                                    options(OTHER, backing, Duration.ofSeconds(30), source),
                                    new Recorder());
                    var target =
                            host(
                                    options(TARGET, backing, Duration.ofSeconds(30), source, other),
                                    targetRecorder,
                                    node -> node,
                                    targetConstruction)) {
                try {
                    awaitPeers(source, 2);
                    awaitPeers(other, 2);
                    assertEquals(
                            SOURCE,
                            await(
                                    other.actorClient()
                                            .requestToActor(ACTOR, new Probe())
                                            .submit(String.class)));
                    assertEquals(
                            new Held(SOURCE, "prime"), ask(other, SPOT, false, new Write("prime")));
                    var relocating =
                            source.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    Duration.ofSeconds(30)))
                                    .toCompletableFuture();
                    await(targetCommit.reached);
                    targetCommit.release.complete(null);
                    await(targetCommit.settled);
                    await(sourceStore.settlementReadHeld);

                    var targetNode = ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH);
                    var room =
                            ZLinkJavaRawSpotNodeTestAccess.localSpot(targetNode.spotNode(), SPOT);
                    var original = ZLinkJavaRawSpotNodeTestAccess.dispatchHandler(room);
                    var rejection =
                            new TerminalRejection((ZLinkInternalAsyncSpotDispatchHandler) original);
                    if (rejectBeforeDispatch) room.onDispatchEvent(rejection);
                    try {
                        if (result != null) {
                            verifyRelayFailures(
                                    source,
                                    other,
                                    targetNode,
                                    targetRecorder,
                                    entry,
                                    result,
                                    targetCommit,
                                    targetProgressRead);
                        } else {
                            assertSameFailure(
                                    relayFailure(entry, "local-spot"),
                                    other.route()
                                            .requestToSpot(SPOT, new FailRequest("remote-spot"))
                                            .inMesh(MESH)
                                            .timeout(WAIT)
                                            .submit(String.class),
                                    rejectBeforeDispatch);
                            assertSameFailure(
                                    source.actorClient()
                                            .requestToActor(ACTOR, new FailRequest("local-actor"))
                                            .submit(String.class),
                                    other.actorClient()
                                            .requestToActor(ACTOR, new FailRequest("remote-actor"))
                                            .submit(String.class),
                                    rejectBeforeDispatch);
                        }
                    } finally {
                        if (rejectBeforeDispatch) room.onDispatchEvent(original);
                    }
                    if (rejectBeforeDispatch) {
                        assertEquals(2, rejection.spots.get());
                        assertEquals(2, rejection.actors.get());
                    }
                    assertForwardedOnce(sourceRecorder, targetRecorder, rejectBeforeDispatch);

                    releaseSettlement.complete(null);
                    assertRelocated(relocating.get(40, TimeUnit.SECONDS));
                    assertForwardedOnce(sourceRecorder, targetRecorder, rejectBeforeDispatch);
                } finally {
                    targetCommit.release.complete(null);
                    releaseSettlement.complete(null);
                }
            }
        }
    }

    @Test
    void userSpotMessageFollowDurationZeroKeepsStagingRelayBeforeCommitThenDropsFollow()
            throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, SPOT);
        var releaseSettlement = new CompletableFuture<Void>();
        var targetCommit =
                new ZLinkRelocatedWorkFixture.TargetCommit(
                        () -> sourceStore.holdReadsAfterCommit(releaseSettlement));
        var targetConstruction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .aggregateRelocationAuthorityStoreDecorator(targetCommit::hold);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        try (var source = host(options(SOURCE, sourceStore, Duration.ZERO), sourceRecorder)) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            assertEquals(new Held(SOURCE, STATE), ask(source, SPOT, false, new Write(STATE)));
            try (var target =
                    host(
                            options(TARGET, backing, Duration.ZERO, source),
                            targetRecorder,
                            node -> node,
                            targetConstruction)) {
                var targetSpotNode =
                        ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH).spotNode();
                var originalIngress =
                        ZLinkJavaRawSpotNodeTestAccess.relocationStagingIngressHandler(
                                targetSpotNode);
                var preCommitReqStaged = new CompletableFuture<Void>();
                var preCommitSendStaged = new CompletableFuture<Void>();
                targetSpotNode.setRelocationStagingIngressHandler(
                        observeSpotStaging(
                                originalIngress,
                                SPOT,
                                header -> {
                                    if (header.request()) {
                                        preCommitReqStaged.complete(null);
                                    } else {
                                        preCommitSendStaged.complete(null);
                                    }
                                },
                                ignored -> {}));
                try {
                    awaitPeers(source, 1);
                    var relocating =
                            source.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    Duration.ofSeconds(30)))
                                    .toCompletableFuture();
                    await(targetCommit.reached);
                    // §4.4: pre-commit staging relay does not depend on MessageFollowDuration.
                    // A request sent before target commits enters target staging and runs once on
                    // target even when both hosts configure MessageFollowDuration=0.
                    var preCommitReq =
                            source.route()
                                    .requestToSpot(SPOT, new Write("staging-zero"))
                                    .inMesh(MESH)
                                    .timeout(WAIT)
                                    .submit(Held.class)
                                    .toCompletableFuture();
                    preCommitReq.whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    preCommitReqStaged.completeExceptionally(failure);
                                }
                            });
                    await(preCommitReqStaged);
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("staging-zero-send"))
                                    .inMesh(MESH)
                                    .submit());
                    await(preCommitSendStaged);
                    targetCommit.release.complete(null);
                    await(targetCommit.settled);
                    await(sourceStore.settlementReadHeld);
                    assertEquals(new Held(TARGET, "staging-zero"), await(preCommitReq));
                    assertEquals(
                            new Held(TARGET, "staging-zero-send"),
                            await(targetRecorder.oneWay("staging-zero-send")));
                    assertEquals(1, targetRecorder.count("staging-zero"));
                    assertEquals(1, targetRecorder.count("staging-zero-send"));
                    assertEquals(0, sourceRecorder.count("staging-zero"));
                    assertEquals(0, sourceRecorder.count("staging-zero-send"));

                    releaseSettlement.complete(null);
                    assertRelocated(relocating.get(40, TimeUnit.SECONDS));
                    assertEquals(
                            new Held(TARGET, "staging-zero-send"),
                            ask(source, SPOT, false, new Write("")));
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("after-zero"))
                                    .inMesh(MESH)
                                    .submit());
                    assertEquals(
                            new Held(TARGET, "after-zero"),
                            await(targetRecorder.oneWay("after-zero")));
                    assertEquals(1, targetRecorder.count("after-zero"));
                } finally {
                    targetSpotNode.setRelocationStagingIngressHandler(originalIngress);
                    targetCommit.release.complete(null);
                    releaseSettlement.complete(null);
                }
            }
        }
    }

    @Test
    void userSpotOneWayOrderBeforeDuringAndAfterRelocation() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        sourceRecorder.holdPreGate = new CompletableFuture<>();
        sourceRecorder.holdCapture = new CompletableFuture<>();
        try (var source = host(options(SOURCE, store, Duration.ofSeconds(30)), sourceRecorder)) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            assertEquals(new Held(SOURCE, STATE), ask(source, SPOT, false, new Write(STATE)));
            try (var target =
                    host(options(TARGET, store, Duration.ofSeconds(30), source), targetRecorder)) {
                try {
                    awaitPeers(source, 1);

                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("pre-gate"))
                                    .inMesh(MESH)
                                    .submit());
                    await(sourceRecorder.preGateEntered);
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("pre-1"))
                                    .inMesh(MESH)
                                    .submit());
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("pre-2"))
                                    .inMesh(MESH)
                                    .submit());
                    // Section 4.2 transfers accepted work that has not run at capture time.
                    // Let both queued sends run on the source before requesting relocation.
                    sourceRecorder.holdPreGate.complete(null);
                    await(sourceRecorder.oneWay("pre-1"));
                    await(sourceRecorder.oneWay("pre-2"));
                    var relocating =
                            source.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    Duration.ofSeconds(30)))
                                    .toCompletableFuture();
                    await(sourceRecorder.captureEntered);

                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("during-1"))
                                    .inMesh(MESH)
                                    .submit());
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("during-2"))
                                    .inMesh(MESH)
                                    .submit());
                    sourceRecorder.holdCapture.complete(null);

                    assertRelocated(relocating.get(40, TimeUnit.SECONDS));
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("post-1"))
                                    .inMesh(MESH)
                                    .submit());
                    await(
                            source.route()
                                    .sendToSpot(SPOT, new WriteOneWay("post-2"))
                                    .inMesh(MESH)
                                    .submit());
                    await(
                            CompletableFuture.allOf(
                                    targetRecorder.oneWay("during-1"),
                                    targetRecorder.oneWay("during-2"),
                                    targetRecorder.oneWay("post-1"),
                                    targetRecorder.oneWay("post-2")));
                    // Spec 04-relocation-flow §5.1 does not order relayed arrivals against direct
                    // post-relocation arrivals sent over a different route; assert group order and
                    // single delivery for each message.
                    assertEquals(
                            Set.of("during-1", "during-2", "post-1", "post-2"),
                            Set.copyOf(targetRecorder.order));
                    assertEquals(4, targetRecorder.order.size());
                    assertTrue(
                            targetRecorder.order.indexOf("during-1")
                                    < targetRecorder.order.indexOf("during-2"),
                            "relayed messages must keep their accepted order: "
                                    + targetRecorder.order);
                    assertTrue(
                            targetRecorder.order.indexOf("post-1")
                                    < targetRecorder.order.indexOf("post-2"),
                            "post-relocation messages must keep their send order: "
                                    + targetRecorder.order);
                    assertEquals(
                            List.of(STATE, "pre-gate", "pre-1", "pre-2"), sourceRecorder.order);
                } finally {
                    sourceRecorder.holdPreGate.complete(null);
                    sourceRecorder.holdCapture.complete(null);
                }
            }
        }
    }

    @Test
    void localInstanceSpotInvalidatedAndGapOneWayFollowsExactlyOnce() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, INSTANCE_SPOT);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        var capturedRoute = new AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence>();
        var staleOverride = new AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence>();
        try (var source =
                host(
                        options(SOURCE, sourceStore, Duration.ofSeconds(30)),
                        sourceRecorder,
                        node -> interceptInstanceRoutes(node, capturedRoute, staleOverride))) {
            assertEquals(
                    new Held(SOURCE, STATE), ask(source, INSTANCE_SPOT, true, new Write(STATE)));
            // Second call uses the cached Ready route (InstanceRouteFence) instead of cold
            // activation.
            assertEquals(
                    new Held(SOURCE, STATE), ask(source, INSTANCE_SPOT, true, new Write(STATE)));
            var oldRoute = capturedRoute.get();
            assertInstanceOf(ZLinkServiceM6BWireCodec.InstanceRouteFence.class, oldRoute);
            try (var target =
                    host(
                            options(TARGET, backing, Duration.ofSeconds(30), source),
                            targetRecorder)) {
                awaitPeers(source, 1);
                assertRelocated(relocate(source));
                assertEquals(0, source.activeSpotCount(MESH));

                // 1) Cache was invalidated on commit: public request and one-way go directly to
                // target after reading the Store.
                sourceStore.resetReads();
                assertEquals(
                        new Held(TARGET, STATE), ask(source, INSTANCE_SPOT, true, new Write("")));
                assertTrue(sourceStore.readsMatching(INSTANCE_SPOT) >= 1);
                await(
                        source.route()
                                .sendToSpot(INSTANCE_SPOT, new WriteOneWay("inst-direct"))
                                .instanceSpot("inst")
                                .inMesh(MESH)
                                .submit());
                assertEquals(
                        new Held(TARGET, "inst-direct"),
                        await(targetRecorder.oneWay("inst-direct")));
                assertEquals(1, targetRecorder.count("inst-direct"));

                // 2) Gap: force the pre-relocation source route into LocalInstanceSubmission.
                // One-way uses command 55 (operation ID 0) and runs once on target; request is
                // not relayed and ends with Unavailable (relocation flow §4.4).
                staleOverride.set(oldRoute);
                try {
                    await(
                            source.route()
                                    .sendToSpot(INSTANCE_SPOT, new WriteOneWay("inst-gap-one-way"))
                                    .instanceSpot("inst")
                                    .inMesh(MESH)
                                    .submit());
                    assertEquals(
                            new Held(TARGET, "inst-gap-one-way"),
                            await(targetRecorder.oneWay("inst-gap-one-way")));
                    assertEquals(1, targetRecorder.count("inst-gap-one-way"));
                    assertEquals(0, sourceRecorder.count("inst-gap-one-way"));

                    // Request is not relayed (relocation flow §4.4): the stale attempt gets
                    // Unavailable and the caller retries with the same operation ID onto target.
                    staleOverride.set(oldRoute);
                    assertEquals(
                            new Held(TARGET, "inst-gap"),
                            ask(source, INSTANCE_SPOT, true, new Write("inst-gap")));
                    assertEquals(1, targetRecorder.count("inst-gap"));
                    assertEquals(0, sourceRecorder.count("inst-gap"));
                } finally {
                    staleOverride.set(null);
                }
            }
        }
    }

    @Test
    void instanceSpotMessageFollowDurationZeroBehavior() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, INSTANCE_SPOT);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        var capturedRoute = new AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence>();
        var staleOverride = new AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence>();
        try (var source =
                host(
                        options(SOURCE, sourceStore, Duration.ZERO),
                        sourceRecorder,
                        node -> interceptInstanceRoutes(node, capturedRoute, staleOverride))) {
            assertEquals(
                    new Held(SOURCE, STATE), ask(source, INSTANCE_SPOT, true, new Write(STATE)));
            // Second call uses the cached Ready route (InstanceRouteFence) instead of cold
            // activation.
            assertEquals(
                    new Held(SOURCE, STATE), ask(source, INSTANCE_SPOT, true, new Write(STATE)));
            var oldRoute = capturedRoute.get();
            assertInstanceOf(ZLinkServiceM6BWireCodec.InstanceRouteFence.class, oldRoute);
            try (var target =
                    host(options(TARGET, backing, Duration.ZERO, source), targetRecorder)) {
                awaitPeers(source, 1);
                assertRelocated(relocate(source));
                assertEquals(0, source.activeSpotCount(MESH));

                // After invalidation, both request and one-way go directly to target.
                assertEquals(
                        new Held(TARGET, STATE), ask(source, INSTANCE_SPOT, true, new Write("")));
                await(
                        source.route()
                                .sendToSpot(INSTANCE_SPOT, new WriteOneWay("inst-zero-direct"))
                                .instanceSpot("inst")
                                .inMesh(MESH)
                                .submit());
                assertEquals(
                        new Held(TARGET, "inst-zero-direct"),
                        await(targetRecorder.oneWay("inst-zero-direct")));

                // In the gap with MessageFollowDuration=0: the stale request attempt gets
                // Unavailable and retries onto target; one-way is dropped rather than executed on
                // target (location runtime §7.3).
                staleOverride.set(oldRoute);
                try {
                    assertEquals(
                            new Held(TARGET, "inst-zero-gap"),
                            ask(source, INSTANCE_SPOT, true, new Write("inst-zero-gap")));
                    assertEquals(1, targetRecorder.count("inst-zero-gap"));
                    assertEquals(0, sourceRecorder.count("inst-zero-gap"));
                } finally {
                    staleOverride.set(null);
                }
                staleOverride.set(oldRoute);
                try {
                    await(
                            source.route()
                                    .sendToSpot(INSTANCE_SPOT, new WriteOneWay("inst-zero-drop"))
                                    .instanceSpot("inst")
                                    .inMesh(MESH)
                                    .submit());
                } finally {
                    staleOverride.set(null);
                }
                // Flush the target queue with a direct request so any erroneous follow would have
                // arrived before checking the counter.
                assertEquals(
                        new Held(TARGET, "inst-zero-gap"),
                        ask(source, INSTANCE_SPOT, true, new Write("")));
                assertEquals(0, targetRecorder.count("inst-zero-drop"));
            }
        }
    }

    @Test
    void remoteRequestWithCachedRouteFollowsRelocatedUserSpot() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = host(options(SOURCE, store, Duration.ofSeconds(30)), new Recorder());
                var other =
                        host(
                                options(OTHER, store, Duration.ofSeconds(30), source),
                                new Recorder())) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            awaitPeers(other, 1);
            assertEquals(new Held(SOURCE, STATE), ask(other, SPOT, false, new Write(STATE)));
            try (var target =
                    host(
                            options(TARGET, store, Duration.ofSeconds(30), source, other),
                            new Recorder())) {
                awaitPeers(source, 2);
                awaitPeers(other, 2);
                assertRelocated(relocate(source));
                assertEquals(0, source.activeSpotCount(MESH));

                assertEquals(new Held(TARGET, STATE), ask(other, SPOT, false, new Write("")));
            }
        }
    }

    private enum Destination {
        LOCAL_SPOT,
        REMOTE_SPOT,
        MEMBER,
        PER_ACTOR,
        ARRIVALS,
        CLAIM,
        ENTRY
    }

    @ParameterizedTest
    @CsvSource({
        "LOCAL_SPOT,false",
        "LOCAL_SPOT,true",
        "REMOTE_SPOT,false",
        "REMOTE_SPOT,true",
        "MEMBER,false",
        "MEMBER,true",
        "PER_ACTOR,false",
        "PER_ACTOR,true",
        "ARRIVALS,false",
        "ARRIVALS,true",
        "CLAIM,false",
        "CLAIM,true",
        "ENTRY,false",
        "ENTRY,true"
    })
    void selectedSourceRouteAfterCommitRunsOnceAtTarget(Destination destination, boolean request)
            throws Exception {
        boolean actor =
                destination != Destination.LOCAL_SPOT && destination != Destination.REMOTE_SPOT;
        boolean perActor = destination == Destination.PER_ACTOR;
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        try (var source =
                host(options(perActor, SOURCE, backing, Duration.ofSeconds(30)), sourceRecorder)) {
            if (destination != Destination.ENTRY) {
                await(source.spotManager().getOrCreate(SPOT, "room").submit());
                assertEquals(new Held(SOURCE, STATE), ask(source, SPOT, false, new Write(STATE)));
            }
            if (actor) {
                await(source.actorManager().getOrCreate(ACTOR, "player").submit());
                if (destination != Destination.ENTRY) {
                    await(
                            source.actorClient()
                                    .requestToActor(ACTOR, new Join(SPOT))
                                    .submit(String.class));
                    await(sourceRecorder.oneWay("actor-joined"));
                }
            }
            var sourceNode = ZLinkFrameworkRuntimeTestAccess.meshNode(source, MESH);
            var sourceSpot =
                    destination == Destination.ENTRY
                            ? sourceNode.spotNode().entrySpot()
                            : ZLinkJavaRawSpotNodeTestAccess.localSpot(sourceNode.spotNode(), SPOT);
            var selected = new CompletableFuture<Void>();
            var resumeArrivals = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            try (var other =
                            host(
                                    options(
                                            perActor,
                                            OTHER,
                                            backing,
                                            Duration.ofSeconds(30),
                                            source),
                                    new Recorder());
                    var target =
                            host(
                                    options(
                                            perActor,
                                            TARGET,
                                            backing,
                                            Duration.ofSeconds(30),
                                            source,
                                            other),
                                    targetRecorder);
                    var ignored =
                            ZLinkJavaRawSpotTestAccess.holdNextRoute(
                                    sourceSpot, actor, selected, release)) {
                awaitPeers(source, 2);
                awaitPeers(other, 2);
                try {
                    var caller = destination == Destination.LOCAL_SPOT ? source : other;
                    var pending =
                            actor
                                    ? (request
                                            ? other.actorClient()
                                                    .requestToActor(ACTOR, new Probe("selected"))
                                                    .timeout(WAIT)
                                                    .submit(String.class)
                                            : other.actorClient()
                                                    .sendToActor(ACTOR, new Probe("selected"))
                                                    .submit())
                                    : request
                                            ? caller.route()
                                                    .requestToSpot(SPOT, new Write("selected"))
                                                    .inMesh(MESH)
                                                    .timeout(WAIT)
                                                    .submit(Held.class)
                                            : caller.route()
                                                    .sendToSpot(SPOT, new WriteOneWay("selected"))
                                                    .inMesh(MESH)
                                                    .submit();
                    await(selected);
                    if (destination == Destination.ARRIVALS || destination == Destination.CLAIM) {
                        var start =
                                destination == Destination.CLAIM
                                        ? new CompletableFuture<Void>()
                                        : resumeArrivals;
                        systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess
                                .holdArrival(
                                        ZLinkFrameworkRuntimeTestAccess.actors(source),
                                        ACTOR,
                                        release,
                                        start,
                                        WAIT);
                        if (destination == Destination.CLAIM)
                            systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess
                                    .holdClaim(
                                            ZLinkFrameworkRuntimeTestAccess.actors(source),
                                            start,
                                            resumeArrivals,
                                            WAIT);
                    }
                    boolean holdDetachedClosing =
                            destination == Destination.LOCAL_SPOT
                                    || destination == Destination.REMOTE_SPOT;
                    if (holdDetachedClosing) {
                        sourceRecorder.holdClosing = new CompletableFuture<>();
                    }
                    assertRelocated(relocate(source));
                    if (holdDetachedClosing) {
                        assertEquals(0, source.activeSpotCount(MESH));
                        await(sourceRecorder.closingEntered);
                    }
                    var replies = new AtomicInteger();
                    try (var observed =
                            new ReplyObserver(
                                    ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH),
                                    replies::incrementAndGet)) {
                        release.complete(null);
                        resumeArrivals.complete(null);
                        var result = await(pending);
                        var expected = new Held(TARGET, "selected");
                        if (request) assertEquals(actor ? TARGET : expected, result);
                        assertEquals(expected, await(targetRecorder.oneWay("selected")));
                        assertEquals(1, targetRecorder.count("selected"));
                        assertEquals(0, sourceRecorder.count("selected"));
                        assertEquals(
                                0,
                                source.status()
                                        .capacity()
                                        .applicationJobQueue()
                                        .queuedApplicationJobs());
                        assertEquals(request ? 1 : 0, replies.get());
                    }
                    if (holdDetachedClosing) {
                        sourceRecorder.holdClosing.complete(null);
                        long deadline = System.nanoTime() + WAIT.toNanos();
                        while (ZLinkJavaRawSpotNodeTestAccess.localSpot(sourceNode.spotNode(), SPOT)
                                != null) {
                            assertTrue(
                                    System.nanoTime() < deadline,
                                    "detached relocation cleanup must close source backend spot");
                            Thread.sleep(5);
                        }
                    }
                } finally {
                    release.complete(null);
                    resumeArrivals.complete(null);
                    if (sourceRecorder.holdClosing != null) {
                        sourceRecorder.holdClosing.complete(null);
                    }
                }
            }
        }
    }

    @Test
    void queueRelocationRejectionOnSourceExecutesOnceOnTarget() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, SPOT);
        var releaseSettlement = new CompletableFuture<Void>();
        var targetCommit =
                new ZLinkRelocatedWorkFixture.TargetCommit(
                        () -> sourceStore.holdReadsAfterCommit(releaseSettlement));
        var targetConstruction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .aggregateRelocationAuthorityStoreDecorator(targetCommit::hold);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        try (var source =
                host(options(SOURCE, sourceStore, Duration.ofSeconds(30)), sourceRecorder)) {
            await(source.spotManager().getOrCreate(SPOT, "room").submit());
            assertEquals(new Held(SOURCE, STATE), ask(source, SPOT, false, new Write(STATE)));
            var sourceNode = ZLinkFrameworkRuntimeTestAccess.meshNode(source, MESH);
            var sourceSpot =
                    systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess
                            .localSpot(sourceNode.spotNode(), SPOT);
            try (var target =
                    host(
                            options(TARGET, backing, Duration.ofSeconds(30), source),
                            targetRecorder,
                            node -> node,
                            targetConstruction)) {
                try {
                    awaitPeers(source, 1);
                    var relocating =
                            source.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    Duration.ofSeconds(30)))
                                    .toCompletableFuture();
                    await(targetCommit.reached);
                    targetCommit.release.complete(null);
                    await(targetCommit.settled);
                    await(sourceStore.settlementReadHeld);

                    var rejected = new AtomicBoolean();
                    try (var ignored =
                            systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotTestAccess
                                    .rejectNextRouteOnce(
                                            sourceSpot,
                                            new systems.zlink.framework.execution
                                                    .ZLinkSerialExecutionQueue
                                                    .RelocatedOwnerException(),
                                            rejected)) {
                        await(
                                source.route()
                                        .sendToSpot(SPOT, new WriteOneWay("queue-rejected"))
                                        .inMesh(MESH)
                                        .submit());
                        assertTrue(rejected.get(), "source queue must reject the message");
                        assertEquals(
                                new Held(TARGET, "queue-rejected"),
                                await(targetRecorder.oneWay("queue-rejected")));
                    }

                    releaseSettlement.complete(null);
                    assertRelocated(relocating.get(40, TimeUnit.SECONDS));
                    assertEquals(1, targetRecorder.count("queue-rejected"));
                    assertEquals(0, sourceRecorder.count("queue-rejected"));
                } finally {
                    targetCommit.release.complete(null);
                    releaseSettlement.complete(null);
                }
            }
        }
    }

    @Test
    void instanceSpotInstallsCommittedForwardBeforeCacheInvalidation() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository();
        var sourceStore = new ObservedStore(backing, INSTANCE_SPOT);
        var sourceRecorder = new Recorder();
        var targetRecorder = new Recorder();
        var capturedRoute = new AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence>();
        var staleOverride = new AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence>();
        try (var source =
                host(
                        options(SOURCE, sourceStore, Duration.ofSeconds(30)),
                        sourceRecorder,
                        node -> interceptInstanceRoutes(node, capturedRoute, staleOverride))) {
            assertEquals(
                    new Held(SOURCE, STATE), ask(source, INSTANCE_SPOT, true, new Write(STATE)));
            assertEquals(
                    new Held(SOURCE, STATE), ask(source, INSTANCE_SPOT, true, new Write(STATE)));
            var oldRoute = capturedRoute.get();
            var sourceNode = ZLinkFrameworkRuntimeTestAccess.meshNode(source, MESH);
            try (var target =
                    host(
                            options(TARGET, backing, Duration.ofSeconds(30), source),
                            targetRecorder)) {
                awaitPeers(source, 1);
                assertRelocated(relocate(source));
                assertTrue(
                        systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess
                                .hasCommittedSpotForward(
                                        sourceNode.spotNode(),
                                        INSTANCE_SPOT,
                                        oldRoute.objectGeneration()),
                        "committed Instance Spot forward must already be installed when"
                                + " relocation completes and invalidates the cache");
            }
        }
    }

    private static ZLinkInternalSpotNode.RelocationStagingIngressHandler observeSpotStaging(
            ZLinkInternalSpotNode.RelocationStagingIngressHandler delegate,
            String spotId,
            Consumer<ZLinkServiceM6BWireCodec.SpotMessage> onAccepted,
            Consumer<ZLinkServiceM6BWireCodec.ActorMessage> onActorAccepted) {
        return new ZLinkInternalSpotNode.RelocationStagingIngressHandler() {
            @Override
            public long currentOwnerGeneration(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    boolean actor,
                    String objectId,
                    long objectGeneration,
                    long ownerGeneration) {
                return delegate.currentOwnerGeneration(
                        source, actor, objectId, objectGeneration, ownerGeneration);
            }

            @Override
            public void objectEnded(boolean actor, String objectId, long objectGeneration) {
                delegate.objectEnded(actor, objectId, objectGeneration);
            }

            @Override
            public boolean handleReadyInstanceSpot(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                    Supplier<WireRecord> acceptedJournalRecord,
                    Consumer<List<Message>> reply,
                    Consumer<Throwable> failure,
                    Runnable release,
                    Runnable admitted) {
                return delegate.handleReadyInstanceSpot(
                        source, route, acceptedJournalRecord, reply, failure, release, admitted);
            }

            @Override
            public boolean handleInstanceSpotFollow(
                    Supplier<CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>>
                            sourceAuthority,
                    ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
                    MetadataFrame metadata,
                    ZLinkServiceM6AWireCodec.ApplicationPayload payload,
                    Consumer<Throwable> failure) {
                return delegate.handleInstanceSpotFollow(
                        sourceAuthority, follow, metadata, payload, failure);
            }

            @Override
            public boolean handlePublish(
                    String targetSpotId,
                    RoutingId publisher,
                    Supplier<WireRecord> acceptedPublishRecord) {
                return delegate.handlePublish(targetSpotId, publisher, acceptedPublishRecord);
            }

            @Override
            public boolean handleSpot(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    ZLinkServiceM6BWireCodec.SpotMessage header,
                    MetadataFrame metadata,
                    Supplier<WireRecord> acceptedJournalRecord,
                    int acceptedJournalRecordSizeHint,
                    List<Message> parts,
                    String contentType,
                    Consumer<List<Message>> reply,
                    Consumer<Throwable> failure) {
                boolean accepted =
                        delegate.handleSpot(
                                source,
                                header,
                                metadata,
                                acceptedJournalRecord,
                                acceptedJournalRecordSizeHint,
                                parts,
                                contentType,
                                reply,
                                failure);
                if (accepted && spotId.equals(header.target().spotId())) {
                    onAccepted.accept(header);
                }
                return accepted;
            }

            @Override
            public boolean handleSpot(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    ZLinkServiceM6BWireCodec.SpotMessage header,
                    MetadataFrame metadata,
                    Supplier<WireRecord> acceptedJournalRecord,
                    int acceptedJournalRecordSizeHint,
                    List<Message> parts,
                    String contentType,
                    Consumer<List<Message>> reply,
                    Consumer<Throwable> failure,
                    Runnable admitted) {
                boolean accepted =
                        delegate.handleSpot(
                                source,
                                header,
                                metadata,
                                acceptedJournalRecord,
                                acceptedJournalRecordSizeHint,
                                parts,
                                contentType,
                                reply,
                                failure,
                                admitted);
                if (accepted && spotId.equals(header.target().spotId())) {
                    onAccepted.accept(header);
                }
                return accepted;
            }

            @Override
            public boolean handleActor(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    ZLinkServiceM6BWireCodec.ActorMessage header,
                    Supplier<WireRecord> acceptedJournalRecord,
                    List<Message> parts,
                    String contentType,
                    Consumer<List<Message>> reply,
                    Consumer<Throwable> failure) {
                boolean accepted =
                        delegate.handleActor(
                                source,
                                header,
                                acceptedJournalRecord,
                                parts,
                                contentType,
                                reply,
                                failure);
                if (accepted) onActorAccepted.accept(header);
                return accepted;
            }

            @Override
            public boolean handleActor(
                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                    ZLinkServiceM6BWireCodec.ActorMessage header,
                    Supplier<WireRecord> acceptedJournalRecord,
                    List<Message> parts,
                    String contentType,
                    Consumer<List<Message>> reply,
                    Consumer<Throwable> failure,
                    Runnable admitted) {
                boolean accepted =
                        delegate.handleActor(
                                source,
                                header,
                                acceptedJournalRecord,
                                parts,
                                contentType,
                                reply,
                                failure,
                                admitted);
                if (accepted) onActorAccepted.accept(header);
                return accepted;
            }
        };
    }

    private static ZLinkInternalMeshNode interceptInstanceRoutes(
            ZLinkInternalMeshNode delegate,
            AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence> captured,
            AtomicReference<ZLinkServiceM6BWireCodec.InstanceRouteFence> override) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, args) -> {
                            String name = method.getName();
                            if ((name.equals("submitInstanceSpotSend")
                                            || name.equals("requestInstanceSpot"))
                                    && args != null
                                    && args.length > 0
                                    && args[0]
                                            instanceof
                                            ZLinkServiceM6BWireCodec.InstanceRouteFence fence) {
                                var forced = override.getAndSet(null);
                                if (forced != null) {
                                    args[0] = forced;
                                } else {
                                    captured.set(fence);
                                }
                            }
                            return invoke(delegate, method, args);
                        });
    }

    private static ZLinkFrameworkException unwrapFramework(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof ExecutionException || current instanceof CompletionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return assertInstanceOf(ZLinkFrameworkException.class, current);
    }

    private static CompletionStage<String> relayFailure(
            ZLinkEntrySpotContext entry, String target) {
        assertEquals(SOURCE, entry.nodeRid().toString());
        return entry.outbound()
                .requestToSpot(SPOT, new FailRequest(target))
                .timeout(WAIT)
                .submit(String.class);
    }

    private static ZLinkLocationRepository observeTargetProgress(
            ZLinkLocationRepository held, TargetCommit commit, AtomicBoolean progressRead) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> {
                            // Store completion precedes the target's post-commit progress read.
                            if (commit.settled.isDone()
                                    && method.getName().equals("readAggregateProgress")) {
                                progressRead.set(true);
                            }
                            return invoke(held, method, args);
                        });
    }

    private static void verifyRelayFailures(
            ZLinkFrameworkRuntime source,
            ZLinkFrameworkRuntime other,
            ZLinkInternalMeshNode target,
            Recorder recorder,
            ZLinkEntrySpotContext entry,
            RequestResult result,
            TargetCommit commit,
            AtomicBoolean targetProgressRead)
            throws Exception {
        var node = ZLinkFrameworkRuntimeTestAccess.meshNode(source, MESH);
        var spotNode = target.spotNode();
        var original = ZLinkJavaRawSpotNodeTestAccess.relocationStagingIngressHandler(spotNode);
        for (var id : List.of("local-spot", "remote-spot", "local-actor", "remote-actor")) {
            try (var relay = new PendingRelay(node, target)) {
                var held = new CompletableFuture<String>();
                recorder.heldReply = held;
                var staged = new AtomicReference<String>("not observed");
                try {
                    spotNode.setRelocationStagingIngressHandler(
                            observeSpotStaging(
                                    original,
                                    SPOT,
                                    header -> {
                                        if (header.request()) staged.set("spot accepted");
                                    },
                                    header -> {
                                        if (header.request()) staged.set("actor accepted");
                                    }));
                    var payload = new FailRequest(id);
                    CompletionStage<String> request =
                            switch (id) {
                                case "local-spot" -> relayFailure(entry, id);
                                case "remote-spot" ->
                                        other.route()
                                                .requestToSpot(SPOT, payload)
                                                .inMesh(MESH)
                                                .timeout(WAIT)
                                                .submit(String.class);
                                case "local-actor" ->
                                        source.actorClient()
                                                .requestToActor(ACTOR, payload)
                                                .submit(String.class);
                                default ->
                                        other.actorClient()
                                                .requestToActor(ACTOR, payload)
                                                .submit(String.class);
                            };
                    var dispatch = recorder.oneWay("failed-" + id);
                    var terminal = request.toCompletableFuture();
                    var submission = relay.reply().toCompletableFuture();
                    try {
                        await(CompletableFuture.anyOf(dispatch, terminal));
                        assertTrue(dispatch.isDone(), "request ended before dispatch");
                        var reply = await(submission);
                        assertTrue(reply.completeExceptionally(new ZlinkRequestException(result)));
                        assertRelayFailure(request, result, id);
                    } catch (Exception | AssertionError failure) {
                        var replyState =
                                submission.state() == Future.State.SUCCESS
                                        ? state(submission.resultNow())
                                        : "unobserved";
                        var details =
                                ("%s request=%s relaySubmit=%s relayReply=%s staging=%s "
                                                + "storeCommitResult=%s targetPostCommitRead=%s "
                                                + "targetSpotNormalized=%s dispatch=%s")
                                        .formatted(
                                                id,
                                                state(terminal),
                                                state(submission),
                                                replyState,
                                                staged.get(),
                                                state(commit.settled),
                                                targetProgressRead.get(),
                                                commit.spotNormalized.isDone(),
                                                state(dispatch));
                        throw new AssertionError(details, failure);
                    }
                } finally {
                    held.complete("late reply");
                    recorder.heldReply = null;
                    spotNode.setRelocationStagingIngressHandler(original);
                }
            }
        }
    }

    private static String state(CompletableFuture<?> future) {
        var status = future.state();
        return status == Future.State.FAILED
                ? "FAILED(" + future.exceptionNow() + ")"
                : status.name();
    }

    private static void assertRelayFailure(
            CompletionStage<String> request, RequestResult result, String id) {
        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> request.toCompletableFuture().orTimeout(10, TimeUnit.SECONDS).join());
        var cause = unwrapFramework(failure);
        boolean expired = result == RequestResult.TIMED_OUT;
        var kind =
                expired
                        ? ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED
                        : ZLinkFrameworkErrorKind.UNAVAILABLE;
        int code =
                expired
                        ? FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE
                        : FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
        assertEquals(kind, cause.kind(), id);
        assertEquals(code, ZLinkRequestFailureMapping.outgoing(cause)[1], id);
    }

    private static ZLinkFrameworkException assertFollowFailure(CompletionStage<String> request) {
        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> request.toCompletableFuture().orTimeout(10, TimeUnit.SECONDS).join());
        var frameworkFailure = unwrapFramework(failure);
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkFailure.kind());
        return frameworkFailure;
    }

    // An application error can travel in an OK reply. Reject admission to force the target
    // to send a failed service terminal through the real Spot and Actor reply paths.
    private static final class TerminalRejection implements ZLinkInternalAsyncSpotDispatchHandler {
        private final ZLinkInternalAsyncSpotDispatchHandler delegate;
        final AtomicInteger spots = new AtomicInteger();
        final AtomicInteger actors = new AtomicInteger();

        TerminalRejection(ZLinkInternalAsyncSpotDispatchHandler delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<Void> handleAsync(ZLinkBackendSpotDispatchInfo info) {
            return delegate.handleAsync(info);
        }

        @Override
        public CompletionStage<Void> handleRoute(
                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
            spots.incrementAndGet();
            received.close();
            return reject(admission);
        }

        @Override
        public CompletionStage<Void> handleActor(
                List<ZLinkBackendActorReceived> messages, CompletableFuture<Void> admission) {
            actors.incrementAndGet();
            messages.forEach(ZLinkBackendActorReceived::close);
            return reject(admission);
        }

        private static CompletionStage<Void> reject(CompletableFuture<Void> admission) {
            var failure =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE, "target route is unavailable");
            if (admission != null) admission.completeExceptionally(failure);
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static void assertForwardedOnce(Recorder source, Recorder target, boolean rejected) {
        for (var id : List.of("local-spot", "remote-spot", "local-actor", "remote-actor")) {
            assertEquals(0, source.count("failed-" + id), id);
            assertEquals(rejected ? 0 : 1, target.count("failed-" + id), id);
        }
    }

    private static void assertSameFailure(
            CompletionStage<String> local, CompletionStage<String> remote, boolean wireTerminal) {
        var sameNode = assertFollowFailure(local);
        var crossNode = assertFollowFailure(remote);
        assertEquals(sameNode.kind(), crossNode.kind());
        if (!wireTerminal) {
            assertEquals(sameNode.getMessage(), crossNode.getMessage());
            return;
        }
        assertEquals(
                FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                ZLinkRequestFailureMapping.causeCode(sameNode),
                sameNode::toString);
        assertEquals(
                ZLinkRequestFailureMapping.causeCode(sameNode),
                ZLinkRequestFailureMapping.causeCode(crossNode),
                crossNode::toString);
    }

    private static void assertRelocated(ZLinkFrameworkRelocationResult result) {
        assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result::toString);
        assertEquals(ZLinkFrameworkRelocationReason.NONE, result.reason());
    }

    private static ZLinkFrameworkRelocationResult relocate(ZLinkFrameworkRuntime source)
            throws Exception {
        return source.relocate(
                        new ZLinkFrameworkRelocationOptions(
                                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                null,
                                Duration.ofSeconds(30)))
                .toCompletableFuture()
                .get(40, TimeUnit.SECONDS);
    }

    private static ZLinkFrameworkRuntime host(
            DefaultZLinkFrameworkOptions options, Recorder recorder) throws Exception {
        return host(options, recorder, node -> node);
    }

    private static ZLinkFrameworkRuntime host(
            DefaultZLinkFrameworkOptions options,
            Recorder recorder,
            java.util.function.UnaryOperator<ZLinkInternalMeshNode> node)
            throws Exception {
        return host(options, recorder, node, new ZLinkFrameworkRuntimeTestAccess.Construction());
    }

    private static ZLinkFrameworkRuntime host(
            DefaultZLinkFrameworkOptions options,
            Recorder recorder,
            java.util.function.UnaryOperator<ZLinkInternalMeshNode> node,
            ZLinkFrameworkRuntimeTestAccess.Construction construction)
            throws Exception {
        var services = ZLinkHandlerActivator.services();
        services.add(Recorder.class, recorder);
        var host =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                                new ZLinkJavaBackendAdapterFactory(), node),
                        services,
                        null,
                        construction);
        serve(host);
        return host;
    }

    private static void awaitPeers(ZLinkFrameworkRuntime host, int count) throws Exception {
        await(
                ZLinkStatusAwait.matching(
                        host.routeMeshRuntime().observe(MESH, 8),
                        status -> status.isReady() && status.readyPeerCount() >= count));
    }

    private static Held ask(
            ZLinkFrameworkRuntime host, String spotId, boolean instance, Write write)
            throws Exception {
        var call = host.route().requestToSpot(spotId, write).inMesh(MESH).timeout(WAIT);
        if (instance) {
            call = call.instanceSpot("inst");
        }
        return await(call.submit(Held.class));
    }

    private static DefaultZLinkFrameworkOptions options(
            String rid,
            ZLinkLocationStore store,
            Duration messageFollowDuration,
            ZLinkFrameworkRuntime... peers) {
        return options(false, rid, store, messageFollowDuration, peers);
    }

    private static DefaultZLinkFrameworkOptions options(
            boolean perActor,
            String rid,
            ZLinkLocationStore store,
            Duration messageFollowDuration,
            ZLinkFrameworkRuntime... peers) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setMessageFollowDuration(messageFollowDuration);
        options.addLocationStore(store);
        var node =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid))
                        .setPlacementWeight(OTHER.equals(rid) ? 0 : 100);
        for (var peer : peers) {
            node.peerConnections()
                    .connect(peer.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint());
        }
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.recreateOnRelocation());
        objects.addSpotFactory(
                "room",
                Room.class,
                factory -> {
                    if (perActor) {
                        factory.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                        factory.recreateOnRelocation();
                    } else factory.preserveStateWith(RoomState.class);
                });
        objects.addInstanceSpotFactory(
                "inst", Instance.class, factory -> factory.preserveStateWith(InstanceState.class));
        return options;
    }

    public record Write(String state) {}

    public record WriteOneWay(String state) {}

    public record Held(String node, String state) {}

    public record Join(String spotId) {}

    public record Probe(String value) {
        public Probe() {
            this("");
        }
    }

    public record FailRequest(String target) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext messageContext, Join request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("queued");
        }
    }

    public static final class EntryProbeSendHandler
            implements ZLinkEntrySpotActorSendHandler<Lobby, Player, Probe> {
        @Override
        public CompletionStage<Void> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Probe probe) {
            if (!probe.value().isEmpty())
                spot.recorder.record(spot.context().nodeRid().toString(), probe.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EntryProbeHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Probe, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext messageContext, Probe request) {
            if (!request.value().isEmpty())
                spot.recorder.record(spot.context().nodeRid().toString(), request.value());
            return CompletableFuture.completedFuture(spot.context().nodeRid().toString());
        }
    }

    public static final class ProbeSendHandler
            implements ZLinkSpotActorSendHandler<Room, Player, Probe> {
        @Override
        public CompletionStage<Void> handle(
                Room spot, Player actor, ZLinkMessageContext context, Probe probe) {
            if (!probe.value().isEmpty())
                spot.recorder.record(spot.context().nodeRid().toString(), probe.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ProbeHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, Probe, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext messageContext, Probe request) {
            if (!request.value().isEmpty())
                spot.recorder.record(spot.context().nodeRid().toString(), request.value());
            return CompletableFuture.completedFuture(spot.context().nodeRid().toString());
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class Lobby implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        private final Recorder recorder;

        public Lobby(ZLinkEntrySpotContext context, Recorder recorder) {
            this.recorder = recorder;
            this.context = context;
            recorder.entry = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
            context.handlers().addHandler(EntryProbeHandler.class);
            context.handlers().addHandler(EntryProbeSendHandler.class);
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
        final Recorder recorder;
        private String state = "";

        public Room(ZLinkSpotContext context, Recorder recorder) {
            this.context = context;
            this.recorder = recorder;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RoomWrite.class);
            context.handlers().addHandler(RoomWriteSend.class);
            context.handlers().addHandler(ProbeHandler.class);
            context.handlers().addHandler(ProbeSendHandler.class);
            context.handlers().addHandler(RoomFailureHandler.class);
            context.handlers().addHandler(PlayerFailureHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            recorder.oneWay("actor-joined").complete(new Held(context.nodeRid().toString(), ""));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onClosing(
                systems.zlink.framework.spots.ZLinkSpotClosingContext closing) {
            recorder.closingEntered.complete(null);
            return recorder.holdClosing != null
                    ? recorder.holdClosing
                    : CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomWrite implements ZLinkSpotRequestHandler<Room, Write, Held> {
        @Override
        public CompletionStage<Held> handle(Room room, Write request) {
            if (!request.state().isEmpty()) {
                room.state = request.state();
                room.recorder.record(room.context().nodeRid().toString(), request.state());
            }
            return CompletableFuture.completedFuture(
                    new Held(room.context().nodeRid().toString(), room.state));
        }
    }

    public static final class RoomFailureHandler
            implements ZLinkSpotRequestHandler<Room, FailRequest, String> {
        @Override
        public CompletionStage<String> handle(Room room, FailRequest request) {
            room.recorder.record(room.context().nodeRid().toString(), "failed-" + request.target());
            var held = room.recorder.heldReply;
            if (held != null) return held;
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "spot-route-unavailable",
                            null,
                            Map.of(
                                    "user.code",
                                    "spot-route-closed",
                                    "user.request",
                                    request.target())));
        }
    }

    public static final class PlayerFailureHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, FailRequest, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext messageContext, FailRequest request) {
            spot.recorder.record(spot.context().nodeRid().toString(), "failed-" + request.target());
            var held = spot.recorder.heldReply;
            if (held != null) return held;
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "actor-route-unavailable",
                            null,
                            Map.of(
                                    "user.code",
                                    "actor-route-closed",
                                    "user.request",
                                    request.target())));
        }
    }

    public static final class RoomWriteSend implements ZLinkSpotPacketHandler<Room, WriteOneWay> {
        @Override
        public CompletionStage<Void> handle(Room room, WriteOneWay message) {
            if ("pre-gate".equals(message.state()) && room.recorder.holdPreGate != null) {
                room.recorder.record(room.context().nodeRid().toString(), message.state());
                room.recorder.preGateEntered.complete(null);
                return room.recorder.holdPreGate;
            }
            if (!message.state().isEmpty()) {
                room.state = message.state();
            }
            room.recorder.record(room.context().nodeRid().toString(), message.state());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomState implements ZLinkSpotRelocationAdapter<Room> {
        @Override
        public CompletionStage<byte[]> capture(
                Room spot, ZLinkRelocationCancellation cancellation) {
            var gate = spot.recorder.holdCapture;
            if (gate != null && !gate.isDone()) {
                spot.recorder.captureEntered.complete(null);
                return gate.thenApply(ignored -> spot.state.getBytes(StandardCharsets.UTF_8));
            }
            return CompletableFuture.completedFuture(spot.state.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public CompletionStage<Void> restore(
                Room spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            spot.state = new String(state, StandardCharsets.UTF_8);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;
        final Recorder recorder;
        private String state = "";

        public Instance(ZLinkInstanceSpotContext context, Recorder recorder) {
            this.context = context;
            this.recorder = recorder;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(InstanceWrite.class);
            context.handlers().addPacket(InstanceWriteSend.class);
        }
    }

    public static final class InstanceWrite
            implements ZLinkSpotRequestHandler<Instance, Write, Held> {
        @Override
        public CompletionStage<Held> handle(Instance spot, Write request) {
            if (!request.state().isEmpty()) {
                spot.state = request.state();
                spot.recorder.record(spot.context().nodeRid().toString(), request.state());
            }
            return CompletableFuture.completedFuture(
                    new Held(spot.context().nodeRid().toString(), spot.state));
        }
    }

    public static final class InstanceWriteSend
            implements ZLinkSpotPacketHandler<Instance, WriteOneWay> {
        @Override
        public CompletionStage<Void> handle(Instance spot, WriteOneWay message) {
            if (!message.state().isEmpty()) {
                spot.state = message.state();
            }
            spot.recorder.record(spot.context().nodeRid().toString(), message.state());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class InstanceState implements ZLinkSpotRelocationAdapter<Instance> {
        @Override
        public CompletionStage<byte[]> capture(
                Instance spot, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(spot.state.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public CompletionStage<Void> restore(
                Instance spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            spot.state = new String(state, StandardCharsets.UTF_8);
            return CompletableFuture.completedFuture(null);
        }
    }
}
