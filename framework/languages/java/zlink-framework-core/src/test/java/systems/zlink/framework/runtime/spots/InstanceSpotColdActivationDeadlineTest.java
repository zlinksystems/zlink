package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

final class InstanceSpotColdActivationDeadlineTest {
    private static final String MESH = "cold-deadline";
    private static final String TYPE = "room";
    private static final String CONTENT_TYPE = "application/json";
    private static final long INITIAL_MS = 1_000_000L;
    private static final long EXPIRED_DEADLINE_MS = 1_500_000L;
    private static final long AFTER_DEADLINE_MS = 2_000_000L;

    private static AtomicInteger pingCount;
    private static AtomicInteger echoCount;
    private static CompletableFuture<Void> pingArrived;

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void instanceReadyRecovery(boolean removeReservation) throws Exception {
        pingCount = new AtomicInteger();
        echoCount = new AtomicInteger();
        pingArrived = new CompletableFuture<>();
        var clock = new MutableClock(INITIAL_MS);
        var provider = new ZLinkInMemoryLocationRepository();
        var options = options(provider);
        var delegate = new ZLinkProviderLocationRepository(provider);
        var writes = new AtomicInteger();
        var failRead = new AtomicBoolean();
        var delayedWrite =
                new CompletableFuture<Supplier<CompletionStage<ZLinkObjectCommitResult>>>();
        var repository =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("commit")
                                            && writes.incrementAndGet() == 1) {
                                        clock.setMillis(AFTER_DEADLINE_MS);
                                        if (removeReservation) {
                                            var original = (ZLinkObjectReservation) args[0];
                                            return delegate.abort(original, () -> false)
                                                    .thenCompose(
                                                            deleted -> {
                                                                delayedWrite.complete(
                                                                        () ->
                                                                                delegate.commit(
                                                                                        original,
                                                                                        (byte[])
                                                                                                args[
                                                                                                        1],
                                                                                        () ->
                                                                                                false));
                                                                return CompletableFuture
                                                                        .failedFuture(
                                                                                new IllegalStateException(
                                                                                        "commit unavailable"));
                                                            });
                                        }
                                        failRead.set(true);
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException("commit unavailable"));
                                    }
                                    if (method.getName().equals("read")
                                            && failRead.compareAndSet(true, false)) {
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException("read unavailable"));
                                    }
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .spotActivationClock(clock)
                        .hostLocationStore(repository);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, java.time.Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var registrations = new AtomicInteger();
            ZLinkSpotRuntimeTestAccess.beforeInstanceRegistration(
                    spots, registrations::incrementAndGet);
            var meshNode = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
            var descriptor =
                    repository
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .get(0);

            String spotId = "ready-one-way-" + UUID.randomUUID();
            var firstFailure = new CompletableFuture<Throwable>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    false,
                    INITIAL_MS + 5_000L,
                    new Ping("first"),
                    firstFailure);
            if (removeReservation) {
                var old = delayedWrite.get(5, TimeUnit.SECONDS);
                firstFailure.get(5, TimeUnit.SECONDS);
                assertEquals(1, writes.get());
                assertEquals(
                        ZLinkObjectCommitResult.STALE,
                        old.get().toCompletableFuture().get(5, TimeUnit.SECONDS));
                return;
            }
            pingArrived.get(5, TimeUnit.SECONDS);
            pingArrived = new CompletableFuture<>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    false,
                    AFTER_DEADLINE_MS + 5_000L,
                    new Ping("second"),
                    new CompletableFuture<>());
            pingArrived.get(5, TimeUnit.SECONDS);
            assertEquals(2, pingCount.get());
            assertEquals(2, writes.get());
            assertNotSame(
                    systems.zlink.framework.runtime.internal.locations
                            .ZLinkUnconfirmedReservationTracker.NOOP,
                    spots.unconfirmedReservationTracker());
            assertEquals(1, registrations.get());
            assertFalse(failRead.get());
        }
    }

    @Test
    void readyOwnerAcceptsOneWayColdActivationWithExpiredDeadline() throws Exception {
        pingCount = new AtomicInteger();
        echoCount = new AtomicInteger();
        pingArrived = new CompletableFuture<>();
        var clock = new MutableClock(INITIAL_MS);
        var provider = new ZLinkInMemoryLocationRepository();
        var options = options(provider);
        var repository = cancellingRepository(new ZLinkProviderLocationRepository(provider));
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .spotActivationClock(clock)
                        .hostLocationStore(repository);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, java.time.Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var meshNode = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
            var descriptor =
                    repository
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .get(0);

            String spotId = "ready-one-way-" + UUID.randomUUID();
            var firstFailure = new CompletableFuture<Throwable>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    false,
                    INITIAL_MS + 5_000L,
                    new Ping("first"),
                    firstFailure);
            pingArrived.get(5, TimeUnit.SECONDS);
            assertEquals(1, pingCount.get());
            assertFalse(firstFailure.isDone());

            pingArrived = new CompletableFuture<>();
            clock.setMillis(AFTER_DEADLINE_MS);
            var secondFailure = new CompletableFuture<Throwable>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    false,
                    EXPIRED_DEADLINE_MS,
                    new Ping("second"),
                    secondFailure);
            CompletableFuture.anyOf(pingArrived, secondFailure).get(5, TimeUnit.SECONDS);
            assertFalse(
                    secondFailure.isDone(),
                    () ->
                            "Ready owner rejected one-way cold activation with expired deadline: "
                                    + secondFailure.join());
            assertEquals(2, pingCount.get());
        }
    }

    @ParameterizedTest(name = "Location runtime §7.1 case 2 ({index})")
    @CsvSource({"false,room,UNAVAILABLE", "false,another,TYPE_MISMATCH", "true,room,SHUTTING_DOWN"})
    void locationRuntimeSection71Case2(boolean local, String type, ZLinkFrameworkErrorKind expected)
            throws Exception {
        var provider = new ZLinkInMemoryLocationRepository();
        var repository = new ZLinkProviderLocationRepository(provider);
        var clock = new MutableClock(INITIAL_MS);
        try (var owner =
                        ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                                options(provider),
                                new ZLinkJavaBackendAdapterFactory(),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .spotActivationClock(clock)
                                        .hostLocationStore(repository));
                var peer =
                        ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                                options(provider),
                                new ZLinkJavaBackendAdapterFactory(),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                new ZLinkFrameworkRuntimeTestAccess.Construction()
                                        .spotActivationClock(clock)
                                        .hostLocationStore(repository))) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(owner, java.time.Duration.ofSeconds(5));
            ZLinkFrameworkRuntimeTestAccess.awaitServing(peer, java.time.Duration.ofSeconds(5));
            var source = ZLinkFrameworkRuntimeTestAccess.spots(owner);
            var target = local ? source : ZLinkFrameworkRuntimeTestAccess.spots(peer);
            var first = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(source).get(MESH);
            var second = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(target).get(MESH);
            var id = "section-71-" + UUID.randomUUID();
            var initial =
                    new ZLinkInstanceActivationRequest(
                            id,
                            TYPE,
                            MESH,
                            first.routingId(),
                            first.lifecycleGeneration(),
                            true,
                            EXPIRED_DEADLINE_MS);
            ZLinkSpotRuntimeTestAccess.reserveInstanceSpotTarget(source, initial)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var key = ZLinkAuthorityKeyCodec.spot(id);
            var before =
                    (ZLinkAuthoritySnapshot)
                            repository
                                    .read(key, () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
            assertTrue(before.pendingCreation().isPresent());
            target.sealAdmissionsForShutdown();
            var next =
                    new ZLinkInstanceActivationRequest(
                            id,
                            type,
                            MESH,
                            second.routingId(),
                            second.lifecycleGeneration(),
                            true,
                            EXPIRED_DEADLINE_MS);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    ZLinkSpotRuntimeTestAccess.reserveInstanceSpotTarget(
                                                    target, next)
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS));
            assertEquals(
                    expected,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            var after =
                    (ZLinkAuthoritySnapshot)
                            repository
                                    .read(key, () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
            assertEquals(before.storeVersion(), after.storeVersion());
        }
    }

    @ParameterizedTest(name = "Location runtime §7.1 ({index})")
    @ValueSource(booleans = {false, true})
    void locationRuntimeSection71(boolean afterAdmission) throws Exception {
        pingCount = new AtomicInteger();
        echoCount = new AtomicInteger();
        pingArrived = new CompletableFuture<>();
        var clock = new MutableClock(INITIAL_MS);
        var provider = new ZLinkInMemoryLocationRepository();
        var options = options(provider);
        String spotId = "section-71-" + UUID.randomUUID();
        var key = ZLinkAuthorityKeyCodec.spot(spotId);
        var entered = new CompletableFuture<Void>();
        var reading = new AtomicBoolean();
        var release = new CompletableFuture<Void>();
        var reserves = new AtomicInteger();
        var delegate = new ZLinkProviderLocationRepository(provider);
        var repository =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("reserve"))
                                        reserves.incrementAndGet();
                                    try {
                                        var answer = method.invoke(delegate, args);
                                        boolean authority =
                                                method.getName().equals("read")
                                                        && key.equals(args[0]);
                                        if (authority) reading.set(true);
                                        if (afterAdmission
                                                ? method.getName().equals("listMeshNodes")
                                                        && reading.get()
                                                : authority) {
                                            entered.complete(null);
                                            return release.thenCompose(
                                                    ignored -> (CompletionStage<?>) answer);
                                        }
                                        return answer;
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .spotActivationClock(clock)
                        .hostLocationStore(repository);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, java.time.Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var meshNode = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
            var descriptor =
                    repository
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .get(0);

            var first = new CompletableFuture<Throwable>();
            var second = new CompletableFuture<Throwable>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    true,
                    EXPIRED_DEADLINE_MS,
                    new Echo("a"),
                    first);
            entered.get(5, TimeUnit.SECONDS);
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    true,
                    EXPIRED_DEADLINE_MS,
                    new Echo("b"),
                    second);
            spots.sealAdmissionsForShutdown();
            release.complete(null);
            meshNode.spotNode()
                    .instanceActivationTerminals()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(0, reserves.get());
            for (var reply : List.of(first, second)) {
                var cause = unwrap(reply.get(5, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(ZLinkFrameworkException.class, cause).kind());
                assertEquals(
                        zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode
                                .FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                        systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                                .outgoingCode(cause));
            }
            assertEquals(0, echoCount.get());
            assertFalse(ZLinkSpotRuntimeTestAccess.hasLocalSpot(spots, spotId));
            assertEquals(0, spots.activationAdmission(MESH).snapshot().active());
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    repository
                            .read(key, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
        } finally {
            release.complete(null);
        }
    }

    @Test
    void coldOwnerRejectsOneWayActivationWithExpiredDeadline() throws Exception {
        pingCount = new AtomicInteger();
        echoCount = new AtomicInteger();
        pingArrived = new CompletableFuture<>();
        var clock = new MutableClock(AFTER_DEADLINE_MS);
        var provider = new ZLinkInMemoryLocationRepository();
        var options = options(provider);
        var repository = cancellingRepository(new ZLinkProviderLocationRepository(provider));
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .spotActivationClock(clock)
                        .hostLocationStore(repository);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, java.time.Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var meshNode = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
            var descriptor =
                    repository
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .get(0);

            String spotId = "cold-one-way-" + UUID.randomUUID();
            var failure = new CompletableFuture<Throwable>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    false,
                    EXPIRED_DEADLINE_MS,
                    new Ping("cold"),
                    failure);
            Throwable cause = unwrap(failure.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, cause).kind());
            assertEquals(0, pingCount.get());
        }
    }

    @Test
    void readyOwnerRejectsRequestWithExpiredDeadline() throws Exception {
        pingCount = new AtomicInteger();
        echoCount = new AtomicInteger();
        pingArrived = new CompletableFuture<>();
        var clock = new MutableClock(INITIAL_MS);
        var provider = new ZLinkInMemoryLocationRepository();
        var options = options(provider);
        var repository = cancellingRepository(new ZLinkProviderLocationRepository(provider));
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .spotActivationClock(clock)
                        .hostLocationStore(repository);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, java.time.Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var meshNode = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
            var descriptor =
                    repository
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .get(0);

            String spotId = "ready-request-" + UUID.randomUUID();
            var firstFailure = new CompletableFuture<Throwable>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    false,
                    INITIAL_MS + 5_000L,
                    new Ping("warm"),
                    firstFailure);
            pingArrived.get(5, TimeUnit.SECONDS);
            assertEquals(1, pingCount.get());

            clock.setMillis(AFTER_DEADLINE_MS);
            var requestFailure = new CompletableFuture<Throwable>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    true,
                    EXPIRED_DEADLINE_MS,
                    new Echo("expired"),
                    requestFailure);
            Throwable cause = unwrap(requestFailure.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, cause).kind());
            assertEquals(0, echoCount.get());
        }
    }

    @Test
    void readyOwnerRejectsRequestWithExpiredDeadlineOnActivationEntry() throws Exception {
        pingCount = new AtomicInteger();
        echoCount = new AtomicInteger();
        pingArrived = new CompletableFuture<>();
        var clock = new MutableClock(INITIAL_MS);
        var provider = new ZLinkInMemoryLocationRepository();
        var options = options(provider);
        var repository = cancellingRepository(new ZLinkProviderLocationRepository(provider));
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .spotActivationClock(clock)
                        .hostLocationStore(repository);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, java.time.Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var meshNode = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
            var descriptor =
                    repository
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .get(0);

            String spotId = "ready-entry-request-" + UUID.randomUUID();
            var serializer = new ZLinkJsonMessageSerializer();
            var envelopeHeader =
                    ZLinkChannelEnvelope.encodeHeaderBytes(
                            new ZLinkChannelEnvelope.Header(
                                    ZLinkChannelEnvelope.KIND_REQUEST,
                                    "",
                                    Echo.class.getSimpleName(),
                                    CONTENT_TYPE,
                                    "corr-ready-entry",
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    Map.of(),
                                    null,
                                    null));
            var application =
                    ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(
                            List.of(
                                    Message.from(envelopeHeader),
                                    serializer.serializeOwned(new Echo("expired-entry"))));
            var envelope =
                    new ZLinkInstanceActivationRequest(
                            spotId,
                            TYPE,
                            MESH,
                            descriptor.rid(),
                            descriptor.lifecycleGeneration(),
                            true,
                            EXPIRED_DEADLINE_MS);
            // Reserve while the deadline is still in the future, then commit READY in the store
            // without registering a local activation so activation hits
            // activateInstanceSpotTarget on the READY && ACTIVE owner branch.
            ZLinkSpotRuntimeTestAccess.reserveInstanceSpotTarget(spots, envelope)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            String key = ZLinkAuthorityKeyCodec.spot(spotId);
            var pendingSnapshot =
                    (ZLinkAuthoritySnapshot)
                            repository
                                    .read(key, () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
            var pending = pendingSnapshot.pendingCreation().orElseThrow();
            var reservation =
                    new ZLinkObjectReservation(
                            key,
                            pendingSnapshot.storeVersion(),
                            pendingSnapshot.objectGeneration(),
                            pendingSnapshot.authorityOwnerGeneration(),
                            pending.reservationId(),
                            pendingSnapshot.allocation().descriptor(),
                            pendingSnapshot.allocation().descriptorLifecycleGeneration(),
                            new ZLinkLocationOwnerToken(
                                    pendingSnapshot.ownerId(),
                                    pendingSnapshot.ownerLeaseGeneration()));
            var codec = new ZLinkServiceAuthorityPayloadCodec();
            byte[] readyPayload =
                    codec.encodeInstance(
                            ZLinkServiceAuthorityPayloadCodec.State.READY,
                            TYPE,
                            spotId,
                            pendingSnapshot.ownerId(),
                            pendingSnapshot.ownerLeaseGeneration(),
                            MESH,
                            descriptor.rid(),
                            descriptor.lifecycleGeneration());
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(reservation, readyPayload, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            var readySnapshot =
                    (ZLinkAuthoritySnapshot)
                            repository
                                    .read(key, () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
            var readyRoute =
                    new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                            descriptor.rid(),
                            descriptor.lifecycleGeneration(),
                            spotId,
                            readySnapshot.objectGeneration(),
                            readySnapshot.ownerId(),
                            readySnapshot.authorityOwnerGeneration(),
                            readySnapshot.ownerLeaseGeneration(),
                            readySnapshot.storeVersion());

            clock.setMillis(AFTER_DEADLINE_MS);
            var stage =
                    ZLinkJavaRawMeshNodeTestAccess.activateReservedInstanceSpot(
                            meshNode, readyRoute, TYPE, EXPIRED_DEADLINE_MS);
            Throwable failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> stage.toCompletableFuture().get(5, TimeUnit.SECONDS));
            Throwable cause = unwrap(failure.getCause());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, cause).kind());
            assertEquals(0, echoCount.get());
        }
    }

    private static DefaultZLinkFrameworkOptions options(ZLinkInMemoryLocationRepository provider) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(provider);
        options.addRouteMesh(MESH)
                .listen("inproc://cold-deadline-" + UUID.randomUUID())
                .objects()
                .server()
                .addInstanceSpotFactory(
                        TYPE, DeadlineInstance.class, factory -> factory.disableRelocation());
        return options;
    }

    private static ZLinkLocationRepository cancellingRepository(ZLinkLocationRepository delegate) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> {
                            if (args != null) {
                                for (Object arg : args) {
                                    if (arg instanceof ZLinkStoreCancellation cancellation
                                            && cancellation.isCancellationRequested()) {
                                        return CompletableFuture.failedFuture(
                                                new CancellationException(
                                                        method.getName() + " cancelled"));
                                    }
                                }
                            }
                            try {
                                return method.invoke(delegate, args);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    @Test
    void initialRequestsShareTheChannelErrorAndEndBeforeRecovery() throws Exception {
        pingCount = new AtomicInteger();
        echoCount = new AtomicInteger();
        pingArrived = new CompletableFuture<>();
        var clock = new MutableClock(INITIAL_MS);
        var provider = new ZLinkInMemoryLocationRepository();
        var options = options(provider);
        String spotId = "section-71-" + UUID.randomUUID();
        var key = ZLinkAuthorityKeyCodec.spot(spotId);
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<ZLinkAuthorityMissing>();
        var reads = new AtomicInteger();
        var delegate = new ZLinkProviderLocationRepository(provider);
        var repository =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("read")
                                            && key.equals(args[0])
                                            && reads.incrementAndGet() == 1) {
                                        entered.complete(null);
                                        return release;
                                    }
                                    return method.invoke(delegate, args);
                                });
        var construction =
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .spotActivationClock(clock)
                        .hostLocationStore(repository);
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        construction)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, java.time.Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var meshNode = ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
            var descriptor =
                    repository
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .get(0);

            var first = new CompletableFuture<ZLinkFrameworkErrorKind>();
            var second = new CompletableFuture<ZLinkFrameworkErrorKind>();
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    true,
                    EXPIRED_DEADLINE_MS,
                    new Echo("a"),
                    first::completeExceptionally,
                    first);
            entered.get(5, TimeUnit.SECONDS);
            enqueueCold(
                    meshNode,
                    descriptor.rid(),
                    descriptor.lifecycleGeneration(),
                    spotId,
                    true,
                    EXPIRED_DEADLINE_MS,
                    new Echo("b"),
                    second::completeExceptionally,
                    second);
            release.completeExceptionally(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE, "store unavailable"));
            for (var reply : List.of(first, second)) {
                assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, reply.get(5, TimeUnit.SECONDS));
            }
            assertEquals(1, reads.get());
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    repository
                            .read(key, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            meshNode.spotNode()
                    .instanceActivationTerminals()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(0, echoCount.get());
            assertFalse(ZLinkSpotRuntimeTestAccess.hasLocalSpot(spots, spotId));
        } finally {
            release.cancel(false);
        }
    }

    private static void enqueueCold(
            systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode meshNode,
            RoutingId targetRid,
            long targetGeneration,
            String spotId,
            boolean request,
            long deadlineUnixMs,
            Object payload,
            CompletableFuture<Throwable> failure)
            throws ExecutionException, InterruptedException {
        enqueueCold(
                meshNode,
                targetRid,
                targetGeneration,
                spotId,
                request,
                deadlineUnixMs,
                payload,
                failure::complete,
                null);
    }

    private static void enqueueCold(
            systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode meshNode,
            RoutingId targetRid,
            long targetGeneration,
            String spotId,
            boolean request,
            long deadlineUnixMs,
            Object payload,
            java.util.function.Consumer<Throwable> failure,
            CompletableFuture<ZLinkFrameworkErrorKind> result)
            throws ExecutionException, InterruptedException {
        var serializer = new ZLinkJsonMessageSerializer();
        var header =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                                targetRid,
                                targetGeneration,
                                spotId,
                                MESH,
                                TYPE,
                                "1",
                                deadlineUnixMs),
                        true,
                        1,
                        RoutingId.from("source"),
                        null,
                        request,
                        1,
                        System.nanoTime(),
                        request ? 1L : null);
        var envelopeHeader =
                ZLinkChannelEnvelope.encodeHeaderBytes(
                        new ZLinkChannelEnvelope.Header(
                                request
                                        ? ZLinkChannelEnvelope.KIND_REQUEST
                                        : ZLinkChannelEnvelope.KIND_COMMAND,
                                "",
                                payload.getClass().getSimpleName(),
                                CONTENT_TYPE,
                                request ? "corr-1" : null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null));
        boolean enqueued =
                ZLinkJavaRawMeshNodeTestAccess.enqueueRemoteInstanceSpot(
                        meshNode,
                        RoutingId.from("source"),
                        header,
                        MetadataFrame.getDefaultInstance(),
                        List.of(Message.from(envelopeHeader), serializer.serializeOwned(payload)),
                        CONTENT_TYPE,
                        reply -> {
                            try {
                                if (result != null)
                                    result.complete(ZLinkFrameworkErrorReply.kind(reply));
                            } finally {
                                reply.forEach(Message::close);
                            }
                        },
                        failure);
        assertTrue(enqueued);
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static final class MutableClock extends Clock {
        private final AtomicLong millis;

        MutableClock(long initialMillis) {
            this.millis = new AtomicLong(initialMillis);
        }

        void setMillis(long value) {
            millis.set(value);
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis.get());
        }

        @Override
        public long millis() {
            return millis.get();
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(instant(), zone);
        }
    }

    public record Ping(String value) {}

    public record Echo(String value) {}

    public static final class DeadlineInstance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public DeadlineInstance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(PingHandler.class);
            context.handlers().addPacket(EchoHandler.class);
        }
    }

    public static final class PingHandler
            implements ZLinkSpotPacketHandler<DeadlineInstance, Ping> {
        @Override
        public CompletionStage<Void> handle(DeadlineInstance spot, Ping message) {
            pingCount.incrementAndGet();
            pingArrived.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EchoHandler
            implements ZLinkSpotRequestHandler<DeadlineInstance, Echo, Echo> {
        @Override
        public CompletionStage<Echo> handle(DeadlineInstance spot, Echo message) {
            echoCount.incrementAndGet();
            return CompletableFuture.completedFuture(message);
        }
    }
}
