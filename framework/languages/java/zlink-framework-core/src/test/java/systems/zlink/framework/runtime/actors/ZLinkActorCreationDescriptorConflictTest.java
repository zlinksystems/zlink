package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotCreateState;
import systems.zlink.framework.testsupport.CommonPoolOccupation;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkActorCreationDescriptorConflictTest {
    private static final AtomicInteger FACTORY_CALLS = new AtomicInteger();
    private static final AtomicBoolean CREATE_CANCELS = new AtomicBoolean();
    private static final AtomicReference<HeldCallback> HELD_CALLBACK = new AtomicReference<>();
    private static final AtomicBoolean SPOT_REJECTS = new AtomicBoolean();
    private static final AtomicBoolean CREATE_THROWS = new AtomicBoolean();
    private static final AtomicInteger CALLBACK_CALLS = new AtomicInteger();

    @Test
    void creationConflictDelayCompletesWhileCommonPoolIsOccupied() throws Exception {
        try (var ignored = new CommonPoolOccupation()) {
            ZLinkActorCreationCoordinator.awaitConflict()
                    .toCompletableFuture()
                    .get(250, TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void creationConflictDelayCompletesWhileCommonPoolTimerIsOccupied() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var applicationDeadline = new CompletableFuture<Void>();
        applicationDeadline.whenComplete(
                (value, failure) -> {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
        applicationDeadline.orTimeout(0, TimeUnit.NANOSECONDS);
        try {
            assertTrue(
                    entered.await(5, TimeUnit.SECONDS), "Application timeout callback must enter");
            ZLinkActorCreationCoordinator.awaitConflict()
                    .toCompletableFuture()
                    .get(250, TimeUnit.MILLISECONDS);
        } finally {
            release.countDown();
        }
    }

    @Test
    void sameLifecycleDescriptorRepublishRebuildsQualifiedConflictWithoutRepeatingFactory()
            throws Exception {
        FACTORY_CALLS.set(0);
        CALLBACK_CALLS.set(0);
        var store = new DescriptorRepublishStore();
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        var node = options.addRouteMesh("1304-java");
        node.listen("inproc://1304-java-" + System.nanoTime())
                .setRoutingId(RoutingId.from("1304-java"));
        var objects = node.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "1304-player", Player.class, Factory.class, factory -> factory.disableRelocation());
        try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    runtime.actorManager()
                            .create("1432-player", "1304-player")
                            .submit()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS));
            assertEquals(1, FACTORY_CALLS.get());
            assertEquals(1, CALLBACK_CALLS.get());
            assertEquals(1, store.conflicts.get());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = InvalidRequest.class,
            names = "STORE_FAILURE",
            mode = EnumSource.Mode.EXCLUDE)
    void actorDoesNotRunFactoryForInvalidCreationRequest(InvalidRequest invalid) throws Exception {
        invalidCreationRequestFails(invalid, true);
    }

    @ParameterizedTest
    @EnumSource(
            value = InvalidRequest.class,
            names = "STORE_FAILURE",
            mode = EnumSource.Mode.EXCLUDE)
    void userSpotDoesNotRunFactoryForInvalidCreationRequest(InvalidRequest invalid)
            throws Exception {
        invalidCreationRequestFails(invalid, false);
    }

    private static void invalidCreationRequestFails(InvalidRequest invalid, boolean actor)
            throws Exception {
        FACTORY_CALLS.set(0);
        var store = new InvalidRequestStore(invalid);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        var rid = RoutingId.from("invalid-request");
        var mesh = options.addRouteMesh("invalid-request");
        mesh.listen("inproc://invalid-request-" + System.nanoTime()).setRoutingId(rid);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var result =
                    actor
                            ? runtime.actorManager().create("player-1", "player").submit()
                            : runtime.spotManager().create("room").submit();
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> result.toCompletableFuture().get(10, TimeUnit.SECONDS));
            assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(0, FACTORY_CALLS.get());
            assertEquals(1, store.invalidations.get());

            var terminals = store.records("creation-terminal\0");
            assertEquals(1, terminals.size());
            var terminal =
                    new ZLinkServiceM6BWireCodec()
                            .decodeCreationOperationTerminal(
                                    terminals.getFirst().value().bytes(), "invalid-request", rid);
            assertEquals(RequestResult.INTERNAL_ERROR.value(), terminal.terminalResult());
            assertEquals(
                    actor
                            ? FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE
                            : FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE,
                    terminal.failureCode());
            assertNull(terminal.creation());
            assertNull(terminal.applicationPayload());
            assertEquals(0, store.records("creation-request\0").size());
        }
    }

    // PM decision 12-11 #19-3 (location runtime §7 Exception row): a create callback that throws
    // records one typed Failed terminal with the Actor / User Spot create-failed classification.
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void throwingCreateCallbackRecordsOneTypedFailedTerminal(boolean actor) throws Exception {
        FACTORY_CALLS.set(0);
        CREATE_THROWS.set(true);
        var store = new InvalidRequestStore(null);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        var rid = RoutingId.from("throwing-create");
        var mesh = options.addRouteMesh("throwing-create");
        mesh.listen("inproc://throwing-create-" + System.nanoTime()).setRoutingId(rid);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var result =
                    actor
                            ? runtime.actorManager().create("player-1", "player").submit()
                            : runtime.spotManager().create("room").submit();
            assertThrows(
                    ExecutionException.class,
                    () -> result.toCompletableFuture().get(10, TimeUnit.SECONDS));

            var terminals = store.records("creation-terminal\0");
            assertEquals(1, terminals.size());
            var terminal =
                    new ZLinkServiceM6BWireCodec()
                            .decodeCreationOperationTerminal(
                                    terminals.getFirst().value().bytes(), "throwing-create", rid);
            assertEquals(RequestResult.INTERNAL_ERROR.value(), terminal.terminalResult());
            assertEquals(
                    actor
                            ? FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE
                            : FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE,
                    terminal.failureCode());
            assertEquals(0, store.records("creation-request\0").size());
        } finally {
            CREATE_THROWS.set(false);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void cancelledCreateCallbackReleasesReservationWithoutTerminal(boolean actor) throws Exception {
        CREATE_CANCELS.set(true);
        var store = new InvalidRequestStore(null);
        try (var runtime = startCreationRuntime(store)) {
            var result =
                    actor
                            ? runtime.actorManager().create("player-1", "player").submit()
                            : runtime.spotManager().create("room").submit();
            assertThrows(
                    ExecutionException.class,
                    () -> result.toCompletableFuture().get(10, TimeUnit.SECONDS));
            assertEquals(0, store.records("authority\0").size());
            assertEquals(0, store.records("creation-request\0").size());
            assertEquals(0, store.records("creation-terminal\0").size());
        } finally {
            CREATE_CANCELS.set(false);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void creationRequestStoreFailureAbortsWithoutAnApplicationTerminal(boolean actor)
            throws Exception {
        FACTORY_CALLS.set(0);
        var store = new InvalidRequestStore(InvalidRequest.STORE_FAILURE);
        try (var runtime = startCreationRuntime(store)) {
            var result =
                    actor
                            ? runtime.actorManager().create("player-1", "player").submit()
                            : runtime.spotManager().create("room").submit();
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> result.toCompletableFuture().get(10, TimeUnit.SECONDS));
            assertEquals(0, store.records("authority\0").size());
            assertEquals(0, store.records("creation-request\0").size());
            assertEquals(0, store.records("creation-terminal\0").size());
            assertEquals(0, FACTORY_CALLS.get());
            assertEquals(
                    ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(
                    FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                    ZLinkRequestFailureMapping.outgoing(failure.getCause())[1]);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void deadlineDuringCreateCallbackAbortsBeforeTheCallbackReturns(boolean actor)
            throws Exception {
        var held = new HeldCallback();
        var store = new InvalidRequestStore(null);
        try (var runtime = startCreationRuntime(store)) {
            runtime.spotManager()
                    .create("room")
                    .submit()
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            var originalAuthorities =
                    store.records("authority\0").stream().map(ZLinkStoreScanItem::key).toList();
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var originalSpotIds = spots.activeUserSpotIds();
            HELD_CALLBACK.set(held);
            try {
                Duration timeout = Duration.ofSeconds(2);
                var result =
                        actor
                                ? runtime.actorManager()
                                        .create("player-1", "player")
                                        .timeout(timeout)
                                        .submit()
                                : runtime.spotManager().create("room").timeout(timeout).submit();
                result.whenComplete(
                        (created, error) -> {
                            if (error != null) held.entered().completeExceptionally(error);
                        });
                held.entered().get(5, TimeUnit.SECONDS);
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> result.toCompletableFuture().get(10, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
                store.reservationDeleted.get(5, TimeUnit.SECONDS);
                assertEquals(
                        originalAuthorities,
                        store.records("authority\0").stream()
                                .map(ZLinkStoreScanItem::key)
                                .toList());
                assertEquals(0, store.records("creation-request\0").size());
                assertEquals(0, store.records("creation-terminal\0").size());
            } finally {
                held.release().complete(null);
            }
            if (actor) {
                var actors = ZLinkFrameworkRuntimeTestAccess.actors(runtime);
                assertTrue(
                        actors.localActorAsync("player-1")
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .isEmpty());
                assertNull(spots.primaryNode().actorLookup("player-1"));
            }
            assertEquals(originalSpotIds, spots.activeUserSpotIds());
            assertEquals(
                    originalAuthorities,
                    store.records("authority\0").stream().map(ZLinkStoreScanItem::key).toList());
            assertEquals(0, store.records("creation-request\0").size());
            assertEquals(0, store.records("creation-terminal\0").size());
        } finally {
            HELD_CALLBACK.set(null);
        }
    }

    private record HeldCallback(CompletableFuture<Void> entered, CompletableFuture<Void> release) {
        HeldCallback() {
            this(new CompletableFuture<>(), new CompletableFuture<>());
        }
    }

    @Test
    void rejectedUserSpotRecordsAnApplicationTerminal() throws Exception {
        SPOT_REJECTS.set(true);
        var store = new InvalidRequestStore(null);
        try (var runtime = startCreationRuntime(store)) {
            var result =
                    runtime.spotManager()
                            .create("room")
                            .submit()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertEquals(ZLinkSpotCreateState.REJECTED, result.state());
            assertEquals("denied", result.reply().decode(String.class));
            assertEquals(0, store.records("authority\0").size());
            assertEquals(0, store.records("creation-request\0").size());
            var terminals = store.records("creation-terminal\0");
            assertEquals(1, terminals.size());
            var terminal =
                    new ZLinkServiceM6BWireCodec()
                            .decodeCreationOperationTerminal(
                                    terminals.getFirst().value().bytes(),
                                    "creation-results",
                                    RoutingId.from("creation-results"));
            assertEquals(RequestResult.OK.value(), terminal.terminalResult());
            assertEquals(0, terminal.failureCode());
            assertEquals(
                    ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                    terminal.creation().result());
        } finally {
            SPOT_REJECTS.set(false);
        }
    }

    private static ZLinkFrameworkRuntime startCreationRuntime(InvalidRequestStore store)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        var mesh = options.addRouteMesh("creation-results");
        mesh.listen("inproc://creation-results-" + System.nanoTime())
                .setRoutingId(RoutingId.from("creation-results"));
        var objects = mesh.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        var runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
        try {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            return runtime;
        } catch (Exception failure) {
            runtime.close();
            throw failure;
        }
    }

    private enum InvalidRequest {
        MISSING,
        SIZE,
        SHA256,
        REFERENCE,
        ENVELOPE,
        STORE_FAILURE
    }

    private static final class InvalidRequestStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationStore();
        private final InvalidRequest invalid;
        private final CompletableFuture<Void> reservationDeleted = new CompletableFuture<>();
        private final AtomicInteger invalidations = new AtomicInteger();

        InvalidRequestStore(InvalidRequest invalid) {
            this.invalid = invalid;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (invalid == InvalidRequest.STORE_FAILURE
                    && key.value().startsWith("creation-request\0")) {
                return CompletableFuture.failedFuture(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                                "Creation request store read failed"));
            }
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (invalid == null || invalid == InvalidRequest.STORE_FAILURE) {
                return inner.write(request, cancellation)
                        .thenApply(
                                result -> {
                                    if (result instanceof ZLinkStoreWriteApplied
                                            && request.mutations().stream()
                                                    .anyMatch(
                                                            mutation ->
                                                                    mutation
                                                                                    instanceof
                                                                                    ZLinkStoreDelete
                                                                            && mutation.key()
                                                                                    .value()
                                                                                    .startsWith(
                                                                                            "authority\0"))) {
                                        reservationDeleted.complete(null);
                                    }
                                    return result;
                                });
            }
            var requestRecord =
                    request.mutations().stream()
                            .filter(ZLinkStorePut.class::isInstance)
                            .filter(
                                    mutation ->
                                            mutation.key().value().startsWith("creation-request\0"))
                            .findFirst()
                            .orElse(null);
            if (requestRecord == null) {
                return inner.write(request, cancellation);
            }

            var mutations = new ArrayList<>(request.mutations());
            if (invalid == InvalidRequest.MISSING) {
                mutations.remove(requestRecord);
            } else {
                if (invalid == InvalidRequest.ENVELOPE) {
                    var put = (ZLinkStorePut) requestRecord;
                    mutations.set(
                            mutations.indexOf(put),
                            new ZLinkStorePut(put.key(), new byte[] {0}, put.retention()));
                }
                for (int index = 0; index < mutations.size(); index++) {
                    if (mutations.get(index) instanceof ZLinkStorePut authority
                            && authority.key().value().startsWith("authority\0")) {
                        mutations.set(index, corruptMetadata(authority));
                        break;
                    }
                }
            }
            return inner.write(
                            new ZLinkStoreWriteRequest(request.conditions(), mutations),
                            cancellation)
                    .thenApply(
                            result -> {
                                assertInstanceOf(ZLinkStoreWriteApplied.class, result);
                                invalidations.incrementAndGet();
                                return result;
                            });
        }

        private ZLinkStorePut corruptMetadata(ZLinkStorePut authority) {
            // Keep the application envelope valid and leave the other integrity check satisfied.
            var mapper = new ObjectMapper();
            try {
                var record = (ObjectNode) mapper.readTree(authority.bytes());
                var pending = (ObjectNode) record.path("pendingCreation");
                if (invalid == InvalidRequest.SIZE) {
                    pending.put(
                            "requestEncodedSize", pending.path("requestEncodedSize").asInt() + 1);
                } else if (invalid == InvalidRequest.REFERENCE) {
                    pending.put("requestContentReference", "invalid-reference");
                } else if (invalid == InvalidRequest.ENVELOPE) {
                    pending.put("requestEncodedSize", 1);
                    pending.put(
                            "requestSha256",
                            HexFormat.of()
                                    .formatHex(
                                            MessageDigest.getInstance("SHA-256")
                                                    .digest(new byte[] {0})));
                } else {
                    String digest = pending.path("requestSha256").asText();
                    pending.put(
                            "requestSha256",
                            (digest.charAt(0) == '0' ? "1" : "0") + digest.substring(1));
                }
                return new ZLinkStorePut(
                        authority.key(), mapper.writeValueAsBytes(record), authority.retention());
            } catch (IOException | NoSuchAlgorithmException failure) {
                throw new AssertionError(failure);
            }
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }

        List<ZLinkStoreScanItem> records(String prefix) throws Exception {
            return assertInstanceOf(
                            ZLinkStoreScanPageResult.class,
                            scan(new ZLinkStoreScanRequest(prefix, null, 10), () -> false)
                                    .toCompletableFuture()
                                    .get())
                    .value()
                    .items();
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<ZLinkActor> {
        public Room {
            FACTORY_CALLS.incrementAndGet();
            if (CREATE_THROWS.get()) throw new IllegalStateException("create callback failed");
        }

        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            var held = HELD_CALLBACK.get();
            if (held != null) {
                held.entered().complete(null);
                return held.release().thenApply(ignored -> ZLinkSpotCreateResponse.accept());
            }
            if (CREATE_CANCELS.get()) {
                return CompletableFuture.failedFuture(
                        new java.util.concurrent.CancellationException());
            }
            return CompletableFuture.completedFuture(
                    SPOT_REJECTS.get()
                            ? ZLinkSpotCreateResponse.reject("denied")
                            : ZLinkSpotCreateResponse.accept());
        }

        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class DescriptorRepublishStore implements ZLinkLocationStore {
        private static final String CREATION_TERMINAL_PREFIX = "creation-terminal\0";
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationStore();
        private final AtomicInteger conflicts = new AtomicInteger();
        private final AtomicBoolean republished = new AtomicBoolean();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean ready =
                    request.mutations().stream()
                                    .anyMatch(
                                            mutation ->
                                                    mutation instanceof ZLinkStorePut put
                                                            && put.key()
                                                                    .value()
                                                                    .startsWith(
                                                                            CREATION_TERMINAL_PREFIX))
                            && request.mutations().stream()
                                    .noneMatch(
                                            mutation ->
                                                    mutation instanceof ZLinkStoreDelete delete
                                                            && delete.key()
                                                                    .value()
                                                                    .startsWith("authority\0"));
            if (ready && republished.compareAndSet(false, true)) {
                var descriptorCondition =
                        request.conditions().stream()
                                .filter(ZLinkStoreVersionCondition.class::isInstance)
                                .map(ZLinkStoreVersionCondition.class::cast)
                                .filter(
                                        condition ->
                                                condition.key().value().startsWith("mesh-node\0"))
                                .findFirst()
                                .orElseThrow();
                return inner.read(descriptorCondition.key(), cancellation)
                        .thenCompose(
                                read -> {
                                    var found = (ZLinkStoreReadFound) read;
                                    return inner.write(
                                                    new ZLinkStoreWriteRequest(
                                                            List.of(),
                                                            List.of(
                                                                    new ZLinkStorePut(
                                                                            descriptorCondition
                                                                                    .key(),
                                                                            found.value().bytes(),
                                                                            null))),
                                                    cancellation)
                                            .thenCompose(ignored -> apply(request, cancellation));
                                });
            }
            return apply(request, cancellation);
        }

        private CompletionStage<ZLinkStoreWriteResult> apply(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return inner.write(request, cancellation)
                    .thenApply(
                            result -> {
                                if (result instanceof ZLinkStoreWriteConflict) {
                                    conflicts.incrementAndGet();
                                }
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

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

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            FACTORY_CALLS.incrementAndGet();
            if (CREATE_THROWS.get()) throw new IllegalStateException("create callback failed");
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Player actor, ZLinkMessage request) {
            CALLBACK_CALLS.incrementAndGet();
            var held = HELD_CALLBACK.get();
            if (held != null) {
                held.entered().complete(null);
                return held.release().thenApply(ignored -> ZLinkActorCreateResponse.accept());
            }
            if (CREATE_CANCELS.get()) {
                return CompletableFuture.failedFuture(
                        new java.util.concurrent.CancellationException());
            }
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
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
}
