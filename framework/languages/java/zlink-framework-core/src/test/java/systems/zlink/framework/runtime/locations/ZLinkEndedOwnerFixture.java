package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.configuration.ZLinkMeshNodeBuilder;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Hosts, a Location Store and stored first messages for the release of an ended owner's record
 * (location runtime §6.1). The Store clock ends leases and {@link #endReleaseWait} ends the wait.
 */
public final class ZLinkEndedOwnerFixture {
    public static final String MESH = "mesh";
    public static final String TYPE = "room";
    public static final String ACTOR_TYPE = "player";
    private static final Duration MARGIN = Duration.ofNanos(1);
    private static final int WAIT_SECONDS = 10;

    private final AtomicLong monotonicNanos = new AtomicLong();
    private final StoreClock clock = new StoreClock();
    public final FaultyStore store = new FaultyStore(clock);
    public final StoredMessages messages = new StoredMessages();
    private final ZLinkLocationRepository repository = repository();
    private Duration pollingInterval;

    /** A host that starts after this keeps an owner lease that it read for the whole test. */
    public void keepObservedLeases() {
        pollingInterval = Duration.ofMinutes(10);
    }

    private ZLinkLocationRepository repository() {
        return new ZLinkProviderLocationRepository(store, monotonicNanos::get, MARGIN);
    }

    /** Leaves the Ready record of a host that ended; {@code message} was its unfinished first. */
    public ZLinkAuthoritySnapshot ended(
            ZLinkPlacementObjectKind kind, String id, RoutingId rid, Optional<String> message) {
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                join(repository.claimOwnerLease("ended", Duration.ofMinutes(5))))
                        .token();
        boolean actor = kind == ZLinkPlacementObjectKind.ACTOR;
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        MESH,
                        rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7100",
                        Map.of(),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        kind,
                                        actor ? ACTOR_TYPE : TYPE,
                                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                                        false,
                                        actor ? 0 : 1)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("ended-entry-00000000-0000-4000-8000-000000000001"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 1),
                                new ZLinkCapacityUsage(0, 0, 1),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        clock.instant());
        // A fixed RID is claimed after its own wait (MeshNode §3.3).
        assertThrows(Exception.class, () -> join(claim(descriptor)));
        endReleaseWait();
        assertEquals(ZLinkLocationWriteStatus.STORED, join(claim(descriptor)).status());
        String key = actor ? ZLinkAuthorityKeyCodec.actor(id) : ZLinkAuthorityKeyCodec.spot(id);
        boolean instance = kind == ZLinkPlacementObjectKind.INSTANCE_SPOT;
        message.ifPresent(
                reference ->
                        messages.put(
                                new ZLinkBlobReference(reference),
                                new byte[] {1},
                                Duration.ofHours(1),
                                () -> false));
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                join(
                                        repository.reserve(
                                                new ZLinkObjectReservationRequest(
                                                        kind,
                                                        key,
                                                        actor ? ACTOR_TYPE : TYPE,
                                                        instance ? new byte[0] : new byte[1],
                                                        instance
                                                                ? new ZLinkObjectReservationRequest
                                                                        .InstanceActivationContent(
                                                                        message.orElse("none"),
                                                                        new byte[32],
                                                                        1)
                                                                : null,
                                                        new ZLinkMeshNodeDescriptorKey(MESH, rid),
                                                        1,
                                                        owner,
                                                        payload(
                                                                kind,
                                                                id,
                                                                owner,
                                                                rid,
                                                                false,
                                                                Optional.empty()),
                                                        actor
                                                                ? ZLinkPlacementCapacityBundle
                                                                        .actor(1)
                                                                : ZLinkPlacementCapacityBundle.spot(
                                                                        kind, TYPE, 1)),
                                                () -> false)))
                        .reservation();
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                join(
                        repository.commit(
                                reservation,
                                payload(kind, id, owner, rid, true, message),
                                () -> false)));
        assertEquals(1, activeSlots(rid, actor));
        join(repository.releaseOwnerLease(owner));
        return authority(key);
    }

    private CompletionStage<ZLinkLocationWriteResult> claim(ZLinkMeshNodeDescriptor descriptor) {
        return repository.updateMeshNode(
                descriptor, ZLinkDescriptorWriteIntent.FixedRidNewClaim.FIXED_RID_NEW_CLAIM);
    }

    private static byte[] payload(
            ZLinkPlacementObjectKind kind,
            String id,
            ZLinkLocationOwnerToken owner,
            RoutingId rid,
            boolean ready,
            Optional<String> message) {
        if (kind == ZLinkPlacementObjectKind.ACTOR)
            return new ZLinkActorAuthorityPayloadCodec()
                    .encode(
                            ready
                                    ? ZLinkActorAuthorityPayloadCodec.State.READY
                                    : ZLinkActorAuthorityPayloadCodec.State.CREATING,
                            ACTOR_TYPE,
                            id,
                            "ended-entry",
                            1,
                            1,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            MESH,
                            rid,
                            1);
        var state =
                ready
                        ? ZLinkServiceAuthorityPayloadCodec.State.READY
                        : ZLinkServiceAuthorityPayloadCodec.State.CREATING;
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        return kind == ZLinkPlacementObjectKind.USER_SPOT
                ? codec.encodeUser(
                        state, TYPE, id, owner.ownerId(), owner.leaseGeneration(), MESH, rid, 1)
                : codec.encodeInstance(
                        state,
                        TYPE,
                        id,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        MESH,
                        rid,
                        1,
                        message.map(
                                reference ->
                                        new ZLinkServiceAuthorityPayloadCodec
                                                .ActivationRecoveryState(
                                                reference, new byte[32], 1, 1, 0)));
    }

    public ZLinkFrameworkRuntime start(RoutingId rid, Consumer<ZLinkMeshNodeBuilder> configure)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setOwnerLeaseFencingMargin(MARGIN);
        if (pollingInterval != null)
            options.configureLocations().setPollingInterval(pollingInterval);
        options.addRelocationStore(messages);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh = options.addRouteMesh(MESH);
        mesh.listen("tcp://127.0.0.1:0").setRoutingId(rid);
        configure.accept(mesh);
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .locationStores(
                                        ZLinkRegisteredLocationStores.fromUnified(repository())));
        try {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            endReleaseWait();
            renew(runtime);
            assertTrue(runtime.isReady());
            return runtime;
        } catch (Exception | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    /** The owner lease that {@code record} names ends, and the Store refuses its next claim. */
    public void loseOwnerLease(ZLinkFrameworkRuntime runtime, ZLinkAuthoritySnapshot record)
            throws Exception {
        store.refusedClaim =
                new ZLinkStoreMissingCondition(ZLinkOwnerLeaseRecordCodec.key(record.ownerId()));
        join(
                repository.releaseOwnerLease(
                        new ZLinkLocationOwnerToken(
                                record.ownerId(), record.ownerLeaseGeneration())));
        await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime));
        assertFalse(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(runtime));
    }

    /** The host loses its owner lease without ending and claims a new one. */
    public void replaceOwnerLease(ZLinkFrameworkRuntime runtime) throws Exception {
        clock.advance(Duration.ofHours(1));
        await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime));
        // The descriptor under the new lease can have to wait like any fixed RID claim.
        endReleaseWait();
        renew(runtime);
        assertTrue(runtime.isReady());
    }

    private static void renew(ZLinkFrameworkRuntime runtime) throws Exception {
        assertTrue(
                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
    }

    public void endReleaseWait() {
        monotonicNanos.addAndGet(MARGIN.multipliedBy(3).toNanos());
    }

    public ZLinkAuthorityReadResult read(String key) {
        return join(repository.read(key, () -> false));
    }

    public ZLinkAuthoritySnapshot authority(String key) {
        return assertInstanceOf(ZLinkAuthoritySnapshot.class, read(key));
    }

    public static Optional<String> storedMessage(ZLinkAuthoritySnapshot authority) {
        return authority
                .decodedAuthority()
                .spot()
                .activationRecoveryState()
                .map(pointer -> pointer.reference());
    }

    /** Active slots that the records of this node take up. */
    public long activeSlots(RoutingId rid, boolean actors) {
        var read =
                join(
                        store.read(
                                new ZLinkStoreKey(
                                        "zlink:v12:capacity\0"
                                                + MESH
                                                + "\0"
                                                + rid.toHex()
                                                + "\0"
                                                + (actors ? "actors" : "spots")
                                                + "\0active"),
                                () -> false));
        return read instanceof ZLinkStoreReadFound found
                ? Long.parseLong(new String(found.value().bytes(), StandardCharsets.UTF_8))
                : 0;
    }

    public static ZLinkFrameworkException failure(CompletionStage<?> operation) {
        return assertInstanceOf(
                ZLinkFrameworkException.class,
                assertThrows(
                                ExecutionException.class,
                                () ->
                                        operation
                                                .toCompletableFuture()
                                                .get(WAIT_SECONDS, TimeUnit.SECONDS))
                        .getCause());
    }

    public static void assertUnavailable(CompletionStage<?> operation) {
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failure(operation).kind());
    }

    public static <T> T await(CompletionStage<T> operation) throws Exception {
        return operation.toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    /** The reply can precede the cleanup of the first message that it answers. */
    public void awaitNoMessages() throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (!messages.references().isEmpty()) {
            assertTrue(System.nanoTime() < until, () -> "stored: " + messages.references());
            Thread.sleep(10);
        }
    }

    private static <T> T join(CompletionStage<T> operation) {
        return operation.toCompletableFuture().join();
    }

    private static final class StoreClock extends Clock {
        private volatile Instant now = Instant.now();

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    /** Fails one chosen call, before or after the inner Store applied it. */
    public static final class FaultyStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        private final AtomicReference<Fault> nextWrite = new AtomicReference<>();
        private final AtomicReference<ZLinkStoreKey> nextRead = new AtomicReference<>();
        private volatile ZLinkStoreCondition refusedClaim;

        private record Fault(Predicate<ZLinkStoreWriteRequest> selects, boolean applied) {}

        private FaultyStore(Clock clock) {
            inner = new ZLinkInMemoryProviderLocationStore(clock);
        }

        /** Loses the answer of the write that reserves {@code authorityKey}. */
        public void loseReservation(String authorityKey, boolean applied) {
            var key = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
            nextWrite.set(
                    new Fault(
                            request ->
                                    request.conditions()
                                                    .contains(new ZLinkStoreMissingCondition(key))
                                            && request.mutations().stream()
                                                    .anyMatch(
                                                            mutation ->
                                                                    mutation
                                                                                    instanceof
                                                                                    ZLinkStorePut
                                                                                            put
                                                                            && put.key()
                                                                                    .equals(key)),
                            applied));
        }

        public void loseRelease(String authorityKey, boolean applied) {
            var removal = new ZLinkStoreDelete(ZLinkAuthorityKeyCodec.storeKey(authorityKey));
            nextWrite.set(new Fault(request -> request.mutations().contains(removal), applied));
        }

        public void failNextRead(String authorityKey) {
            nextRead.set(ZLinkAuthorityKeyCodec.storeKey(authorityKey));
        }

        public boolean faultsUsed() {
            return nextWrite.get() == null && nextRead.get() == null;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var failing = nextRead.get();
            if (key.equals(failing) && nextRead.compareAndSet(failing, null))
                return CompletableFuture.failedFuture(new IllegalStateException("read failed"));
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (refusedClaim != null && request.conditions().contains(refusedClaim))
                return CompletableFuture.failedFuture(new IllegalStateException("claim refused"));
            var fault = nextWrite.get();
            if (fault == null
                    || !fault.selects().test(request)
                    || !nextWrite.compareAndSet(fault, null))
                return inner.write(request, cancellation);
            var lost = new IllegalStateException("write answer lost");
            if (!fault.applied()) return CompletableFuture.failedFuture(lost);
            return inner.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                assertInstanceOf(ZLinkStoreWriteApplied.class, result);
                                return CompletableFuture.failedFuture(lost);
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    /** The Relocation Store, which holds only first messages here. */
    public static final class StoredMessages
            implements systems.zlink.framework.locationprovider.ZLinkRelocationStore {
        private final InMemoryRelocationStore inner = new InMemoryRelocationStore();
        private final Set<String> references = ConcurrentHashMap.newKeySet();
        private final Map<String, CompletionStage<Void>> deletes = new ConcurrentHashMap<>();
        private final AtomicReference<Runnable> afterNextPut = new AtomicReference<>();

        public Set<String> references() {
            return Set.copyOf(references);
        }

        /** {@code delete} of this message has this result and removes nothing. */
        public void answerDelete(String reference, CompletionStage<Void> result) {
            deletes.put(reference, result);
        }

        public void afterNextPut(Runnable action) {
            afterNextPut.set(action);
        }

        /** The retention of every message that is stored now ends. */
        public void expireAll() {
            for (String reference : references())
                delete(new ZLinkBlobReference(reference), () -> false);
        }

        @Override
        public CompletionStage<ZLinkBlobPutResult> put(
                ZLinkBlobReference reference,
                byte[] payload,
                Duration retention,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.put(reference, payload, retention, cancellation)
                    .thenApply(
                            result -> {
                                references.add(reference.value());
                                var action = afterNextPut.getAndSet(null);
                                if (action != null) action.run();
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkBlobReadResult> read(
                ZLinkBlobReference reference,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.read(reference, cancellation);
        }

        @Override
        public CompletionStage<ZLinkBlobRenewResult> renew(
                ZLinkBlobReference reference,
                Duration retention,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.renew(reference, retention, cancellation);
        }

        @Override
        public CompletionStage<Void> delete(
                ZLinkBlobReference reference,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var answer = deletes.get(reference.value());
            if (answer != null) return answer;
            references.remove(reference.value());
            return inner.delete(reference, cancellation);
        }
    }
}
