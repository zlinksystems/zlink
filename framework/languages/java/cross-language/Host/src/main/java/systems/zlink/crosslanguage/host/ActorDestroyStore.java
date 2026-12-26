package systems.zlink.crosslanguage.host;

import static systems.zlink.crosslanguage.host.CrossLanguageOutageStore.actorPayload;
import static systems.zlink.crosslanguage.host.CrossLanguageOutageStore.json;
import static systems.zlink.crosslanguage.host.CrossLanguageOutageStore.text;

import com.fasterxml.jackson.databind.JsonNode;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;
import systems.zlink.framework.runtime.internal.locations.ZLinkCapacityCounters;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRecordCodec;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderDescriptorRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/** Observes canonical Store records and gates only the selected provider submission. */
final class ActorDestroyStore implements ZLinkLocationStore, AutoCloseable {
    private static final ZLinkStoreCancellation ACTIVE = () -> false;
    private final ZLinkEtcdLocationStore store;
    private final ZLinkStoreKey actorKey;
    private final ZLinkStoreMissingCondition isolation;
    private final boolean owner;
    private final String scenario;
    private final ActorDestroyEvents events;
    private final SubmissionGate delete = new SubmissionGate();
    private final SubmissionGate closing = new SubmissionGate();
    private final AtomicBoolean createObservedClosing = new AtomicBoolean();
    private final AtomicBoolean validClosingObserved = new AtomicBoolean();
    private final AtomicReference<ReleaseWatch> releaseWatch =
            new AtomicReference<>(ReleaseWatch.IDLE);
    private final Set<CompletionStage<?>> leaseWrites = new HashSet<>();
    private volatile Authority original;
    private volatile Instant originalLeaseExpiry;
    private volatile boolean creating;
    private volatile boolean ownerClosingCommitted;
    private ZLinkStoreKey blockedLease;

    ActorDestroyStore(ZLinkEtcdLocationStore store, HostArgs args, EventSink sink) {
        this.store = store;
        String authorityKey = ZLinkAuthorityKeyCodec.actor(args.require("actor-id"));
        actorKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        isolation = new ZLinkStoreMissingCondition(isolationKey(authorityKey));
        owner = args.mode().equals("actor-destroy-owner");
        scenario = args.require("actor-destroy-scenario");
        events = new ActorDestroyEvents(sink, args.require("actor-destroy-run-id"));
    }

    ActorDestroyEvents events() {
        return events;
    }

    void armDelete() {
        delete.arm();
    }

    void resumeDelete() {
        delete.release(() -> events.emit("ownerDeleteResumed"), null);
    }

    void armClosing() {
        closing.arm();
    }

    void failClosing() {
        closing.release(() -> events.emit("closingCasFailed"), new InjectedClosingCasFailure());
    }

    void cancelHolds() {
        delete.cancel();
        closing.cancel();
    }

    /** Called before the Destroy whose release start scenario f observes. */
    void expectRelease() {
        releaseWatch.set(ReleaseWatch.ARMED);
    }

    /**
     * A release first reads the authority again or submits the batch that deletes it. After Destroy
     * has read the original Closing, its next request for that key starts the release.
     */
    private void observeReleaseStart() {
        if (releaseWatch.compareAndSet(ReleaseWatch.CLOSING_READ, ReleaseWatch.IDLE)) {
            events.emit("releaseStarted");
        }
    }

    void startingCreation() {
        creating = true;
    }

    void finishedCreation() {
        creating = false;
    }

    void factoryStarted() {
        if (!owner && creating) events.emit("newFactoryStarted");
    }

    Authority authority() {
        return await(store.read(actorKey, ACTIVE)) instanceof ZLinkStoreReadFound found
                ? decode(found.value())
                : null;
    }

    void rememberOriginal(Authority authority) {
        if (original == null) {
            original = authority;
            lease();
        }
    }

    boolean placementPublished(String mesh, RoutingId rid, int weight) {
        var descriptorKey = ZLinkProviderDescriptorRepository.meshKey(mesh, rid);
        return await(store.read(descriptorKey, ACTIVE)) instanceof ZLinkStoreReadFound found
                && json(found.value().bytes()).path("descriptor").path("placementWeight").asInt(-1)
                        == weight;
    }

    String lease() {
        Authority authority = requireOriginal();
        return leaseState(authority, await(store.read(authority.leaseKey(), ACTIVE)));
    }

    private String leaseState(Authority authority, ZLinkStoreReadResult read) {
        if (read instanceof ZLinkStoreReadFound found) {
            if (!authority.matchesLease(found.value())) return "replaced";
            Instant expiry = found.value().expiresAt();
            originalLeaseExpiry = expiry;
            return expiry.isAfter(found.value().storeNow()) ? "valid" : "expired";
        }
        var missing = (ZLinkStoreReadMissing) read;
        Instant expiry = originalLeaseExpiry;
        return expiry != null && !missing.storeNow().isBefore(expiry) ? "expired" : "missing";
    }

    void endLease() {
        Authority authority = requireOriginal();
        ZLinkStoreKey leaseKey = authority.leaseKey();
        CompletableFuture<?>[] pending;
        synchronized (this) {
            blockedLease = leaseKey;
            pending =
                    leaseWrites.stream()
                            .map(
                                    stage ->
                                            stage.handle((result, failure) -> null)
                                                    .toCompletableFuture())
                            .toArray(CompletableFuture[]::new);
        }
        CompletableFuture.allOf(pending).join();
        var current = await(store.read(leaseKey, ACTIVE));
        if (!(current instanceof ZLinkStoreReadFound found)
                || !authority.matchesLease(found.value())
                || !found.value().expiresAt().isAfter(found.value().storeNow())) {
            throw new IllegalStateException("original owner lease is no longer valid");
        }
        var request =
                new ZLinkStoreWriteRequest(
                        List.of(new ZLinkStoreVersionCondition(leaseKey, found.value().version())),
                        List.of(new ZLinkStoreDelete(leaseKey)));
        if (!(await(store.write(request, ACTIVE)) instanceof ZLinkStoreWriteApplied applied)) {
            throw new IllegalStateException("conditional owner lease termination failed");
        }
        // etcd clock.mjs ticks every 50 ms so storeNow can lag behind wall clock;
        // match destroyReturned, callerObservedClosingForRelease, and releaseCommitted.
        events.emit("ownerLeaseEnded");
    }

    private Authority requireOriginal() {
        return java.util.Objects.requireNonNull(original, "original authority was not observed");
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        if (!owner && actorKey.equals(key)) observeReleaseStart();
        return store.read(key, cancellation)
                .thenCompose(
                        result -> {
                            Authority previous = original;
                            if (owner
                                    || previous == null
                                    || !actorKey.equals(key)
                                    || !(result instanceof ZLinkStoreReadFound found)) {
                                return CompletableFuture.completedFuture(result);
                            }
                            Authority authority = decode(found.value());
                            if (!originalClosing(authority, previous)) {
                                return CompletableFuture.completedFuture(result);
                            }
                            releaseWatch.compareAndSet(
                                    ReleaseWatch.ARMED, ReleaseWatch.CLOSING_READ);
                            if (creating && createObservedClosing.compareAndSet(false, true)) {
                                events.emit("createObservedClosing");
                            }
                            if (!scenario.equals("f") || validClosingObserved.get()) {
                                return CompletableFuture.completedFuture(result);
                            }
                            return store.read(previous.leaseKey(), cancellation)
                                    .thenApply(
                                            read -> {
                                                if (leaseState(previous, read).equals("valid")
                                                        && validClosingObserved.compareAndSet(
                                                                false, true)) {
                                                    events.emit(
                                                            "callerObservedClosingWithValidLease");
                                                }
                                                return result;
                                            });
                        });
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        return store.scan(request, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        for (var mutation : request.mutations()) {
            if (!mutation.key().equals(actorKey)) continue;
            switch (mutation) {
                case ZLinkStoreDelete ignored -> {
                    if (owner && ownerClosingCommitted) {
                        return delete.beforeSubmission(() -> events.emit("ownerDeleteHeld"))
                                .thenCompose(
                                        unused ->
                                                commit(
                                                        request,
                                                        cancellation,
                                                        "ownerDeleteCommitted"));
                    }
                    var previous = original;
                    if (!owner) observeReleaseStart();
                    if (!owner && previous != null) {
                        return release(request, cancellation, previous);
                    }
                }
                case ZLinkStorePut put -> {
                    var payload = actorPayload(json(put.bytes()));
                    if (owner && payload.state() == 2 && payload.operation() == 3) {
                        return closing.beforeSubmission(() -> events.emit("closingCasHeld"))
                                .thenCompose(
                                        unused ->
                                                commit(request, cancellation, "closingCommitted"));
                    }
                    if (!owner && creating && payload.steadyReady()) {
                        return commit(request, cancellation, "newReadyCommitted");
                    }
                }
                default -> {}
            }
        }
        String ownerLeaseKey = original == null ? "" : original.leaseKey().value();
        if (owner
                && request.mutations().stream()
                        .anyMatch(mutation -> mutation.key().value().equals(ownerLeaseKey))) {
            return writeLease(request, cancellation);
        }
        return writeBackend(request, cancellation);
    }

    private CompletionStage<ZLinkStoreWriteResult> writeBackend(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        var result = store.write(request, cancellation);
        if (request.mutations().stream().noneMatch(mutation -> mutation.key().equals(actorKey))) {
            return result;
        }
        return result.thenApply(
                outcome -> {
                    if (outcome instanceof ZLinkStoreWriteApplied applied) {
                        events.emitAt(applied.storeNow(), "authorityWritten");
                    }
                    return outcome;
                });
    }

    private synchronized CompletionStage<ZLinkStoreWriteResult> writeLease(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        if (request.mutations().stream()
                .anyMatch(mutation -> mutation.key().equals(blockedLease))) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("injected owner lease termination"));
        }
        var stage = store.write(request, cancellation);
        leaseWrites.add(stage);
        stage.whenComplete(
                (unused, failure) -> {
                    synchronized (this) {
                        leaseWrites.remove(stage);
                    }
                });
        return stage;
    }

    private CompletionStage<ZLinkStoreWriteResult> commit(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation, String event) {
        return writeBackend(request, cancellation)
                .thenApply(
                        result -> {
                            if (result instanceof ZLinkStoreWriteApplied applied) {
                                if (event.equals("closingCommitted")) ownerClosingCommitted = true;
                                if (event.equals("ownerDeleteCommitted"))
                                    ownerClosingCommitted = false;
                                // Another process can observe the commit before the Location
                                // Store's reply reaches us.
                                events.emitAt(applied.storeNow(), event);
                            }
                            return result;
                        });
    }

    private CompletionStage<ZLinkStoreWriteResult> release(
            ZLinkStoreWriteRequest request,
            ZLinkStoreCancellation cancellation,
            Authority authority) {
        String mesh = text(authority.row().path("allocation").path("descriptor"), "meshName");
        var descriptor =
                ZLinkProviderDescriptorRepository.meshKey(
                        mesh, RoutingId.fromHex(authority.ridHex()));
        var capacity =
                ZLinkCapacityCounters.key(
                        new ZLinkMeshNodeDescriptorKey(mesh, RoutingId.fromHex(authority.ridHex())),
                        "actors",
                        "active");
        // Location Store §4.1: Add itself checks the counter, and no condition gates it.
        var capacityMutations =
                request.mutations().stream()
                        .filter(mutation -> mutation.key().equals(capacity))
                        .toList();
        long delta =
                capacityMutations.stream()
                        .filter(ZLinkStoreAdd.class::isInstance)
                        .mapToLong(mutation -> ((ZLinkStoreAdd) mutation).delta())
                        .sum();
        return store.read(actorKey, cancellation)
                .thenCombine(
                        store.read(authority.leaseKey(), cancellation),
                        (row, lease) -> new ReleaseReads(row, lease, null))
                .thenCombine(store.read(descriptor, cancellation), ReleaseReads::withDescriptor)
                .thenCompose(
                        reads -> {
                            // Only a Delete submitted while the row is still the original Closing
                            // is a release.
                            if (!(reads.authority() instanceof ZLinkStoreReadFound found)) {
                                return writeBackend(request, cancellation);
                            }
                            var current = decode(found.value());
                            if (!originalClosing(current, authority)) {
                                return writeBackend(request, cancellation);
                            }
                            // A StoreVersion is never reused, so an applied batch required the
                            // state read here.
                            var authorityCondition = requireState(actorKey, found);
                            var leaseCondition = requireState(authority.leaseKey(), reads.lease());
                            var descriptorCondition = requireState(descriptor, reads.descriptor());
                            var conditions = request.conditions();
                            boolean required = conditions.contains(authorityCondition);
                            String version = required ? current.version() : "none";
                            String others =
                                    conditions.stream()
                                            .filter(
                                                    condition ->
                                                            !condition.equals(authorityCondition)
                                                                    && !condition.equals(
                                                                            leaseCondition)
                                                                    && !condition.equals(
                                                                            descriptorCondition)
                                                                    && !condition.equals(isolation))
                                            .flatMap(condition -> condition.keys().stream())
                                            .map(key -> key.value().replace("\0", "\\0"))
                                            .collect(Collectors.joining(","));
                            boolean invalidLease =
                                    conditions.contains(leaseCondition)
                                            && !leaseState(authority, reads.lease())
                                                    .equals("valid");
                            // Entry membership is carried by the exact Closing authority that is
                            // deleted.
                            boolean membership =
                                    required && current.payload().spotKind().equals("entry");
                            if (scenario.equals("f") && invalidLease)
                                events.emit("callerObservedClosingForRelease");
                            return writeBackend(request, cancellation)
                                    .thenApply(
                                            result -> {
                                                if (result
                                                        instanceof ZLinkStoreWriteApplied applied) {
                                                    boolean capacityChecked =
                                                            capacityMutations.size() == 1
                                                                    && delta < 0
                                                                    && applied.putVersions()
                                                                            .containsKey(capacity);
                                                    events.emit(
                                                            "releaseCommitted",
                                                            "version",
                                                            version,
                                                            "invalidLease",
                                                            invalidLease,
                                                            "descriptorCondition",
                                                            conditions.contains(
                                                                    descriptorCondition),
                                                            "capacityCondition",
                                                            capacityChecked,
                                                            "membershipRemoved",
                                                            membership,
                                                            "capacityDelta",
                                                            delta,
                                                            "isolationCondition",
                                                            conditions.contains(isolation),
                                                            "otherConditions",
                                                            others);
                                                }
                                                return result;
                                            });
                        });
    }

    private static boolean originalClosing(Authority current, Authority original) {
        return current.closing() && current.generation().equals(original.generation());
    }

    private static ZLinkStoreKey isolationKey(String authority) {
        try {
            var factory =
                    Class.forName(
                                    "systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityIsolation")
                            .getDeclaredMethod("markerKey", String.class);
            factory.setAccessible(true);
            return (ZLinkStoreKey) factory.invoke(null, authority);
        } catch (ReflectiveOperationException failure) {
            throw new IllegalStateException("cannot create the isolation marker key", failure);
        }
    }

    private enum ReleaseWatch {
        IDLE,
        ARMED,
        CLOSING_READ
    }

    private record ReleaseReads(
            ZLinkStoreReadResult authority,
            ZLinkStoreReadResult lease,
            ZLinkStoreReadResult descriptor) {
        ReleaseReads withDescriptor(ZLinkStoreReadResult read) {
            return new ReleaseReads(authority, lease, read);
        }
    }

    /** The condition that holds exactly while the key keeps the state in {@code read}. */
    private static ZLinkStoreCondition requireState(ZLinkStoreKey key, ZLinkStoreReadResult read) {
        return read instanceof ZLinkStoreReadFound found
                ? new ZLinkStoreVersionCondition(key, found.value().version())
                : new ZLinkStoreMissingCondition(key);
    }

    private static Authority decode(ZLinkStoreValue value) {
        JsonNode row = json(value.bytes());
        var payload = actorPayload(row);
        return new Authority(value.version().value(), row, payload);
    }

    record Authority(String version, JsonNode row, CrossLanguageOutageStore.ActorPayload payload) {
        int state() {
            return payload.state();
        }

        int operation() {
            return payload.operation();
        }

        String generation() {
            return text(row, "objectGeneration");
        }

        String ownerId() {
            return text(row, "ownerId");
        }

        String ownerGeneration() {
            return text(row, "authorityOwnerGeneration");
        }

        String leaseGeneration() {
            return text(row, "ownerLeaseGeneration");
        }

        String nodeGeneration() {
            return text(row.path("allocation"), "descriptorLifecycleGeneration");
        }

        String ridHex() {
            return text(row.path("allocation").path("descriptor"), "routingIdHex");
        }

        ZLinkStoreKey leaseKey() {
            return ZLinkOwnerLeaseRecordCodec.key(ownerId());
        }

        boolean closing() {
            return state() == 2 && operation() == 3;
        }

        boolean matchesLease(ZLinkStoreValue value) {
            var lease = json(value.bytes());
            return ownerId().equals(text(lease, "ownerId"))
                    && leaseGeneration().equals(text(lease, "leaseGeneration"));
        }
    }

    static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    @Override
    public void close() {
        cancelHolds();
        store.close();
    }

    static final class InjectedClosingCasFailure extends IllegalStateException {
        private InjectedClosingCasFailure() {
            super("injectedClosingCasFailure: injected Actor Closing CAS failure");
        }
    }

    private static final class SubmissionGate {
        private CompletableFuture<Void> release;

        synchronized void arm() {
            if (release != null) throw new IllegalStateException("submission is already held");
            release = new CompletableFuture<>();
        }

        synchronized CompletionStage<Void> beforeSubmission(Runnable held) {
            if (release == null) return CompletableFuture.completedFuture(null);
            held.run();
            return release;
        }

        void release(Runnable beforeRelease, Throwable failure) {
            CompletableFuture<Void> pending;
            synchronized (this) {
                if (release == null) throw new IllegalStateException("submission is not held");
                pending = release;
                beforeRelease.run();
                release = null;
            }
            if (failure == null) pending.complete(null);
            else pending.completeExceptionally(failure);
        }

        synchronized void cancel() {
            if (release != null) {
                var pending = release;
                release = null;
                pending.cancel(false);
            }
        }
    }
}
