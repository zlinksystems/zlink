package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamPayload;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Publishes all participant routes of one direct-transfer relocation through one bounded Location
 * Store aggregate commit. The handoff payload lives only in source memory and on the wire (spec 28
 * §4.2) — no store round-trip.
 */
public final class ZLinkAggregateRelocationCoordinator {
    private static final ZLinkStoreCancellation NEVER_CANCELLED = () -> false;

    final ZLinkLocationRepository authorityStore;
    private final Predicate<ZLinkLocationOwnerToken> ownerLeaseValid;
    private final BiFunction<String, Supplier<ZLinkAuthoritySnapshot>, CompletionStage<Void>>
            recordWrite;
    private final Cleanup cleanup;

    @FunctionalInterface
    public interface Cleanup {
        CompletionStage<Void> submit(
                ZLinkLocationOwnerToken owner,
                Function<ZLinkStoreCancellation, CompletionStage<Void>> operation,
                Consumer<Throwable> onTimeout);
    }

    public ZLinkAggregateRelocationCoordinator(
            ZLinkLocationRepository authorityStore,
            Predicate<ZLinkLocationOwnerToken> ownerLeaseValid) {
        this(
                authorityStore,
                ownerLeaseValid,
                (key, written) -> CompletableFuture.completedFuture(null));
    }

    public ZLinkAggregateRelocationCoordinator(
            ZLinkLocationRepository authorityStore,
            Predicate<ZLinkLocationOwnerToken> ownerLeaseValid,
            BiFunction<String, Supplier<ZLinkAuthoritySnapshot>, CompletionStage<Void>>
                    recordWrite) {
        this(authorityStore, ownerLeaseValid, recordWrite, null);
    }

    public ZLinkAggregateRelocationCoordinator(
            ZLinkLocationRepository authorityStore,
            Predicate<ZLinkLocationOwnerToken> ownerLeaseValid,
            BiFunction<String, Supplier<ZLinkAuthoritySnapshot>, CompletionStage<Void>> recordWrite,
            Cleanup cleanup) {
        this.cleanup = cleanup;
        this.authorityStore = Objects.requireNonNull(authorityStore, "authorityStore");
        this.ownerLeaseValid = Objects.requireNonNull(ownerLeaseValid, "ownerLeaseValid");
        this.recordWrite = Objects.requireNonNull(recordWrite, "recordWrite");
    }

    /** Passes a confirmed relocation write to the owner of the recovery record. */
    public CompletionStage<Void> recordAuthorityWrite(
            String key, Supplier<ZLinkAuthoritySnapshot> written) {
        return recordWrite.apply(key, written);
    }

    public boolean holdsOwnerLease(ZLinkLocationOwnerToken owner) {
        return ownerLeaseValid.test(owner);
    }

    public CompletionStage<Prepared> prepare(Request request, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellation, "cancellation");
        return prepareAuthority(request, null, cancellation);
    }

    private static boolean isMarkerlessActor(ZLinkAuthoritySnapshot primary, int participants) {
        return participants == 1 && primary.isMarkerlessActor();
    }

    public CompletionStage<Prepared> prepare(
            Request request, ZLinkAuthoritySnapshot captured, ZLinkStoreCancellation cancellation) {
        return isMarkerlessActor(captured, request.participants().size())
                ? prepareStandaloneActor(request, captured, cancellation)
                : prepareAuthority(request, captured, cancellation);
    }

    private CompletionStage<Prepared> prepareStandaloneActor(
            Request request, ZLinkAuthoritySnapshot captured, ZLinkStoreCancellation cancellation) {
        var participant = request.participants().getFirst();
        var previous = captured.relocation();
        if (previous == null
                || (!previous.captured() && !previous.prepared())
                || !captured.storeVersion().equals(participant.casStoreVersion())) {
            return failed(new AuthorityConflictException(new ZLinkAuthorityConflict(captured)));
        }
        var digest = HexFormat.of().parseHex(previous.sourceInventorySha256());
        var fence = ZLinkAggregateFence.markerlessRelocation(request.aggregateId());
        var prepared = ZLinkAuthorityRelocation.prepared(captured, request, digest);
        CompletionStage<ZLinkAuthoritySnapshot> write =
                prepared.equals(previous)
                        ? CompletableFuture.completedFuture(captured)
                        : writePhase(participant.authorityKey(), captured, prepared, cancellation);
        return write.thenApply(snapshot -> new Prepared(fence, request, digest, snapshot));
    }

    public CompletionStage<Published> commit(
            Prepared prepared,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation) {
        return commit(prepared, acceptedReplies, cancellation, () -> true);
    }

    public CompletionStage<Published> commit(
            Prepared prepared,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            java.util.function.BooleanSupplier canAdoptNormalizedTarget) {
        Objects.requireNonNull(prepared, "prepared");
        Objects.requireNonNull(cancellation, "cancellation");
        Objects.requireNonNull(canAdoptNormalizedTarget, "canAdoptNormalizedTarget");
        if (!prepared.markerless()) {
            return commitAuthority(
                    prepared, acceptedReplies, cancellation, canAdoptNormalizedTarget);
        }
        return commitStandaloneActor(prepared, acceptedReplies, cancellation);
    }

    public record ExpectedParticipant(
            String authorityKey,
            long objectGeneration,
            long sourceAuthorityOwnerGeneration,
            String storeVersion) {
        public ExpectedParticipant(
                String authorityKey, long objectGeneration, long sourceAuthorityOwnerGeneration) {
            this(authorityKey, objectGeneration, sourceAuthorityOwnerGeneration, null);
        }

        public ExpectedParticipant {
            if (authorityKey == null
                    || authorityKey.isBlank()
                    || objectGeneration <= 0
                    || sourceAuthorityOwnerGeneration <= 0) {
                throw new IllegalArgumentException("published participant fence is invalid");
            }
        }
    }

    /**
     * Replaces target-published relocation slots with steady authority payloads. Ownership and both
     * object generations are preserved by StoreVersion CAS.
     */
    public CompletionStage<Void> normalizePublished(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        // Dispatch waits for first results. The next Join waits for all successful writes.
        var markers = new ArrayList<CompletableFuture<Void>>();
        var authorities = new ArrayList<CompletableFuture<Void>>();
        var writes = new ArrayList<CompletableFuture<Void>>();
        for (var participant : prepared.request().participants()) {
            var row = new PublishedRow(participant, prepared);
            markers.add(row.firstMarker);
            authorities.add(row.firstAuthority);
            var write =
                    ZLinkHandlerStages.fromStageSupplier(
                                    () -> submitCleanup(prepared, cancellation, row::normalize))
                            .toCompletableFuture();
            write.whenComplete(row::recordAuthority);
            writes.add(write);
        }
        CompletableFuture.allOf(markers.toArray(CompletableFuture[]::new))
                .thenRun(() -> prepared.firstMarker().complete(null));
        CompletableFuture.allOf(authorities.toArray(CompletableFuture[]::new))
                .thenRun(() -> prepared.firstAuthority().complete(null));
        var normalized = CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new));
        if (prepared.markerless()) return normalized;
        normalized.thenRun(() -> discardProgress(prepared, cancellation));
        return normalized;
    }

    private void discardProgress(Prepared prepared, ZLinkStoreCancellation cancellation) {
        var owner = prepared.request().targetOwner();
        var fence = prepared.fence();
        InventoryCleanup inventory =
                signal ->
                        removeProgress(fence, signal)
                                .whenComplete(
                                        (ignored, error) -> {
                                            if (error != null
                                                    && !signal.isCancellationRequested()
                                                    && ownerLeaseValid.test(owner))
                                                prepared.warnOnce(error);
                                        });
        ZLinkHandlerStages.fromStageSupplier(() -> submitCleanup(prepared, cancellation, inventory))
                .exceptionally(
                        failure -> {
                            prepared.warnOnce(failure);
                            return null;
                        });
    }

    @FunctionalInterface
    public interface InventoryCleanup
            extends Function<ZLinkStoreCancellation, CompletionStage<Void>> {}

    private CompletionStage<Void> submitCleanup(
            Prepared prepared,
            ZLinkStoreCancellation cancellation,
            Function<ZLinkStoreCancellation, CompletionStage<Void>> operation) {
        return cleanup == null
                ? operation.apply(cancellation)
                : cleanup.submit(prepared.request().targetOwner(), operation, prepared::warnOnce);
    }

    CompletionStage<Void> removeProgress(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return authorityStore
                .readAggregateProgress(fence, cancellation)
                .thenCompose(
                        marker -> removeProgressAfterNormalization(fence, marker, cancellation));
    }

    private final class PublishedRow {
        private final Participant participant;
        private final ZLinkAggregateFence fence;
        private final ZLinkLocationOwnerToken owner;
        private final CompletableFuture<Void> firstMarker = new CompletableFuture<>();
        private final CompletableFuture<Void> firstAuthority = new CompletableFuture<>();
        private final Prepared prepared;
        private long generation;

        PublishedRow(Participant participant, Prepared prepared) {
            this.participant = participant;
            this.fence = prepared.fence();
            this.prepared = prepared;
            this.owner = prepared.request().targetOwner();
            this.generation =
                    prepared.targetGenerations().getOrDefault(participant.authorityKey(), 0L);
        }

        CompletionStage<Void> normalize(ZLinkStoreCancellation cancellation) {
            String key = participant.authorityKey();
            var marker =
                    ZLinkHandlerStages.fromStageSupplier(
                            () ->
                                    authorityStore.normalizeCommittedMarker(
                                            fence, key, cancellation));
            return marker.whenComplete(
                            (ignored, error) -> {
                                if (error != null
                                        && !cancellation.isCancellationRequested()
                                        && ownerLeaseValid.test(owner)) prepared.warnOnce(error);
                                firstMarker.complete(null);
                            })
                    .thenCompose(ignored -> prepared.publication().dispatch)
                    .thenCompose(ignored -> normalizeAuthority(key, cancellation))
                    .whenComplete(this::recordAuthority);
        }

        private void recordAuthority(Void ignored, Throwable error) {
            if (error != null && ownerLeaseValid.test(owner)) prepared.warnOnce(error);
            firstMarker.complete(null);
            firstAuthority.complete(null);
        }

        private CompletionStage<Void> normalizeAuthority(
                String key, ZLinkStoreCancellation cancellation) {
            if (cancellation.isCancellationRequested()) return failed(new CancellationException());
            return authorityStore
                    .read(key, cancellation)
                    .thenCompose(
                            read -> {
                                if (read instanceof ZLinkAuthorityMissing) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                var snapshot = (ZLinkAuthoritySnapshot) read;
                                if (!matches(snapshot)) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                generation = snapshot.authorityOwnerGeneration();
                                CompletionStage<ZLinkAuthoritySnapshot> row =
                                        CompletableFuture.completedFuture(snapshot);
                                for (String phase : List.of("activated", "cleaning", "completed")) {
                                    if (!snapshot.relocation().hasReached(phase)) {
                                        row =
                                                row.thenCompose(
                                                        current ->
                                                                advance(
                                                                        current,
                                                                        phase,
                                                                        cancellation));
                                    }
                                }
                                return row.thenCompose(current -> clear(current, cancellation))
                                        .exceptionallyCompose(
                                                failure -> {
                                                    var cause = unwrap(failure);
                                                    if (cause
                                                                    instanceof
                                                                    AuthorityConflictException e
                                                            && obsolete(e.result())) {
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    }
                                                    return failed(cause);
                                                });
                            });
        }

        private boolean matches(ZLinkAuthoritySnapshot snapshot) {
            var relocation = snapshot.relocation();
            return relocation != null
                    && !relocation.aborted()
                    && relocation.relocationId().equals(fence.aggregateId())
                    && (snapshot.aggregateGeneration() == 0
                            || snapshot.aggregateGeneration() == fence.aggregateGeneration())
                    && snapshot.objectGeneration() == participant.objectGeneration()
                    && ownerGenerationMatches(
                            participant,
                            generation == 0 ? null : generation,
                            snapshot.authorityOwnerGeneration())
                    && (generation == 0 || generation == snapshot.authorityOwnerGeneration())
                    && snapshot.ownerId().equals(owner.ownerId())
                    && snapshot.ownerLeaseGeneration() == owner.leaseGeneration();
        }

        private CompletionStage<ZLinkAuthoritySnapshot> advance(
                ZLinkAuthoritySnapshot current, String phase, ZLinkStoreCancellation cancellation) {
            if (cancellation.isCancellationRequested()) {
                return failed(new CancellationException());
            }
            return writeRelocation(
                    participant.authorityKey(),
                    current,
                    current.payload(),
                    current.relocation().phase(phase),
                    cancellation);
        }

        private boolean obsolete(Object result) {
            return result instanceof ZLinkAuthorityConflict conflict
                    && (conflict.current() instanceof ZLinkAuthorityMissing
                            || (conflict.current() instanceof ZLinkAuthoritySnapshot snapshot
                                    && !matches(snapshot)));
        }

        private CompletionStage<Void> clear(
                ZLinkAuthoritySnapshot current, ZLinkStoreCancellation cancellation) {
            if (cancellation.isCancellationRequested()) {
                return failed(new CancellationException());
            }
            String key = participant.authorityKey();
            return authorityStore
                    .compareExchange(
                            key,
                            ZLinkAuthorityExpectFound.of(current),
                            ZLinkAuthorityPut.relocation(current.payload(), null),
                            cancellation)
                    .thenCompose(
                            result -> {
                                if (result instanceof ZLinkAuthorityStored stored) {
                                    return recordAuthorityWrite(key, () -> stored.snapshot(key));
                                }
                                return failed(new AuthorityConflictException(result));
                            });
        }
    }

    private CompletionStage<Void> removeProgressAfterNormalization(
            ZLinkAggregateFence fence,
            Optional<ZLinkAggregateProgressSnapshot> marker,
            ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) return failed(new CancellationException());
        return marker.map(
                        snapshot ->
                                authorityStore.removeAggregateProgress(
                                        fence, snapshot.storeVersion(), cancellation))
                .orElseGet(() -> authorityStore.removeCommittedRemainder(fence, cancellation))
                .thenAccept(
                        removed -> {
                            if (!removed) {
                                throw new RelocationDataLostException(
                                        "Aggregate progress removal conflicted");
                            }
                        });
    }

    /** Returns a confirmed publication, or null when the target can discard its stage. */
    public CompletionStage<Published> abort(Prepared prepared) {
        return abort(prepared, NEVER_CANCELLED);
    }

    public CompletionStage<Published> abort(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(prepared, "prepared");
        Objects.requireNonNull(cancellation, "cancellation");
        if (!prepared.markerless()) {
            return CompletableFuture.completedFuture(null);
        }
        var source = prepared.representativeAuthority();
        var participant = prepared.request().participants().getFirst();
        return authorityStore
                .compareExchange(
                        participant.authorityKey(),
                        new ZLinkAuthorityExpectFound(source.storeVersion()),
                        ZLinkAuthorityPut.relocation(
                                source.payload(), source.relocation().phase("aborted")),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkAuthorityStored) {
                                return CompletableFuture.completedFuture(null);
                            }
                            if (result instanceof ZLinkAuthorityConflict conflict) {
                                if (conflict.current() instanceof ZLinkAuthoritySnapshot current) {
                                    if (matchesStandalonePublication(prepared, current)) {
                                        return CompletableFuture.completedFuture(
                                                standalonePublication(
                                                        prepared,
                                                        current.authorityOwnerGeneration()));
                                    }
                                    if (current.storeVersion().equals(source.storeVersion())) {
                                        return failed(
                                                new IllegalStateException(
                                                        "Abort CAS conflict left the prepared"
                                                                + " authority unchanged"));
                                    }
                                }
                                return CompletableFuture.completedFuture(null);
                            }
                            return failed(new AuthorityConflictException(result));
                        });
    }

    /**
     * Aborts a target-prepared aggregate before cutover without deleting the independently owned
     * immutable source root.
     */
    public CompletionStage<Void> abortPreparedFence(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(cancellation, "cancellation");
        return authorityStore
                .abortAggregate(fence, cancellation)
                .thenCompose(
                        result ->
                                result == ZLinkAggregateAbortResult.ABORTED
                                                || result
                                                        == ZLinkAggregateAbortResult.ALREADY_ABORTED
                                        ? CompletableFuture.completedFuture(null)
                                        : failed(new AuthorityConflictException(result)));
    }

    /** Seals inventory before publishing the source preparing phase. */
    public CompletionStage<ZLinkAuthoritySnapshot> prepareSource(
            List<ExpectedParticipant> participants,
            String primaryKey,
            ZLinkAggregateFence fence,
            long applicationVersion,
            Function<ZLinkAuthoritySnapshot, byte[]> authorityPayload,
            ZLinkStoreCancellation cancellation) {
        return sourcePhase(
                participants,
                primaryKey,
                fence,
                applicationVersion,
                snapshots -> {
                    boolean markerlessActor =
                            isMarkerlessActor(snapshots.getFirst().snapshot(), snapshots.size());
                    var inventory =
                            snapshots.stream()
                                    .sorted(
                                            Comparator.comparing(
                                                    ZLinkAuthorityEntry::key,
                                                    ZLinkAggregateInventoryStore::compareKeys))
                                    .map(
                                            entry ->
                                                    sourceParticipant(
                                                            entry,
                                                            entry.snapshot().storeVersion(),
                                                            inventoryAuthorityPayload(
                                                                    entry.snapshot(),
                                                                    authorityPayload,
                                                                    markerlessActor)))
                                    .toList();
                    if (markerlessActor) {
                        return CompletableFuture.completedFuture(
                                HexFormat.of()
                                        .formatHex(ZLinkAggregateInventoryStore.digest(inventory)));
                    }
                    return authorityStore
                            .sealAggregateInventory(fence, inventory, cancellation)
                            .thenApply(HexFormat.of()::formatHex);
                },
                "preparing",
                cancellation);
    }

    public CompletionStage<ZLinkAuthoritySnapshot> captureSource(
            List<ExpectedParticipant> participants,
            String primaryKey,
            ZLinkAggregateFence fence,
            long applicationVersion,
            ZLinkStoreCancellation cancellation) {
        return captureSource(
                participants, primaryKey, null, fence, applicationVersion, cancellation);
    }

    public CompletionStage<ZLinkAuthoritySnapshot> captureSource(
            List<ExpectedParticipant> participants,
            String primaryKey,
            ZLinkAuthoritySnapshot knownPrimary,
            ZLinkAggregateFence fence,
            long applicationVersion,
            ZLinkStoreCancellation cancellation) {
        return sourcePhase(
                participants,
                primaryKey,
                knownPrimary,
                fence,
                applicationVersion,
                snapshots -> {
                    var relocation =
                            snapshots.stream()
                                    .filter(entry -> entry.key().equals(primaryKey))
                                    .findFirst()
                                    .orElseThrow()
                                    .snapshot()
                                    .relocation();
                    if (relocation == null
                            || !relocation.relocationId().equals(fence.aggregateId())) {
                        return failed(
                                new RelocationDataLostException("source inventory is not sealed"));
                    }
                    return CompletableFuture.completedFuture(relocation.sourceInventorySha256());
                },
                "captured",
                cancellation);
    }

    private static boolean canReplaceAborted(
            ZLinkAuthoritySnapshot primary, int participants, String phase, UUID relocationId) {
        var previous = primary.relocation();
        return phase.equals("preparing")
                && isMarkerlessActor(primary, participants)
                && previous.aborted()
                && !previous.relocationId().equals(relocationId)
                && previous.source().equals(ZLinkAuthorityRelocation.fence(primary));
    }

    private CompletionStage<ZLinkAuthoritySnapshot> sourcePhase(
            List<ExpectedParticipant> participants,
            String primaryKey,
            ZLinkAggregateFence fence,
            long applicationVersion,
            Function<List<ZLinkAuthorityEntry>, CompletionStage<String>> seal,
            String phase,
            ZLinkStoreCancellation cancellation) {
        return sourcePhase(
                participants,
                primaryKey,
                null,
                fence,
                applicationVersion,
                seal,
                phase,
                cancellation);
    }

    private CompletionStage<ZLinkAuthoritySnapshot> sourcePhase(
            List<ExpectedParticipant> participants,
            String primaryKey,
            ZLinkAuthoritySnapshot knownPrimary,
            ZLinkAggregateFence fence,
            long applicationVersion,
            Function<List<ZLinkAuthorityEntry>, CompletionStage<String>> seal,
            String phase,
            ZLinkStoreCancellation cancellation) {
        UUID relocationId = fence.aggregateId();
        ZLinkAuthorityEntry[] entryByIndex = new ZLinkAuthorityEntry[participants.size()];
        CompletableFuture<?>[] readFutures = new CompletableFuture<?>[participants.size()];
        for (int index = 0; index < participants.size(); index++) {
            int slot = index;
            var participant = participants.get(index);
            CompletionStage<ZLinkAuthorityReadResult> readStage =
                    knownPrimary != null && participant.authorityKey().equals(primaryKey)
                            ? CompletableFuture.completedFuture(knownPrimary)
                            : authorityStore.read(participant.authorityKey(), cancellation);
            readFutures[index] =
                    readStage
                            .thenAccept(
                                    read -> {
                                        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                                || snapshot.objectGeneration()
                                                        != participant.objectGeneration()
                                                || snapshot.authorityOwnerGeneration()
                                                        != participant
                                                                .sourceAuthorityOwnerGeneration())
                                            throw new IllegalStateException(
                                                    "Source capture authority fence differs");
                                        if (participant.storeVersion() != null
                                                && !participant
                                                        .storeVersion()
                                                        .equals(snapshot.storeVersion())) {
                                            throw new AuthorityConflictException(
                                                    new ZLinkAuthorityConflict(snapshot));
                                        }
                                        entryByIndex[slot] =
                                                new ZLinkAuthorityEntry(
                                                        participant.authorityKey(), snapshot);
                                    })
                            .toCompletableFuture();
        }
        return CompletableFuture.allOf(readFutures)
                .thenCompose(
                        ignored -> {
                            List<ZLinkAuthorityEntry> entries = List.of(entryByIndex);
                            return seal.apply(entries)
                                    .thenCompose(
                                            digest -> {
                                                var primary =
                                                        entries.stream()
                                                                .filter(
                                                                        entry ->
                                                                                entry.key()
                                                                                        .equals(
                                                                                                primaryKey))
                                                                .findFirst()
                                                                .orElseThrow()
                                                                .snapshot();
                                                if (entries.stream()
                                                        .map(ZLinkAuthorityEntry::snapshot)
                                                        .anyMatch(
                                                                snapshot ->
                                                                        !snapshot.ownerId()
                                                                                        .equals(
                                                                                                primary
                                                                                                        .ownerId())
                                                                                || snapshot
                                                                                                .ownerLeaseGeneration()
                                                                                        != primary
                                                                                                .ownerLeaseGeneration())) {
                                                    return failed(
                                                            new IllegalStateException(
                                                                    "Source capture owner"
                                                                            + " differs"));
                                                }
                                                var previous = primary.relocation();
                                                if (previous != null
                                                        && !canReplaceAborted(
                                                                primary,
                                                                participants.size(),
                                                                phase,
                                                                relocationId)) {
                                                    if (!previous.relocationId()
                                                                    .equals(relocationId)
                                                            || !previous.sourceInventorySha256()
                                                                    .equals(digest)) {
                                                        return failed(
                                                                new IllegalStateException(
                                                                        "Another relocation owns"
                                                                                + " the authority"));
                                                    }
                                                    if (previous.hasReached(phase)
                                                            && !previous.phase()
                                                                    .equals("aborted")) {
                                                        return CompletableFuture.completedFuture(
                                                                primary);
                                                    }
                                                    if (!previous.phase().equals("preparing")) {
                                                        return failed(
                                                                new IllegalStateException(
                                                                        "Source capture phase"
                                                                                + " differs"));
                                                    }
                                                    return writePhase(
                                                            primaryKey,
                                                            primary,
                                                            previous.phase("captured"),
                                                            cancellation);
                                                }
                                                if (!phase.equals("preparing")) {
                                                    return failed(
                                                            new RelocationDataLostException(
                                                                    "source inventory is not"
                                                                            + " sealed"));
                                                }
                                                return writePhase(
                                                        primaryKey,
                                                        primary,
                                                        ZLinkAuthorityRelocation.preparing(
                                                                primary,
                                                                primary,
                                                                relocationId,
                                                                digest,
                                                                applicationVersion),
                                                        cancellation);
                                            });
                        });
    }

    public record SealedParticipant(
            ZLinkAuthorityEntry authority,
            String expectedStoreVersion,
            ZLinkAuthorityGenerationTransition ownerTransition,
            byte[] authorityPayload,
            byte[] membershipMutation) {}

    public CompletionStage<ZLinkAuthorityEntry> readCapturedAuthority(
            UUID relocationId,
            String primaryKey,
            ZLinkLocationOwnerToken targetOwner,
            RoutingId targetNode,
            long targetNodeGeneration,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(targetOwner, "targetOwner");
        Objects.requireNonNull(targetNode, "targetNode");
        return authorityStore
                .read(primaryKey, cancellation)
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot primary)
                                    || primary.relocation() == null
                                    || !primary.relocation().relocationId().equals(relocationId)) {
                                throw new RelocationDataLostException(
                                        "source inventory is not captured");
                            }
                            var relocation = primary.relocation();
                            if (relocation.prepared()
                                    && (primary.isMarkerlessActor()
                                            || primary.aggregateGeneration() != 0)) {
                                if (!relocation.matchesTarget(
                                        targetOwner, targetNode, targetNodeGeneration)) {
                                    throw new AuthorityConflictException(
                                            new ZLinkAuthorityConflict(primary));
                                }
                                return new ZLinkAuthorityEntry(primaryKey, primary);
                            }
                            if (!relocation.captured()) {
                                throw new RelocationDataLostException(
                                        "source inventory is not captured");
                            }
                            return new ZLinkAuthorityEntry(primaryKey, primary);
                        });
    }

    public <T> CompletionStage<T> reconstructTarget(
            ZLinkAggregateFence fence,
            ZLinkAuthorityEntry primary,
            Function<ZLinkAuthorityEntry, CompletionStage<T>> restoreActor,
            Function<List<SealedParticipant>, CompletionStage<T>> restoreAggregate,
            ZLinkStoreCancellation cancellation) {
        return primary.snapshot().isMarkerlessActor()
                ? restoreActor.apply(primary)
                : readSealedInventory(fence, primary, cancellation).thenCompose(restoreAggregate);
    }

    public static List<SealedParticipant> reconstructActorInventory(
            ZLinkAuthorityEntry primary,
            byte[] inventoryAuthorityPayload,
            byte[] targetAuthorityPayload) {
        var relocation = primary.snapshot().relocation();
        var participant =
                sourceParticipant(
                        primary,
                        relocation.coordinatorExpectedStoreVersion(),
                        inventoryAuthorityPayload);
        byte[] digest = ZLinkAggregateInventoryStore.digest(List.of(participant));
        if (!relocation.sourceInventorySha256().equals(HexFormat.of().formatHex(digest))) {
            throw new RelocationDataLostException("Actor authority differs from sealed inventory");
        }
        return List.of(
                new SealedParticipant(
                        primary,
                        participant.expectedStoreVersion(),
                        participant.ownerTransition(),
                        targetAuthorityPayload,
                        participant.membershipMutation()));
    }

    /** Selects the payload that is hashed for an inventory participant. */
    public static byte[] inventoryAuthorityPayload(ZLinkAuthoritySnapshot snapshot) {
        return snapshot.payload();
    }

    private static byte[] inventoryAuthorityPayload(
            ZLinkAuthoritySnapshot snapshot,
            Function<ZLinkAuthoritySnapshot, byte[]> aggregatePayload,
            boolean markerlessActor) {
        return markerlessActor
                ? inventoryAuthorityPayload(snapshot)
                : aggregatePayload.apply(snapshot);
    }

    private static ZLinkAggregateParticipant sourceParticipant(
            ZLinkAuthorityEntry authority, String expectedStoreVersion, byte[] authorityPayload) {
        var snapshot = authority.snapshot();
        return new ZLinkAggregateParticipant(
                authority.key(),
                snapshot.objectGeneration(),
                snapshot.authorityOwnerGeneration(),
                expectedStoreVersion,
                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                authorityPayload,
                "[]".getBytes(StandardCharsets.UTF_8));
    }

    public CompletionStage<List<SealedParticipant>> readSealedInventory(
            ZLinkAggregateFence fence,
            ZLinkAuthorityEntry primary,
            ZLinkStoreCancellation cancellation) {
        String digest = primary.snapshot().relocation().sourceInventorySha256();
        return authorityStore
                .readAggregateInventory(fence, HexFormat.of().parseHex(digest), cancellation)
                .thenCompose(
                        entries ->
                                bindSealedInventory(
                                        entries, primary.key(), primary.snapshot(), cancellation));
    }

    private CompletionStage<List<SealedParticipant>> bindSealedInventory(
            List<ZLinkAggregateInventoryStore.StoredParticipant> entries,
            String primaryKey,
            ZLinkAuthoritySnapshot primary,
            ZLinkStoreCancellation cancellation) {
        if (entries.isEmpty()
                || !entries.get(
                                ZLinkAggregatePrepareRequest.representativeIndex(
                                        entries,
                                        ZLinkAggregateInventoryStore.StoredParticipant
                                                ::authorityKey))
                        .authorityKey()
                        .equals(primaryKey)) {
            return failed(
                    new RelocationDataLostException(
                            "sealed inventory representative differs from the relocation object"));
        }
        List<SealedParticipant> result = new ArrayList<>(entries.size());
        CompletionStage<Void> reads = CompletableFuture.completedFuture(null);
        for (var entry : entries) {
            boolean root = entry.authorityKey().equals(primaryKey);
            reads =
                    reads.thenCompose(
                            ignored -> {
                                CompletionStage<ZLinkAuthorityReadResult> authority =
                                        root
                                                ? CompletableFuture.completedFuture(primary)
                                                : authorityStore.read(
                                                        entry.authorityKey(), cancellation);
                                return authority.thenAccept(
                                        read -> {
                                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                                    || !(root
                                                                    ? primary.relocation()
                                                                            .coordinatorExpectedStoreVersion()
                                                                    : snapshot.storeVersion())
                                                            .equals(entry.expectedStoreVersion())
                                                    || !snapshot.ownerId().equals(primary.ownerId())
                                                    || snapshot.ownerLeaseGeneration()
                                                            != primary.ownerLeaseGeneration()) {
                                                throw new RelocationDataLostException(
                                                        "participant authority differs from sealed"
                                                                + " inventory: "
                                                                + entry.authorityKey());
                                            }
                                            result.add(
                                                    new SealedParticipant(
                                                            new ZLinkAuthorityEntry(
                                                                    entry.authorityKey(), snapshot),
                                                            entry.expectedStoreVersion(),
                                                            entry.ownerTransition(),
                                                            entry.authorityPayload(),
                                                            entry.membershipMutation()));
                                        });
                            });
        }
        return reads.thenApply(ignored -> List.copyOf(result));
    }

    public CompletionStage<Void> abortSource(
            ExpectedParticipant primary,
            ZLinkAuthoritySnapshot captured,
            int participants,
            ZLinkAggregateFence fence,
            ZLinkStoreCancellation cancellation) {
        return isMarkerlessActor(captured, participants)
                ? abortSourceProgress(
                        primary,
                        fence.aggregateId(),
                        captured.ownerId(),
                        captured.ownerLeaseGeneration(),
                        cancellation)
                : abortSource(
                        primary,
                        fence,
                        captured.ownerId(),
                        captured.ownerLeaseGeneration(),
                        cancellation);
    }

    /** Selects the StoreVersion fenced by target NewOwner (Location runtime §10). */
    public String sourcePreserveStoreVersion(
            ZLinkAuthoritySnapshot captured,
            int participants,
            ZLinkAuthorityReadResult current,
            ZLinkAggregateFence attempt,
            ZLinkLocationOwnerToken targetOwner,
            RoutingId targetNode,
            long targetNodeGeneration,
            String coordinatorExpectedStoreVersion) {
        var source = captured.relocation();
        if (isMarkerlessActor(captured, participants)
                && current instanceof ZLinkAuthoritySnapshot snapshot
                && snapshot.isMarkerlessActor()
                && snapshot.sameIncarnation(captured)
                && snapshot.relocation() != null
                && snapshot.relocation().prepared()
                && source != null
                && source.relocationId().equals(attempt.aggregateId())
                && source.coordinatorExpectedStoreVersion().equals(coordinatorExpectedStoreVersion)
                && snapshot.relocation()
                        .matchesPrepared(
                                source.forPreparedTarget(
                                        targetOwner,
                                        targetNode,
                                        targetNodeGeneration,
                                        attempt.aggregateGeneration()))) {
            return snapshot.storeVersion();
        }
        return captured.storeVersion();
    }

    public CompletionStage<Void> releaseSourceReservation(
            ZLinkAuthoritySnapshot captured,
            int participants,
            ZLinkAggregateFence fence,
            ZLinkStoreCancellation cancellation) {
        return isMarkerlessActor(captured, participants)
                ? CompletableFuture.completedFuture(null)
                : abortPreparedFence(fence, cancellation);
    }

    public CompletionStage<Void> abortSource(
            ExpectedParticipant primary,
            ZLinkAggregateFence fence,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkStoreCancellation cancellation) {
        return abortPreparedFence(fence, cancellation)
                .thenCompose(
                        ignored ->
                                abortSourceProgress(
                                        primary,
                                        fence.aggregateId(),
                                        ownerId,
                                        ownerLeaseGeneration,
                                        cancellation));
    }

    public CompletionStage<Void> abortSourceProgress(
            ExpectedParticipant primary,
            UUID relocationId,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkStoreCancellation cancellation) {
        return sourceTerminal(
                primary, relocationId, ownerId, ownerLeaseGeneration, "aborted", cancellation);
    }

    public CompletionStage<Void> clearSourceProgress(
            ExpectedParticipant primary,
            ZLinkAggregateFence fence,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkStoreCancellation cancellation) {
        return sourceTerminal(
                        primary,
                        fence.aggregateId(),
                        ownerId,
                        ownerLeaseGeneration,
                        null,
                        cancellation)
                .thenCompose(ignored -> deleteSourceInventory(fence, cancellation));
    }

    private CompletionStage<Void> deleteSourceInventory(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return CompletableFuture.completedFuture(fence)
                .thenCompose(
                        inventory ->
                                authorityStore.deleteAggregateInventory(inventory, cancellation))
                .exceptionally(
                        failure -> {
                            ZLinkTelemetryOwner.log(
                                    null,
                                    Logger.getLogger(
                                            ZLinkAggregateRelocationCoordinator.class.getName()),
                                    Level.WARNING,
                                    () -> "Source relocation inventory cleanup failed for " + fence,
                                    unwrap(failure));
                            return null;
                        });
    }

    public CompletionStage<Void> clearStandaloneSourceProgress(
            ExpectedParticipant primary,
            UUID relocationId,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkStoreCancellation cancellation) {
        return sourceTerminal(
                primary, relocationId, ownerId, ownerLeaseGeneration, null, cancellation);
    }

    private CompletionStage<Void> sourceTerminal(
            ExpectedParticipant primary,
            UUID relocationId,
            String ownerId,
            long ownerLeaseGeneration,
            String phase,
            ZLinkStoreCancellation cancellation) {
        return authorityStore
                .read(primary.authorityKey(), cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || snapshot.objectGeneration() != primary.objectGeneration()
                                    || snapshot.authorityOwnerGeneration()
                                            != primary.sourceAuthorityOwnerGeneration()
                                    || !snapshot.ownerId().equals(ownerId)
                                    || snapshot.ownerLeaseGeneration() != ownerLeaseGeneration) {
                                // Only the owner may abort: success lets the caller resume its
                                // retained work (relocation §4.4). Removal has nothing left to do.
                                return phase == null
                                        ? CompletableFuture.completedFuture(null)
                                        : failed(new AuthorityConflictException(read));
                            }
                            if (snapshot.relocation() == null
                                    || !snapshot.relocation().relocationId().equals(relocationId)) {
                                return CompletableFuture.completedFuture(null);
                            }
                            if (phase != null && snapshot.relocation().aborted())
                                return CompletableFuture.completedFuture(null);
                            if (phase == null && !snapshot.relocation().phase().equals("aborted")) {
                                return failed(
                                        new IllegalStateException(
                                                "Source relocation cleanup requires Aborted"));
                            }
                            return writePhase(
                                            primary.authorityKey(),
                                            snapshot,
                                            phase == null
                                                    ? null
                                                    : snapshot.relocation().phase(phase),
                                            cancellation)
                                    .<Void>thenApply(done -> null)
                                    .exceptionallyCompose(
                                            failure -> {
                                                Throwable cause = unwrap(failure);
                                                if (cause
                                                                instanceof
                                                                AuthorityConflictException conflict
                                                        && conflict.result()
                                                                instanceof
                                                                ZLinkAuthorityConflict rejected
                                                        && !sameRecord(
                                                                snapshot, rejected.current())) {
                                                    return sourceTerminal(
                                                            primary,
                                                            relocationId,
                                                            ownerId,
                                                            ownerLeaseGeneration,
                                                            phase,
                                                            cancellation);
                                                }
                                                return failed(cause);
                                            });
                        });
    }

    /** A prepared aggregate keeps its visible version while its relocation changes. */
    private static boolean sameRecord(
            ZLinkAuthoritySnapshot expected, ZLinkAuthorityReadResult current) {
        return current instanceof ZLinkAuthoritySnapshot snapshot
                && expected.storeVersion().equals(snapshot.storeVersion())
                && Objects.equals(expected.relocation(), snapshot.relocation());
    }

    private CompletionStage<ZLinkAuthoritySnapshot> writePhase(
            String key,
            ZLinkAuthoritySnapshot snapshot,
            ZLinkAuthorityRelocation relocation,
            ZLinkStoreCancellation cancellation) {
        return writeRelocation(
                key,
                snapshot,
                ZLinkCanonicalRelocationAuthorityStateCodec.applicationPayloadOrOriginal(
                        snapshot.payload()),
                relocation,
                cancellation);
    }

    private CompletionStage<ZLinkAuthoritySnapshot> writeRelocation(
            String key,
            ZLinkAuthoritySnapshot snapshot,
            byte[] payload,
            ZLinkAuthorityRelocation relocation,
            ZLinkStoreCancellation cancellation) {
        return CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                authorityStore.compareExchange(
                                        key,
                                        ZLinkAuthorityExpectFound.of(snapshot),
                                        ZLinkAuthorityPut.relocation(payload, relocation),
                                        cancellation))
                .thenApply(
                        result -> {
                            if (!(result instanceof ZLinkAuthorityStored stored))
                                throw new AuthorityConflictException(result);
                            return new ZLinkAuthoritySnapshot(
                                    stored.storeVersion(),
                                    stored.payload(),
                                    stored.objectGeneration(),
                                    stored.authorityOwnerGeneration(),
                                    stored.ownerId(),
                                    stored.ownerLeaseGeneration(),
                                    stored.allocation(),
                                    snapshot.pendingCreation(),
                                    stored.storeNow(),
                                    relocation,
                                    snapshot.aggregateGeneration(),
                                    snapshot.decodedAuthority());
                        })
                .thenCompose(
                        written ->
                                recordAuthorityWrite(key, () -> written)
                                        .thenApply(ignored -> written));
    }

    public CompletionStage<Void> advancePublished(
            List<ExpectedParticipant> participants,
            ZLinkAggregateFence fence,
            String phase,
            ZLinkStoreCancellation cancellation) {
        ZLinkAuthoritySnapshot[] toWrite = new ZLinkAuthoritySnapshot[participants.size()];
        CompletableFuture<?>[] reads = new CompletableFuture<?>[participants.size()];
        for (int i = 0; i < participants.size(); i++) {
            int slot = i;
            var participant = participants.get(i);
            reads[i] =
                    authorityStore
                            .read(participant.authorityKey(), cancellation)
                            .thenAccept(
                                    read -> {
                                        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                                || snapshot.objectGeneration()
                                                        != participant.objectGeneration()
                                                || !ownerGenerationAdvanced(
                                                        participant
                                                                .sourceAuthorityOwnerGeneration(),
                                                        snapshot.authorityOwnerGeneration())
                                                || (snapshot.relocation() != null
                                                        && !snapshot.relocation()
                                                                .relocationId()
                                                                .equals(fence.aggregateId()))) {
                                            throw new IllegalStateException(
                                                    "Relocation phase authority differs");
                                        }
                                        if (snapshot.relocation() != null
                                                && snapshot.relocation().aborted()
                                                && !phase.equals("aborted")) {
                                            throw new IllegalStateException(
                                                    "Relocation was aborted");
                                        }
                                        if (snapshot.relocation() != null
                                                && !snapshot.relocation().hasReached(phase)) {
                                            toWrite[slot] = snapshot;
                                        }
                                    })
                            .toCompletableFuture();
        }
        return CompletableFuture.allOf(reads)
                .thenCompose(
                        ignored -> {
                            List<CompletableFuture<?>> writes = new ArrayList<>();
                            for (int i = 0; i < participants.size(); i++) {
                                var snapshot = toWrite[i];
                                if (snapshot == null) continue;
                                var participant = participants.get(i);
                                writes.add(
                                        writePhase(
                                                        participant.authorityKey(),
                                                        snapshot,
                                                        snapshot.relocation().phase(phase),
                                                        cancellation)
                                                .thenApply(done -> null)
                                                .toCompletableFuture());
                            }
                            return writes.isEmpty()
                                    ? CompletableFuture.completedFuture(null)
                                    : CompletableFuture.allOf(
                                            writes.toArray(CompletableFuture[]::new));
                        });
    }

    /** Returns the authority payload bytes that an aggregate commit publishes. */
    public static List<byte[]> committedAuthorityPayloads(ZLinkAggregatePrepareRequest request) {
        return request.participants().stream()
                .map(
                        participant ->
                                committedAuthorityPayload(
                                        participant.authorityPayload(),
                                        request.targetDescriptor(),
                                        request.targetDescriptorLifecycleGeneration(),
                                        request.targetOwner(),
                                        participant.ownerTransition()))
                .toList();
    }

    public static byte[] committedAuthorityPayload(
            byte[] sealedPayload,
            ZLinkMeshNodeDescriptorKey targetDescriptor,
            long targetGeneration,
            ZLinkLocationOwnerToken targetOwner,
            ZLinkAuthorityGenerationTransition transition) {
        Objects.requireNonNull(sealedPayload, "sealedPayload");
        Objects.requireNonNull(transition, "transition");
        byte[] application =
                ZLinkCanonicalRelocationAuthorityStateCodec.applicationPayloadOrOriginal(
                        sealedPayload);
        var actorCodec =
                new systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec();
        var actor = actorCodec.decode(application);
        var spotCodec =
                new systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec();
        var spot = spotCodec.decode(application);
        if (actor.isEmpty() && spot.isEmpty())
            throw new RelocationDataLostException("Relocation authority payload is invalid");
        if (transition == ZLinkAuthorityGenerationTransition.PRESERVE) {
            String ownerId =
                    actor.isPresent() ? actor.get().ownerId() : spot.orElseThrow().ownerId();
            long lease =
                    actor.isPresent()
                            ? actor.get().ownerLeaseGeneration()
                            : spot.orElseThrow().ownerLeaseGeneration();
            String mesh =
                    actor.isPresent() ? actor.get().meshName() : spot.orElseThrow().meshName();
            var rid = actor.isPresent() ? actor.get().nodeRid() : spot.orElseThrow().nodeRid();
            long generation =
                    actor.isPresent()
                            ? actor.get().nodeGeneration()
                            : spot.orElseThrow().nodeGeneration();
            if (!ownerId.equals(targetOwner.ownerId())
                    || lease != targetOwner.leaseGeneration()
                    || !mesh.equals(targetDescriptor.meshName())
                    || !rid.equals(targetDescriptor.rid())
                    || generation != targetGeneration)
                throw new IllegalArgumentException(
                        "Preserved authority owner differs from target fence");
            return application;
        }
        if (actor.isPresent()) {
            var value = actor.orElseThrow();
            return actorCodec.encode(
                    value.state(),
                    value.stableType(),
                    value.actorId(),
                    value.currentSpotId(),
                    value.currentSpotGeneration(),
                    value.currentSpotKind(),
                    targetOwner.ownerId(),
                    targetOwner.leaseGeneration(),
                    targetDescriptor.meshName(),
                    targetDescriptor.rid(),
                    targetGeneration);
        }
        var value = spot.orElseThrow();
        return value.user().isPresent()
                ? spotCodec.encodeUser(
                        value.state(),
                        value.stableType(),
                        value.spotId(),
                        targetOwner.ownerId(),
                        targetOwner.leaseGeneration(),
                        targetDescriptor.meshName(),
                        targetDescriptor.rid(),
                        targetGeneration)
                : spotCodec.encodeInstance(
                        value.state(),
                        value.stableType(),
                        value.spotId(),
                        targetOwner.ownerId(),
                        targetOwner.leaseGeneration(),
                        targetDescriptor.meshName(),
                        targetDescriptor.rid(),
                        targetGeneration);
    }

    private CompletionStage<Prepared> prepareAuthority(
            Request request, ZLinkAuthoritySnapshot observed, ZLinkStoreCancellation cancellation) {
        List<ZLinkAggregateParticipant> mutations = new ArrayList<>();
        List<ZLinkAuthoritySnapshot> snapshots = new ArrayList<>();
        var participants = canonical(request.participants());
        var representative = request.representative();
        int primaryIndex = participants.indexOf(representative);
        CompletionStage<Void> reads = CompletableFuture.completedFuture(null);
        for (Participant participant : participants) {
            reads =
                    reads.thenCompose(
                            ignored ->
                                    authorityStore
                                            .read(participant.authorityKey(), cancellation)
                                            .thenAccept(
                                                    read -> {
                                                        if (!(read
                                                                instanceof
                                                                ZLinkAuthoritySnapshot snapshot))
                                                            throw new RelocationDataLostException(
                                                                    "Relocation source authority is"
                                                                            + " missing");
                                                        snapshots.add(snapshot);
                                                        mutations.add(
                                                                new ZLinkAggregateParticipant(
                                                                        participant.authorityKey(),
                                                                        participant
                                                                                .objectGeneration(),
                                                                        participant
                                                                                .authorityOwnerGeneration(),
                                                                        participant
                                                                                .expectedStoreVersion(),
                                                                        participant
                                                                                .ownerTransition(),
                                                                        participant
                                                                                .applicationAuthorityPayload(),
                                                                        participant
                                                                                .membershipMutation(),
                                                                        null,
                                                                        participant
                                                                                .casStoreVersion()));
                                                    }));
        }
        return reads.thenCompose(
                ignored -> {
                    var primary = observed == null ? snapshots.get(primaryIndex) : observed;
                    var previous = primary.relocation();
                    byte[] digest = ZLinkAggregateInventoryStore.digest(mutations);
                    if (previous != null
                            && previous.relocationId().equals(request.aggregateId())
                            && !previous.sourceInventorySha256()
                                    .equals(HexFormat.of().formatHex(digest))) {
                        return failed(
                                new RelocationDataLostException(
                                        "aggregate prepare differs from sealed inventory"));
                    }
                    var preparedPrimary =
                            ZLinkAuthorityRelocation.prepared(primary, request, digest);
                    boolean alreadyPrepared = previous != null && previous.prepared();
                    if (!alreadyPrepared) {
                        for (int index = 0; index < mutations.size(); index++) {
                            var relocation =
                                    index == primaryIndex
                                            ? preparedPrimary
                                            : ZLinkAuthorityRelocation.prepared(
                                                    snapshots.get(index), request, digest);
                            mutations.set(index, mutations.get(index).withRelocation(relocation));
                        }
                    }
                    ZLinkAggregatePrepareRequest storeRequest =
                            new ZLinkAggregatePrepareRequest(
                                    request.aggregateId(),
                                    request.aggregateGeneration(),
                                    mutations,
                                    digest,
                                    request.targetDescriptor(),
                                    request.targetDescriptorLifecycleGeneration(),
                                    request.capacityBundle(),
                                    request.targetOwner());
                    ZLinkAggregateFence expectedFence =
                            new ZLinkAggregateFence(
                                    request.aggregateId(), request.aggregateGeneration());
                    CompletionStage<ZLinkAggregatePrepareResult> operation;
                    try {
                        operation = authorityStore.prepareAggregate(storeRequest, cancellation);
                    } catch (RuntimeException failure) {
                        operation = failed(failure);
                    }
                    return operation
                            .handle((result, failure) -> new Attempt<>(result, failure))
                            .thenCompose(
                                    attempt -> {
                                        if (attempt.failure() == null) {
                                            ZLinkAggregateFence fence;
                                            Map<String, Long> plannedGenerations;
                                            if (attempt.result()
                                                    instanceof ZLinkAggregatePrepared value) {
                                                fence = value.fence();
                                                plannedGenerations = value.targetOwnerGenerations();
                                            } else if (attempt.result()
                                                    instanceof
                                                    ZLinkAggregateAlreadyPrepared value) {
                                                fence = value.fence();
                                                plannedGenerations = value.targetOwnerGenerations();
                                            } else {
                                                return failed(
                                                        new AuthorityConflictException(
                                                                attempt.result()));
                                            }
                                            if (!alreadyPrepared) {
                                                var prepared = new Prepared(fence, request, digest);
                                                prepared.targetGenerations()
                                                        .putAll(plannedGenerations);
                                                return CompletableFuture.completedFuture(prepared);
                                            }
                                            if (!(attempt.result()
                                                            instanceof
                                                            ZLinkAggregateAlreadyPrepared)
                                                    || !primary.storeVersion()
                                                            .equals(
                                                                    representative
                                                                            .casStoreVersion())) {
                                                return failed(
                                                        new AuthorityConflictException(
                                                                new ZLinkAuthorityConflict(
                                                                        primary)));
                                            }
                                            if (preparedPrimary.equals(previous)) {
                                                var prepared =
                                                        new Prepared(
                                                                fence, request, digest, primary);
                                                prepared.targetGenerations()
                                                        .putAll(plannedGenerations);
                                                return CompletableFuture.completedFuture(prepared);
                                            }
                                            return writePhase(
                                                            representative.authorityKey(),
                                                            primary,
                                                            preparedPrimary,
                                                            cancellation)
                                                    .thenApply(
                                                            snapshot -> {
                                                                var prepared =
                                                                        new Prepared(
                                                                                fence, request,
                                                                                digest, snapshot);
                                                                prepared.targetGenerations()
                                                                        .putAll(plannedGenerations);
                                                                return prepared;
                                                            });
                                        }
                                        Throwable original = unwrap(attempt.failure());
                                        if (alreadyPrepared) return failed(original);
                                        return abortAfterAmbiguousPrepare(expectedFence)
                                                .thenCompose(
                                                        safeToResume ->
                                                                safeToResume
                                                                        ? failed(original)
                                                                        : failed(
                                                                                new PreparationOutcomeUnknownException(
                                                                                        "aggregate"
                                                                                                + " prepare"
                                                                                                + " outcome"
                                                                                                + " could"
                                                                                                + " not be"
                                                                                                + " reconciled",
                                                                                        original,
                                                                                        new Prepared(
                                                                                                expectedFence,
                                                                                                request,
                                                                                                digest))));
                                    });
                });
    }

    private static ExpectedParticipant expectedParticipant(Participant participant) {
        return new ExpectedParticipant(
                participant.authorityKey(),
                participant.objectGeneration(),
                participant.authorityOwnerGeneration());
    }

    private CompletionStage<Published> commitStandaloneActor(
            Prepared prepared,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation) {
        var request = prepared.request();
        var participant = request.participants().getFirst();
        var source = prepared.representativeAuthority();
        var move =
                new ZLinkAuthorityNewOwner(
                        source.relocation(),
                        request.targetOwner(),
                        request.targetDescriptor(),
                        request.targetDescriptorLifecycleGeneration(),
                        participant.applicationAuthorityPayload(),
                        acceptedReplies);
        return CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                authorityStore.compareExchange(
                                        participant.authorityKey(),
                                        ZLinkAuthorityExpectFound.of(source),
                                        move,
                                        cancellation))
                .handle((result, failure) -> new Attempt<>(result, failure))
                .thenCompose(
                        attempt -> {
                            if (attempt.result() instanceof ZLinkAuthorityStored stored)
                                return CompletableFuture.completedFuture(
                                        standalonePublication(
                                                prepared, stored.authorityOwnerGeneration()));
                            Throwable original =
                                    attempt.failure() == null
                                            ? new AuthorityConflictException(attempt.result())
                                            : unwrap(attempt.failure());
                            CompletionStage<ZLinkAuthorityReadResult> observation =
                                    attempt.result() instanceof ZLinkAuthorityConflict conflict
                                            ? CompletableFuture.completedFuture(conflict.current())
                                            : authorityStore.read(
                                                    participant.authorityKey(), cancellation);
                            return observation.thenCompose(
                                    read -> {
                                        if (read instanceof ZLinkAuthoritySnapshot snapshot
                                                && matchesStandalonePublication(
                                                        prepared, snapshot)) {
                                            return CompletableFuture.completedFuture(
                                                    standalonePublication(
                                                            prepared,
                                                            snapshot.authorityOwnerGeneration()));
                                        }
                                        return failed(original);
                                    });
                        });
    }

    private static Published standalonePublication(Prepared prepared, long generation) {
        return new Published(
                prepared.fence(),
                prepared.request(),
                prepared.inventoryDigest(),
                Map.of(prepared.request().participants().getFirst().authorityKey(), generation));
    }

    private static boolean matchesStandalonePublication(
            Prepared prepared, ZLinkAuthoritySnapshot snapshot) {
        var request = prepared.request();
        var relocation = snapshot.relocation();
        var expected = prepared.representativeAuthority().relocation();
        return relocation != null
                && relocation.hasReached("committed")
                && relocation.matchesPrepared(expected)
                && snapshot.allocation().descriptor().equals(request.targetDescriptor())
                && matchesTargetOwner(
                        snapshot,
                        expectedParticipant(request.participants().getFirst()),
                        request.targetOwner());
    }

    private CompletionStage<Map<String, ZLinkAuthoritySnapshot>> readStandaloneTargetAuthority(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        var participant = prepared.request().participants().getFirst();
        return authorityStore
                .read(participant.authorityKey(), cancellation)
                .thenCompose(
                        read ->
                                read instanceof ZLinkAuthoritySnapshot snapshot
                                                && matchesStandalonePublication(prepared, snapshot)
                                        ? CompletableFuture.completedFuture(
                                                Map.of(participant.authorityKey(), snapshot))
                                        : failed(
                                                new RelocationDataLostException(
                                                        "standalone target owner fence differs")));
    }

    private CompletionStage<Published> commitAuthority(
            Prepared prepared,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            java.util.function.BooleanSupplier canAdoptNormalizedTarget) {
        String representativeKey = prepared.request().representative().authorityKey();
        CompletionStage<ZLinkAggregateCommitResult> operation;
        try {
            operation =
                    authorityStore.commitAggregate(
                            prepared.fence(),
                            acceptedReplies,
                            cancellation,
                            representativeKey,
                            prepared.request().targetAttemptGeneration(),
                            prepared.expectedStoreVersion(representativeKey));
        } catch (RuntimeException failure) {
            operation = failed(failure);
        }
        return operation
                .handle((result, failure) -> new Attempt<>(result, failure))
                .thenCompose(
                        attempt -> {
                            if (attempt.failure() == null
                                    && (attempt.result() == ZLinkAggregateCommitResult.COMMITTED
                                            || attempt.result()
                                                    == ZLinkAggregateCommitResult
                                                            .ALREADY_COMMITTED)) {
                                return publishedFromAggregateMarker(prepared, cancellation);
                            }
                            if (attempt.failure() == null) {
                                if (attempt.result() == ZLinkAggregateCommitResult.STALE) {
                                    return readNormalizedTargetPublication(
                                                    prepared,
                                                    cancellation,
                                                    canAdoptNormalizedTarget)
                                            .thenCompose(
                                                    adopted ->
                                                            adopted.isPresent()
                                                                    ? CompletableFuture
                                                                            .completedFuture(
                                                                                    adopted.get())
                                                                    : failed(
                                                                            new AuthorityConflictException(
                                                                                    attempt
                                                                                            .result())));
                                }
                                return failed(new AuthorityConflictException(attempt.result()));
                            }
                            Throwable original = unwrap(attempt.failure());
                            return isPublished(prepared, cancellation)
                                    .thenCompose(
                                            published ->
                                                    published
                                                            ? publishedFromAggregateMarker(
                                                                    prepared, cancellation)
                                                            : readNormalizedTargetPublication(
                                                                            prepared,
                                                                            cancellation,
                                                                            canAdoptNormalizedTarget)
                                                                    .thenCompose(
                                                                            adopted ->
                                                                                    adopted
                                                                                                    .isPresent()
                                                                                            ? CompletableFuture
                                                                                                    .completedFuture(
                                                                                                            adopted
                                                                                                                    .get())
                                                                                            : failed(
                                                                                                    original)));
                        });
    }

    private CompletionStage<Published> publishedFromAggregateMarker(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        return requireAggregateProgress(
                        prepared.fence(),
                        prepared.request().targetOwner(),
                        prepared.inventoryDigest(),
                        cancellation)
                .thenCompose(
                        marker ->
                                readPublishedOwnerGenerations(prepared, cancellation)
                                        .thenApply(
                                                generations ->
                                                        new Published(
                                                                prepared.fence(),
                                                                prepared.request(),
                                                                prepared.inventoryDigest(),
                                                                generations)));
    }

    private CompletionStage<Optional<Published>> readNormalizedTargetPublication(
            Prepared prepared,
            ZLinkStoreCancellation cancellation,
            java.util.function.BooleanSupplier canAdoptNormalizedTarget) {
        var targetOwner = prepared.request().targetOwner();
        var targetRid = prepared.request().targetDescriptor().rid();
        long targetLifecycle = prepared.request().targetDescriptorLifecycleGeneration();
        Map<String, Long> generations = new LinkedHashMap<>();
        CompletionStage<Boolean> reads = CompletableFuture.completedFuture(true);
        for (Participant participant : prepared.request().participants()) {
            reads =
                    reads.thenCompose(
                            matched -> {
                                if (!matched) {
                                    return CompletableFuture.completedFuture(false);
                                }
                                return authorityStore
                                        .read(participant.authorityKey(), cancellation)
                                        .thenApply(
                                                read -> {
                                                    if (!(read
                                                                    instanceof
                                                                    ZLinkAuthoritySnapshot snapshot)
                                                            || snapshot.relocation() != null
                                                            || snapshot.objectGeneration()
                                                                    != participant
                                                                            .objectGeneration()
                                                            || !ownerGenerationMatches(
                                                                    participant,
                                                                    prepared.targetGenerations()
                                                                            .get(
                                                                                    participant
                                                                                            .authorityKey()),
                                                                    snapshot
                                                                            .authorityOwnerGeneration())
                                                            || !snapshot.ownerId()
                                                                    .equals(targetOwner.ownerId())
                                                            || snapshot.ownerLeaseGeneration()
                                                                    != targetOwner.leaseGeneration()
                                                            || snapshot.allocation() == null
                                                            || !snapshot.allocation()
                                                                    .descriptor()
                                                                    .rid()
                                                                    .equals(targetRid)
                                                            || snapshot.allocation()
                                                                            .descriptorLifecycleGeneration()
                                                                    != targetLifecycle) {
                                                        return false;
                                                    }
                                                    generations.put(
                                                            participant.authorityKey(),
                                                            snapshot.authorityOwnerGeneration());
                                                    return true;
                                                });
                            });
        }
        return reads.thenApply(
                        matched ->
                                matched && canAdoptNormalizedTarget.getAsBoolean()
                                        ? Optional.of(
                                                new Published(
                                                        prepared.fence(),
                                                        prepared.request(),
                                                        prepared.inventoryDigest(),
                                                        generations))
                                        : Optional.<Published>empty())
                .exceptionally(failure -> Optional.empty());
    }

    private CompletionStage<Boolean> isPublished(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        return authorityStore
                .read(prepared.request().representative().authorityKey(), cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || !ZLinkAuthorityRelocation.matchCommitAttempt(
                                                    snapshot.relocation(),
                                                    prepared.fence().aggregateId(),
                                                    prepared.request().targetAttemptGeneration())
                                            .accepts(true)) {
                                return CompletableFuture.completedFuture(false);
                            }
                            return authorityStore
                                    .readAggregateProgress(prepared.fence(), cancellation)
                                    .thenApply(
                                            progress ->
                                                    progress.isPresent()
                                                            && Arrays.equals(
                                                                    progress.get()
                                                                            .request()
                                                                            .inventoryDigest(),
                                                                    prepared.inventoryDigest()));
                        })
                .exceptionally(failure -> false);
    }

    private CompletionStage<Boolean> abortAfterAmbiguousPrepare(ZLinkAggregateFence fence) {
        return authorityStore
                .abortAggregate(fence, NEVER_CANCELLED)
                .handle(
                        (result, failure) ->
                                failure == null
                                        && (result == ZLinkAggregateAbortResult.ABORTED
                                                || result
                                                        == ZLinkAggregateAbortResult
                                                                .ALREADY_ABORTED));
    }

    private static List<Participant> canonical(List<Participant> participants) {
        return participants.stream()
                .sorted(
                        Comparator.comparing(
                                Participant::authorityKey,
                                ZLinkAggregateInventoryStore::compareKeys))
                .toList();
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }

    public record Participant(
            String authorityKey,
            ZLinkPlacementObjectKind objectKind,
            long objectGeneration,
            long authorityOwnerGeneration,
            String expectedStoreVersion,
            ZLinkAuthorityGenerationTransition ownerTransition,
            byte[] applicationAuthorityPayload,
            byte[] membershipMutation,
            String casStoreVersion) {
        public Participant(
                String authorityKey,
                ZLinkPlacementObjectKind objectKind,
                long objectGeneration,
                long authorityOwnerGeneration,
                String expectedStoreVersion,
                ZLinkAuthorityGenerationTransition ownerTransition,
                byte[] applicationAuthorityPayload,
                byte[] membershipMutation) {
            this(
                    authorityKey,
                    objectKind,
                    objectGeneration,
                    authorityOwnerGeneration,
                    expectedStoreVersion,
                    ownerTransition,
                    applicationAuthorityPayload,
                    membershipMutation,
                    expectedStoreVersion);
        }

        public Participant {
            if (authorityKey == null
                    || authorityKey.isBlank()
                    || expectedStoreVersion == null
                    || expectedStoreVersion.isBlank()) {
                throw new IllegalArgumentException("participant key and StoreVersion are required");
            }
            Objects.requireNonNull(objectKind, "objectKind");
            Objects.requireNonNull(ownerTransition, "ownerTransition");
            if (objectGeneration <= 0 || authorityOwnerGeneration <= 0) {
                throw new IllegalArgumentException("participant generations must be positive");
            }
            applicationAuthorityPayload =
                    Objects.requireNonNull(
                                    applicationAuthorityPayload, "applicationAuthorityPayload")
                            .clone();
            membershipMutation =
                    Objects.requireNonNull(membershipMutation, "membershipMutation").clone();
        }

        @Override
        public byte[] applicationAuthorityPayload() {
            return applicationAuthorityPayload.clone();
        }

        @Override
        public byte[] membershipMutation() {
            return membershipMutation.clone();
        }
    }

    public record Request(
            UUID aggregateId,
            long aggregateGeneration,
            long targetAttemptGeneration,
            List<Participant> participants,
            StreamPayload rootPayload,
            ZLinkMeshNodeDescriptorKey targetDescriptor,
            long targetDescriptorLifecycleGeneration,
            ZLinkPlacementCapacityBundle capacityBundle,
            ZLinkLocationOwnerToken targetOwner,
            String coordinatorExpectedStoreVersion) {
        public Request {
            Objects.requireNonNull(aggregateId, "aggregateId");
            if (aggregateId.equals(new UUID(0, 0))
                    || aggregateGeneration <= 0
                    || aggregateGeneration == Long.MAX_VALUE
                    || targetAttemptGeneration <= 0
                    || targetDescriptorLifecycleGeneration == 0) {
                throw new IllegalArgumentException(
                        "aggregate, attempt, and lifecycle generations are invalid");
            }
            participants = List.copyOf(Objects.requireNonNull(participants, "participants"));
            if (participants.isEmpty()) {
                throw new IllegalArgumentException("participants must contain at least one entry");
            }
            Set<String> keys = new HashSet<>();
            for (Participant participant : participants) {
                if (!keys.add(participant.authorityKey())) {
                    throw new IllegalArgumentException("participant authority keys must be unique");
                }
            }
            if (Objects.requireNonNull(rootPayload, "rootPayload").size() == 0) {
                throw new IllegalArgumentException("root must not be empty");
            }
            Objects.requireNonNull(targetDescriptor, "targetDescriptor");
            Objects.requireNonNull(capacityBundle, "capacityBundle");
            Objects.requireNonNull(targetOwner, "targetOwner");
            Objects.requireNonNull(
                    coordinatorExpectedStoreVersion, "coordinatorExpectedStoreVersion");
            if (targetOwner.ownerId() == null
                    || targetOwner.ownerId().isBlank()
                    || targetOwner.leaseGeneration() <= 0) {
                throw new IllegalArgumentException("target owner token is invalid");
            }
        }

        Participant representative() {
            return participants.get(
                    ZLinkAggregatePrepareRequest.representativeIndex(
                            participants, Participant::authorityKey));
        }

        /** Framework-issued identity for the immutable canonical root. */
        public String relocationReference() {
            return aggregateId.toString();
        }
    }

    public static final class Publication {
        private volatile CompletableFuture<Void> dispatch = CompletableFuture.completedFuture(null);
        private final java.util.concurrent.atomic.AtomicBoolean warned =
                new java.util.concurrent.atomic.AtomicBoolean();

        public CompletableFuture<Void> deferAuthorityCleanup() {
            dispatch = new CompletableFuture<>();
            return dispatch;
        }
    }

    public record Prepared(
            ZLinkAggregateFence fence,
            Request request,
            byte[] inventoryDigest,
            ZLinkAuthoritySnapshot representativeAuthority,
            Map<String, Long> targetGenerations,
            CompletableFuture<Void> firstMarker,
            CompletableFuture<Void> firstAuthority,
            Publication publication) {
        public void warnOnce(Throwable failure) {
            if (unwrap(failure) instanceof CancellationException) return;
            if (publication.warned.compareAndSet(false, true)) {
                ZLinkRuntimeMetrics.increment(
                        ZLinkRuntimeMetrics.Metric.RELOCATION_PUBLICATION_CLEAR_FAILED.metricName(),
                        Map.of(
                                ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(),
                                request.targetDescriptor().meshName()));
                ZLinkTelemetryOwner.log(
                        null,
                        Logger.getLogger(ZLinkAggregateRelocationCoordinator.class.getName()),
                        Level.WARNING,
                        () -> "Relocation cleanup incomplete for " + fence,
                        unwrap(failure));
            }
        }

        public Prepared(
                ZLinkAggregateFence fence,
                Request request,
                byte[] inventoryDigest,
                ZLinkAuthoritySnapshot representativeAuthority) {
            this(
                    fence,
                    request,
                    inventoryDigest,
                    representativeAuthority,
                    new ConcurrentHashMap<>(),
                    new CompletableFuture<>(),
                    new CompletableFuture<>(),
                    new Publication());
        }

        public Prepared(ZLinkAggregateFence fence, Request request, byte[] inventoryDigest) {
            this(fence, request, inventoryDigest, null);
        }

        public String expectedStoreVersion(String authorityKey) {
            if (representativeAuthority != null
                    && request.representative().authorityKey().equals(authorityKey)) {
                return representativeAuthority.storeVersion();
            }
            return request.participants().stream()
                    .filter(participant -> participant.authorityKey().equals(authorityKey))
                    .findFirst()
                    .orElseThrow()
                    .casStoreVersion();
        }

        private boolean markerless() {
            return representativeAuthority != null && representativeAuthority.isMarkerlessActor();
        }

        public Prepared {
            Objects.requireNonNull(fence, "fence");
            Objects.requireNonNull(request, "request");
            inventoryDigest = inventoryDigest.clone();
        }

        @Override
        public byte[] inventoryDigest() {
            return inventoryDigest.clone();
        }
    }

    public record Published(
            ZLinkAggregateFence fence,
            Request request,
            byte[] inventoryDigest,
            Map<String, Long> targetOwnerGenerations) {
        public Published {
            Objects.requireNonNull(request, "request");
            inventoryDigest = inventoryDigest.clone();
            targetOwnerGenerations = immutableOwnerGenerations(targetOwnerGenerations);
            if (!targetOwnerGenerations
                    .keySet()
                    .equals(
                            request.participants().stream()
                                    .map(Participant::authorityKey)
                                    .collect(Collectors.toSet()))) {
                throw new IllegalArgumentException(
                        "published owner generations do not match participants");
            }
        }

        public long targetOwnerGeneration(String authorityKey) {
            return ownerGeneration(targetOwnerGenerations, authorityKey);
        }

        @Override
        public byte[] inventoryDigest() {
            return inventoryDigest.clone();
        }
    }

    /** The prepare and commit results already owned by the target attempt. */
    public record TargetIngressAuthority(
            Supplier<Prepared> prepared, Supplier<Published> committed) {}

    /** Checks the exact target attempt's authority. */
    public CompletionStage<Boolean> confirmTargetIngress(
            TargetIngressAuthority stage,
            ZLinkAggregateFence fence,
            ZLinkLocationOwnerToken targetOwner,
            ZLinkLocationOwnerToken sourceOwner,
            ZLinkMeshNodeDescriptorKey targetNode,
            long targetNodeGeneration,
            RoutingId sourceNode,
            long sourceNodeGeneration,
            ExpectedParticipant participant,
            long authorityGeneration,
            ZLinkStoreCancellation cancellation) {
        return authorityStore
                .read(participant.authorityKey(), cancellation)
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || !matchesTargetOwner(snapshot, participant, targetOwner)
                                    || snapshot.allocation().state()
                                            != ZLinkPlacementAllocationState.ACTIVE
                                    || snapshot.authorityOwnerGeneration() != authorityGeneration
                                    || !snapshot.allocation().descriptor().equals(targetNode)
                                    || snapshot.allocation().descriptorLifecycleGeneration()
                                            != targetNodeGeneration) {
                                return false;
                            }
                            return matchesStageAuthority(
                                            stage,
                                            fence,
                                            snapshot,
                                            participant,
                                            targetOwner,
                                            sourceOwner,
                                            sourceNode,
                                            sourceNodeGeneration,
                                            targetNode)
                                    && ownerLeaseValid.test(targetOwner);
                        });
    }

    private static boolean matchesStageAuthority(
            TargetIngressAuthority stage,
            ZLinkAggregateFence fence,
            ZLinkAuthoritySnapshot snapshot,
            ExpectedParticipant participant,
            ZLinkLocationOwnerToken targetOwner,
            ZLinkLocationOwnerToken sourceOwner,
            RoutingId sourceNode,
            long sourceNodeGeneration,
            ZLinkMeshNodeDescriptorKey targetNode) {
        var relocation = snapshot.relocation();
        if (relocation == null) {
            // Normalization removes the relocation proof from Store. The exact commit result
            // identifies the owner generation this stage published.
            var committed = stage.committed().get();
            return committed != null
                    && committed.fence().aggregateId().equals(fence.aggregateId())
                    && committed.request().targetAttemptGeneration() == fence.aggregateGeneration()
                    && Objects.equals(
                            committed.targetOwnerGenerations().get(participant.authorityKey()),
                            snapshot.authorityOwnerGeneration());
        }
        var prepared = stage.prepared().get();
        if (prepared == null
                || !prepared.fence().aggregateId().equals(fence.aggregateId())
                || prepared.request().targetAttemptGeneration() != fence.aggregateGeneration()) {
            return false;
        }
        var publication = publicationForAttempt(snapshot, prepared.fence(), targetOwner);
        return relocation.hasReached("committed")
                && publication != null
                && publication.targetAttemptGeneration() == fence.aggregateGeneration()
                && publication.sourceOwnerId().equals(sourceOwner.ownerId())
                && publication.sourceOwnerLeaseGeneration() == sourceOwner.leaseGeneration()
                && publication.sourceNodeRid().equals(sourceNode)
                && publication.sourceNodeGeneration() == sourceNodeGeneration
                && publication.targetNodeRid().equals(targetNode.rid())
                && java.util.HexFormat.of()
                        .formatHex(prepared.inventoryDigest())
                        .equals(relocation.sourceInventorySha256());
    }

    private static List<ExpectedParticipant> expectedParticipants(Prepared prepared) {
        return prepared.request().participants().stream()
                .map(ZLinkAggregateRelocationCoordinator::expectedParticipant)
                .toList();
    }

    /** Reads provider-issued owner generations after a target commit. */
    public CompletionStage<Map<String, Long>> readTargetOwnerGenerations(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        return readTargetAuthorities(prepared, cancellation)
                .thenApply(
                        snapshots ->
                                snapshots.entrySet().stream()
                                        .collect(
                                                Collectors.toUnmodifiableMap(
                                                        Map.Entry::getKey,
                                                        entry ->
                                                                entry.getValue()
                                                                        .authorityOwnerGeneration())));
    }

    public CompletionStage<Map<String, ZLinkAuthoritySnapshot>> readTargetAuthorities(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(prepared, "prepared");
        Objects.requireNonNull(cancellation, "cancellation");
        if (prepared.markerless()) {
            return readStandaloneTargetAuthority(prepared, cancellation);
        }
        var expected = expectedParticipants(prepared);
        var fence = prepared.fence();
        var targetOwner = prepared.request().targetOwner();
        return requireAggregateProgress(fence, targetOwner, null, cancellation)
                .thenCompose(
                        marker -> {
                            Map<String, ZLinkAuthoritySnapshot> snapshots =
                                    new ConcurrentHashMap<>();
                            CompletableFuture<?>[] reads =
                                    expected.stream()
                                            .map(
                                                    participant ->
                                                            authorityStore
                                                                    .read(
                                                                            participant
                                                                                    .authorityKey(),
                                                                            cancellation)
                                                                    .thenAccept(
                                                                            read -> {
                                                                                var publication =
                                                                                        targetPublication(
                                                                                                read,
                                                                                                participant,
                                                                                                fence,
                                                                                                targetOwner);
                                                                                if (publication
                                                                                                == null
                                                                                        || !publication
                                                                                                .targetNodeRid()
                                                                                                .equals(
                                                                                                        marker.request()
                                                                                                                .targetDescriptor()
                                                                                                                .rid())) {
                                                                                    throw new RelocationDataLostException(
                                                                                            "target"
                                                                                                    + " owner"
                                                                                                    + " generation"
                                                                                                    + " differs:"
                                                                                                    + " "
                                                                                                    + participant
                                                                                                            .authorityKey());
                                                                                }
                                                                                snapshots.put(
                                                                                        participant
                                                                                                .authorityKey(),
                                                                                        (ZLinkAuthoritySnapshot)
                                                                                                read);
                                                                            })
                                                                    .toCompletableFuture())
                                            .toArray(CompletableFuture[]::new);
                            return CompletableFuture.allOf(reads)
                                    .thenApply(
                                            ignored -> {
                                                var generations = prepared.targetGenerations();
                                                for (var entry : snapshots.entrySet()) {
                                                    var row = entry.getValue();
                                                    generations.putIfAbsent(
                                                            entry.getKey(),
                                                            row.authorityOwnerGeneration());
                                                }
                                                return Map.copyOf(snapshots);
                                            });
                        });
    }

    private static ZLinkCanonicalRelocationAuthorityStateCodec.Published targetPublication(
            ZLinkAuthorityReadResult read,
            ExpectedParticipant participant,
            ZLinkAggregateFence fence,
            ZLinkLocationOwnerToken targetOwner) {
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                || !matchesTargetOwner(snapshot, participant, targetOwner)) return null;
        return publicationForAttempt(snapshot, fence, targetOwner);
    }

    private static ZLinkCanonicalRelocationAuthorityStateCodec.Published publicationForAttempt(
            ZLinkAuthoritySnapshot snapshot,
            ZLinkAggregateFence fence,
            ZLinkLocationOwnerToken targetOwner) {
        var publication =
                ZLinkAuthorityRelocation.publication(snapshot, fence.aggregateGeneration());
        return publication != null
                        && publication.aggregateId().equals(fence.aggregateId())
                        && publication.aggregateGeneration() == fence.aggregateGeneration()
                        && publication.targetOwnerId().equals(targetOwner.ownerId())
                        && publication.targetOwnerLeaseGeneration() == targetOwner.leaseGeneration()
                        && publication.targetNodeGeneration()
                                == snapshot.allocation().descriptorLifecycleGeneration()
                ? publication
                : null;
    }

    private static boolean matchesTargetOwner(
            ZLinkAuthoritySnapshot snapshot,
            ExpectedParticipant participant,
            ZLinkLocationOwnerToken targetOwner) {
        return snapshot.objectGeneration() == participant.objectGeneration()
                && ownerGenerationAdvanced(
                        participant.sourceAuthorityOwnerGeneration(),
                        snapshot.authorityOwnerGeneration())
                && snapshot.ownerId().equals(targetOwner.ownerId())
                && snapshot.ownerLeaseGeneration() == targetOwner.leaseGeneration();
    }

    private CompletionStage<Map<String, Long>> readPublishedOwnerGenerations(
            Prepared prepared, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(cancellation, "cancellation");
        var fence = prepared.fence();
        var targetOwner = prepared.request().targetOwner();
        Map<String, Long> generations = new LinkedHashMap<>();
        CompletionStage<Void> reads = CompletableFuture.completedFuture(null);
        for (Participant participant : prepared.request().participants()) {
            reads =
                    reads.thenCompose(
                            ignored ->
                                    authorityStore
                                            .read(participant.authorityKey(), cancellation)
                                            .thenCompose(
                                                    read -> {
                                                        if (!(read
                                                                        instanceof
                                                                        ZLinkAuthoritySnapshot
                                                                                snapshot)
                                                                || snapshot.objectGeneration()
                                                                        != participant
                                                                                .objectGeneration()
                                                                || !ownerGenerationMatches(
                                                                        participant,
                                                                        prepared.targetGenerations()
                                                                                .get(
                                                                                        participant
                                                                                                .authorityKey()),
                                                                        snapshot
                                                                                .authorityOwnerGeneration())
                                                                || !snapshot.ownerId()
                                                                        .equals(
                                                                                targetOwner
                                                                                        .ownerId())
                                                                || snapshot.ownerLeaseGeneration()
                                                                        != targetOwner
                                                                                .leaseGeneration()) {
                                                            return failed(
                                                                    new RelocationDataLostException(
                                                                            "committed relocation"
                                                                                    + " owner"
                                                                                    + " generation"
                                                                                    + " differs: "
                                                                                    + participant
                                                                                            .authorityKey()));
                                                        }
                                                        var payload =
                                                                ZLinkAuthorityRelocation
                                                                        .publication(
                                                                                snapshot,
                                                                                fence
                                                                                        .aggregateGeneration());
                                                        // The committed aggregate remains the
                                                        // proof after its relocation slot is
                                                        // cleared.
                                                        if (payload != null
                                                                && payload.aggregateId()
                                                                        .equals(fence.aggregateId())
                                                                && (payload.aggregateGeneration()
                                                                                != fence
                                                                                        .aggregateGeneration()
                                                                        || !payload.targetOwnerId()
                                                                                .equals(
                                                                                        targetOwner
                                                                                                .ownerId())
                                                                        || payload
                                                                                        .targetOwnerLeaseGeneration()
                                                                                != targetOwner
                                                                                        .leaseGeneration())) {
                                                            return failed(
                                                                    new RelocationDataLostException(
                                                                            "committed relocation"
                                                                                    + " publication"
                                                                                    + " differs: "
                                                                                    + participant
                                                                                            .authorityKey()));
                                                        }
                                                        generations.put(
                                                                participant.authorityKey(),
                                                                snapshot
                                                                        .authorityOwnerGeneration());
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    }));
        }
        return reads.thenApply(ignored -> Map.copyOf(generations));
    }

    private static boolean ownerGenerationAdvanced(long sourceGeneration, long actualGeneration) {
        return actualGeneration > sourceGeneration;
    }

    private static boolean ownerGenerationMatches(
            Participant participant, Long plannedGeneration, long actualGeneration) {
        long sourceGeneration = participant.authorityOwnerGeneration();
        if (participant.ownerTransition() == ZLinkAuthorityGenerationTransition.PRESERVE) {
            return actualGeneration == sourceGeneration;
        }
        if (plannedGeneration != null && plannedGeneration > 0) {
            return actualGeneration == plannedGeneration;
        }
        return actualGeneration > sourceGeneration;
    }

    private CompletionStage<ZLinkAggregateProgressSnapshot> requireAggregateProgress(
            ZLinkAggregateFence fence,
            ZLinkLocationOwnerToken targetOwner,
            byte[] expectedInventoryDigest,
            ZLinkStoreCancellation cancellation) {
        return authorityStore
                .readAggregateProgress(fence, cancellation)
                .thenCompose(
                        value -> {
                            if (value.isEmpty()) {
                                return failed(
                                        new RelocationDataLostException(
                                                "committed aggregate progress marker is missing"));
                            }
                            ZLinkAggregateProgressSnapshot marker = value.get();
                            boolean valid =
                                    marker.fence().equals(fence)
                                            && marker.request().targetOwner().equals(targetOwner)
                                            && (expectedInventoryDigest == null
                                                    || Arrays.equals(
                                                            marker.request().inventoryDigest(),
                                                            expectedInventoryDigest));
                            return valid
                                    ? CompletableFuture.completedFuture(marker)
                                    : failed(
                                            new RelocationDataLostException(
                                                    "aggregate progress marker fence differs"));
                        });
    }

    private static Map<String, Long> immutableOwnerGenerations(Map<String, Long> generations) {
        Objects.requireNonNull(generations, "targetOwnerGenerations");
        if (generations.isEmpty()
                || generations.entrySet().stream()
                        .anyMatch(
                                entry ->
                                        entry.getKey() == null
                                                || entry.getKey().isBlank()
                                                || entry.getValue() == null
                                                || entry.getValue() <= 0)) {
            throw new IllegalArgumentException("target owner generations are invalid");
        }
        return Map.copyOf(generations);
    }

    private static long ownerGeneration(Map<String, Long> generations, String authorityKey) {
        Long generation = generations.get(Objects.requireNonNull(authorityKey, "authorityKey"));
        if (generation == null) {
            throw new IllegalArgumentException(
                    "authority key is absent from owner generations: " + authorityKey);
        }
        return generation;
    }

    public static final class AuthorityConflictException extends RuntimeException {
        private final Object result;

        public AuthorityConflictException(Object result) {
            super(
                    "aggregate relocation authority operation was rejected: "
                            + (result == null ? "null" : result.getClass().getSimpleName()));
            this.result = result;
        }

        public Object result() {
            return result;
        }
    }

    public static final class RelocationDataLostException extends ZLinkFrameworkException {
        public RelocationDataLostException(String message) {
            this(message, null);
        }

        RelocationDataLostException(String message, Throwable cause) {
            super(ZLinkFrameworkErrorKind.DATA_LOST, message, cause);
        }
    }

    /** The source seal must remain closed until recovery resolves prepare. */
    public static final class PreparationOutcomeUnknownException extends RuntimeException {
        private final Prepared prepared;

        public PreparationOutcomeUnknownException(
                String message, Throwable cause, Prepared prepared) {
            super(message, cause);
            this.prepared = Objects.requireNonNull(prepared, "prepared");
        }

        public Prepared prepared() {
            return prepared;
        }
    }

    private record Attempt<T>(T result, Throwable failure) {}
}
