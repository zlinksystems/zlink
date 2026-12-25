package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import java.util.stream.IntStream;

/** Applies owner-lease admission to authority-derived runtime projections. */
public final class ZLinkLiveLocationRows {
    /** Outcome of a single owner lease read shared by discovery and peer owner tracking. */
    public record LeaseReadOutcome(
            ZLinkOwnerLeaseReadOrder.ReadIdentity identity,
            ZLinkOwnerLeaseReadResult result,
            Throwable failure) {}

    /** Receives each owner's lease answer together with that owner's listed descriptors. */
    @FunctionalInterface
    interface OwnerLeaseReadConsumer {
        void accept(
                String ownerId,
                List<ZLinkMeshNodeDescriptor> descriptors,
                LeaseReadOutcome outcome);
    }

    record MeshNodesLeaseScan(List<ZLinkMeshNodeDescriptor> liveNodes, Throwable firstFailure) {}

    private final ZLinkOwnerLeaseTracker leaseTracker;
    private final Duration routeCacheMaxAge;
    private final Duration ownerLeaseRenewInterval;

    public static ZLinkLiveLocationRows create(
            ZLinkRegisteredLocationStores stores, ZLinkLocationOptions options) {
        Objects.requireNonNull(stores, "stores");
        Objects.requireNonNull(options, "options");
        return new ZLinkLiveLocationRows(
                new ZLinkOwnerLeaseTracker(stores.unifiedStore(), options.pollingInterval()),
                options.routeCacheMaxAge(),
                options.ownerLeaseRenewInterval());
    }

    ZLinkLiveLocationRows(ZLinkOwnerLeaseTracker leaseTracker, Duration routeCacheMaxAge) {
        this(leaseTracker, routeCacheMaxAge, ZLinkServiceRuntimeRules.OWNER_LEASE_RENEW_INTERVAL);
    }

    ZLinkLiveLocationRows(
            ZLinkOwnerLeaseTracker leaseTracker,
            Duration routeCacheMaxAge,
            Duration ownerLeaseRenewInterval) {
        this.leaseTracker = Objects.requireNonNull(leaseTracker, "leaseTracker");
        this.routeCacheMaxAge = Objects.requireNonNull(routeCacheMaxAge, "routeCacheMaxAge");
        this.ownerLeaseRenewInterval =
                Objects.requireNonNull(ownerLeaseRenewInterval, "ownerLeaseRenewInterval");
        if (ownerLeaseRenewInterval.isZero() || ownerLeaseRenewInterval.isNegative()) {
            throw new IllegalArgumentException("ownerLeaseRenewInterval must be positive.");
        }
    }

    CompletionStage<List<ZLinkMeshNodeDescriptor>> meshNodes(List<ZLinkMeshNodeDescriptor> rows) {
        return meshNodes(rows, () -> false);
    }

    CompletionStage<List<ZLinkMeshNodeDescriptor>> meshNodes(
            List<ZLinkMeshNodeDescriptor> rows, ZLinkStoreCancellation.Admission cancellation) {
        return live(
                rows,
                ZLinkMeshNodeDescriptor::ownerId,
                ZLinkMeshNodeDescriptor::leaseGeneration,
                cancellation);
    }

    /**
     * Reads each distinct owner's lease once for this snapshot (without skipping for {@code
     * PollingInterval}) and reports each owner's answer as soon as it arrives so a slow owner does
     * not delay updates for other owners.
     */
    CompletionStage<MeshNodesLeaseScan> scanMeshNodes(
            long storeEpoch,
            List<ZLinkMeshNodeDescriptor> rows,
            ZLinkStoreCancellation.Admission cancellation,
            OwnerLeaseReadConsumer onOwnerLeaseRead) {
        Map<String, List<ZLinkMeshNodeDescriptor>> descriptorsByOwner = new LinkedHashMap<>();
        for (ZLinkMeshNodeDescriptor row : rows) {
            descriptorsByOwner
                    .computeIfAbsent(row.ownerId(), ignored -> new ArrayList<>())
                    .add(row);
        }
        Map<String, LeaseReadOutcome> outcomes = new ConcurrentHashMap<>();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        List<CompletableFuture<Void>> reads = new ArrayList<>(descriptorsByOwner.size());
        for (Map.Entry<String, List<ZLinkMeshNodeDescriptor>> ownerEntry :
                descriptorsByOwner.entrySet()) {
            String ownerId = ownerEntry.getKey();
            List<ZLinkMeshNodeDescriptor> ownerDescriptors = List.copyOf(ownerEntry.getValue());
            reads.add(
                    leaseTracker
                            .refreshOwnerLease(ownerId, cancellation)
                            .<Void>handle(
                                    (read, failure) -> {
                                        LeaseReadOutcome outcome;
                                        if (failure != null) {
                                            firstFailure.compareAndSet(null, failure);
                                            outcome =
                                                    new LeaseReadOutcome(
                                                            new ZLinkOwnerLeaseReadOrder
                                                                    .ReadIdentity(storeEpoch, 0L),
                                                            null,
                                                            failure);
                                        } else {
                                            outcome =
                                                    new LeaseReadOutcome(
                                                            new ZLinkOwnerLeaseReadOrder
                                                                    .ReadIdentity(
                                                                    storeEpoch, read.sequence()),
                                                            read.result(),
                                                            null);
                                        }
                                        outcomes.put(ownerId, outcome);
                                        onOwnerLeaseRead.accept(ownerId, ownerDescriptors, outcome);
                                        return null;
                                    })
                            .toCompletableFuture());
        }
        return CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new))
                .thenApply(
                        ignored -> {
                            Throwable failure = firstFailure.get();
                            if (failure != null) {
                                return new MeshNodesLeaseScan(List.of(), failure);
                            }
                            List<ZLinkMeshNodeDescriptor> liveRows = new ArrayList<>(rows.size());
                            for (ZLinkMeshNodeDescriptor row : rows) {
                                LeaseReadOutcome outcome = outcomes.get(row.ownerId());
                                if (outcome != null
                                        && outcome.failure() == null
                                        && leaseTracker.isAdmitted(
                                                row.ownerId(),
                                                row.leaseGeneration(),
                                                outcome.result())) {
                                    liveRows.add(row);
                                }
                            }
                            return new MeshNodesLeaseScan(liveRows, null);
                        });
    }

    public CompletionStage<List<ZLinkClientServerServerDescriptor>> clientServers(
            List<ZLinkClientServerServerDescriptor> rows) {
        return live(
                rows,
                ZLinkClientServerServerDescriptor::ownerId,
                ZLinkClientServerServerDescriptor::leaseGeneration,
                () -> false);
    }

    private <T> CompletionStage<List<T>> live(
            List<T> rows,
            Function<T, String> ownerId,
            ToLongFunction<T> generation,
            ZLinkStoreCancellation.Admission cancellation) {
        List<CompletableFuture<Boolean>> liveness =
                rows.stream()
                        .map(
                                row ->
                                        leaseTracker
                                                .remainingAdmissionLifetime(
                                                        ownerId.apply(row),
                                                        generation.applyAsLong(row),
                                                        cancellation)
                                                .thenApply(remaining -> remaining != null)
                                                .toCompletableFuture())
                        .toList();
        return CompletableFuture.allOf(liveness.toArray(CompletableFuture[]::new))
                .thenApply(
                        ignored ->
                                IntStream.range(0, rows.size())
                                        .filter(index -> liveness.get(index).join())
                                        .mapToObj(rows::get)
                                        .toList());
    }

    CompletionStage<Duration> ownerLeaseRemaining(String ownerId, long ownerLeaseGeneration) {
        return leaseTracker.remainingAdmissionLifetime(ownerId, ownerLeaseGeneration);
    }

    /** Whether the owner lease still admits the given lease generation (§3.5.3 permit reclaim). */
    public CompletionStage<Boolean> ownerLeaseLive(String ownerId, long ownerLeaseGeneration) {
        return ownerLeaseRemaining(ownerId, ownerLeaseGeneration)
                .thenApply(remaining -> remaining != null);
    }

    boolean hasObservedLiveLease(ZLinkMeshNodeDescriptor node) {
        return leaseTracker.hasObservedLiveLease(node.ownerId(), node.leaseGeneration());
    }

    CompletionStage<ZLinkOwnerLeaseTracker.LeaseAdmission> leaseAdmission(
            String ownerId, long ownerLeaseGeneration) {
        return leaseTracker.leaseAdmission(ownerId, ownerLeaseGeneration);
    }

    Duration routeCacheMaxAge() {
        return routeCacheMaxAge;
    }

    Duration ownerLeaseRenewInterval() {
        return ownerLeaseRenewInterval;
    }
}
