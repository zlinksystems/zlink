package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkDescriptorWriteIntent.AutomaticRidRejoin;
import systems.zlink.framework.runtime.internal.locations.ZLinkDescriptorWriteIntent.FixedRidNewClaim;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkMeshNodeMonitoringProjection;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

/** Publishes MeshNode discovery descriptors under the host owner lease. */
public final class ZLinkObjectServerDescriptorPublisher {
    /**
     * Learns of a descriptor that the Store holds. {@code whileOwned} runs a change unless that
     * Store was replaced in the meantime.
     */
    @FunctionalInterface
    public interface PublicationObserver {
        CompletionStage<Void> observe(
                ZLinkMeshNodeDescriptor descriptor,
                Function<Runnable, CompletionStage<Boolean>> whileOwned);
    }

    private final ZLinkLocationRepository store;
    private final ZLinkLocationRuntime runtime;
    private final ZLinkFrameworkRegistration registration;
    private final Map<String, ZLinkInternalMeshNode> nodes;
    private final PublicationObserver observePublication;
    private final AtomicLong revision = new AtomicLong(1);
    private final Map<String, Claim> claims = new ConcurrentHashMap<>();
    // Guarded by itself. Records removal and in-flight updateMeshNode calls so remove() waits for
    // already started writes and blocks later writes from recreating a removed descriptor.
    private final List<CompletableFuture<Void>> inFlightWrites = new ArrayList<>();
    private boolean draining;
    private boolean removing;
    // Option changes recorded and option changes a publication has confirmed. A publication reads
    // the node values after it samples the change count, so a confirmed count never covers a value
    // the Store has not received; a failed publication confirms nothing and the next renewal
    // retries.
    private final AtomicLong changes = new AtomicLong();
    private final AtomicLong confirmed = new AtomicLong();

    public ZLinkObjectServerDescriptorPublisher(
            ZLinkLocationRepository store,
            ZLinkLocationRuntime runtime,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalMeshNode> nodes,
            PublicationObserver observePublication) {
        this.store = store;
        this.runtime = runtime;
        this.registration = registration;
        this.nodes = Map.copyOf(nodes);
        this.observePublication = java.util.Objects.requireNonNull(observePublication);
    }

    /** Records that a runtime option changed a value every descriptor reads. */
    public void markChanged() {
        changes.incrementAndGet();
    }

    /**
     * Publishes a recorded option change; the change stays recorded until a publication confirms
     * it, so the next owner lease renewal publishes it again.
     */
    public CompletionStage<Void> publishChanged(ZLinkFrameworkRuntimeState state) {
        return changes.get() != confirmed.get()
                ? publish(state)
                : CompletableFuture.completedFuture(null);
    }

    public CompletionStage<Void> publish(ZLinkFrameworkRuntimeState state) {
        return publish(state, runtime::currentOwnerToken);
    }

    private CompletionStage<Void> publish(
            ZLinkFrameworkRuntimeState state, Supplier<ZLinkLocationOwnerToken> publicationOwner) {
        long seen = changes.get();
        return publishDescriptors(state, publicationOwner)
                .thenRun(() -> confirmed.accumulateAndGet(seen, Math::max));
    }

    private CompletionStage<Void> publishDescriptors(
            ZLinkFrameworkRuntimeState state, Supplier<ZLinkLocationOwnerToken> publicationOwner) {
        boolean drainingWrite = state == ZLinkFrameworkRuntimeState.DRAINING;
        List<CompletableFuture<Void>> priorWrites = List.of();
        synchronized (inFlightWrites) {
            if (drainingWrite) {
                draining = true;
                priorWrites = List.copyOf(inFlightWrites);
            } else if (draining || removing) {
                return CompletableFuture.completedFuture(null);
            }
        }
        if (drainingWrite && !priorWrites.isEmpty()) {
            return runtime.withinRenewTimeout(all(priorWrites))
                    .handle((ignored, failure) -> null)
                    .thenCompose(ignored -> publishDescriptorsAfterOrder(state, publicationOwner));
        }
        return publishDescriptorsAfterOrder(state, publicationOwner);
    }

    private CompletionStage<Void> publishDescriptorsAfterOrder(
            ZLinkFrameworkRuntimeState state, Supplier<ZLinkLocationOwnerToken> publicationOwner) {
        boolean drainingWrite = state == ZLinkFrameworkRuntimeState.DRAINING;
        ZLinkLocationOwnerToken owner;
        try {
            owner = publicationOwner.get();
        } catch (ZLinkFrameworkException ownerAdmissionClosed) {
            // Location runtime §5: an expired owner does not publish a descriptor.
            return CompletableFuture.failedFuture(
                    new UnconfirmedPublicationException(ownerAdmissionClosed));
        }
        List<CompletionStage<?>> writes = new ArrayList<>();
        for (ZLinkMeshNodeDescriptor fresh : descriptors(owner, state)) {
            Claim attempt =
                    claims.compute(
                            fresh.meshName(), (name, current) -> nextClaim(current, owner, fresh));
            writes.add(
                    CompletableFuture.completedFuture(null)
                            .thenCompose(
                                    ignored ->
                                            runtime.writeDescriptor(
                                                    () -> writeClaim(attempt, drainingWrite))));
        }
        // §5: only the complete batch confirms the lease that every descriptor names.
        return requirePublicationResults(writes).thenRun(() -> runtime.descriptorPublished(owner));
    }

    private static Claim nextClaim(
            Claim current, ZLinkLocationOwnerToken owner, ZLinkMeshNodeDescriptor fresh) {
        if (current == null) return new Claim(owner, fresh, false, false);
        boolean sameOwnerId = current.owner().ownerId().equals(owner.ownerId());
        boolean confirmed = current.everConfirmed() && sameOwnerId;
        boolean unsettled =
                current.owner().equals(owner) && !confirmed && current.descriptor() != null;
        return unsettled
                ? current
                : new Claim(
                        owner,
                        fresh,
                        confirmed,
                        !confirmed && (current.rejoins() || current.everConfirmed()));
    }

    private CompletionStage<Void> writeClaim(Claim attempt, boolean drainingWrite) {
        ZLinkMeshNodeDescriptor descriptor = attempt.descriptor();
        CompletableFuture<Void> pending = new CompletableFuture<>();
        synchronized (inFlightWrites) {
            if (removing) {
                return CompletableFuture.failedFuture(
                        new UnconfirmedPublicationException(
                                new IllegalStateException("Descriptor publisher is removing")));
            }
            if (draining && !drainingWrite) {
                return CompletableFuture.completedFuture(null);
            }
            inFlightWrites.add(pending);
        }
        CompletionStage<ZLinkLocationWriteResult> update;
        try {
            update = store.updateMeshNode(descriptor, intentOf(attempt));
        } catch (Throwable failure) {
            finishWrite(pending);
            return CompletableFuture.failedFuture(failure);
        }
        return update.whenComplete((result, failure) -> finishWrite(pending))
                .thenCompose(
                        result ->
                                result.status() == ZLinkLocationWriteStatus.STORED
                                        ? CompletableFuture.<Void>completedFuture(null)
                                        : rejected(attempt, result.status()))
                .thenCompose(
                        ignored -> {
                            boolean settled =
                                    claims.replace(
                                            descriptor.meshName(),
                                            attempt,
                                            new Claim(attempt.owner(), null, true, false));
                            if (!settled) return CompletableFuture.completedFuture(null);
                            synchronized (inFlightWrites) {
                                if (removing) return CompletableFuture.completedFuture(null);
                            }
                            var node = nodes.get(descriptor.meshName());
                            var fence =
                                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                                            descriptor.rid(),
                                            descriptor.lifecycleGeneration(),
                                            descriptor.ownerId(),
                                            descriptor.leaseGeneration());
                            // A replaced Store clears the fence, and this owner must not return
                            // after that.
                            return runtime.runIfOwnerRemains(
                                            attempt.owner(),
                                            () -> {
                                                node.confirmLocalOwnerFence(fence);
                                                if (descriptor.state()
                                                        == ZLinkFrameworkRuntimeState.SERVING) {
                                                    node.markServiceReady();
                                                }
                                            })
                                    .thenCompose(
                                            ran ->
                                                    ran
                                                            ? observePublication.observe(
                                                                    descriptor,
                                                                    work ->
                                                                            runtime
                                                                                    .runIfOwnerRemains(
                                                                                            attempt
                                                                                                    .owner(),
                                                                                            work))
                                                            : CompletableFuture
                                                                    .<Void>completedFuture(null));
                        });
    }

    private void finishWrite(CompletableFuture<Void> pending) {
        synchronized (inFlightWrites) {
            inFlightWrites.remove(pending);
        }
        pending.complete(null);
    }

    private ZLinkDescriptorWriteIntent intentOf(Claim attempt) {
        if (attempt.everConfirmed()) return ZLinkLocationWriteIntent.RENEW;
        if (hasFixedRid(attempt)) return FixedRidNewClaim.FIXED_RID_NEW_CLAIM;
        return attempt.rejoins()
                ? AutomaticRidRejoin.AUTOMATIC_RID_REJOIN
                : ZLinkLocationWriteIntent.NEW_CLAIM;
    }

    private boolean hasFixedRid(Claim attempt) {
        return registration.meshNodes().stream()
                .filter(node -> node.meshName().equals(attempt.descriptor().meshName()))
                .anyMatch(MeshNodeRegistration::hasExplicitRoutingId);
    }

    /** What a write the Store did not apply means for this host (§5.1). */
    private CompletionStage<Void> rejected(Claim attempt, ZLinkLocationWriteStatus status) {
        ZLinkMeshNodeDescriptor descriptor = attempt.descriptor();
        String message =
                "MeshNode descriptor publication failed [mesh="
                        + descriptor.meshName()
                        + ", status="
                        + status
                        + "]";
        if (status == ZLinkLocationWriteStatus.REJECTED_CONFLICT && attempt.rejoins()) {
            // The other node may end, so a fixed RID is tried again at each renewal.
            return CompletableFuture.failedFuture(
                    hasFixedRid(attempt)
                            ? new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.UNAVAILABLE, message)
                            : new RoutingIdCollisionException(message));
        }
        return store.readOwnerLease(attempt.owner().ownerId())
                .thenAccept(
                        lease -> {
                            // The lease ended first, so the next renewal joins again.
                            if (!(lease instanceof ZLinkOwnerLeaseFound found)
                                    || !found.token().equals(attempt.owner()))
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE, message);
                            throw new ZLinkLocationStoreFailureException(
                                    ZLinkFrameworkErrorKind.NOT_CONFIGURED, message, null);
                        });
    }

    public CompletionStage<Void> recoverAfterOwnerLease(
            ZLinkFrameworkRuntimeState state, ZLinkLocationOwnerToken previousOwner) {
        if (previousOwner == null) {
            return publish(state, runtime::descriptorPublicationOwnerToken);
        }
        List<CompletionStage<?>> removals = new ArrayList<>();
        for (MeshNodeRegistration configured : registration.meshNodes()) {
            Claim current = claims.get(configured.meshName());
            if (current != null && current.everConfirmed()) continue;
            ZLinkInternalMeshNode node = nodes.get(configured.meshName());
            if (node != null) {
                // Part of this publication: it ends within the renew timeout like the writes.
                removals.add(
                        runtime.writeDescriptor(
                                () ->
                                        store.removeMeshNode(
                                                new ZLinkMeshNodeDescriptorKey(
                                                        configured.meshName(),
                                                        node.status().routingId()),
                                                previousOwner)));
            }
        }
        return requirePublicationResults(removals)
                .thenCompose(ignored -> publish(state, runtime::descriptorPublicationOwnerToken));
    }

    public CompletionStage<Void> remove() {
        return remove(() -> false);
    }

    public CompletionStage<Void> remove(ZLinkStoreCancellation cancellation) {
        List<CompletableFuture<Void>> pending;
        synchronized (inFlightWrites) {
            removing = true;
            pending = List.copyOf(inFlightWrites);
        }
        return runtime.withinRenewTimeout(all(pending))
                .handle((ignored, failure) -> null)
                .thenCompose(ignored -> removeAll(cancellation));
    }

    private CompletionStage<Void> removeAll(ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) {
            return CompletableFuture.completedFuture(null);
        }
        ZLinkLocationOwnerToken owner;
        try {
            owner = runtime.descriptorPublicationOwnerToken();
        } catch (ZLinkFrameworkException noLiveLease) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletionStage<?>> removals = new ArrayList<>();
        for (MeshNodeRegistration configured : registration.meshNodes()) {
            ZLinkInternalMeshNode node = nodes.get(configured.meshName());
            if (node != null) {
                removals.add(
                        store.removeMeshNode(
                                new ZLinkMeshNodeDescriptorKey(
                                        configured.meshName(), node.status().routingId()),
                                owner,
                                cancellation));
            }
        }
        return all(removals);
    }

    private List<ZLinkMeshNodeDescriptor> descriptors(
            ZLinkLocationOwnerToken owner, ZLinkFrameworkRuntimeState state) {
        List<ZLinkMeshNodeDescriptor> descriptors = new ArrayList<>();
        for (MeshNodeRegistration configured : registration.meshNodes()) {
            ZLinkInternalMeshNode node = nodes.get(configured.meshName());
            if (node != null) {
                descriptors.add(descriptor(configured, node, owner, state));
            }
        }
        return List.copyOf(descriptors);
    }

    private ZLinkMeshNodeDescriptor descriptor(
            MeshNodeRegistration configured,
            ZLinkInternalMeshNode node,
            ZLinkLocationOwnerToken owner,
            ZLinkFrameworkRuntimeState state) {
        long descriptorRevision = revision.getAndIncrement();
        ZLinkMeshNodeMonitoringProjection placement =
                ZLinkMeshNodeMonitoringProjection.fromRegistration(
                        configured, descriptorRevision, node.placementWeight());
        return new ZLinkMeshNodeDescriptor(
                configured.meshName(),
                node.status().routingId(),
                node.status().lifecycleGeneration(),
                descriptorRevision,
                node.advertisedEndpoint(),
                node.channelWeights(),
                registration.applicationVersion(),
                placement.objectCapabilities(),
                configured.objectServer()
                        ? ZLinkMeshNodeObjectRole.SERVER
                        : configured.objectRoleEnabled()
                                ? ZLinkMeshNodeObjectRole.CLIENT
                                : ZLinkMeshNodeObjectRole.NONE,
                configured.objectServer()
                        ? Optional.of(configured.entrySpotId())
                        : Optional.empty(),
                placement.placementWeight(),
                placement.objectCapacity(),
                new ZLinkActivationConcurrency(
                        placement.activationConcurrency().active(),
                        placement.activationConcurrency().limit()),
                registration.maintenanceWave(),
                state,
                //  The published security identity must be the value peers see
                //  in the admission descriptor (the plaintext-transport
                //  placeholder), not this node's routing id: auto-connect turns
                //  this row back into the expected admission identity.
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.now());
    }

    /**
     * Classifies the completed batch once: a definite failure takes priority over an unknown
     * result.
     */
    private static CompletionStage<Void> requirePublicationResults(
            List<CompletionStage<?>> operations) {
        List<CompletableFuture<Throwable>> results =
                operations.stream()
                        .map(
                                operation ->
                                        operation
                                                .handle(
                                                        (ignored, failure) -> {
                                                            while (failure
                                                                            instanceof
                                                                            CompletionException
                                                                    && failure.getCause() != null) {
                                                                failure = failure.getCause();
                                                            }
                                                            return failure;
                                                        })
                                                .toCompletableFuture())
                        .toList();
        return all(results)
                .thenCompose(
                        ignored -> {
                            Throwable unavailable = null;
                            for (CompletableFuture<Throwable> result : results) {
                                Throwable failure = result.getNow(null);
                                if (failure == null) {
                                    continue;
                                }
                                if (!(failure instanceof UnconfirmedPublicationException
                                        || failure instanceof TimeoutException
                                        || failure
                                                        instanceof
                                                        ZLinkFrameworkException frameworkFailure
                                                && frameworkFailure.kind()
                                                        == ZLinkFrameworkErrorKind.UNAVAILABLE)) {
                                    return CompletableFuture.failedFuture(failure);
                                }
                                // The most telling cause wins: a Store failure over a timeout, and
                                // either over a release wait, so one MeshNode still in its release
                                // wait does not hide another one's real failure.
                                if (unavailable == null
                                        || causeRank(failure) > causeRank(unavailable)) {
                                    unavailable = failure;
                                }
                            }
                            return unavailable == null
                                    ? CompletableFuture.completedFuture(null)
                                    : CompletableFuture.failedFuture(
                                            unavailable instanceof UnconfirmedPublicationException
                                                    ? unavailable
                                                    : new UnconfirmedPublicationException(
                                                            unavailable));
                        });
    }

    private static int causeRank(Throwable failure) {
        if (failure instanceof ZLinkReleaseWaitPendingException
                || failure instanceof UnconfirmedPublicationException unconfirmed
                        && unconfirmed.releaseWaitPending()) return 0;
        return failure instanceof TimeoutException ? 1 : 2;
    }

    private static CompletionStage<Void> all(List<? extends CompletionStage<?>> stages) {
        return CompletableFuture.allOf(
                stages.stream()
                        .map(CompletionStage::toCompletableFuture)
                        .toArray(CompletableFuture[]::new));
    }

    /**
     * The publication of one mesh under one OwnerId.
     *
     * @param descriptor what is still written, or {@code null} once the Store confirmed it
     * @param everConfirmed whether the Store has held a descriptor with this OwnerId
     * @param rejoins whether the Store held one with an earlier OwnerId of this process
     */
    private record Claim(
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptor descriptor,
            boolean everConfirmed,
            boolean rejoins) {}

    /** A running host found another node under its automatic RID (Listener identity §6.2). */
    public static final class RoutingIdCollisionException extends IllegalStateException {
        RoutingIdCollisionException(String message) {
            super(message);
        }
    }

    /**
     * Location runtime §5 and §10: the publication result is unknown, so the host stays Preparing
     * and publishes again at the next owner lease renewal. A definite Store result is reported as a
     * {@link systems.zlink.framework.errors.ZLinkConfigurationException} instead.
     */
    public static final class UnconfirmedPublicationException extends IllegalStateException
            implements ZLinkLocationStoreFailure {
        public UnconfirmedPublicationException(Throwable cause) {
            super("MeshNode descriptor publication is not confirmed: " + cause.getMessage(), cause);
        }

        /**
         * MeshNode §3.3: every unconfirmed write is a fixed RID claim still inside its normal
         * release wait, so the host is Preparing as designed rather than because the Store failed.
         */
        public boolean releaseWaitPending() {
            return getCause() instanceof ZLinkReleaseWaitPendingException;
        }
    }
}
