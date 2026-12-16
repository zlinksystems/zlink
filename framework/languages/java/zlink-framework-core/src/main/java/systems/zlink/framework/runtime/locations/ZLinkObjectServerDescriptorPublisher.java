package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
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
import java.util.function.Supplier;

/** Publishes MeshNode discovery descriptors under the host owner lease. */
public final class ZLinkObjectServerDescriptorPublisher {
    private final ZLinkLocationRepository store;
    private final ZLinkLocationRuntime runtime;
    private final ZLinkFrameworkRegistration registration;
    private final Map<String, ZLinkInternalMeshNode> nodes;
    private final java.util.function.Function<ZLinkMeshNodeDescriptor, CompletionStage<Void>>
            observePublication;
    private final AtomicLong revision = new AtomicLong(1);
    private final Map<String, Claim> claims = new ConcurrentHashMap<>();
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
            java.util.function.Function<ZLinkMeshNodeDescriptor, CompletionStage<Void>>
                    observePublication) {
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
        ZLinkLocationOwnerToken owner;
        try {
            owner = publicationOwner.get();
        } catch (ZLinkFrameworkException ownerAdmissionClosed) {
            // Location runtime §5: an expired owner does not publish a descriptor.
            return CompletableFuture.failedFuture(
                    new UnconfirmedPublicationException(ownerAdmissionClosed));
        }
        long leaseGeneration = owner.leaseGeneration();
        List<CompletionStage<?>> writes = new ArrayList<>();
        for (ZLinkMeshNodeDescriptor fresh : descriptors(owner, state)) {
            String meshName = fresh.meshName();
            Claim current = claims.get(meshName);
            boolean confirmed = current != null && current.everConfirmed();
            boolean pending =
                    current != null
                            && current.leaseGeneration() == leaseGeneration
                            && !confirmed
                            && current.descriptor() != null;
            ZLinkMeshNodeDescriptor descriptor = pending ? current.descriptor() : fresh;
            Claim attempt = pending ? current : new Claim(leaseGeneration, descriptor, confirmed);
            claims.put(meshName, attempt);
            ZLinkDescriptorWriteIntent intent =
                    confirmed
                            ? ZLinkLocationWriteIntent.RENEW
                            : registration.meshNodes().stream()
                                            .filter(
                                                    candidate ->
                                                            candidate
                                                                    .meshName()
                                                                    .equals(descriptor.meshName()))
                                            .anyMatch(MeshNodeRegistration::hasExplicitRoutingId)
                                    ? systems.zlink.framework.runtime.internal.locations
                                            .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                            .FIXED_RID_NEW_CLAIM
                                    : ZLinkLocationWriteIntent.NEW_CLAIM;
            writes.add(
                    CompletableFuture.completedFuture(null)
                            .thenCompose(
                                    ignored ->
                                            runtime.writeDescriptor(
                                                    new ZLinkMeshNodeDescriptorKey(
                                                            descriptor.meshName(),
                                                            descriptor.rid()),
                                                    () ->
                                                            store.updateMeshNode(descriptor, intent)
                                                                    .thenCompose(
                                                                            result -> {
                                                                                if (result.status()
                                                                                        != ZLinkLocationWriteStatus
                                                                                                .STORED) {
                                                                                    throw new ZLinkLocationStoreFailureException(
                                                                                            ZLinkFrameworkErrorKind
                                                                                                    .NOT_CONFIGURED,
                                                                                            "MeshNode"
                                                                                                    + " descriptor"
                                                                                                    + " publication"
                                                                                                    + " failed"
                                                                                                    + " [mesh="
                                                                                                    + descriptor
                                                                                                            .meshName()
                                                                                                    + ", status="
                                                                                                    + result
                                                                                                            .status()
                                                                                                    + "]",
                                                                                            null);
                                                                                }
                                                                                nodes.get(
                                                                                                descriptor
                                                                                                        .meshName())
                                                                                        .confirmLocalOwnerFence(
                                                                                                new ZLinkInternalMeshNode
                                                                                                        .PeerAuthorityFence(
                                                                                                        descriptor
                                                                                                                .rid(),
                                                                                                        descriptor
                                                                                                                .lifecycleGeneration(),
                                                                                                        descriptor
                                                                                                                .ownerId(),
                                                                                                        descriptor
                                                                                                                .leaseGeneration()));
                                                                                if (claims.replace(
                                                                                        meshName,
                                                                                        attempt,
                                                                                        new Claim(
                                                                                                leaseGeneration,
                                                                                                null,
                                                                                                true))) {
                                                                                    return observePublication
                                                                                            .apply(
                                                                                                    descriptor);
                                                                                }
                                                                                return CompletableFuture
                                                                                        .completedFuture(
                                                                                                null);
                                                                            }))));
        }
        return requirePublicationResults(writes);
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
                removals.add(
                        CompletableFuture.completedFuture(null)
                                .thenCompose(
                                        ignored ->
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

    public CompletionStage<Void> remove(
            systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation
                    cancellation) {
        var admitted = runtime.admittedOwnerToken();
        if (admitted.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        ZLinkLocationOwnerToken owner = admitted.get();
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

    /** Tracks the pending descriptor and confirmed publication for one mesh lifecycle. */
    private record Claim(
            long leaseGeneration, ZLinkMeshNodeDescriptor descriptor, boolean everConfirmed) {}

    /**
     * Location runtime §5 and §10: the publication result is unknown, so the host stays Preparing
     * and publishes again at the next owner lease renewal. A definite Store result is reported as a
     * {@link systems.zlink.framework.errors.ZLinkConfigurationException} instead.
     */
    public static final class UnconfirmedPublicationException extends IllegalStateException
            implements ZLinkLocationStoreFailure {
        UnconfirmedPublicationException(Throwable cause) {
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
