package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkRelocatedOwnerFailure;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class ZLinkJavaRawMeshNodeRelocationReplyTest {
    @Test
    void relocationForwardRequiresServiceAdmissionOnTheExactPeerGeneration() throws Exception {
        var localRid = RoutingId.from("relocation-barrier-source");
        var peerRid = RoutingId.from("relocation-barrier-target");
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context)) {
            var router = port.openRouter(localRid);
            var local = descriptor(localRid, 1);
            var peer = descriptor(peerRid, 2);
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            assertEquals(
                    ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                    topology.admit(peer, "1", ServiceRecord.HELLO_FIELD_NUMBER));
            try (var source =
                            ZLinkJavaRawMeshNodeTesting.create(
                                    "mesh",
                                    port,
                                    router,
                                    local,
                                    topology,
                                    Map.of(peerRid, 1L),
                                    Runnable::run);
                    var part = Message.from("payload")) {
                var target =
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                "target-spot", 1, peerRid, peer.lifecycleGeneration(), 1, 1);
                var stale =
                        new ZLinkServiceM6BWireCodec.SpotMessage(
                                false, null, "source-spot", target);
                var parts = List.of(part);
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        source.forwardRelocationSpot(
                                stale,
                                target,
                                MetadataFrame.getDefaultInstance(),
                                List.of(Message.from("payload")),
                                ignored -> {},
                                ignored -> {}),
                        "a HELLO descriptor alone must not cross the relocation route barrier");
                assertEquals(
                        ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                        topology.admit(peer, "1", ServiceRecord.ADMIT_FIELD_NUMBER));
                var wrongGeneration =
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                "target-spot", 1, peerRid, peer.lifecycleGeneration() + 1, 1, 1);
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        source.forwardRelocationSpot(
                                stale,
                                wrongGeneration,
                                MetadataFrame.getDefaultInstance(),
                                List.of(Message.from("payload")),
                                ignored -> {},
                                ignored -> {}));
                assertNull(
                        source.forwardRelocationSpot(
                                stale,
                                target,
                                MetadataFrame.getDefaultInstance(),
                                parts,
                                ignored -> {},
                                ignored -> {}),
                        "the matching admitted peer may cross the relocation route barrier");
            }
        }
    }

    @Test
    void forwardRelocationSpotClosesPartsOnRejectAndException() throws Exception {
        var localRid = RoutingId.from("relocation-close-source");
        var peerRid = RoutingId.from("relocation-close-target");
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context)) {
            var router = port.openRouter(localRid);
            var local = descriptor(localRid, 1);
            var peer = descriptor(peerRid, 2);
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            try (var source =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            port,
                            router,
                            local,
                            topology,
                            Map.of(peerRid, 1L),
                            Runnable::run)) {
                var target =
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                "target-spot", 1, peerRid, peer.lifecycleGeneration(), 1, 1);
                var stale =
                        new ZLinkServiceM6BWireCodec.SpotMessage(
                                false, null, "source-spot", target);

                // Rejected forward (peer not admitted) closes parts once.
                var rejectedPart = Message.from("rejected");
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        source.forwardRelocationSpot(
                                stale,
                                target,
                                MetadataFrame.getDefaultInstance(),
                                List.of(rejectedPart),
                                ignored -> {},
                                ignored -> {}));
                assertEquals(0, rejectedPart.refCount());

                // Synchronous exception during encoding closes parts once.
                assertEquals(
                        ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                        topology.admit(peer, "1", ServiceRecord.ADMIT_FIELD_NUMBER));
                var failingPart = Message.from("not-an-envelope");
                var metadataWithItem =
                        MetadataFrame.newBuilder()
                                .addItems(
                                        zlink.framework.service.v1.ServiceWireV1.MetadataEntry
                                                .newBuilder()
                                                .setKey("k")
                                                .setValue("v"))
                                .build();
                assertThrows(
                        RuntimeException.class,
                        () ->
                                source.forwardRelocationSpot(
                                        stale,
                                        target,
                                        metadataWithItem,
                                        List.of(failingPart),
                                        ignored -> {},
                                        ignored -> {}));
                assertEquals(0, failingPart.refCount());
            }
        }
    }

    @Test
    void localAndRemoteSpotRequestForwardAfterQueueRejectionWithoutClosingParts() throws Exception {
        var localRid = RoutingId.from("relocation-gap-source");
        var peerRid = RoutingId.from("relocation-gap-target");
        var remoteRid = RoutingId.from("relocation-gap-caller");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(localRid);
            source.setBind("inproc://relocation-gap-" + System.nanoTime());
            source.start();
            source.setPeerAuthorityResolver(
                    (mesh, rid, generation) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    rid, generation, "owner", 1))));
            source.refreshLocalAuthorityFence().toCompletableFuture().join();
            var localGen = source.lifecycleGeneration();
            var spots = (ZLinkJavaRawSpotNode) source.spotNode();
            var targetSpot = (ZLinkJavaRawSpot) spots.createSpot("moving-spot", 1);
            var sourceSpot = (ZLinkJavaRawSpot) spots.createSpot("caller-spot", 1);
            spots.rememberSpotAuthority(localRid, "moving-spot", 1, 1, 1);
            var sourceFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "moving-spot", 1, localRid, localGen, 1, 1);
            var targetFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "moving-spot", 1, peerRid, 2L, 2, 1);
            var observedPayload = new AtomicReference<String>();
            var handlerEntered = new AtomicInteger();
            targetSpot.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            handlerEntered.incrementAndGet();
                            observedPayload.set(
                                    new String(received.parts().getFirst().toByteArray()));
                            // Forward is installed between initial lookup and queue rejection.
                            spots.installRelocationSpotForward(
                                    sourceFence, targetFence, Duration.ofSeconds(30));
                            var failure = new ZLinkSerialExecutionQueue.RelocatedOwnerException();
                            if (admission != null) {
                                admission.completeExceptionally(failure);
                            }
                            return CompletableFuture.failedFuture(failure);
                        }
                    });

            // 1) Local request path: cancellation before rejection ends the reply, and the
            // caller's stage ends admission with the same cause.
            var operations = new ZLinkServiceOperationRegistry();
            var cancelledOp =
                    operations.register(Duration.ofSeconds(5)).toCompletableFuture().join();
            var cancelledAdmission = new CompletableFuture<Void>();
            var cancelledTarget = (ZLinkJavaRawSpot) spots.createSpot("cancel-spot", 1);
            cancelledTarget.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            cancelledOp.completion().cancel(false);
                            var failure = new ZLinkSerialExecutionQueue.RelocatedOwnerException();
                            if (admission != null) {
                                admission.completeExceptionally(failure);
                            }
                            received.close();
                            return CompletableFuture.failedFuture(failure);
                        }
                    });
            var cancelledRequest =
                    ZLinkRequestStages.observe(
                            spots.requestToSpot(
                                    sourceSpot,
                                    localRid,
                                    "cancel-spot",
                                    1,
                                    localGen,
                                    MetadataFrame.getDefaultInstance(),
                                    List.of(Message.from("cancel-me")),
                                    operations,
                                    cancelledOp,
                                    Function.identity(),
                                    cancelledAdmission),
                            cancelledAdmission);
            var cancelledCause =
                    cancelledRequest
                            .handle((ignored, failure) -> failure)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertInstanceOf(java.util.concurrent.CancellationException.class, cancelledCause);
            assertSame(
                    cancelledCause,
                    cancelledAdmission
                            .handle((ignored, failure) -> failure)
                            .get(5, TimeUnit.SECONDS),
                    "a cancelled request ends its admission with the reply's cause");

            // 2) Local request path: forward installed between initial lookup and queue
            // rejection keeps parts intact and propagates forward failure to requestAdmission.
            var localForwardSpot = (ZLinkJavaRawSpot) spots.createSpot("local-moving-spot", 1);
            var localSourceFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "local-moving-spot", 1, localRid, localGen, 1, 1);
            var localTargetFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "local-moving-spot", 1, peerRid, 2L, 2, 1);
            var localObserved = new AtomicReference<String>();
            localForwardSpot.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            localObserved.set(
                                    new String(received.parts().getFirst().toByteArray()));
                            spots.installRelocationSpotForward(
                                    localSourceFence, localTargetFence, Duration.ofSeconds(30));
                            var failure = new ZLinkSerialExecutionQueue.RelocatedOwnerException();
                            if (admission != null) {
                                admission.completeExceptionally(failure);
                            }
                            return CompletableFuture.failedFuture(failure);
                        }
                    });
            var localOp = operations.register(Duration.ofSeconds(5)).toCompletableFuture().join();
            var localAdmission = new CompletableFuture<Void>();
            var localPart = Message.from("local-intact");
            var localRequest =
                    ZLinkRequestStages.observe(
                            spots.requestToSpot(
                                    sourceSpot,
                                    localRid,
                                    "local-moving-spot",
                                    1,
                                    localGen,
                                    MetadataFrame.getDefaultInstance(),
                                    List.of(localPart),
                                    operations,
                                    localOp,
                                    Function.identity(),
                                    localAdmission),
                            localAdmission);
            var localCause =
                    localRequest
                            .handle((ignored, failure) -> failure)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertNotNull(localCause, "a request whose forward failed must fail");
            assertSame(
                    localCause,
                    localAdmission.handle((ignored, failure) -> failure).get(5, TimeUnit.SECONDS),
                    "a failed forward ends the admission with the reply's cause");
            assertEquals("local-intact", localObserved.get());
            localPart.close();

            // 3) Remote Spot receive path: forward runs after queue rejection with intact
            // parts and runs terminalRelease once.
            var remoteHeader =
                    new ZLinkServiceM6BWireCodec.SpotMessage(true, 7L, "caller-spot", sourceFence);
            var terminalReleases = new AtomicInteger();
            var remoteFailure = new AtomicReference<Throwable>();
            var remotePart = Message.from("remote-intact");
            boolean accepted =
                    spots.enqueueRemoteSpotLazy(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    remoteRid, 1L, "remote-owner", 1L),
                            remoteHeader,
                            MetadataFrame.getDefaultInstance(),
                            () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[0]),
                            0,
                            List.of(remotePart),
                            "",
                            ignored -> {},
                            remoteFailure::set,
                            terminalReleases::incrementAndGet);
            assertTrue(accepted);
            assertEquals(1, handlerEntered.get());
            assertEquals("remote-intact", observedPayload.get());
            assertEquals(1, terminalReleases.get());
            assertEquals(0, remotePart.refCount());
            assertTrue(
                    remoteFailure.get() == null
                            || !(remoteFailure.get()
                                    instanceof ZLinkSerialExecutionQueue.RelocatedOwnerException),
                    () -> "unexpected rejection: " + remoteFailure.get());
        }
    }

    @Test
    void spotHandlerReplacementDoesNotRaiseDuplicateEvents() throws Exception {
        var localRid = RoutingId.from("spot-signal-source");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(localRid);
            source.setBind("inproc://spot-signal-" + System.nanoTime());
            source.start();
            source.setPeerAuthorityResolver(
                    (mesh, rid, generation) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    rid, generation, "owner", 1))));
            source.refreshLocalAuthorityFence().toCompletableFuture().join();
            var spots = (ZLinkJavaRawSpotNode) source.spotNode();
            var spot = (ZLinkJavaRawSpot) spots.createSpot("signal-spot", 1);
            var received =
                    new ZLinkBackendReceived(
                            java.util.Optional.of(localRid),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            List.of(Message.from("queued")),
                            null,
                            () -> {});
            spot.enqueueRoute(received, null).toCompletableFuture().get(5, TimeUnit.SECONDS);

            var firstSignals = new AtomicInteger();
            spot.onDispatchEvent(
                    info -> {
                        if (info.event() == ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
                            firstSignals.incrementAndGet();
                        }
                    });
            assertEquals(1, firstSignals.get());

            var replacementSignals = new AtomicInteger();
            spot.onDispatchEvent(
                    info -> {
                        if (info.event() == ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
                            replacementSignals.incrementAndGet();
                        }
                    });
            assertEquals(0, replacementSignals.get());
            received.close();
        }
    }

    @Test
    void expiredAndMismatchedSpotForwardsRejectWithoutStoreReadOnFirstAndSecondLookup()
            throws Exception {
        var localRid = RoutingId.from("spot-reason-source");
        var peerRid = RoutingId.from("spot-reason-target");
        var remoteRid = RoutingId.from("spot-reason-caller");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(localRid);
            source.setBind("inproc://spot-reason-" + System.nanoTime());
            source.start();
            source.setPeerAuthorityResolver(
                    (mesh, rid, generation) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    rid, generation, "owner", 1))));
            source.refreshLocalAuthorityFence().toCompletableFuture().join();
            var localGen = source.localAuthorityFence().sourceNodeGeneration();
            var spots = (ZLinkJavaRawSpotNode) source.spotNode();
            var resolverCalls = new AtomicInteger();
            spots.setSpotAdmissionResolver(
                    (spotId, ownerGen, instance, closing, route) -> {
                        resolverCalls.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                new IllegalStateException("resolver must not be called"));
                    });

            var expiredSourceFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "expired-spot", 1, localRid, localGen, 1, 1);
            var targetFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "expired-spot", 1, peerRid, 2L, 2, 1);
            spots.installRelocationSpotForward(
                    expiredSourceFence, targetFence, Duration.ofNanos(1));

            // Wait for the 1ns forward to expire. If it is still in the table, resolveSpotForward
            // rejects it directly with UNAVAILABLE and zero resolver calls; if the scheduled
            // eviction already removed it, the missing-route resolver answers UNAVAILABLE.
            long waitUntil = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(5);
            while (System.nanoTime() < waitUntil) {
                Thread.onSpinWait();
            }
            spots.setSpotAdmissionResolver(
                    (spotId, ownerGen, instance, closing, route) -> {
                        resolverCalls.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                                        .framework(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Message Follow route missing"));
                    });

            // First lookup on expired forward returns UNAVAILABLE.
            var expiredFirstFailure = new AtomicReference<Throwable>();
            var expiredFirstRelease = new AtomicInteger();
            var expiredPart = Message.from("expired-first");
            var expiredHeader =
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            true, 10L, "caller-spot", expiredSourceFence);
            var remoteFence =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(remoteRid, 1L, "remote", 1L);
            spots.enqueueRemoteSpotLazy(
                    remoteFence,
                    expiredHeader,
                    MetadataFrame.getDefaultInstance(),
                    () -> null,
                    0,
                    List.of(expiredPart),
                    "",
                    ignored -> {},
                    expiredFirstFailure::set,
                    expiredFirstRelease::incrementAndGet);
            var expiredEx =
                    assertInstanceOf(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            expiredFirstFailure.get());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, expiredEx.kind());
            assertEquals(1, expiredFirstRelease.get());
            assertEquals(0, expiredPart.refCount());

            // Reset resolver call counter; mismatch and hop-limit must NEVER call resolver.
            resolverCalls.set(0);
            spots.setSpotAdmissionResolver(
                    (spotId, ownerGen, instance, closing, route) -> {
                        resolverCalls.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                new IllegalStateException("resolver must not be called"));
                    });

            // Generation mismatch returns INVALID_OPERATION without calling resolver.
            var mismatchSourceFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "gen-spot", 5, localRid, localGen, 1, 1);
            var mismatchTargetFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence("gen-spot", 5, peerRid, 2L, 2, 1);
            spots.installRelocationSpotForward(
                    mismatchSourceFence, mismatchTargetFence, Duration.ofSeconds(30));
            var wrongGenFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "gen-spot", 4, localRid, localGen, 1, 1);
            var mismatchFailure = new AtomicReference<Throwable>();
            var mismatchRelease = new AtomicInteger();
            var mismatchPart = Message.from("mismatch");
            spots.enqueueRemoteSpotLazy(
                    remoteFence,
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            true, 11L, "caller-spot", wrongGenFence),
                    MetadataFrame.getDefaultInstance(),
                    () -> null,
                    0,
                    List.of(mismatchPart),
                    "",
                    ignored -> {},
                    mismatchFailure::set,
                    mismatchRelease::incrementAndGet);
            var mismatchEx =
                    assertInstanceOf(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            mismatchFailure.get());
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, mismatchEx.kind());
            assertEquals(1, mismatchRelease.get());
            assertEquals(0, mismatchPart.refCount());
            assertEquals(0, resolverCalls.get());

            // Hop-limit rejection returns UNAVAILABLE on both first lookup and after queue
            // rejection without calling resolver.
            var hopSourceFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "hop-spot", 1, localRid, localGen, 1, 1);
            var hopTargetFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence("hop-spot", 1, peerRid, 2L, 2, 1);
            spots.installRelocationSpotForward(
                    hopSourceFence, hopTargetFence, Duration.ofSeconds(30));
            var hopFailure = new AtomicReference<Throwable>();
            var hopRelease = new AtomicInteger();
            var hopPart = Message.from("hop-limit");
            spots.enqueueRemoteSpotLazy(
                    remoteFence,
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            true, 12L, 1L, 2L, 8, "caller-spot", hopSourceFence),
                    MetadataFrame.getDefaultInstance(),
                    () -> null,
                    0,
                    List.of(hopPart),
                    "",
                    ignored -> {},
                    hopFailure::set,
                    hopRelease::incrementAndGet);
            var hopEx =
                    assertInstanceOf(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            hopFailure.get());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, hopEx.kind());
            assertEquals(1, hopRelease.get());
            assertEquals(0, hopPart.refCount());
            assertEquals(0, resolverCalls.get());
        }
    }

    @Test
    void detachedSpotWithCommittedForwardReturnsRelocatedOwnerWithoutClosingMessage()
            throws Exception {
        var localRid = RoutingId.from("spot-detach-source");
        var peerRid = RoutingId.from("spot-detach-target");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(localRid);
            source.setBind("inproc://spot-detach-" + System.nanoTime());
            source.start();
            source.setPeerAuthorityResolver(
                    (mesh, rid, generation) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    rid, generation, "owner", 1))));
            source.refreshLocalAuthorityFence().toCompletableFuture().join();
            var localGen = source.localAuthorityFence().sourceNodeGeneration();
            var spots = (ZLinkJavaRawSpotNode) source.spotNode();

            // Relocated detach: forward is installed before spot is removed.
            var movedSpot = (ZLinkJavaRawSpot) spots.createSpot("moved-detach-spot", 1);
            spots.installRelocationSpotForward(
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "moved-detach-spot", 1, localRid, localGen, 1, 1),
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "moved-detach-spot", 1, peerRid, 2L, 2, 1),
                    Duration.ofSeconds(30));
            movedSpot.close();
            var movedPart = Message.from("keep-open");
            var movedReceived =
                    new ZLinkBackendReceived(
                            java.util.Optional.of(localRid),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            List.of(movedPart),
                            null,
                            () -> {});
            var movedResult = movedSpot.enqueueRoute(movedReceived, null).toCompletableFuture();
            assertTrue(movedResult.isCompletedExceptionally());
            var movedFailure =
                    assertThrows(java.util.concurrent.CompletionException.class, movedResult::join);
            assertTrue(
                    ZLinkRelocatedOwnerFailure.matches(movedFailure),
                    "relocated detach must report RelocatedOwnerException");
            assertEquals(1, movedPart.refCount(), "relocated detach must not close message parts");
            movedReceived.close();

            // Normal close: no committed forward, message is closed once and IllegalStateException
            // is returned.
            var closedSpot = (ZLinkJavaRawSpot) spots.createSpot("normal-detach-spot", 1);
            closedSpot.close();
            var closedPart = Message.from("close-once");
            var closedReceived =
                    new ZLinkBackendReceived(
                            java.util.Optional.of(localRid),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            List.of(closedPart),
                            null,
                            () -> {});
            var closedResult = closedSpot.enqueueRoute(closedReceived, null).toCompletableFuture();
            assertTrue(closedResult.isCompletedExceptionally());
            var closedFailure =
                    assertThrows(
                            java.util.concurrent.CompletionException.class, closedResult::join);
            assertFalse(ZLinkRelocatedOwnerFailure.matches(closedFailure));
            assertInstanceOf(IllegalStateException.class, closedFailure.getCause());
            assertEquals(0, closedPart.refCount(), "normal detach must close message parts once");
        }
    }

    @Test
    void remoteFirstLookupReleasesTerminalWhenForwardEncodingThrows() throws Exception {
        var localRid = RoutingId.from("spot-encode-source");
        var peerRid = RoutingId.from("spot-encode-target");
        var remoteRid = RoutingId.from("spot-encode-caller");
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context)) {
            var router = port.openRouter(localRid);
            var local = descriptor(localRid, 1);
            var peer = descriptor(peerRid, 2);
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            try (var source =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            port,
                            router,
                            local,
                            topology,
                            Map.of(peerRid, 1L),
                            Runnable::run)) {
                assertEquals(
                        ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                        topology.admit(peer, "1", ServiceRecord.ADMIT_FIELD_NUMBER));
                var spots = (ZLinkJavaRawSpotNode) source.spotNode();
                var sourceFence =
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                "encode-spot", 1, localRid, local.lifecycleGeneration(), 1, 1);
                var targetFence =
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                "encode-spot", 1, peerRid, peer.lifecycleGeneration(), 2, 1);
                spots.installRelocationSpotForward(
                        sourceFence, targetFence, Duration.ofSeconds(30));

                var remoteFence =
                        new ZLinkInternalMeshNode.PeerAuthorityFence(remoteRid, 1L, "remote", 1L);
                var failingPart = Message.from("not-an-envelope");
                var metadataWithItem =
                        MetadataFrame.newBuilder()
                                .addItems(
                                        zlink.framework.service.v1.ServiceWireV1.MetadataEntry
                                                .newBuilder()
                                                .setKey("k")
                                                .setValue("v"))
                                .build();
                var failure = new AtomicReference<Throwable>();
                var terminalReleases = new AtomicInteger();
                spots.enqueueRemoteSpotLazy(
                        remoteFence,
                        new ZLinkServiceM6BWireCodec.SpotMessage(
                                false, null, "caller-spot", sourceFence),
                        metadataWithItem,
                        () -> null,
                        0,
                        List.of(failingPart),
                        "",
                        ignored -> {},
                        failure::set,
                        terminalReleases::incrementAndGet);
                assertNotNull(failure.get());
                assertEquals(1, terminalReleases.get());
                assertEquals(0, failingPart.refCount());
            }
        }
    }

    @Test
    void stagedSpotForwardClearRemovesOnlyUncommittedRouteAndAllowsRestaging() throws Exception {
        var localRid = RoutingId.from("spot-stage-local");
        var firstTargetRid = RoutingId.from("spot-stage-target-a");
        var secondTargetRid = RoutingId.from("spot-stage-target-b");
        var remoteRid = RoutingId.from("spot-stage-remote");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(localRid);
            source.setBind("inproc://spot-stage-" + System.nanoTime());
            source.start();
            source.setPeerAuthorityResolver(
                    (mesh, rid, generation) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    rid, generation, "owner", 1))));
            source.refreshLocalAuthorityFence().toCompletableFuture().join();
            var localGen = source.localAuthorityFence().sourceNodeGeneration();
            var spots = (ZLinkJavaRawSpotNode) source.spotNode();

            var sourceFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "stage-spot", 1, localRid, localGen, 1, 1);
            var targetA =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "stage-spot", 1, firstTargetRid, 2L, 1, 1);
            var targetB =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "stage-spot", 1, secondTargetRid, 3L, 1, 1);

            spots.stageRelocationSpotForward(sourceFence, targetA);
            assertThrows(
                    IllegalStateException.class,
                    () -> spots.stageRelocationSpotForward(sourceFence, targetB));

            spots.clearStagedRelocationSpotForward(sourceFence);
            spots.stageRelocationSpotForward(sourceFence, targetB);
            spots.clearStagedRelocationSpotForward(sourceFence);

            // Commit route survives clearStagedRelocationSpotForward.
            var committedTarget =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "stage-spot", 1, secondTargetRid, 3L, 2, 1);
            spots.installRelocationSpotForward(
                    sourceFence, committedTarget, Duration.ofSeconds(30));
            spots.clearStagedRelocationSpotForward(sourceFence);
            assertEquals(committedTarget, spots.committedSpotForward(sourceFence));
        }
    }

    @Test
    void newerGenerationSpotMessageUsesResolverAndLiveLocalSpotTakesPrecedence() throws Exception {
        var localRid = RoutingId.from("spot-gen-local");
        var peerRid = RoutingId.from("spot-gen-peer");
        var remoteRid = RoutingId.from("spot-gen-remote");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(localRid);
            source.setBind("inproc://spot-gen-" + System.nanoTime());
            source.start();
            source.setPeerAuthorityResolver(
                    (mesh, rid, generation) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    rid, generation, "owner", 1))));
            source.refreshLocalAuthorityFence().toCompletableFuture().join();
            var localGen = source.localAuthorityFence().sourceNodeGeneration();
            var spots = (ZLinkJavaRawSpotNode) source.spotNode();
            var resolverCalls = new AtomicInteger();
            spots.setSpotAdmissionResolver(
                    (spotId, ownerGen, instance, closing, route) -> {
                        resolverCalls.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                                        .framework(
                                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                                "resolved newer generation"));
                    });

            var oldSource =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "recreated-spot", 2, localRid, localGen, 1, 1);
            var oldTarget =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "recreated-spot", 2, peerRid, 2L, 2, 1);
            spots.installRelocationSpotForward(oldSource, oldTarget, Duration.ofSeconds(30));

            // Newer generation (3 > 2) is NOT rejected as generation mismatch; goes to resolver.
            var newerFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "recreated-spot", 3, localRid, localGen, 1, 1);
            var remoteFence =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(remoteRid, 1L, "remote", 1L);
            var newerFailure = new AtomicReference<Throwable>();
            var newerRelease = new AtomicInteger();
            var newerPart = Message.from("newer");
            spots.enqueueRemoteSpotLazy(
                    remoteFence,
                    new ZLinkServiceM6BWireCodec.SpotMessage(true, 20L, "caller-spot", newerFence),
                    MetadataFrame.getDefaultInstance(),
                    () -> null,
                    0,
                    List.of(newerPart),
                    "",
                    ignored -> {},
                    newerFailure::set,
                    newerRelease::incrementAndGet);
            assertEquals(1, resolverCalls.get(), "newer generation must take the resolver path");
            assertEquals(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    assertInstanceOf(
                                    systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                    newerFailure.get())
                            .kind());
            assertEquals(1, newerRelease.get());
            assertEquals(0, newerPart.refCount());

            // Older generation (1 < 2) IS rejected without calling resolver.
            resolverCalls.set(0);
            var olderFence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "recreated-spot", 1, localRid, localGen, 1, 1);
            var olderFailure = new AtomicReference<Throwable>();
            var olderRelease = new AtomicInteger();
            var olderPart = Message.from("older");
            spots.enqueueRemoteSpotLazy(
                    remoteFence,
                    new ZLinkServiceM6BWireCodec.SpotMessage(true, 21L, "caller-spot", olderFence),
                    MetadataFrame.getDefaultInstance(),
                    () -> null,
                    0,
                    List.of(olderPart),
                    "",
                    ignored -> {},
                    olderFailure::set,
                    olderRelease::incrementAndGet);
            assertEquals(0, resolverCalls.get(), "older generation must not call resolver");
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(
                                    systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                    olderFailure.get())
                            .kind());
            assertEquals(1, olderRelease.get());
            assertEquals(0, olderPart.refCount());

            // Live local Spot of newer generation takes precedence over an older forward route.
            resolverCalls.set(0);
            var liveSpot = (ZLinkJavaRawSpot) spots.createSpot("recreated-spot", 3);
            try {
                spots.rememberSpotAuthority(localRid, "recreated-spot", 3, 1, 1);
                var delivered = new AtomicInteger();
                liveSpot.onDispatchEvent(info -> delivered.incrementAndGet());
                var localPart = Message.from("live-newer");
                var localFailure = new AtomicReference<Throwable>();
                var localRelease = new AtomicInteger();
                spots.enqueueRemoteSpotLazy(
                        remoteFence,
                        new ZLinkServiceM6BWireCodec.SpotMessage(
                                true, 22L, "caller-spot", newerFence),
                        MetadataFrame.getDefaultInstance(),
                        () -> null,
                        0,
                        List.of(localPart),
                        "",
                        ignored -> {},
                        localFailure::set,
                        localRelease::incrementAndGet);
                assertNull(localFailure.get());
                assertEquals(0, resolverCalls.get());
                assertEquals(1, delivered.get());
            } finally {
                liveSpot.close();
            }
        }
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid, long generation) {
        return new ZLinkServiceNodeDescriptor(
                "mesh",
                rid,
                generation,
                1,
                "tcp://127.0.0.1:12345",
                List.of(),
                ZLinkServiceNodeDescriptor.State.SERVING,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                1,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                1,
                1,
                100,
                0,
                0);
    }
}
