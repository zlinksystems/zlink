package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.testsupport.CommonPoolOccupation;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

final class ZLinkJavaPeerLifecycleNotificationTest {
    @Test
    void routeEndNotificationProgressesWhileCommonPoolIsOccupied() throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "end-notification")) {
            start(source);
            var target = RoutingId.from("removed-target");
            var ended = new CompletableFuture<Void>();
            try (var observer =
                            source.onPeerStateChanged(
                                    target, () -> {}, () -> ended.complete(null));
                    var ignored = new CommonPoolOccupation()) {
                source.signalLifecycleEnded(target)
                        .toCompletableFuture()
                        .get(250, TimeUnit.MILLISECONDS);
                assertTrue(ended.isDone());
            }
        }
    }

    @Test
    void lastLogicalRemovalEndsOnlyItsOwnPendingOperation() throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "retirement")) {
            start(source);
            var a = RoutingId.from("retiring-a");
            var b = RoutingId.from("retaining-b");
            var bObserved = new CompletableFuture<Void>();
            var aObserved = new CompletableFuture<Void>();
            var pendingB = request(source, b, bObserved);
            var pendingA = request(source, a, aObserved);
            try {
                bObserved.get(3, TimeUnit.SECONDS);
                aObserved.get(3, TimeUnit.SECONDS);
                expectPeer(source, a).toCompletableFuture().join();
                source.forgetPeerAdmissionExpectation(a).toCompletableFuture().join();
                var failure = assertThrows(CompletionException.class, pendingA::join);
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
                assertFalse(pendingB.isDone(), "Removing another target cannot end this operation");
            } finally {
                source.close();
                pendingA.handle((value, failure) -> null).join();
                pendingB.handle((value, failure) -> null).join();
            }
        }
    }

    @Test
    void requestWaitingAtARemovalEndsEvenWhenThePeerReturns() throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "returning")) {
            start(source);
            var target = RoutingId.from("returning-peer");
            // Nothing listens here, so the request keeps waiting for the connection.
            var endpoint = "tcp://127.0.0.1:1";
            var intent = source.connectPeer(endpoint, target);
            var observed = new CompletableFuture<Void>();
            var waiting = request(source, target, observed);
            var held = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            try {
                observed.get(3, TimeUnit.SECONDS);
                // The peer returns before its retirement turn runs on the transport lane.
                assertTrue(
                        source.port
                                .stateLane()
                                .tryPost(
                                        () -> {
                                            held.complete(null);
                                            return release;
                                        }));
                held.get(3, TimeUnit.SECONDS);
                source.removePeerConnection(intent);
                source.connectPeer(endpoint, target);
                release.complete(null);
                var failure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> waiting.get(3, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            } finally {
                release.complete(null);
                source.close();
                waiting.handle((value, failure) -> null).join();
            }
        }
    }

    @Test
    void removalKeepsTheConnectionMadeAfterIt() throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "reconnecting")) {
            start(source);
            var target = RoutingId.from("reconnected-peer");
            var endpoint = "tcp://127.0.0.1:1";
            var intent = source.connectPeer(endpoint, target);
            var transport = source.port.stateLane();
            var held = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            try {
                assertTrue(
                        transport.tryPost(
                                () -> {
                                    held.complete(null);
                                    return release;
                                }));
                held.get(3, TimeUnit.SECONDS);
                // The node reads Core's rows after the new connection, then handles the removal.
                transport.runNowOrQueue(
                        () -> {
                            source.observeTransportState(
                                    ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED);
                            return null;
                        });
                source.removePeerConnection(intent);
                var rows = transport.runNowOrQueue(source::connectionAttemptsForTest);
                source.connectPeer(endpoint, target);
                release.complete(null);
                assertEquals(
                        List.of(endpoint),
                        rows.toCompletableFuture().get(3, TimeUnit.SECONDS).stream()
                                .map(row -> row.endpoint())
                                .toList());
            } finally {
                release.complete(null);
            }
        }
    }

    @Test
    void terminalSnapshotExcludesLateAndUnregisteredObservers() throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "snapshot")) {
            start(source);
            var target = RoutingId.from("snapshot-target");
            var oldEnded = new CompletableFuture<Void>();
            var removedEnded = new CompletableFuture<Void>();
            var lateEnded = new CompletableFuture<Void>();
            var old = source.onPeerStateChanged(target, () -> {}, () -> oldEnded.complete(null));
            var removed =
                    source.onPeerStateChanged(target, () -> {}, () -> removedEnded.complete(null));
            var lane = source.descriptorStateLaneForTest();
            var deliveryBoundary = new CompletableFuture<Void>();
            var resumeDelivery = new CompletableFuture<Void>();
            AutoCloseable late = null;
            try {
                // Hold a lane turn until the observer set changes. An existing drain may
                // consume later work without submitting another task to its executor.
                assertTrue(
                        lane.tryPost(
                                () -> {
                                    deliveryBoundary.complete(null);
                                    return resumeDelivery;
                                }));
                deliveryBoundary.get(3, TimeUnit.SECONDS);
                var delivered = source.signalLifecycleEnded(target);
                removed.close();
                late = source.onPeerStateChanged(target, () -> {}, () -> lateEnded.complete(null));
                assertFalse(oldEnded.isDone(), "Terminal delivery must follow the publishing turn");
                resumeDelivery.complete(null);
                delivered.toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertTrue(oldEnded.isDone());
                assertFalse(
                        removedEnded.isDone(), "Unregistered observers cannot consume the event");
                assertFalse(
                        lateEnded.isDone(), "A later observer cannot consume an earlier removal");
            } finally {
                resumeDelivery.complete(null);
                old.close();
                removed.close();
                if (late != null) late.close();
            }
        }
    }

    private static CompletionStage<Void> expectPeer(ZLinkJavaRawMeshNode source, RoutingId peer) {
        return source.observePeerAdmissionExpectation(
                peer, "inproc://" + peer, 8, "security", ZLinkMeshNodeObjectRole.NONE);
    }

    private static CompletableFuture<List<byte[]>> request(
            ZLinkJavaRawMeshNode source, RoutingId target, CompletableFuture<Void> observed) {
        return ZLinkJavaDurableRequestTest.request(
                        () -> List.of(new byte[] {1}),
                        (frames, remaining, admission) -> {
                            throw new AssertionError("An absent route cannot submit");
                        },
                        () -> source.observePeerRoute(target),
                        (changed, ended) ->
                                source.onPeerStateChanged(
                                        target,
                                        () -> {
                                            changed.run();
                                            ZLinkJavaDurableInitialPeerTest.runOwner(
                                                    source, () -> observed.complete(null));
                                        },
                                        ended),
                        action -> ZLinkJavaDurableInitialPeerTest.runOwner(source, action),
                        Duration.ofSeconds(5))
                .toCompletableFuture();
    }

    private static void start(ZLinkJavaRawMeshNode source) {
        source.setRoutingId(RoutingId.from("lifecycle-source"));
        source.setBind("inproc://lifecycle-source-" + java.util.UUID.randomUUID());
        source.start();
    }
}
