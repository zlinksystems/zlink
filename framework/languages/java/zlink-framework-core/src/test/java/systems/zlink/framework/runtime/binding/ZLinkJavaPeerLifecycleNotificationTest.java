package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshApplicationReceiver;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.testsupport.CommonPoolOccupation;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkJavaPeerLifecycleNotificationTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void submitAndCompletionSectionFive(boolean localCloseFirst) throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "request")) {
            start(source);
            var target = RoutingId.from("peer");
            var caller =
                    ZLinkServiceOperationRegistry.<List<byte[]>>prepareRequestOperation(
                            UUID.randomUUID());
            var ended = new AtomicInteger();
            var delivered = new CountDownLatch(2);
            // Observers run in registration order. Close during the first notification
            // so that the request sees the peer removal only after local close starts.
            try (var first = source.onPeerStateChanged(target, () -> {}, source::close);
                    var wait =
                            source.waitForPeer(target, caller, () -> {}, ended::incrementAndGet);
                    var last = source.onPeerStateChanged(target, () -> {}, delivered::countDown)) {
                assertTrue(caller.tryMarkSubmissionStarted());
                caller.markSubmissionAccepted();
                if (localCloseFirst) source.close();
                source.signalLifecycleEnded(target).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertTrue(delivered.await(5, TimeUnit.SECONDS));
                assertEquals(localCloseFirst ? 0 : 1, ended.get());
            }
        }
    }

    @Test
    void lateActorRequestObserverCompletesOnceAfterLifecycleEnds() throws Exception {
        assertLateRequestObserverCompletesOnce("late-actor-request");
    }

    @Test
    void lateSpotRequestObserverCompletesOnceAfterLifecycleEnds() throws Exception {
        assertLateRequestObserverCompletesOnce("late-spot-request");
    }

    private static void assertLateRequestObserverCompletesOnce(String meshName) throws Exception {
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, meshName)) {
            start(source);
            var target = RoutingId.from(meshName + "-target");
            source.close();

            var completed = new CompletableFuture<Throwable>();
            var completions = new AtomicInteger();
            var caller =
                    ZLinkServiceOperationRegistry.<List<byte[]>>prepareRequestOperation(
                            UUID.randomUUID());
            Runnable ended =
                    () -> {
                        if (completed.complete(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE, "peer ended")))
                            completions.incrementAndGet();
                    };
            try (var observer = source.waitForPeer(target, caller, () -> {}, ended)) {
                assertTrue(completed.isDone(), "a late observer must see the closed node");
                source.signalLifecycleEnded(target).toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertEquals(1, completions.get(), "duplicate lifecycle signals have one result");
            }
        }
    }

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

    /**
     * MeshNode §7.1: the peer keeps its connection and its admission, so only this node's new HELLO
     * lets it accept the peer's requests again. The management period is far beyond this test.
     */
    @Test
    void peerThatKeepsItsConnectionIsAnsweredAfterThisNodeForgetsIt() throws Exception {
        var period = Duration.ofHours(1);
        var meshName = "keeping-" + java.util.UUID.randomUUID();
        try (var context = Zlink.createContext();
                var peer = node(context, meshName, period);
                var source = node(context, meshName, period)) {
            source.setApplicationReceiver(replyingReceiver());
            start(source);
            peer.setRoutingId(RoutingId.from("keeping-peer"));
            peer.setBind("inproc://keeping-peer-" + java.util.UUID.randomUUID());
            peer.start();
            source.observePeerAdmissionExpectation(
                            peer.routingId(),
                            peer.advertisedEndpoint(),
                            peer.lifecycleGeneration(),
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            peer.connectPeer(source.advertisedEndpoint(), source.routingId());
            awaitReady(source, peer.routingId());
            awaitReady(peer, source.routingId());
            long route = source.observePeerRoute(peer.routingId()).selectedGeneration();
            // A receive turn still running here would send the HELLO without being woken.
            awaitReceiveOwnersAsleep(meshName);

            source.forgetPeerAdmissionExpectation(peer.routingId())
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            awaitReady(source, peer.routingId());
            assertEquals(route, source.observePeerRoute(peer.routingId()).selectedGeneration());
            assertTrue(peer.observePeerRoute(source.routingId()).ready());
            try (var body = Message.from("question");
                    var answer =
                            peer.requestNode(
                                            source.routingId(),
                                            MetadataFrame.getDefaultInstance(),
                                            List.of(body),
                                            Duration.ofSeconds(5),
                                            null,
                                            null,
                                            null)
                                    .toCompletableFuture()
                                    .get(6, TimeUnit.SECONDS)) {
                assertEquals("answer", answer.parts().getFirst().toUtf8String());
            }
        }
    }

    private static ZLinkJavaRawMeshNode node(Context context, String meshName, Duration period) {
        return new ZLinkJavaRawMeshNode(
                context,
                meshName,
                System::currentTimeMillis,
                System::nanoTime,
                period,
                period.multipliedBy(3));
    }

    private static ZLinkMeshApplicationReceiver replyingReceiver() {
        return new ZLinkMeshApplicationReceiver() {
            @Override
            public void accept(ZLinkMeshDispatchRecord record) {
                try (record;
                        var reply = Message.from("answer")) {
                    record.reply(List.of(reply));
                }
            }

            @Override
            public CompletionStage<Integer> submitLocalNodeSend(
                    RoutingId source, MetadataFrame metadata, List<Message> parts) {
                throw new AssertionError("no local send");
            }
        };
    }

    /** Waits until the receive threads of both nodes block in Core with nothing left to do. */
    private static void awaitReceiveOwnersAsleep(String meshName) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (Thread.getAllStackTraces().entrySet().stream()
                        .filter(thread -> thread.getKey().getName().endsWith(meshName))
                        .filter(thread -> waitsForCore(thread.getValue()))
                        .count()
                != 2) {
            assertTrue(System.nanoTime() < deadline, "both receive threads must wait for Core");
            Thread.yield();
        }
    }

    private static boolean waitsForCore(StackTraceElement[] stack) {
        for (int index = 1; index < stack.length; index++) {
            if (stack[index].getMethodName().equals("waitForOwnerReady"))
                return stack[index - 1].getMethodName().equals("wait");
        }
        return false;
    }

    /** Waits for the node's own route notification; registration reports the current state once. */
    private static void awaitReady(ZLinkJavaRawMeshNode node, RoutingId target) throws Exception {
        var ready = new CompletableFuture<Void>();
        try (var observer =
                node.onPeerStateChanged(
                        target,
                        () -> {
                            if (node.observePeerRoute(target).ready()) ready.complete(null);
                        },
                        () -> {})) {
            ready.get(5, TimeUnit.SECONDS);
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
