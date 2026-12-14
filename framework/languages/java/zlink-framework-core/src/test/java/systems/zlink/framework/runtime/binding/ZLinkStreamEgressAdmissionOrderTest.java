package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ConnectResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkConnectException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.SendOperation;
import systems.zlink.contracts.messaging.SendSubmitOperation;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLaneTestAccess;
import systems.zlink.framework.runtime.streams.ZLinkStreamActorControl;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.runtime.framework.FrameworkStreamOperations;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.NativeMessage;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class ZLinkStreamEgressAdmissionOrderTest {
    private static final Duration FIXTURE_WAIT = Duration.ofSeconds(5);

    @Test
    void inlineEgressStartsBoundAfterSocketTurnReturns() throws Exception {
        var owner = new ZLinkStateLane(Runnable::run);
        var turnReturned = new CompletableFuture<Void>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                owner,
                                (socket, rid, parts, timeout) -> {
                                    if (admissionName(parts)
                                            .equals(ZLinkStreamActorControl.BOUND)) {
                                        // Acquiring a fresh turn proves the socket claim
                                        // was released before the first invocation.
                                        if (!owner.isOnLane()) owner.awaitTurn(() -> null);
                                        if (!owner.isOnLane()) turnReturned.complete(null);
                                    }
                                    return CompletableFuture.completedFuture(null);
                                })) {
            var submission =
                    CompletableFuture.runAsync(
                            () ->
                                    admitBound(stream, RoutingId.from("peer"), 1)
                                            .toCompletableFuture()
                                            .join(),
                            Thread::startVirtualThread);
            turnReturned.get(5, TimeUnit.SECONDS);
            submission.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void queuedBoundReturnsOnlyAfterRidRegistration() throws Exception {
        var owner = new ZLinkStateLane(Runnable::run);
        var registry = new ConcurrentHashMap<RoutingId, RidEgress.Queue>();
        var busy = new CompletableFuture<Void>();
        var admitted = new CompletableFuture<Void>();
        var boundEntered = new CompletableFuture<Void>();
        var rid = RoutingId.from("peer");
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                owner,
                                (socket, peer, parts, timeout) -> {
                                    var name = admissionName(parts);
                                    if (name.equals("earlier")) return admitted;
                                    if (name.equals(ZLinkStreamActorControl.BOUND)) {
                                        boundEntered.complete(null);
                                    }
                                    return CompletableFuture.completedFuture(null);
                                },
                                registry);
                var payload = Message.from("data")) {
            var earlier = stream.sendAsync(rid, data("earlier", 0), List.of(payload));
            assertTrue(owner.tryPost(() -> busy));
            var returned =
                    CompletableFuture.supplyAsync(
                            () -> admitBound(stream, rid, 1), Thread::startVirtualThread);
            try {
                awaitQueuedTurn(owner, returned);
                assertFalse(
                        returned.isDone(), "BOUND returned while only the socket turn was queued");
                busy.complete(null);
                var terminal = returned.get(5, TimeUnit.SECONDS).toCompletableFuture();
                assertFalse(boundEntered.isDone(), "the earlier RID head still owns the grant");
                assertFalse(terminal.isDone());
                admitted.complete(null);
                earlier.toCompletableFuture().get(5, TimeUnit.SECONDS);
                terminal.get(5, TimeUnit.SECONDS);
                assertTrue(boundEntered.isDone());
            } finally {
                busy.complete(null);
                admitted.complete(null);
            }
        }
    }

    @Test
    void inlineEgressStartsQueuedBoundAfterSocketTurnReturns() throws Exception {
        var owner = new ZLinkStateLane(Runnable::run);
        var busy = new CompletableFuture<Void>();
        var otherTurnRan = new CompletableFuture<Void>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                owner,
                                (socket, rid, parts, timeout) -> {
                                    if (admissionName(parts)
                                            .equals(ZLinkStreamActorControl.BOUND)) {
                                        // Another thread must acquire the actual socket claim.
                                        CompletableFuture.runAsync(
                                                        () -> owner.awaitTurn(() -> null),
                                                        Thread::startVirtualThread)
                                                .orTimeout(5, TimeUnit.SECONDS)
                                                .join();
                                        otherTurnRan.complete(null);
                                    }
                                    return CompletableFuture.completedFuture(null);
                                })) {
            assertTrue(owner.tryPost(() -> busy));
            var returned =
                    CompletableFuture.supplyAsync(
                            () -> admitBound(stream, RoutingId.from("peer"), 1),
                            Thread::startVirtualThread);
            try {
                awaitQueuedTurn(owner, returned);
            } finally {
                busy.complete(null);
            }
            returned.thenCompose(stage -> stage).get(5, TimeUnit.SECONDS);
            assertTrue(otherTurnRan.isDone());
        }
    }

    private static void awaitQueuedTurn(ZLinkStateLane owner, CompletableFuture<?> returned)
            throws Exception {
        awaitQueuedTurns(owner, returned, 1);
    }

    private static void awaitQueuedTurns(
            ZLinkStateLane owner, CompletableFuture<?> returned, int count) throws Exception {
        var observed =
                CompletableFuture.runAsync(
                        () -> {
                            while (!returned.isDone()
                                    && ZLinkStateLaneTestAccess.queuedTurnCount(owner) < count) {
                                try {
                                    Thread.sleep(1);
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    return;
                                }
                            }
                        },
                        Thread::startVirtualThread);
        try {
            observed.get(5, TimeUnit.SECONDS);
        } finally {
            // Also stops the observer if the fixture reports a failure before registering.
            if (!observed.isDone()) returned.cancel(false);
        }
        assertEquals(count, ZLinkStateLaneTestAccess.queuedTurnCount(owner));
    }

    @Test
    void frameCloseFailurePreservesSendFailureAndReleasesRid() throws Exception {
        var brokenFrame = new AtomicReference<Message>();
        var sendFailure = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    if (admissionName(parts).equals("broken")) {
                                        var frame = parts.getFirst();
                                        // Invalidate the native message while its Java owner
                                        // still has to close it.
                                        assertEquals(
                                                0,
                                                NativeMessage.messageClose(
                                                        InternalAccess.messageNativeHandle(frame)));
                                        brokenFrame.set(frame);
                                        throw sendFailure;
                                    }
                                    return CompletableFuture.completedFuture(null);
                                });
                var payload = Message.from("data")) {
            var rid = RoutingId.from("peer");
            try {
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        stream.sendAsync(rid, data("broken", 0), List.of(payload))
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                assertSame(sendFailure, failure.getCause());
                assertEquals(1, sendFailure.getSuppressed().length);
                assertInstanceOf(ZlinkConfigException.class, sendFailure.getSuppressed()[0]);
                stream.sendAsync(rid, data("next", 0), List.of(payload))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
            } finally {
                var frame = brokenFrame.get();
                if (frame != null) {
                    assertEquals(
                            0,
                            NativeMessage.messageInit(InternalAccess.messageNativeHandle(frame)));
                    frame.close();
                }
            }
        }
    }

    @Test
    void readyAfterNullRegistrationLeavesTheDecisionToCore() throws Exception {
        var admitted = new CompletableFuture<Void>();
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                observeDisconnect(context.createStreamSocket(), observed),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    var name = admissionName(parts);
                                    observed.add(name);
                                    return name.equals("earlier")
                                            ? admitted
                                            : CompletableFuture.completedFuture(null);
                                });
                var payload = Message.from("data")) {
            var rid = RoutingId.from("peer");
            try {
                var earlier = stream.sendAsync(rid, data("earlier", 0), List.of(payload));
                var beforeReady = stream.sendAsync(rid, data("before-ready", 0), List.of(payload));
                stream.disconnectPeer(rid);
                ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, rid, "tcp://127.0.0.1:1");
                admitted.complete(null);
                earlier.toCompletableFuture().get(5, TimeUnit.SECONDS);
                beforeReady.toCompletableFuture().get(5, TimeUnit.SECONDS);
                // 02-session-actor-binding.ko.md:295–297 covers unbound, and 389–393
                // covers command 54. 08-stream.ko.md:352–354 covers Core-accepted frames.
                assertEquals(
                        List.of("earlier", "before-ready"),
                        observed.stream().filter(event -> !event.equals("close")).toList());
                assertEquals(1, observed.stream().filter("close"::equals).count());
            } finally {
                admitted.complete(null);
            }
        }
    }

    @Test
    void boundAndGenerationStayAdjacentAcrossSlots() throws Exception {
        var boundTerminal = new CompletableFuture<Void>();
        var blockBound = new AtomicBoolean();
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    var name = admissionName(parts);
                                    observed.add(name);
                                    return name.equals(ZLinkStreamActorControl.BOUND)
                                                    && blockBound.get()
                                            ? boundTerminal
                                            : CompletableFuture.completedFuture(null);
                                });
                var payload = Message.from("data")) {
            var peer = RoutingId.from("peer");
            admitBound(stream, peer, 2).toCompletableFuture().get(5, TimeUnit.SECONDS);
            observed.clear();
            blockBound.set(true);
            var bound = admitBound(stream, peer, 1);
            try {
                var otherSlot = stream.sendAsync(peer, data("other-slot", 2), List.of(payload));
                var otherBound = admitBound(stream, peer, 3);
                assertEquals(List.of(ZLinkStreamActorControl.BOUND), observed);
                blockBound.set(false);
                boundTerminal.complete(null);
                for (var terminal : List.of(bound, otherSlot, otherBound)) {
                    terminal.toCompletableFuture().get(5, TimeUnit.SECONDS);
                }
                assertEquals(
                        List.of(
                                ZLinkStreamActorControl.BOUND,
                                ZLinkStreamActorControl.GENERATION,
                                "other-slot",
                                ZLinkStreamActorControl.BOUND,
                                ZLinkStreamActorControl.GENERATION),
                        observed);
            } finally {
                boundTerminal.complete(null);
            }
        }
    }

    @Test
    void boundWaitsForInFlightSlotZeroFirstSubmit() throws Exception {
        var slotZeroEntered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    var name = admissionName(parts);
                                    if (name.equals("slot-zero")) {
                                        slotZeroEntered.complete(null);
                                        release.join();
                                    }
                                    observed.add(name);
                                    return CompletableFuture.completedFuture(null);
                                });
                var payload = Message.from("data")) {
            var peer = RoutingId.from("peer");
            var first =
                    CompletableFuture.supplyAsync(
                            () -> stream.sendAsync(peer, data("slot-zero", 0), List.of(payload)),
                            Thread::startVirtualThread);
            try {
                slotZeroEntered.get(5, TimeUnit.SECONDS);
                var registration =
                        CompletableFuture.supplyAsync(
                                () -> admitBound(stream, peer, 1), Thread::startVirtualThread);
                var bound = registration.get(5, TimeUnit.SECONDS);
                assertFalse(bound.toCompletableFuture().isDone());
                release.complete(null);
                first.thenCompose(stage -> stage).get(5, TimeUnit.SECONDS);
                bound.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(
                        List.of(
                                "slot-zero",
                                ZLinkStreamActorControl.BOUND,
                                ZLinkStreamActorControl.GENERATION),
                        observed);
            } finally {
                release.complete(null);
                first.thenCompose(stage -> stage).get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void registeredOrderedDisconnectWaitsForEarlierRidAdmission() throws Exception {
        var admitted = new CompletableFuture<Void>();
        var registered = new CompletableFuture<CompletionStage<Void>>();
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                observeDisconnect(context.createStreamSocket(), observed),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    observed.add("submit");
                                    return admitted;
                                });
                var payload = Message.from("data")) {
            var peer = RoutingId.from("peer");
            var first = stream.sendAsync(peer, data("last", 1), List.of(payload));
            try {
                Thread.startVirtualThread(
                        () -> registered.complete(stream.disconnectBoundSessionPeerAsync(peer, 2)));
                var close = registered.get(5, TimeUnit.SECONDS);
                assertFalse(close.toCompletableFuture().isDone());
                assertEquals(List.of("submit"), observed);
                observed.add("admitted");
                admitted.complete(null);
                first.toCompletableFuture().get(5, TimeUnit.SECONDS);
                close.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(List.of("submit", "admitted", "close"), observed);
            } finally {
                admitted.complete(null);
            }
        }
    }

    @Test
    void rejectedQueuedDispatchReleasesTheRidFifo() throws Exception {
        var terminal = new CompletableFuture<Void>();
        var reject = new AtomicBoolean();
        var submissions = new CopyOnWriteArrayList<String>();
        var registry = new ConcurrentHashMap<RoutingId, RidEgress.Queue>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                observeDisconnect(
                                        context.createStreamSocket(), new CopyOnWriteArrayList<>()),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    var name = admissionName(parts);
                                    submissions.add(name);
                                    return name.equals("first")
                                            ? terminal
                                            : CompletableFuture.completedFuture(null);
                                },
                                registry,
                                task -> {
                                    if (reject.compareAndSet(true, false)) {
                                        throw new RejectedExecutionException("dispatch");
                                    }
                                    task.run();
                                });
                var payload = Message.from("data")) {
            var peer = RoutingId.from("peer");
            var first = stream.sendAsync(peer, data("first", 1), List.of(payload));
            var rejected = stream.sendAsync(peer, data("rejected", 1), List.of(payload));
            stream.disconnectPeer(peer);
            assertTrue(registry.containsKey(peer));
            reject.set(true);
            terminal.complete(null);
            first.toCompletableFuture().get(5, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> rejected.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertInstanceOf(RejectedExecutionException.class, failure.getCause());
            assertFalse(registry.containsKey(peer));
            stream.sendAsync(peer, data("next", 1), List.of(payload))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("first", "next"), submissions);
        }
    }

    @Test
    void rejectedSocketHandoffPreservesRegisteredRidWork() throws Exception {
        var reject = new AtomicBoolean();
        var queuedResultRan = new CompletableFuture<Void>();
        var owner =
                new ZLinkStateLane(
                        task -> {
                            if (reject.compareAndSet(true, false)) {
                                throw new RejectedExecutionException("socket handoff");
                            }
                            task.run();
                        });
        var registry =
                new ConcurrentHashMap<RoutingId, RidEgress.Queue>() {
                    @Override
                    public RidEgress.Queue computeIfAbsent(
                            RoutingId rid,
                            Function<? super RoutingId, ? extends RidEgress.Queue> newEntry) {
                        if (!queuedResultRan.isDone()) {
                            CompletableFuture.runAsync(
                                            () ->
                                                    owner.runAsync(
                                                            () -> queuedResultRan.complete(null)),
                                            Thread::startVirtualThread)
                                    .orTimeout(5, TimeUnit.SECONDS)
                                    .join();
                            reject.set(true);
                        }
                        return super.computeIfAbsent(rid, newEntry);
                    }
                };
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                owner,
                                (socket, rid, parts, timeout) -> {
                                    observed.add(admissionName(parts));
                                    return CompletableFuture.completedFuture(null);
                                },
                                registry);
                var payload = Message.from("data")) {
            var peer = RoutingId.from("peer");
            stream.sendAsync(peer, data("registered", 0), List.of(payload))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertFalse(queuedResultRan.isDone());
            owner.runAsync(() -> true).toCompletableFuture().get(5, TimeUnit.SECONDS);
            queuedResultRan.get(5, TimeUnit.SECONDS);
            stream.sendAsync(peer, data("following", 0), List.of(payload))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("registered", "following"), observed);
        }
    }

    @Test
    void ordinaryInlineTurnStillPropagatesDispatchRejection() {
        var reject = new AtomicBoolean();
        var queuedRan = new CompletableFuture<Void>();
        var owner =
                new ZLinkStateLane(
                        task -> {
                            if (reject.compareAndSet(true, false)) {
                                throw new RejectedExecutionException("ordinary handoff");
                            }
                            task.run();
                        });
        assertThrows(
                RejectedExecutionException.class,
                () ->
                        owner.awaitTurn(
                                () -> {
                                    CompletableFuture.runAsync(
                                                    () ->
                                                            owner.runAsync(
                                                                    () -> queuedRan.complete(null)),
                                                    Thread::startVirtualThread)
                                            .orTimeout(
                                                    FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS)
                                            .join();
                                    reject.set(true);
                                    return null;
                                }));
        assertFalse(queuedRan.isDone());
        owner.runAsync(() -> {})
                .toCompletableFuture()
                .orTimeout(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS)
                .join();
        assertTrue(queuedRan.isDone());
    }

    @Test
    void rejectedInitialCloseDoesNotCloseOnTheNextSocketTurn() throws Exception {
        exerciseRejectedClose(false);
    }

    @Test
    void rejectedQueuedCloseDoesNotCloseOnTheNextSocketTurn() throws Exception {
        exerciseRejectedClose(true);
    }

    private static void exerciseRejectedClose(boolean queued) throws Exception {
        var reject = new AtomicBoolean(!queued);
        var owner =
                new ZLinkStateLane(
                        task -> {
                            if (reject.compareAndSet(true, false)) {
                                throw new RejectedExecutionException("close dispatch");
                            }
                            task.run();
                        });
        try (var context = Zlink.createContext();
                var nativeSocket = context.createStreamSocket();
                var stream =
                        new ZLinkJavaStreamSocket(
                                nativeSocket,
                                owner,
                                (socket, rid, parts, timeout) ->
                                        CompletableFuture.completedFuture(null))) {
            if (queued) {
                var busy = new CompletableFuture<Void>();
                assertTrue(owner.tryPost(() -> busy));
                var close = CompletableFuture.runAsync(stream::close, Thread::startVirtualThread);
                try {
                    awaitQueuedTurn(owner, close);
                    reject.set(true);
                } finally {
                    busy.complete(null);
                }
                var failure =
                        assertThrows(
                                ExecutionException.class, () -> close.get(5, TimeUnit.SECONDS));
                assertInstanceOf(RejectedExecutionException.class, failure.getCause());
            } else {
                assertThrows(RejectedExecutionException.class, stream::close);
            }
            owner.runAsync(() -> {}).toCompletableFuture().join();
            stream.bind("tcp://127.0.0.1:0");
        }
    }

    @Test
    void closeWaitsForFirstBoundReturnWithoutReaderDeadlock() throws Exception {
        exerciseCloseDuringFirstCall(false);
    }

    @Test
    void closeWaitsForSyncSendReturnWithoutReaderDeadlock() throws Exception {
        exerciseCloseDuringFirstCall(true);
    }

    @Test
    void closeBlocksAnAlreadyRegisteredPermitOnAnotherRid() throws Exception {
        exerciseOtherRidPermit(false);
    }

    @Test
    void busyCloseReleasesAnAlreadyRegisteredPermitOnAnotherRid() throws Exception {
        exerciseOtherRidPermit(true);
    }

    private static void exerciseOtherRidPermit(boolean busy) throws Exception {
        var firstEntered = new CompletableFuture<Void>();
        var releaseFirst = new CompletableFuture<Void>();
        var earlierAdmission = new CompletableFuture<Void>();
        var closeTurn = new CompletableFuture<Runnable>();
        var capture = new AtomicBoolean();
        var coreBusy = new AtomicBoolean(busy);
        var observed = new CopyOnWriteArrayList<String>();
        var owner =
                new ZLinkStateLane(
                        task -> {
                            if (capture.getAndSet(false)) closeTurn.complete(task);
                            else task.run();
                        });
        try (var context = Zlink.createContext();
                var socket = context.createStreamSocket();
                var payload = Message.from("data")) {
            var instrumented =
                    (StreamSocket)
                            Proxy.newProxyInstance(
                                    StreamSocket.class.getClassLoader(),
                                    new Class<?>[] {StreamSocket.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("close")) {
                                            observed.add("close-core");
                                            if (coreBusy.get())
                                                throw new ZlinkCloseException(CloseResult.BUSY);
                                        }
                                        if (method.getName().equals("disconnectRid")) {
                                            observed.add("forced-disconnect");
                                            return null;
                                        }
                                        try {
                                            return method.invoke(socket, arguments);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            var poller =
                    new ZLinkJavaSocketReceivePoller(
                            socket, true, false, Zlink::createPoller, Zlink::createTimer);
            try (var stream =
                    new ZLinkJavaStreamSocket(
                            instrumented,
                            owner,
                            (nativeSocket, rid, parts, timeout) -> {
                                var name = admissionName(parts);
                                observed.add(name);
                                if (name.equals("held-A")) {
                                    firstEntered.complete(null);
                                    releaseFirst
                                            .orTimeout(
                                                    FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS)
                                            .join();
                                }
                                return name.equals("earlier-B")
                                        ? earlierAdmission
                                        : CompletableFuture.completedFuture(null);
                            },
                            poller)) {
                stream.bind("tcp://127.0.0.1:0");
                stream.wakeReceive();
                var a = RoutingId.from("a");
                var b = RoutingId.from("b");
                ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, a, "tcp://127.0.0.1:1");
                ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, b, "tcp://127.0.0.1:1");
                var first =
                        CompletableFuture.supplyAsync(
                                        () ->
                                                stream.sendAsync(
                                                        a, data("held-A", 0), List.of(payload)),
                                        Thread::startVirtualThread)
                                .thenCompose(stage -> stage);
                try {
                    firstEntered.get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                    var earlier = stream.sendAsync(b, data("earlier-B", 0), List.of(payload));
                    var following = stream.sendAsync(b, data("following-B", 0), List.of(payload));
                    assertFalse(
                            following.toCompletableFuture().isDone(),
                            "B's second send is registered");
                    capture.set(true);
                    var close =
                            CompletableFuture.runAsync(stream::close, Thread::startVirtualThread);
                    closeTurn.get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS).run();
                    earlierAdmission.complete(null);
                    awaitQueuedTurn(owner, following.toCompletableFuture());

                    var forced =
                            CompletableFuture.runAsync(
                                    () -> stream.disconnectPeer(a), Thread::startVirtualThread);
                    var reader =
                            CompletableFuture.supplyAsync(
                                    () -> stream.waitForReadable(FIXTURE_WAIT),
                                    Thread::startVirtualThread);
                    awaitQueuedTurns(owner, reader, 3);
                    assertFalse(close.isDone());
                    assertFalse(forced.isDone());
                    assertFalse(reader.isDone());
                    assertEquals(List.of("held-A", "earlier-B"), observed);

                    releaseFirst.complete(null);
                    if (busy) {
                        var failure =
                                assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                close.get(
                                                        FIXTURE_WAIT.toMillis(),
                                                        TimeUnit.MILLISECONDS));
                        assertEquals(
                                CloseResult.BUSY,
                                assertInstanceOf(ZlinkCloseException.class, failure.getCause())
                                        .getResult());
                        following
                                .toCompletableFuture()
                                .get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                        assertTrue(
                                observed.indexOf("following-B") > observed.indexOf("close-core"));
                    } else {
                        close.get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                        assertTerminated(following);
                        assertFalse(observed.contains("following-B"));
                    }
                    forced.get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                    reader.get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                    assertTrue(
                            observed.indexOf("forced-disconnect") > observed.indexOf("close-core"));
                    earlier.toCompletableFuture()
                            .get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                } finally {
                    coreBusy.set(false);
                    capture.set(false);
                    releaseFirst.complete(null);
                    earlierAdmission.complete(null);
                    first.get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                }
            }
        }
    }

    @Test
    void rejectedCloseResumeLeavesQueuedSocketResultForTheNextDrain() throws Exception {
        var capturedClose = new CompletableFuture<Runnable>();
        var firstEntered = new CompletableFuture<Void>();
        var releaseFirst = new CompletableFuture<Void>();
        var admission = new CompletableFuture<Void>();
        var reject = new AtomicBoolean();
        var capture = new AtomicBoolean(true);
        var owner =
                new ZLinkStateLane(
                        task -> {
                            if (capture.compareAndSet(true, false)) {
                                capturedClose.complete(task);
                            } else if (reject.compareAndSet(true, false)) {
                                throw new RejectedExecutionException("close resume");
                            } else {
                                task.run();
                            }
                        });
        var closeBusy = new AtomicBoolean(true);
        var rid = RoutingId.from("peer");
        try (var context = Zlink.createContext();
                var socket = context.createStreamSocket();
                var payload = Message.from("data")) {
            var instrumented =
                    (StreamSocket)
                            Proxy.newProxyInstance(
                                    StreamSocket.class.getClassLoader(),
                                    new Class<?>[] {StreamSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("close") && closeBusy.get()) {
                                            throw new ZlinkCloseException(CloseResult.BUSY);
                                        }
                                        try {
                                            return method.invoke(socket, args);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            try (var stream =
                    new ZLinkJavaStreamSocket(
                            instrumented,
                            owner,
                            (nativeSocket, peer, parts, timeout) -> {
                                firstEntered.complete(null);
                                releaseFirst.join();
                                return admission;
                            })) {
                ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, rid, "tcp://127.0.0.1:1");
                var first =
                        CompletableFuture.supplyAsync(
                                        () ->
                                                stream.sendAsync(
                                                        rid, data("first", 0), List.of(payload)),
                                        Thread::startVirtualThread)
                                .thenCompose(stage -> stage);
                try {
                    firstEntered.get(5, TimeUnit.SECONDS);
                    var close =
                            CompletableFuture.runAsync(stream::close, Thread::startVirtualThread);
                    capturedClose.get(5, TimeUnit.SECONDS).run();
                    var queuedResult = owner.runAsync(() -> true);
                    reject.set(true);
                    releaseFirst.complete(null);
                    var failure =
                            assertThrows(
                                    ExecutionException.class, () -> close.get(5, TimeUnit.SECONDS));
                    assertEquals(
                            CloseResult.BUSY,
                            assertInstanceOf(ZlinkCloseException.class, failure.getCause())
                                    .getResult());
                    assertFalse(queuedResult.toCompletableFuture().isDone());
                    assertTrue(
                            owner.runAsync(() -> true)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
                    assertTrue(queuedResult.toCompletableFuture().get(5, TimeUnit.SECONDS));
                    assertFalse(first.isDone(), "the send terminal must not be needed to resume");
                } finally {
                    closeBusy.set(false);
                    releaseFirst.complete(null);
                    admission.complete(null);
                    first.get(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    private void exerciseCloseDuringFirstCall(boolean sync) throws Exception {
        var executorEvents = new LinkedBlockingQueue<Object>();
        var firstEntered = new CompletableFuture<Void>();
        var releaseFirst = new CompletableFuture<Void>();
        var pendingAdmission = new CompletableFuture<Void>();
        var observed = new CopyOnWriteArrayList<String>();
        var captureCloseTurn = new AtomicBoolean();
        var owner =
                new ZLinkStateLane(
                        task -> {
                            if (captureCloseTurn.compareAndSet(true, false)) {
                                executorEvents.add(task);
                            } else {
                                task.run();
                            }
                        });
        var peers = new LinkedBlockingQueue<RoutingId>();
        try (var context = Zlink.createContext();
                var nativeSocket = context.createStreamSocket();
                var payload = Message.from("send")) {
            StreamSocket instrumented =
                    (StreamSocket)
                            Proxy.newProxyInstance(
                                    StreamSocket.class.getClassLoader(),
                                    new Class<?>[] {StreamSocket.class},
                                    (proxy, method, arguments) -> {
                                        switch (method.getName()) {
                                            case "send" -> {
                                                if (sync) {
                                                    SendOperation send =
                                                            nativeSocket.send(
                                                                    (RoutingId) arguments[0]);
                                                    return (SendOperation)
                                                            part ->
                                                                    holdSyncSubmit(
                                                                            send.message(part),
                                                                            firstEntered,
                                                                            releaseFirst,
                                                                            observed);
                                                }
                                            }
                                            case "close" -> {
                                                executorEvents.add("close");
                                                if (firstEntered.isDone()
                                                        && !releaseFirst.isDone()) {
                                                    throw new ZlinkCloseException(CloseResult.BUSY);
                                                }
                                                assertTrue(
                                                        owner.isOnLane(),
                                                        "close must resume its socket turn");
                                                observed.add("close");
                                                pendingAdmission.completeExceptionally(
                                                        new ZlinkSubmitException(
                                                                SubmitResult.TERMINATED));
                                            }
                                            default -> {}
                                        }
                                        try {
                                            Object result = method.invoke(nativeSocket, arguments);
                                            if (method.getName().equals("recvPacket")
                                                    && Boolean.TRUE.equals(result)) {
                                                observed.add("receive");
                                            }
                                            return result;
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            var nativePoller = Zlink.createPoller();
            var timer = Zlink.createTimer();
            var receivePoller =
                    new ZLinkJavaSocketReceivePoller(
                            nativeSocket, true, false, () -> nativePoller, () -> timer);
            try (var stream =
                    new ZLinkJavaStreamSocket(
                            instrumented,
                            owner,
                            (socket, rid, parts, timeout) -> {
                                var name = admissionName(parts);
                                observed.add(name);
                                firstEntered.complete(null);
                                releaseFirst.join();
                                observed.add("returned");
                                return pendingAdmission;
                            },
                            receivePoller)) {
                stream.onTransportError(
                        (rid, event, code, message) -> {
                            if (event == MonitorEventType.CONNECTION_READY) peers.add(rid);
                        });
                stream.bind("tcp://127.0.0.1:0");
                var endpoint = URI.create(nativeSocket.options().lastEndpoint());
                try (var client = new Socket(endpoint.getHost(), endpoint.getPort())) {
                    var rid = peers.poll(5, TimeUnit.SECONDS);
                    assertNotNull(rid);
                    var first =
                            CompletableFuture.supplyAsync(
                                            () ->
                                                    sync
                                                            ? CompletableFuture.completedFuture(
                                                                    stream.send(
                                                                            rid,
                                                                            "send",
                                                                            List.of(payload),
                                                                            SendFlags.DONT_WAIT))
                                                            : admitBound(stream, rid, 1),
                                            Thread::startVirtualThread)
                                    .thenCompose(stage -> stage.thenApply(value -> (Object) value));
                    CompletableFuture<Void> close = null;
                    try {
                        firstEntered.get(5, TimeUnit.SECONDS);
                        // Arm an owner wake before close holds the socket turn. Wake consumption
                        // stays on the state lane (ZLinkJavaSocketReceivePoller contract), so the
                        // reader waits for close instead of mutating poller state beside it.
                        stream.wakeReceive();
                        captureCloseTurn.set(true);
                        close =
                                CompletableFuture.runAsync(
                                        stream::close, Thread::startVirtualThread);
                        var closeTurn = executorEvents.poll(5, TimeUnit.SECONDS);
                        assertInstanceOf(Runnable.class, closeTurn, "close entered Core too early");
                        var reader =
                                CompletableFuture.supplyAsync(
                                        () -> stream.waitForReadable(Duration.ofSeconds(5)),
                                        Thread::startVirtualThread);
                        ((Runnable) closeTurn).run();
                        assertFalse(
                                close.isDone(), "close completed before the first call returned");
                        var later = stream.sendAsync(rid, data("later", 0), List.of(payload));
                        releaseFirst.complete(null);
                        // The private close turn can finish on the infrastructure executor.
                        close.get(5, TimeUnit.SECONDS);
                        // §4 (07-framework-error-model.ko.md:93): `later` came while close was in
                        // progress -> TERMINATED below. §3 (:74-77): after close completes a new
                        // call is the call-site invalid-operation.
                        assertThrows(
                                IllegalStateException.class,
                                () ->
                                        stream.sendAsync(
                                                rid, data("after-close", 0), List.of(payload)));
                        // No deadlock: once close completes, the reader leaves its turn wait.
                        reader.get(5, TimeUnit.SECONDS);
                        assertTerminated(later);
                        if (sync) {
                            assertEquals(Boolean.TRUE, first.get(5, TimeUnit.SECONDS));
                        } else {
                            assertTerminated(first);
                        }
                        assertEquals(
                                sync
                                        ? List.of("returned", "close")
                                        : List.of(
                                                ZLinkStreamActorControl.BOUND, "returned", "close"),
                                observed);
                    } finally {
                        releaseFirst.complete(null);
                        pendingAdmission.complete(null);
                        if (close != null && !close.isDone()) {
                            var event = executorEvents.poll(5, TimeUnit.SECONDS);
                            if (event instanceof Runnable task) task.run();
                        }
                        try {
                            first.get(5, TimeUnit.SECONDS);
                        } catch (ExecutionException ignored) {
                            // The assertions above observe the first call's result.
                        }
                        captureCloseTurn.set(false);
                    }
                }
            }
        }
    }

    private static SendSubmitOperation holdSyncSubmit(
            SendSubmitOperation delegate,
            CompletableFuture<Void> entered,
            CompletableFuture<Void> release,
            List<String> observed) {
        return (SendSubmitOperation)
                Proxy.newProxyInstance(
                        SendSubmitOperation.class.getClassLoader(),
                        new Class<?>[] {SendSubmitOperation.class},
                        (proxy, method, arguments) -> {
                            boolean submit = method.getName().equals("submit_sync");
                            if (submit) {
                                entered.complete(null);
                                release.join();
                            }
                            try {
                                return method.invoke(delegate, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            } finally {
                                if (submit) observed.add("returned");
                            }
                        });
    }

    private static void assertTerminated(CompletionStage<?> stage) {
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () -> stage.toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(
                SubmitResult.TERMINATED,
                assertInstanceOf(ZlinkSubmitException.class, failure.getCause()).getResult());
    }

    @Test
    void unknownRidSyncSendLeavesNoRegistryEntry() {
        var registry = new ConcurrentHashMap<RoutingId, RidEgress.Queue>();
        try (var context = Zlink.createContext();
                var nativeSocket = context.createStreamSocket();
                var stream =
                        new ZLinkJavaStreamSocket(
                                nativeSocket,
                                new ZLinkStateLane(Runnable::run),
                                FrameworkStreamOperations::send,
                                registry);
                var payload = Message.from("unknown")) {
            stream.bind("tcp://127.0.0.1:0");
            for (int i = 0; i < 8; i++) {
                var rid = RoutingId.from(new byte[] {0, 0, 0, (byte) (i + 1)});
                var failure =
                        assertThrows(
                                ZlinkSubmitException.class,
                                () ->
                                        stream.send(
                                                rid,
                                                "unknown",
                                                List.of(payload),
                                                SendFlags.DONT_WAIT));
                try (var frame = encodedData("unknown")) {
                    var direct =
                            assertThrows(
                                    ZlinkSubmitException.class,
                                    () -> nativeSocket.send(rid).message(frame).submit_sync());
                    assertEquals(direct.getResult(), failure.getResult());
                    assertEquals(direct.getNativeErrno(), failure.getNativeErrno());
                }
            }
            assertTrue(registry.isEmpty(), "unknown RIDs left in the egress registry");
        }
    }

    @Test
    void unknownRidKeepsItsRegistryEntryUntilTheLastRelease() throws Exception {
        var registry = new ConcurrentHashMap<RoutingId, RidEgress.Queue>();
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var followerTerminal = new CompletableFuture<Void>();
        var submitted = new CompletableFuture<Void>();
        var rid = RoutingId.from(new byte[] {0, 0, 0, 1});
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var nativeSocket = context.createStreamSocket();
                var payload = Message.from("unknown")) {
            var socket =
                    (StreamSocket)
                            Proxy.newProxyInstance(
                                    StreamSocket.class.getClassLoader(),
                                    new Class<?>[] {StreamSocket.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("send")) {
                                            SendOperation send = nativeSocket.send(rid);
                                            return (SendOperation)
                                                    part ->
                                                            holdSyncSubmit(
                                                                    send.message(part),
                                                                    entered,
                                                                    release,
                                                                    observed);
                                        }
                                        try {
                                            return method.invoke(nativeSocket, arguments);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            try (var stream =
                    new ZLinkJavaStreamSocket(
                            socket,
                            new ZLinkStateLane(Runnable::run),
                            (delegate, peer, parts, timeout) -> {
                                submitted.complete(null);
                                return followerTerminal;
                            },
                            registry)) {
                var first =
                        CompletableFuture.supplyAsync(
                                () ->
                                        stream.send(
                                                rid,
                                                "unknown",
                                                List.of(payload),
                                                SendFlags.DONT_WAIT),
                                Thread::startVirtualThread);
                try {
                    entered.get(5, TimeUnit.SECONDS);
                    var entry = registry.get(rid);
                    assertNotNull(entry);
                    var later = stream.sendAsync(rid, data("follower", 0), List.of(payload));
                    assertSame(entry, registry.get(rid));
                    assertFalse(submitted.isDone());
                    release.complete(null);
                    var failure =
                            assertThrows(
                                    ExecutionException.class, () -> first.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(ZlinkSubmitException.class, failure.getCause());
                    submitted.get(5, TimeUnit.SECONDS);
                    assertSame(entry, registry.get(rid));
                    followerTerminal.complete(null);
                    later.toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertFalse(registry.containsKey(rid));
                } finally {
                    release.complete(null);
                    followerTerminal.complete(null);
                }
            }
        }
    }

    @Test
    void pendingCommand54RejectsOnlyNewPushForItsSlot() throws Exception {
        var admitted = new CompletableFuture<Void>();
        var requestPending = new AtomicBoolean(true);
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                observeDisconnect(context.createStreamSocket(), observed),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    var name = admissionName(parts);
                                    observed.add(name);
                                    return name.equals("first")
                                            ? admitted
                                            : CompletableFuture.completedFuture(null);
                                });
                var first = encodedData("first");
                var same = encodedData("same");
                var other = encodedData("other")) {
            var rid = RoutingId.from("peer");
            var previous = stream.sendBoundSessionPushAsync(rid, 1, List.of(first));
            var disconnect = stream.disconnectBoundSessionPeerAsync(rid, 1, requestPending::get);
            var rejected = stream.sendBoundSessionPushAsync(rid, 1, List.of(same));
            var allowed = stream.sendBoundSessionPushAsync(rid, 2, List.of(other));
            try {
                assertTrue(
                        rejected.toCompletableFuture().isDone(), "same-slot PUSH was registered");
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> rejected.toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertEquals(
                        SubmitResult.NOT_CONNECTED,
                        assertInstanceOf(ZlinkSubmitException.class, failure.getCause())
                                .getResult());
                assertFalse(allowed.toCompletableFuture().isDone());
                assertFalse(disconnect.toCompletableFuture().isDone());
                assertEquals(List.of("first"), observed);
            } finally {
                requestPending.set(false);
                admitted.complete(null);
            }
            for (var result : List.of(previous, disconnect, allowed)) {
                result.toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
            assertEquals(List.of("first", "other"), observed);
            stream.sendBoundSessionPushAsync(rid, 1, List.of(same))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("first", "other", "same"), observed);
        }
    }

    private static Message encodedData(String name) {
        return Message.from(ZLinkStreamFrameCodec.encode(data(name, 0), new byte[0]));
    }

    private static CompletionStage<Void> admitBound(
            ZLinkJavaStreamSocket stream, RoutingId rid, int slot) {
        try (var bound = Message.from(ZLinkStreamActorControl.bound(slot, "actor-" + slot));
                var generation = Message.from(ZLinkStreamActorControl.generation(slot, 1))) {
            return stream.admitActorBound(
                    rid,
                    control(ZLinkStreamActorControl.BOUND),
                    bound,
                    control(ZLinkStreamActorControl.GENERATION),
                    generation);
        }
    }

    private static String admissionName(List<Message> parts) {
        var frame = ZLinkStreamFrameCodec.tryDecode(parts.getFirst().toByteArray()).orElseThrow();
        return ZLinkStreamHeaderCodec.decodeOrPlain(frame.header()).name();
    }

    private static ZLinkStreamHeader control(String name) {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.CONTROL,
                ZLinkStreamCodec.RAW,
                null,
                Optional.empty(),
                name,
                Map.of());
    }

    private static ZLinkStreamHeader data(String name, int slot) {
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        null,
                        Optional.empty(),
                        name,
                        Map.of());
        return slot == 0 ? header : header.withActorSlot(slot);
    }

    @RepeatedTest(40)
    void pendingAdmissionOnOnePeerDoesNotHoldAnotherPeersBindOrClose() throws Exception {
        exerciseUnrelatedPeerProgress(false);
    }

    @RepeatedTest(40)
    void expiredCloseWaitDoesNotHoldAnotherPeersBindOrClose() throws Exception {
        exerciseUnrelatedPeerProgress(true);
    }

    private void exerciseUnrelatedPeerProgress(boolean expireCallerWait) throws Exception {
        var admitted = new CompletableFuture<Void>();
        var firstSubmit = new CompletableFuture<Void>();
        var readyPeers = new LinkedBlockingQueue<RoutingId>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    if (firstSubmit.complete(null)) return admitted;
                                    return CompletableFuture.completedFuture(null);
                                });
                var payload = Message.from("pending")) {
            stream.onTransportError(
                    (rid, event, code, message) -> {
                        if (event == MonitorEventType.CONNECTION_READY) readyPeers.add(rid);
                    });
            stream.bind("tcp://127.0.0.1:0");
            var endpoint = URI.create(stream.lastEndpoint());
            try (var clientA = new Socket(endpoint.getHost(), endpoint.getPort());
                    var clientB = new Socket(endpoint.getHost(), endpoint.getPort())) {
                var peerA = readyPeers.poll(5, TimeUnit.SECONDS);
                var peerB = readyPeers.poll(5, TimeUnit.SECONDS);
                assertNotNull(peerA);
                assertNotNull(peerB);
                assertNotEquals(peerA, peerB);

                var pending = stream.sendBoundSessionPushAsync(peerA, List.of(payload));
                firstSubmit.get(5, TimeUnit.SECONDS);
                var closeA =
                        expireCallerWait
                                ? stream.disconnectBoundSessionPeerAsync(peerA, 0)
                                        .toCompletableFuture()
                                : null;
                if (closeA != null) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            closeA.copy()
                                                    .orTimeout(1, TimeUnit.MILLISECONDS)
                                                    .get(5, TimeUnit.SECONDS));
                    assertInstanceOf(TimeoutException.class, failure.getCause());
                }

                var bind =
                        CompletableFuture.runAsync(
                                () -> stream.bind("tcp://127.0.0.1:0"), Thread::startVirtualThread);
                var close = stream.disconnectBoundSessionPeerAsync(peerB, 0);
                try {
                    bind.get(250, TimeUnit.MILLISECONDS);
                    close.toCompletableFuture().get(250, TimeUnit.MILLISECONDS);
                    assertFalse(pending.toCompletableFuture().isDone());
                } finally {
                    admitted.complete(null);
                    if (closeA != null) closeA.get(5, TimeUnit.SECONDS);
                }
            } finally {
                admitted.complete(null);
            }
        }
    }

    @RepeatedTest(40)
    void physicalCloseWaitsForPreviouslyRegisteredCoreAdmission() throws Exception {
        var admitted = new CompletableFuture<Void>();
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                observeDisconnect(context.createStreamSocket(), observed),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    observed.add("submit");
                                    return admitted;
                                });
                var payload = Message.from("reply")) {
            var rid = RoutingId.from("peer");
            var submitted =
                    stream.replyAsync(
                            rid,
                            new ZLinkStreamHeader("Reply", Map.of(), Optional.empty()),
                            List.of(payload));
            try {
                var close = stream.disconnectBoundSessionPeerAsync(rid, 0).toCompletableFuture();
                assertFalse(close.isDone());
                assertEquals(List.of("submit"), observed);
                observed.add("admitted");
                admitted.complete(null);
                close.get(5, TimeUnit.SECONDS);
                submitted.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(List.of("submit", "admitted", "close"), observed);
            } finally {
                admitted.complete(null);
            }
        }
    }

    @Test
    void command54OnAnOpenSocketIgnoresMissingRid() throws Exception {
        verifyCommand54(false, true);
    }

    @Test
    void command54RegisteredBeforeSocketCloseTerminatesWithoutCoreDisconnect() throws Exception {
        verifyCommand54(true, true);
    }

    @Test
    void command54WithExpiredDeadlineSkipsCoreDisconnect() throws Exception {
        verifyCommand54(false, false);
    }

    private static void verifyCommand54(boolean closeSocket, boolean pending) throws Exception {
        var admitted = new CompletableFuture<Void>();
        var requestPending = new AtomicBoolean(true);
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var socket = context.createStreamSocket();
                var payload = Message.from("data")) {
            var instrumented =
                    (StreamSocket)
                            Proxy.newProxyInstance(
                                    StreamSocket.class.getClassLoader(),
                                    new Class<?>[] {StreamSocket.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("disconnectRid")) {
                                            observed.add("disconnect");
                                            throw new ZlinkConnectException(
                                                    ConnectResult.NOT_FOUND, 2);
                                        }
                                        try {
                                            return method.invoke(socket, arguments);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            try (var stream =
                    new ZLinkJavaStreamSocket(
                            instrumented,
                            new ZLinkStateLane(Runnable::run),
                            (nativeSocket, rid, parts, timeout) -> admitted)) {
                var rid = RoutingId.from("missing");
                var send = stream.sendAsync(rid, data("earlier", 1), List.of(payload));
                var command = stream.disconnectBoundSessionPeerAsync(rid, 1, requestPending::get);
                try {
                    assertFalse(command.toCompletableFuture().isDone());
                    if (closeSocket) stream.close();
                    requestPending.set(pending);
                    admitted.complete(null);
                    send.toCompletableFuture().get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS);
                    var terminal = command.toCompletableFuture();
                    if (closeSocket) {
                        var failure =
                                assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                terminal.get(
                                                        FIXTURE_WAIT.toMillis(),
                                                        TimeUnit.MILLISECONDS));
                        assertEquals(
                                SubmitResult.TERMINATED,
                                assertInstanceOf(ZlinkSubmitException.class, failure.getCause())
                                        .getResult());
                        var relay = ZLinkJavaRawMeshNode.relayedFailurePair(failure);
                        assertEquals(RequestResult.TERMINATED.value(), relay[0]);
                        assertEquals(
                                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                ZLinkBackendRequestResult.fromWireTerminal(relay[0])
                                        .toFrameworkErrorKind(relay[1]));
                    } else {
                        assertNull(
                                terminal.handle((value, failure) -> failure)
                                        .get(FIXTURE_WAIT.toMillis(), TimeUnit.MILLISECONDS));
                    }
                    assertEquals(
                            pending && !closeSocket ? List.of("disconnect") : List.of(), observed);
                } finally {
                    admitted.complete(null);
                }
            }
        }
    }

    @RepeatedTest(40)
    void expiredQueuedCloseDoesNotDisconnectAfterAdmissionCompletes() throws Exception {
        var admitted = new CompletableFuture<Void>();
        var callerWait = new CompletableFuture<Void>();
        var observed = new CopyOnWriteArrayList<String>();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                observeDisconnect(context.createStreamSocket(), observed),
                                new ZLinkStateLane(Runnable::run),
                                (socket, rid, parts, timeout) -> {
                                    observed.add("submit");
                                    return admitted;
                                });
                var payload = Message.from("pending")) {
            try {
                var routingId = RoutingId.from("peer");
                var submitted =
                        stream.replyAsync(
                                routingId,
                                new ZLinkStreamHeader("Reply", Map.of(), Optional.empty()),
                                List.of(payload));
                var close =
                        stream.disconnectBoundSessionPeerAsync(
                                routingId, 0, () -> !callerWait.isDone());
                assertFalse(close.toCompletableFuture().isDone());

                var timedOut = callerWait.orTimeout(1, TimeUnit.MILLISECONDS);
                try {
                    timedOut.get(5, TimeUnit.SECONDS);
                    fail("the close caller wait should reach its existing deadline");
                } catch (ExecutionException expected) {
                    assertInstanceOf(TimeoutException.class, expected.getCause());
                }
                assertFalse(close.toCompletableFuture().isDone());
                assertEquals(List.of("submit"), observed);

                observed.add("admitted");
                admitted.complete(null);
                close.toCompletableFuture().get(5, TimeUnit.SECONDS);
                submitted.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(List.of("submit", "admitted"), observed);
            } finally {
                admitted.complete(null);
            }
        }
    }

    private static StreamSocket observeDisconnect(
            StreamSocket nativeSocket, List<String> observed) {
        return (StreamSocket)
                Proxy.newProxyInstance(
                        StreamSocket.class.getClassLoader(),
                        new Class<?>[] {StreamSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("disconnectRid")) {
                                observed.add("close");
                                return null;
                            }
                            try {
                                return method.invoke(nativeSocket, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    @RepeatedTest(40)
    void rawClientReceivesReplyBeforeEof() throws Exception {
        exercise(false);
    }

    @RepeatedTest(40)
    void rawClientReceivesPushBeforeEof() throws Exception {
        exercise(true);
    }

    private void exercise(boolean push) throws Exception {
        var ready = new CompletableFuture<RoutingId>();
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null)) {
            stream.onTransportError(
                    (rid, event, code, message) -> {
                        if (event == MonitorEventType.CONNECTION_READY) ready.complete(rid);
                    });
            stream.bind("tcp://127.0.0.1:0");
            var endpoint = URI.create(stream.lastEndpoint());
            try (var client = new Socket(endpoint.getHost(), endpoint.getPort());
                    var payload = Message.from("last-frame")) {
                client.setSoTimeout(5000);
                var rid = ready.get(5, TimeUnit.SECONDS);
                var header = new ZLinkStreamHeader("LastFrame", Map.of(), Optional.empty());
                byte[] expected = ZLinkStreamFrameCodec.encode(header, payload.toByteArray());
                CompletableFuture<Void> submitted;
                if (push) {
                    try (var frame = Message.from(expected)) {
                        submitted =
                                stream.sendBoundSessionPushAsync(rid, List.of(frame))
                                        .toCompletableFuture();
                    }
                } else {
                    submitted =
                            stream.replyAsync(rid, header, List.of(payload)).toCompletableFuture();
                }
                // Keep client reads closed until close has started; receiving first would hide
                // a loss of the last frame already accepted by Core.
                stream.disconnectBoundSessionPeerAsync(rid, 0)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                submitted.get(5, TimeUnit.SECONDS);
                assertArrayEquals(expected, client.getInputStream().readAllBytes());
            }
        }
    }
}
