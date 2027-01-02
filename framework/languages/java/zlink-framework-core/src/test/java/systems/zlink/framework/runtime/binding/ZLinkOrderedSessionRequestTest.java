package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.streams.ZLinkStreamBoundPushTestFixture;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkOrderedSessionRequestTest {
    private static final UUID ID = new UUID(9, 7);

    private static ZLinkServiceOperationRegistry.OrderedSessionRequest<List<Message>> admit(
            ZLinkServiceOperationRegistry owner) {
        var caller =
                new ZLinkServiceOperationRegistry.OrderedSessionRequest<List<Message>>(ID, 5, 3);
        ZLinkCompletionBridge.await(
                owner.<List<Message>>submitTerminal(
                        ID,
                        Duration.ofMinutes(1),
                        ignored -> null,
                        frames -> frames.forEach(Message::close),
                        caller));
        return caller;
    }

    private static ServiceWireV1.BoundSessionReply.Builder result() {
        return ServiceWireV1.BoundSessionReply.newBuilder()
                .setOperation(ServiceWireV1.OperationId.newBuilder().setHigh(9).setLow(7))
                .setSourceBindingGeneration(5)
                .setSourceSessionSequence(3)
                .setTerminalResultValue(1);
    }

    @Test
    void queuedPushPrecedesSuccessAndFailureWhileStreamIsBusy() {
        for (String outcome : List.of("reply", "error", "expired")) {
            ZLinkBoundSessionPushIngressTest.withNode(node -> verifyOrder(node, outcome));
        }
    }

    private void verifyOrder(ZLinkJavaRawMeshNode node, String outcome) {
        var owner = node.operationRegistry();
        try (var fixture = new ZLinkStreamBoundPushTestFixture();
                var frame = ZLinkBoundSessionPushIngressTest.streamFrame(false)) {
            var request = admit(owner);
            var order = new ConcurrentLinkedQueue<String>();
            request.whenComplete(
                    (frames, failure) -> {
                        order.add(failure == null ? "reply" : "error");
                        if (frames != null) frames.forEach(Message::close);
                    });
            var gate = new CompletableFuture<Void>();
            var started = new CompletableFuture<Void>();
            var sendPending = new CompletableFuture<Void>();
            var source = RoutingId.from("dst");
            var session = RoutingId.from("session");
            var stream =
                    (ZLinkBackendStreamSocket)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendStreamSocket.class},
                                    (proxy, method, args) -> {
                                        assertEquals("sendBoundSessionPushAsync", method.getName());
                                        order.add("push");
                                        return sendPending;
                                    });
            var actors = new ZLinkSessionActorsRuntime(stream, session, null, null, ignored -> {});
            fixture.index
                    .forSession(actors, () -> true, stream, session)
                    .publish("actor-a", 1, 5, 1, 1)
                    .toCompletableFuture()
                    .join();
            var push =
                    new ZLinkServiceM6BWireCodec.BoundSessionSend(
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    new ZLinkBackendActorRef(source, "actor-a", 1), 2, 3, 4),
                            5,
                            -1);
            var body = result();
            byte[] data;
            if (outcome.equals("error")) {
                body.setTerminalResultValue(103).setFailureCodeValue(10);
                data = new byte[0];
            } else {
                body.setPayloadDescriptor(ZLinkServiceM6AWireCodec.multipartDescriptor());
                data = ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(List.of(frame));
            }
            var record =
                    ZLinkWireFiles.serviceRecord(
                            ServiceWireV1.ServiceRecord.newBuilder()
                                    .setBoundSessionReply(body)
                                    .build()
                                    .toByteArray(),
                            data);
            var received = new Received(source, new Message[] {Message.from(record)});
            var replySettled = new CompletableFuture<Void>();
            node.setBoundSessionReplyHandler(
                    reply -> {
                        var completed = new CompletableFuture<Void>();
                        fixture.runtime
                                .handleBoundSessionReply(reply)
                                .whenComplete(
                                        (ignored, failure) -> {
                                            try {
                                                if (failure == null) completed.complete(null);
                                                else completed.completeExceptionally(failure);
                                            } finally {
                                                replySettled.complete(null);
                                            }
                                        });
                        return completed;
                    });
            fixture.lane.runAsync(
                    () -> {
                        started.complete(null);
                        gate.join();
                    });
            try {
                started.orTimeout(5, TimeUnit.SECONDS).join();
                fixture.runtime.handleBoundSessionSend(
                        source,
                        2,
                        push,
                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(frame)),
                        true);
                node.dispatch(new ZLinkJavaRawServicePort.Inbound(source, null, received));
                assertTrue(owner.isPending(ID));
                assertEquals(1, received.parts().size());
                if (outcome.equals("expired")) {
                    assertTrue(
                            owner.completeExceptionally(
                                    ID, new java.util.concurrent.TimeoutException()));
                }
            } finally {
                gate.complete(null);
            }
            try {
                fixture.lane.runAsync(() -> {}).toCompletableFuture().join();
                replySettled.orTimeout(5, TimeUnit.SECONDS).join();
                assertEquals(
                        outcome.equals("expired")
                                ? List.of("error", "push")
                                : List.of("push", outcome),
                        List.copyOf(order));
                assertFalse(owner.isPending(ID));
                assertThrows(IllegalStateException.class, received::parts);
            } finally {
                sendPending.complete(null);
            }
        }
    }

    @Test
    void replyEntersStreamBeforeTheNextRecordEvenIfReceiptHasNotArrived() {
        for (boolean receiptFirst : List.of(false, true)) {
            try (var owner = new ZLinkServiceOperationRegistry()) {
                var request = admit(owner);
                var sent = new ArrayList<byte[]>();
                request.thenAccept(
                        frames -> {
                            try {
                                sent.add(frames.getFirst().toByteArray());
                            } finally {
                                frames.forEach(Message::close);
                            }
                        });
                Runnable receipt =
                        () ->
                                request.acceptCore(
                                        null, null, (value, error) -> owner.complete(ID, value));
                if (receiptFirst) receipt.run();
                assertTrue(owner.isPending(ID));
                var body =
                        result().setPayloadDescriptor(
                                        ZLinkServiceM6AWireCodec.multipartDescriptor())
                                .build();
                byte[] reply = new byte[] {4, 2};
                try (Message part = Message.from(reply)) {
                    var data = ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(List.of(part));
                    for (var invalid :
                            List.of(
                                    body.toBuilder().setSourceBindingGeneration(4).build(),
                                    body.toBuilder().setSourceSessionSequence(2).build(),
                                    body.toBuilder()
                                            .setOperation(body.getOperation().toBuilder().setLow(9))
                                            .build())) {
                        ZLinkJavaRawMeshNode.acceptBoundSessionReply(
                                owner, invalid, ByteBuffer.wrap(data));
                        assertTrue(owner.isPending(ID));
                    }
                    ZLinkJavaRawMeshNode.acceptBoundSessionReply(
                            owner, body, ByteBuffer.wrap(data));
                    sent.add(new byte[] {8});
                    if (!receiptFirst) receipt.run();
                    ZLinkJavaRawMeshNode.acceptBoundSessionReply(
                            owner, body, ByteBuffer.wrap(data));
                    assertEquals(2, sent.size());
                    assertArrayEquals(reply, sent.getFirst());
                    assertArrayEquals(new byte[] {8}, sent.getLast());
                    assertFalse(owner.isPending(ID));
                }
            }
        }
    }

    @Test
    void coreFailureBeforeReceiptEndsTheRequestBeforeLateOrderedReply() {
        try (var owner = new ZLinkServiceOperationRegistry()) {
            var request = admit(owner);
            var completed = new AtomicInteger();
            request.whenComplete((value, failure) -> completed.incrementAndGet());
            var closed = new IllegalStateException("Actor owner disconnected");
            request.acceptCore(
                    null, closed, (value, failure) -> owner.completeExceptionally(ID, failure));
            assertTrue(request.isCompletedExceptionally());
            request.acceptCore(null, null, (value, failure) -> owner.complete(ID, value));
            var late = result().setTerminalResultValue(103).setFailureCodeValue(10).build();
            ZLinkJavaRawMeshNode.acceptBoundSessionReply(owner, late, ByteBuffer.allocate(0));
            assertEquals(1, completed.get());
            assertEquals(0, owner.pendingCount());
        }
    }

    @Test
    void framelessFailureClaimsOnlyTheMatchingSessionAndCoreCannotOverwriteIt() {
        try (var owner = new ZLinkServiceOperationRegistry()) {
            var pending = admit(owner);
            var completed = new AtomicInteger();
            pending.whenComplete((value, failure) -> completed.incrementAndGet());
            var failed = result().setTerminalResultValue(103).setFailureCodeValue(10).build();
            ZLinkJavaRawMeshNode.acceptBoundSessionReply(owner, failed, ByteBuffer.allocate(0));
            assertTrue(pending.isCompletedExceptionally());
            pending.acceptCore(
                    null,
                    new IllegalStateException("Core closed"),
                    (ignored, failure) -> owner.completeExceptionally(ID, failure));
            ZLinkJavaRawMeshNode.acceptBoundSessionReply(owner, failed, ByteBuffer.allocate(0));
            assertEquals(1, completed.get());
            assertEquals(0, owner.pendingCount());
        }
    }

    @Test
    void localUnreliablePushBypassesBlockedReliableSubmissionAndPreservesChannelOrder() {
        ZLinkBoundSessionPushIngressTest.withNode(
                node -> {
                    node.setRoutingId(RoutingId.from("session-owner"));
                    long localGen = node.status().lifecycleGeneration();
                    RoutingId sessionRid = RoutingId.from("session-local-unreliable");
                    long bindingGen = 5;
                    var binding =
                            new ZLinkJavaRawSpotNode.ActorSessionBinding(
                                    node.routingId(),
                                    localGen,
                                    "owner-local",
                                    1,
                                    sessionRid,
                                    new ZLinkBackendActorRef(node.routingId(), "actor-a", 1),
                                    localGen,
                                    bindingGen,
                                    3,
                                    4,
                                    false);
                    var received = new CopyOnWriteArrayList<String>();
                    var latestByChannel =
                            new java.util.concurrent.ConcurrentHashMap<Integer, String>();
                    var unreliableArrived = new CountDownLatch(2);
                    var reliableArrived = new CountDownLatch(1);
                    node.setBoundSessionSendHandler(
                            (sourceNodeRid, sourceGen, command, payload, remoteIngress) -> {
                                var decoded =
                                        ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(payload);
                                String body;
                                try {
                                    body = decoded.get(0).toUtf8String();
                                } finally {
                                    decoded.forEach(Message::close);
                                }
                                int ch = command.channel();
                                received.add(ch + ":" + body);
                                if (ch >= 0) {
                                    latestByChannel.put(ch, body);
                                    unreliableArrived.countDown();
                                } else {
                                    reliableArrived.countDown();
                                }
                                return CompletableFuture.completedFuture(true);
                            });

                    var heldRelay =
                            node.reserveSessionReply(node.routingId(), sessionRid, bindingGen);
                    try (Message reliableMsg = Message.from("reliable");
                            Message firstMsg = Message.from("first");
                            Message secondMsg = Message.from("second")) {
                        var reliable =
                                node.sendBoundSession(binding, List.of(reliableMsg), -1)
                                        .toCompletableFuture();
                        var first =
                                node.sendBoundSession(binding, List.of(firstMsg), 3)
                                        .toCompletableFuture();
                        var second =
                                node.sendBoundSession(binding, List.of(secondMsg), 3)
                                        .toCompletableFuture();

                        try {
                            first.get(1, TimeUnit.SECONDS);
                            second.get(1, TimeUnit.SECONDS);
                            assertTrue(unreliableArrived.await(1, TimeUnit.SECONDS));
                        } catch (Exception ex) {
                            throw new AssertionError(
                                    "unreliable push blocked behind reliable submission", ex);
                        }
                        assertFalse(reliable.isDone());
                        assertEquals(List.of("3:first", "3:second"), List.copyOf(received));
                        assertEquals("second", latestByChannel.get(3));

                        heldRelay.discard();
                        try {
                            reliable.get(5, TimeUnit.SECONDS);
                            assertTrue(reliableArrived.await(5, TimeUnit.SECONDS));
                        } catch (Exception ex) {
                            throw new AssertionError("reliable push failed after release", ex);
                        }
                        assertEquals(
                                List.of("3:first", "3:second", "-1:reliable"),
                                List.copyOf(received));
                    } finally {
                        heldRelay.discard();
                    }
                });
    }

    @Test
    void localUnreliablePushMatchesReliableFailureSemantics() {
        ZLinkBoundSessionPushIngressTest.withNode(
                node -> {
                    node.setRoutingId(RoutingId.from("session-owner"));
                    long localGen = node.status().lifecycleGeneration();
                    RoutingId sessionRid = RoutingId.from("session-local-fail");
                    var validBinding =
                            new ZLinkJavaRawSpotNode.ActorSessionBinding(
                                    node.routingId(),
                                    localGen,
                                    "owner-local",
                                    1,
                                    sessionRid,
                                    new ZLinkBackendActorRef(node.routingId(), "actor-a", 1),
                                    localGen,
                                    5,
                                    3,
                                    4,
                                    false);
                    var staleBinding =
                            new ZLinkJavaRawSpotNode.ActorSessionBinding(
                                    node.routingId(),
                                    localGen + 1,
                                    "owner-local",
                                    1,
                                    sessionRid,
                                    new ZLinkBackendActorRef(node.routingId(), "actor-a", 1),
                                    localGen,
                                    5,
                                    3,
                                    4,
                                    false);
                    try (Message msg = Message.from("payload")) {
                        node.setBoundSessionSendHandler(
                                (src, gen, cmd, payload, remote) ->
                                        CompletableFuture.completedFuture(false));
                        CompletionException rejected =
                                assertThrows(
                                        CompletionException.class,
                                        () ->
                                                node.sendBoundSession(validBinding, List.of(msg), 2)
                                                        .toCompletableFuture()
                                                        .join());
                        assertEquals(
                                SubmitResult.NOT_CONNECTED,
                                ((ZlinkSubmitException) rejected.getCause()).getResult());

                        node.setBoundSessionSendHandler(
                                (src, gen, cmd, payload, remote) -> {
                                    throw new IllegalStateException("handler boom");
                                });
                        CompletionException threw =
                                assertThrows(
                                        CompletionException.class,
                                        () ->
                                                node.sendBoundSession(validBinding, List.of(msg), 2)
                                                        .toCompletableFuture()
                                                        .join());
                        assertEquals("handler boom", threw.getCause().getMessage());

                        CompletionException stale =
                                assertThrows(
                                        CompletionException.class,
                                        () ->
                                                node.sendBoundSession(staleBinding, List.of(msg), 2)
                                                        .toCompletableFuture()
                                                        .join());
                        assertEquals(
                                SubmitResult.NOT_CONNECTED,
                                ((ZlinkSubmitException) stale.getCause()).getResult());
                    }
                });
    }
}
