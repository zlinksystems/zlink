package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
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
}
