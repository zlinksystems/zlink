/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.AbstractList;
import java.util.Arrays;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import systems.zlink.CompletionPollerDriver;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SocketType;
import systems.zlink.contracts.sockets.SubmitResult;

final class CompletionOwnershipContractTest {
    @Test
    void provisionalValidationPreservesEveryCallerMessage() {
        TestSupport.assumeNative();
        try (Context context = Zlink.createContext();
             NativeSocketRuntime dealer = new NativeSocketRuntime(context,
                 SocketType.DEALER);
             Message first = Message.from("first")) {
            NullPointerException failure = assertThrows(
                NullPointerException.class, () -> dealer.submitSend(null,
                    Arrays.asList(first, null)));
            assertEquals("parts[1]", failure.getMessage());
            assertEquals("first", first.toUtf8String());
            assertFalse(first.more());
        }
    }

    @Test
    void failedStagingLeavesPrefixReusable() throws Exception {
        TestSupport.assumeNative();
        try (Context context = Zlink.createContext();
             NativeSocketRuntime sender = new NativeSocketRuntime(context,
                 SocketType.PAIR);
             NativeSocketRuntime receiver = new NativeSocketRuntime(context,
                 SocketType.PAIR);
             Message first = Message.from("first");
             Message closed = Message.from("closed")) {
            String endpoint = TestSupport.inprocEndpoint("completion-staging");
            receiver.bind(endpoint);
            sender.connect(endpoint);
            closed.close();
            assertEquals(SubmitResult.INVALID_HANDLE,
                assertThrows(ZlinkSubmitException.class, () ->
                    sender.submitSend(null, List.of(first, closed))).getResult());
            assertEquals("first", first.toUtf8String());
            sender.submitSend(null, List.of(first)).admitted()
                .toCompletableFuture().get(
                TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void stagingFailureClosesOnlyTheCopiedPrefix() throws Exception {
        CompletionNativeFixture.runProbe(StagingFailureProbe.class);
    }

    static class StagingFailureProbe {
        public static void main(String[] args) throws Throwable {
            driveStagingFailure(new CompletionNativeFixture(Set.of("zlink_multipart_close")));
        }
    }

    private static void driveStagingFailure(CompletionNativeFixture core) {
        try (Context context = Zlink.createContext();
             NativeSocketRuntime sender = new NativeSocketRuntime(context, SocketType.PAIR);
             Message first = new Message(1024);
             Message second = new Message(1024);
             Message fault = new Message(1024);
             Message suffix = new Message(1024)) {
            var originals = List.of(first, second, fault, suffix);
            var initial = originals.stream().map(Message::refCount).toList();
            var failure = new IllegalStateException("third part unavailable during staging");
            var reads = new int[originals.size()];
            var parts = new AbstractList<Message>() {
                @Override
                public Message get(int index) {
                    if (++reads[index] == 2 && index == 2) {
                        assertEquals(initial.get(0) + 1, first.refCount());
                        assertEquals(initial.get(1) + 1, second.refCount());
                        assertEquals(initial.get(2).intValue(), fault.refCount());
                        assertEquals(initial.get(3).intValue(), suffix.refCount());
                        throw failure;
                    }
                    return originals.get(index);
                }

                @Override
                public int size() {
                    return originals.size();
                }
            };
            assertSame(failure,
                assertThrows(IllegalStateException.class, () -> sender.submitSend(null, parts)));
            assertEquals(initial, originals.stream().map(Message::refCount).toList());
            assertEquals(1, reads[3], "suffix was inspected only during provisional validation");
            assertEquals(2, core.closedStagingSlots.size());
            assertEquals(2, core.closedStagingSlots.stream().distinct().count());
        }
    }

    @Test
    void cancelledWaitStillClosesOneLateNativeCompletion() throws Exception {
        TestSupport.assumeNative();
        var records = new CompletionNativeFixture.RecordCounter();
        try (Context context = Zlink.createContext();
             DealerSocket dealer = context.createDealerSocket();
             RouterSocket router = context.createRouterSocket();
             Received request = new Received()) {
            ((NativeSocketBase) dealer).runtime().completionOwner().observer = records;
            try (var completions = new CompletionPollerDriver(dealer)) {
                String endpoint = TestSupport.inprocEndpoint(
                    "late-completion-cleanup");
                router.bind(endpoint);
                dealer.connect(endpoint);
                var stage = dealer.request().message(Message.from("timeout"))
                    .timeout(Duration.ofMillis(20)).submit().reply().toCompletableFuture();
                router.recv(request, RecvFlags.NONE);
                assertFalse(stage.isDone());
                stage.cancel(false);

                long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(2);
                while (records.count() == 0
                        && System.nanoTime() < deadline) {
                    Thread.sleep(1L);
                }
                assertEquals(1, records.count());
                Thread.sleep(25L);
                assertEquals(1, records.count());
            }
        }
    }

    @Test
    void blockingRequestCompletesWithoutPoller() throws Exception {
        TestSupport.assumeNative();
        try (Context context = Zlink.createContext();
             DealerSocket dealer = context.createDealerSocket();
             RouterSocket router = context.createRouterSocket()) {
            String endpoint = TestSupport.inprocEndpoint("blocking-inline-drain");
            router.bind(endpoint);
            dealer.connect(endpoint);
            Thread responder = Thread.ofVirtual().start(() -> {
                try (Received request = new Received()) {
                    router.recv(request, RecvFlags.NONE);
                    request.reply().message(Message.from("reply")).submit();
                }
            });

            List<Message> reply;
            try (Message request = Message.from("request")) {
                reply = dealer.request().message(request)
                    .timeout(Duration.ofSeconds(2)).submit_sync();
            }
            try {
                assertEquals("reply", reply.getFirst().toUtf8String());
            } finally {
                Message.closeAll(reply);
            }
            responder.join(TestSupport.DEFAULT_TIMEOUT_MS);
            assertFalse(responder.isAlive());
        }
    }
}
