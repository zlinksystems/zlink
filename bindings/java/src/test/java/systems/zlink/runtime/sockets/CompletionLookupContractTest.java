/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SocketType;
import systems.zlink.contracts.sockets.SubmitResult;

final class CompletionLookupContractTest {
    @Test
    void oldestLookupCostIsIndependentOfOutstandingRequests() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            var owner = socket.completionOwner();
            var registry = CompletionNativeFixture.field(owner, "pending");
            Method find = registry.getClass().getDeclaredMethod("find", long.class);
            find.setAccessible(true);
            MethodHandle lookup = MethodHandles.lookup().unreflect(find).bindTo(registry)
                .asType(MethodType.methodType(Object.class, long.class));
            Method register = Arrays.stream(CompletionOwner.class.getDeclaredMethods())
                .filter(method -> method.getName().equals("register")).findFirst().orElseThrow();
            register.setAccessible(true);
            Object request = Arrays.stream(register.getParameterTypes()[0].getEnumConstants())
                .filter(kind -> kind.toString().equals("REQUEST")).findFirst().orElseThrow();

            Object oldest = register.invoke(owner, request, null, 0);
            long token = (long) CompletionNativeFixture.field(oldest, "token");
            for (int i = 1; i < 64; i++)
                register.invoke(owner, request, null, 0);
            lookupCost(lookup, token, oldest);
            long few = lookupCost(lookup, token, oldest);
            for (int i = 64; i < 16_384; i++)
                register.invoke(owner, request, null, 0);
            lookupCost(lookup, token, oldest);
            long many = lookupCost(lookup, token, oldest);

            System.out.printf("Oldest lookup, 64 vs 16384 pending: %.1f vs %.1f ns/op%n",
                few / 200_000.0, many / 200_000.0);
            assertTrue(many < few * 4, () -> "lookup cost grew " + (double) many / few + "x");
        }
    }

    @Test
    void staleAndDuplicateRecordsDoNotCompleteAnotherRequest() throws Exception {
        CompletionNativeFixture.runProbe(StaleRecords.class);
    }

    static class StaleRecords {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (var context = Zlink.createContext(); var socket = context.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.OK, 0, 1));
                var first = socket.request().message(Message.from("first"))
                    .timeout(Duration.ofSeconds(2)).submit().reply().toCompletableFuture();
                var oldRecord = core.submissions.getLast();
                assertTrue(first.cancel(false));
                core.requestResult(oldRecord, RequestResult.OK);
                assertEquals(1, owner.drain());
                assertTrue(first.isCancelled());

                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.OK, 0, 2));
                var second = socket.request().message(Message.from("second"))
                    .timeout(Duration.ofSeconds(2)).submit().reply().toCompletableFuture();
                var newRecord = core.submissions.getLast();
                assertNotEquals(oldRecord.context(), newRecord.context());
                var registry = CompletionNativeFixture.field(owner, "pending");
                assertEquals(1, ((AtomicInteger) CompletionNativeFixture.field(
                    registry, "allocated")).get(), "the second request must reuse the first slot");
                core.requestResult(oldRecord, RequestResult.OK);
                core.requestResult(oldRecord, RequestResult.OK);
                assertEquals(2, owner.drain());
                assertFalse(second.isDone());
                core.requestResult(newRecord, RequestResult.OK);
                core.requestResult(newRecord, RequestResult.OK);
                assertEquals(2, owner.drain());
                Message.closeAll(second.get(2, TimeUnit.SECONDS));
                core.verify(5);
            }
        }
    }

    @Test
    void concurrentSubmittersReuseSlotsWhileRepliesDrain() throws Exception {
        CompletionNativeFixture.runProbe(ConcurrentReuse.class);
    }

    static class ConcurrentReuse {
        public static void main(String[] args) throws Throwable {
            int producers = 4;
            int perProducer = 128;
            int initialPerProducer = 24;
            int total = producers * perProducer;
            var core = new CompletionNativeFixture();
            for (int id = 1; id <= total; id++)
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, id));

            try (var context = Zlink.createContext(); var socket = context.createDealerSocket();
                 var executor = Executors.newFixedThreadPool(producers)) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                var firstSegmentFull = new CyclicBarrier(producers);
                var submittedInitialBatch = new CountDownLatch(producers);
                var workers = new ArrayList<Future<?>>();
                for (int i = 0; i < producers; i++) {
                    workers.add(executor.submit(() -> {
                        var replies = new ArrayList<CompletableFuture<List<Message>>>();
                        for (int j = 0; j < perProducer; j++) {
                            if (j == 64 / producers)
                                firstSegmentFull.await(5, TimeUnit.SECONDS);
                            if (j == initialPerProducer) {
                                submittedInitialBatch.countDown();
                                for (var reply : replies)
                                    Message.closeAll(reply.get(5, TimeUnit.SECONDS));
                            }
                            var reply = socket.request().message(Message.from("request"))
                                .timeout(Duration.ofSeconds(5)).submit().reply().toCompletableFuture();
                            if (j < initialPerProducer)
                                replies.add(reply);
                            else
                                Message.closeAll(reply.get(5, TimeUnit.SECONDS));
                        }
                        return null;
                    }));
                }
                assertTrue(submittedInitialBatch.await(5, TimeUnit.SECONDS));
                assertEquals(producers * initialPerProducer, CompletionNativeFixture.entries(owner).size());
                int completed = 0;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (completed < total && System.nanoTime() < deadline) {
                    int submitted = core.submissions.size();
                    if (completed == submitted) {
                        Thread.sleep(1);
                        continue;
                    }
                    for (int i = completed; i < submitted; i++)
                        core.requestResult(core.submissions.get(i), RequestResult.OK);
                    assertEquals(submitted - completed, owner.drain());
                    completed = submitted;
                }
                for (var worker : workers)
                    worker.get(1, TimeUnit.SECONDS);
                assertEquals(total, completed);
                var registry = CompletionNativeFixture.field(owner, "pending");
                var highWater = (AtomicInteger) CompletionNativeFixture.field(registry, "allocated");
                assertTrue(highWater.get() > 64, () -> "only " + highWater.get() + " slots allocated");
                assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
                core.verify(total);
            }
        }
    }

    @Test
    void failedSegmentAllocationDoesNotConsumeIndex() throws Exception {
        CompletionNativeFixture.runProbe(FailedSegmentAllocation.class, "-Xmx64m");
    }

    static class FailedSegmentAllocation {
        public static void main(String[] args) throws Throwable {
            try (var context = Zlink.createContext(); var socket = context.createDealerSocket();
                 var message = Message.from("allocation failure")) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                var registry = CompletionNativeFixture.field(owner, "pending");
                var allocated = (AtomicInteger) CompletionNativeFixture.field(registry, "allocated");
                // This segment's reference array exceeds the probe heap by itself.
                int index = 1 << 25;
                allocated.set(index);
                try {
                    assertThrows(OutOfMemoryError.class, () -> socket.request().message(message)
                        .timeout(Duration.ofSeconds(2)).submit());
                    assertEquals(index, allocated.get(), "failed allocation consumed an index");
                } finally {
                    allocated.set(0);
                }
            }
        }
    }

    @Test
    void submitAfterContextShutdownDoesNotReserveSlot() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext(); var socket = context.createDealerSocket();
             var message = Message.from("shutdown")) {
            var owner = ((NativeSocketBase) socket).runtime().completionOwner();
            context.shutdown();
            var failure = assertThrows(ZlinkSubmitException.class, () ->
                socket.request().message(message).timeout(Duration.ofSeconds(2)).submit_sync());
            assertEquals(SubmitResult.TERMINATED, failure.getResult());
            var registry = CompletionNativeFixture.field(owner, "pending");
            var allocated = (AtomicInteger) CompletionNativeFixture.field(registry, "allocated");
            assertEquals(0, allocated.get());
            assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
        }
    }

    private static long lookupCost(MethodHandle lookup, long token, Object expected)
            throws Throwable {
        long best = Long.MAX_VALUE;
        for (int sample = 0; sample < 5; sample++) {
            long start = System.nanoTime();
            for (int i = 0; i < 200_000; i++) {
                if ((Object) lookup.invokeExact(token) != expected)
                    fail("lookup returned a different request");
            }
            best = Math.min(best, System.nanoTime() - start);
        }
        return best;
    }
}
