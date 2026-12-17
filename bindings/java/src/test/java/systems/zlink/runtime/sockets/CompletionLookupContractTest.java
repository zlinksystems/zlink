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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SocketType;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.runtime.nativeapi.NativeErrno;

final class CompletionLookupContractTest {
    private static final class OwnerAccess {
        final CompletionOwner owner;
        final MethodHandle register;
        final MethodHandle find;
        final MethodHandle remove;
        final MethodHandle publish;
        final MethodHandle finish;
        final MethodHandle awaitPublication;
        final Object requestKind;
        final Object replyPhase;
        final Object writablePhase;

        OwnerAccess(CompletionOwner owner) throws Throwable {
            this.owner = owner;
            var lookup = MethodHandles.lookup();
            Method registerMethod = Arrays.stream(CompletionOwner.class.getDeclaredMethods())
                .filter(method -> method.getName().equals("register")).findFirst().orElseThrow();
            registerMethod.setAccessible(true);
            this.register = lookup.unreflect(registerMethod).bindTo(owner);
            this.requestKind = Arrays.stream(registerMethod.getParameterTypes()[0].getEnumConstants())
                .filter(kind -> kind.toString().equals("REQUEST")).findFirst().orElseThrow();

            Method findMethod = CompletionOwner.Registry.class.getDeclaredMethod("find", long.class);
            findMethod.setAccessible(true);
            this.find = lookup.unreflect(findMethod).bindTo(owner.pending)
                .asType(MethodType.methodType(Object.class, long.class));

            Class<?> pendingClass = registerMethod.getReturnType();
            Method removeMethod = CompletionOwner.Registry.class.getDeclaredMethod("remove", pendingClass);
            removeMethod.setAccessible(true);
            this.remove = lookup.unreflect(removeMethod).bindTo(owner.pending)
                .asType(MethodType.methodType(void.class, Object.class));

            Method publishMethod = Arrays.stream(pendingClass.getDeclaredMethods())
                .filter(method -> method.getName().equals("publish")).findFirst().orElseThrow();
            publishMethod.setAccessible(true);
            this.publish = lookup.unreflect(publishMethod);
            Class<?> phaseClass = publishMethod.getParameterTypes()[0];
            this.replyPhase = Arrays.stream(phaseClass.getEnumConstants())
                .filter(phase -> phase.toString().equals("REPLY")).findFirst().orElseThrow();
            this.writablePhase = Arrays.stream(phaseClass.getEnumConstants())
                .filter(phase -> phase.toString().equals("WRITABLE")).findFirst().orElseThrow();

            Method finishMethod = pendingClass.getDeclaredMethod(
                "finish", Object.class, Throwable.class, boolean.class);
            finishMethod.setAccessible(true);
            this.finish = lookup.unreflect(finishMethod);

            Method awaitMethod = pendingClass.getDeclaredMethod("awaitPublication");
            awaitMethod.setAccessible(true);
            this.awaitPublication = lookup.unreflect(awaitMethod);
        }

        Object registerRequest() throws Throwable {
            return register.invoke(requestKind, null, 0);
        }

        long tokenOf(Object entry) throws ReflectiveOperationException {
            return (long) CompletionNativeFixture.field(entry, "token");
        }

        Object find(long token) throws Throwable {
            return find.invokeExact(token);
        }

        void remove(Object entry) throws Throwable {
            remove.invokeExact(entry);
        }
    }

    @Test
    void oldestLookupCostIsIndependentOfOutstandingRequests() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            var access = new OwnerAccess(socket.completionOwner());
            double few = lookupNs(access, 64);
            double many = lookupNs(access, 16_384);

            System.out.printf("Lookup ns, 64 vs 16384 pending: %.1f vs %.1f (ratio %.2f)%n",
                few, many, many / few);
            assertTrue(many < few * 4.0, () -> "lookup cost grew " + (many / few) + "x");
        }
    }

    private static double lookupNs(OwnerAccess access, int outstanding) throws Throwable {
        var entries = new Object[outstanding];
        var tokens = new long[outstanding];
        for (int i = 0; i < outstanding; i++) {
            entries[i] = access.registerRequest();
            tokens[i] = access.tokenOf(entries[i]);
        }
        int lookups = 1 << 18;
        double best = Double.MAX_VALUE;
        // Warm up JIT before measuring.
        for (int i = 0; i < 65_536; i++) {
            int idx = i & (outstanding - 1);
            if (access.find(tokens[idx]) != entries[idx])
                fail("lookup returned a different request during warmup");
        }
        for (int round = 0; round < 5; round++) {
            long start = System.nanoTime();
            for (int i = 0; i < lookups; i++) {
                int idx = i & (outstanding - 1);
                if (access.find(tokens[idx]) != entries[idx])
                    fail("lookup returned a different request");
            }
            long elapsed = System.nanoTime() - start;
            best = Math.min(best, (double) elapsed / lookups);
        }
        for (int i = 0; i < outstanding; i++) {
            assertSame(entries[i], access.find(tokens[i]));
            access.remove(entries[i]);
            assertNull(access.find(tokens[i]));
        }
        return best;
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
                assertNull(owner.pending.find(oldRecord.context()));

                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.OK, 0, 2));
                var second = socket.request().message(Message.from("second"))
                    .timeout(Duration.ofSeconds(2)).submit().reply().toCompletableFuture();
                var newRecord = core.submissions.getLast();
                assertNotEquals(oldRecord.context(), newRecord.context());
                int limit = owner.pending.slotLimit();
                assertEquals(
                    CompletionOwner.Registry.decodeKey(oldRecord.context(), limit),
                    CompletionOwner.Registry.decodeKey(newRecord.context(), limit),
                    "the second request must reuse the first slot");
                assertEquals(1, owner.pending.allocatedCount());
                // Direct lookup with stale token must fail immediately before capture().
                assertNull(owner.pending.find(oldRecord.context()));
                assertNotNull(owner.pending.find(newRecord.context()));

                core.requestResult(oldRecord, RequestResult.OK);
                core.requestResult(oldRecord, RequestResult.OK);
                assertEquals(2, owner.drain());
                assertFalse(second.isDone());
                core.requestResult(newRecord, RequestResult.OK);
                core.requestResult(newRecord, RequestResult.OK);
                assertEquals(2, owner.drain());
                Message.closeAll(second.get(2, TimeUnit.SECONDS));

                // Stale reply must never stall drain() on an unpublished slot occupying index 0.
                var access = new OwnerAccess(owner);
                Object unpublished = access.registerRequest();
                long unpubToken = access.tokenOf(unpublished);
                assertEquals(0, CompletionOwner.Registry.decodeKey(unpubToken, limit));
                assertNotEquals(oldRecord.context(), unpubToken);
                assertNull(owner.pending.find(oldRecord.context()));
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 3));
                var other = socket.request().message(Message.from("other"))
                    .timeout(Duration.ofSeconds(2)).submit().reply().toCompletableFuture();
                var otherRecord = core.submissions.getLast();
                core.requestResult(oldRecord, RequestResult.OK);
                core.requestResult(otherRecord, RequestResult.OK);
                var drainFinished = new CountDownLatch(1);
                var drainedCount = new AtomicInteger();
                Thread drainer = Thread.ofPlatform().start(() -> {
                    drainedCount.set(owner.drain());
                    drainFinished.countDown();
                });
                boolean finishedWithoutPublish = drainFinished.await(2, TimeUnit.SECONDS);
                access.finish.invoke(unpublished, null, null, false);
                drainer.join(2_000);
                assertTrue(finishedWithoutPublish,
                    "stale context must not block drain() in awaitPublication()");
                assertEquals(2, drainedCount.get());
                Message.closeAll(other.get(2, TimeUnit.SECONDS));
                core.verify(7);
            }
        }
    }

    @Test
    void manyOutstandingRequestsCompleteOnceAcrossSegments() throws Exception {
        CompletionNativeFixture.runProbe(ManyOutstanding.class);
    }

    static class ManyOutstanding {
        public static void main(String[] args) throws Throwable {
            int count = 300;
            var core = new CompletionNativeFixture();
            for (int id = 1; id <= count + 1; id++)
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, id));
            try (var context = Zlink.createContext(); var socket = context.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                var replies = new ArrayList<CompletableFuture<List<Message>>>(count);
                var records = new ArrayList<CompletionNativeFixture.Submission>(count);
                for (int i = 0; i < count; i++) {
                    replies.add(socket.request().message(Message.from("r" + i))
                        .timeout(Duration.ofSeconds(5)).submit().reply().toCompletableFuture());
                    records.add(core.submissions.getLast());
                }
                for (int round = 0; round < 3; round++) {
                    for (int i = round; i < count; i += 3) {
                        core.requestResult(records.get(i), RequestResult.OK);
                        core.requestResult(records.get(i), RequestResult.OK);
                    }
                    assertTrue(owner.drain() > 0);
                    for (int i = 0; i < count; i++) {
                        boolean done = (i % 3) <= round;
                        assertEquals(done, replies.get(i).isDone());
                    }
                }
                for (var reply : replies)
                    Message.closeAll(reply.get(2, TimeUnit.SECONDS));

                var next = socket.request().message(Message.from("next"))
                    .timeout(Duration.ofSeconds(5)).submit().reply().toCompletableFuture();
                var nextRecord = core.submissions.getLast();
                for (var old : records)
                    core.requestResult(old, RequestResult.OK);
                core.requestResult(nextRecord, RequestResult.OK);
                assertEquals(count + 1, owner.drain());
                Message.closeAll(next.get(2, TimeUnit.SECONDS));
                assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
                core.verify(count * 3 + 1);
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
            int initialPerProducer = 96; // 4 * 96 = 384 simultaneous slots -> crosses segments 0, 1, 2.
            int total = producers * perProducer;
            var core = new CompletionNativeFixture();
            for (int id = 1; id <= total; id++)
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, id));

            try (var context = Zlink.createContext(); var socket = context.createDealerSocket();
                 var executor = Executors.newFixedThreadPool(producers)) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                int limit = owner.pending.slotLimit();
                var submittedInitialBatch = new CountDownLatch(producers);
                var releaseDrain = new CountDownLatch(1);
                var maxSegmentSeen = new AtomicInteger();
                var workers = new ArrayList<Future<?>>();
                for (int i = 0; i < producers; i++) {
                    workers.add(executor.submit(() -> {
                        var replies = new ArrayList<CompletableFuture<List<Message>>>(initialPerProducer);
                        for (int j = 0; j < perProducer; j++) {
                            if (j == initialPerProducer) {
                                submittedInitialBatch.countDown();
                                assertTrue(releaseDrain.await(10, TimeUnit.SECONDS));
                                for (var reply : replies)
                                    Message.closeAll(reply.get(10, TimeUnit.SECONDS));
                            }
                            var reply = socket.request().message(Message.from("request"))
                                .timeout(Duration.ofSeconds(5)).submit().reply().toCompletableFuture();
                            if (j < initialPerProducer)
                                replies.add(reply);
                            else
                                Message.closeAll(reply.get(10, TimeUnit.SECONDS));
                        }
                        return null;
                    }));
                }
                assertTrue(submittedInitialBatch.await(10, TimeUnit.SECONDS));
                assertEquals(producers * initialPerProducer, CompletionNativeFixture.entries(owner).size());
                for (var sub : core.submissions) {
                    int idx = CompletionOwner.Registry.decodeKey(sub.context(), limit);
                    assertTrue(idx >= 0);
                    int seg = CompletionOwner.Registry.segmentOfIndex(idx);
                    maxSegmentSeen.accumulateAndGet(seg, Math::max);
                }
                assertTrue(maxSegmentSeen.get() >= 2,
                    () -> "expected concurrent registration across segment >= 2, saw " + maxSegmentSeen.get());
                releaseDrain.countDown();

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
                    worker.get(5, TimeUnit.SECONDS);
                assertEquals(total, completed);
                assertTrue(owner.pending.allocatedCount() >= producers * initialPerProducer);
                assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
                core.verify(total);
            }
        }
    }

    @Test
    void freeStackAbaAcross32BitTagWrap() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            int limit = CompletionOwner.Registry.slotLimitFor(1);
            for (boolean cross32BitWrap : new boolean[] {false, true}) {
                var owner = new CompletionOwner(socket, socket.socketCore(), 1);
                var access = new OwnerAccess(owner);
                Object e0 = access.registerRequest();
                Object e1 = access.registerRequest();
                Object e2 = access.registerRequest();
                long c0 = access.tokenOf(e0);
                long c1 = access.tokenOf(e1);
                long c2 = access.tokenOf(e2);
                assertEquals(0, CompletionOwner.Registry.decodeKey(c0, limit));
                assertEquals(1, CompletionOwner.Registry.decodeKey(c1, limit));
                assertEquals(2, CompletionOwner.Registry.decodeKey(c2, limit));

                // Push C, then B, then A so free stack is A(0) -> B(1) -> C(2).
                access.remove(e2);
                access.remove(e1);
                access.remove(e0);

                var armed = new AtomicBoolean(true);
                var paused = new CountDownLatch(1);
                var release = new CountDownLatch(1);
                owner.pending.hook = new CompletionOwner.RegistryHook() {
                    @Override
                    public void beforePopFreeCas() {
                        if (armed.compareAndSet(true, false)) {
                            paused.countDown();
                            try {
                                assertTrue(release.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                fail("interrupted while paused for ABA test");
                            }
                        }
                    }
                };

                var t1Entry = new AtomicReference<Object>();
                var t1Error = new AtomicReference<Throwable>();
                Thread t1 = Thread.ofPlatform().start(() -> {
                    try {
                        t1Entry.set(access.registerRequest());
                    } catch (Throwable failure) {
                        t1Error.set(failure);
                    }
                });
                assertTrue(paused.await(5, TimeUnit.SECONDS));

                // T2 pops A, B, C (keeping B and C live), then returns A to the free stack.
                Object a = access.registerRequest();
                Object b = access.registerRequest();
                Object c = access.registerRequest();
                long aTok = access.tokenOf(a);
                long bTok = access.tokenOf(b);
                long cTok = access.tokenOf(c);
                assertEquals(0, CompletionOwner.Registry.decodeKey(aTok, limit));
                assertEquals(1, CompletionOwner.Registry.decodeKey(bTok, limit));
                assertEquals(2, CompletionOwner.Registry.decodeKey(cTok, limit));

                // 4th modification since T1's load (pop A, pop B, pop C, push A).
                access.remove(a);
                if (cross32BitWrap) {
                    // Advance tag so total increments since T1's load equal exactly 2^32.
                    owner.pending.advanceFreeTagForTest((1L << 32) - 4L);
                }

                release.countDown();
                t1.join(5_000);
                owner.pending.hook = CompletionOwner.RegistryHook.NONE;
                assertNull(t1Error.get());
                Object t1Res = t1Entry.get();
                assertNotNull(t1Res);
                long t1Tok = access.tokenOf(t1Res);
                assertEquals(0, CompletionOwner.Registry.decodeKey(t1Tok, limit));

                // Stack must now be empty, NOT pointing at live slot B(1).
                Object d = access.registerRequest();
                long dTok = access.tokenOf(d);
                assertEquals(3, CompletionOwner.Registry.decodeKey(dTok, limit),
                    "live slot B must not be re-exposed by ABA");
                assertSame(t1Res, access.find(t1Tok));
                assertSame(b, access.find(bTok));
                assertSame(c, access.find(cTok));
                assertSame(d, access.find(dTok));

                access.remove(t1Res);
                access.remove(b);
                access.remove(c);
                access.remove(d);
            }
        }
    }

    @Test
    void keyGeometryAndWideGenerationAcrossAllSegments() throws Throwable {
        assertEquals(24, CompletionOwner.Registry.INDEX_BITS);
        assertEquals(40, CompletionOwner.Registry.GENERATION_BITS);
        assertEquals(40, CompletionOwner.Registry.TAG_BITS);
        assertEquals(18, CompletionOwner.Registry.MAX_SEGMENT_COUNT);
        int maxLimit = CompletionOwner.Registry.slotLimitFor(18);
        assertEquals((64 << 18) - 64, maxLimit);
        assertTrue(maxLimit <= CompletionOwner.Registry.INDEX_MASK);
        assertEquals(0, CompletionOwner.Registry.segmentOfIndex(0));
        assertEquals(0, CompletionOwner.Registry.segmentOfIndex(63));
        assertEquals(1, CompletionOwner.Registry.segmentOfIndex(64));
        assertEquals(1, CompletionOwner.Registry.segmentOfIndex(191));
        assertEquals(2, CompletionOwner.Registry.segmentOfIndex(192));
        assertEquals(17, CompletionOwner.Registry.segmentOfIndex(maxLimit - 1));

        for (int s = 0; s < CompletionOwner.Registry.MAX_SEGMENT_COUNT; s++) {
            int start = (CompletionOwner.Registry.FIRST_SEGMENT << s)
                - CompletionOwner.Registry.FIRST_SEGMENT;
            int end = start + (CompletionOwner.Registry.FIRST_SEGMENT << s) - 1;
            for (int idx : new int[] {start, end}) {
                assertEquals(s, CompletionOwner.Registry.segmentOfIndex(idx));
                for (long gen : new long[] {1L, 1L << 39, CompletionOwner.Registry.GENERATION_MASK}) {
                    long key = CompletionOwner.Registry.encodeKey(gen, idx);
                    assertNotEquals(0L, key);
                    assertEquals(idx, CompletionOwner.Registry.decodeKey(key, maxLimit));
                }
            }
        }
        assertEquals(1L, CompletionOwner.Registry.nextGeneration(CompletionOwner.Registry.GENERATION_MASK));
        assertEquals(-1, CompletionOwner.Registry.decodeKey(0L, maxLimit));
        assertEquals(-1, CompletionOwner.Registry.decodeKey(
            CompletionOwner.Registry.encodeKey(0L, 1), maxLimit));
        assertEquals(-1, CompletionOwner.Registry.decodeKey(
            CompletionOwner.Registry.encodeKey(1L, maxLimit), maxLimit));

        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            var access = new OwnerAccess(socket.completionOwner());
            Object first = access.registerRequest();
            long firstToken = access.tokenOf(first);
            assertEquals(0, CompletionOwner.Registry.decodeKey(firstToken, maxLimit));
            access.remove(first);

            // Reuse slot 0 100,000 times (far beyond 32-bit 4,095 and 8,191 wrap periods).
            for (int reuse = 1; reuse <= 100_000; reuse++) {
                Object entry = access.registerRequest();
                long token = access.tokenOf(entry);
                assertNotEquals(0L, token);
                assertNotEquals(firstToken, token);
                assertEquals(0, CompletionOwner.Registry.decodeKey(token, maxLimit));
                access.remove(entry);
            }

            Object unpublished = access.registerRequest();
            long unpubToken = access.tokenOf(unpublished);
            assertEquals(0, CompletionOwner.Registry.decodeKey(unpubToken, maxLimit));
            assertNotEquals(firstToken, unpubToken);
            assertNull(access.find(firstToken));
            access.remove(unpublished);
        }
    }

    @Test
    void deterministicSegmentAllocationFailureLeaksNoSlots() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            // Segment 0 failure on index 0 must not consume index 0.
            var owner1 = new CompletionOwner(socket, socket.socketCore(), 1);
            var access1 = new OwnerAccess(owner1);
            var failOnce = new AtomicBoolean(true);
            owner1.pending.hook = new CompletionOwner.RegistryHook() {
                @Override
                public void beforeSegmentAllocate(int segment) {
                    if (segment == 0 && failOnce.compareAndSet(true, false))
                        throw new OutOfMemoryError("injected segment 0 failure");
                }
            };
            assertThrows(OutOfMemoryError.class, access1::registerRequest);
            assertEquals(0, owner1.pending.allocatedCount());
            owner1.pending.hook = CompletionOwner.RegistryHook.NONE;

            var entries1 = new ArrayList<Object>(64);
            for (int i = 0; i < 64; i++) {
                Object entry = access1.registerRequest();
                assertEquals(i, CompletionOwner.Registry.decodeKey(access1.tokenOf(entry), 64));
                entries1.add(entry);
            }
            var overflow1 = assertThrows(ZlinkSubmitException.class, access1::registerRequest);
            assertEquals(SubmitResult.OUT_OF_MEMORY, overflow1.getResult());
            assertEquals(NativeErrno.ENOMEM, overflow1.getNativeErrno());
            for (Object entry : entries1)
                access1.remove(entry);

            // Segment 1 failure on index 64 must not consume index 64.
            var owner2 = new CompletionOwner(socket, socket.socketCore(), 2);
            var access2 = new OwnerAccess(owner2);
            var entries2 = new ArrayList<Object>(192);
            for (int i = 0; i < 64; i++)
                entries2.add(access2.registerRequest());
            var failSeg1 = new AtomicBoolean(true);
            owner2.pending.hook = new CompletionOwner.RegistryHook() {
                @Override
                public void beforeSegmentAllocate(int segment) {
                    if (segment == 1 && failSeg1.compareAndSet(true, false))
                        throw new OutOfMemoryError("injected segment 1 failure");
                }
            };
            assertThrows(OutOfMemoryError.class, access2::registerRequest);
            assertEquals(64, owner2.pending.allocatedCount());
            owner2.pending.hook = CompletionOwner.RegistryHook.NONE;

            for (int i = 64; i < 192; i++) {
                Object entry = access2.registerRequest();
                assertEquals(i, CompletionOwner.Registry.decodeKey(access2.tokenOf(entry), 192));
                entries2.add(entry);
            }
            var overflow2 = assertThrows(ZlinkSubmitException.class, access2::registerRequest);
            assertEquals(SubmitResult.OUT_OF_MEMORY, overflow2.getResult());
            assertEquals(NativeErrno.ENOMEM, overflow2.getNativeErrno());
            for (Object entry : entries2)
                access2.remove(entry);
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
                var allocated = (AtomicInteger) CompletionNativeFixture.field(
                    owner.pending, "allocated");
                // Segment 17 has 8,388,608 Slot objects (~235 MB > 64 MB probe heap).
                int index = CompletionOwner.Registry.slotLimitFor(17);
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
    void capacityBoundaryNoSpuriousEnomem() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            // Part A: Deterministic interleaving (sol-review1:422).
            var owner = new CompletionOwner(socket, socket.socketCore(), 1);
            var access = new OwnerAccess(owner);
            var held = new ArrayList<Object>(63);
            for (int i = 0; i < 63; i++)
                held.add(access.registerRequest());

            var arrived = new CountDownLatch(2);
            var releaseT2 = new CountDownLatch(1);
            var releaseT1 = new CountDownLatch(1);
            var role = ThreadLocal.withInitial(() -> 0);
            owner.pending.hook = new CompletionOwner.RegistryHook() {
                @Override
                public void afterPopFreeEmpty() {
                    int myRole = role.get();
                    if (myRole == 0)
                        return;
                    role.set(0);
                    arrived.countDown();
                    try {
                        if (myRole == 2)
                            assertTrue(releaseT2.await(5, TimeUnit.SECONDS));
                        else if (myRole == 1)
                            assertTrue(releaseT1.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            };

            var t1Entry = new AtomicReference<Object>();
            var t2Entry = new AtomicReference<Object>();
            var t1Error = new AtomicReference<Throwable>();
            var t2Error = new AtomicReference<Throwable>();
            var t2Done = new CountDownLatch(1);

            Thread t1 = Thread.ofPlatform().start(() -> {
                role.set(1);
                try {
                    t1Entry.set(access.registerRequest());
                } catch (Throwable failure) {
                    t1Error.set(failure);
                }
            });
            Thread t2 = Thread.ofPlatform().start(() -> {
                role.set(2);
                try {
                    t2Entry.set(access.registerRequest());
                } catch (Throwable failure) {
                    t2Error.set(failure);
                } finally {
                    t2Done.countDown();
                }
            });

            assertTrue(arrived.await(5, TimeUnit.SECONDS));
            // T3 releases slot 0 while T1 and T2 are paused after seeing empty free stack.
            access.remove(held.get(0));
            // Let T2 consume the final unallocated index 63 -> allocated == 64.
            releaseT2.countDown();
            assertTrue(t2Done.await(5, TimeUnit.SECONDS));
            // Resume T1: must re-check free stack and claim slot 0 without ENOMEM.
            releaseT1.countDown();
            t1.join(5_000);
            t2.join(5_000);
            owner.pending.hook = CompletionOwner.RegistryHook.NONE;

            assertNull(t1Error.get(), () -> "T1 got spurious failure: " + t1Error.get());
            assertNull(t2Error.get(), () -> "T2 failed: " + t2Error.get());
            assertNotNull(t1Entry.get());
            assertNotNull(t2Entry.get());
            assertSame(t1Entry.get(), access.find(access.tokenOf(t1Entry.get())));
            assertSame(t2Entry.get(), access.find(access.tokenOf(t2Entry.get())));

            // All 64 slots genuinely occupied -> 65th reserve must fail with OUT_OF_MEMORY/ENOMEM.
            var overflow = assertThrows(ZlinkSubmitException.class, access::registerRequest);
            assertEquals(SubmitResult.OUT_OF_MEMORY, overflow.getResult());
            assertEquals(NativeErrno.ENOMEM, overflow.getNativeErrno());

            access.remove(t1Entry.get());
            access.remove(t2Entry.get());
            for (int i = 1; i < 63; i++)
                access.remove(held.get(i));

            // Part B: Tight boundary handoff (64/64 and 192/192, 2,000 cycles).
            for (int segs : new int[] {1, 2}) {
                int limit = CompletionOwner.Registry.slotLimitFor(segs);
                var boundaryOwner = new CompletionOwner(socket, socket.socketCore(), segs);
                var boundaryAccess = new OwnerAccess(boundaryOwner);
                var occupied = new ArrayList<Object>(limit - 1);
                for (int i = 0; i < limit - 1; i++)
                    occupied.add(boundaryAccess.registerRequest());

                var toRelease = new AtomicReference<Object>(boundaryAccess.registerRequest());
                var freed = new AtomicBoolean(false);
                var spuriousEnomem = new AtomicInteger();
                var mismatches = new AtomicInteger();
                int handoffs = 2_000;

                Thread releaser = Thread.ofPlatform().start(() -> {
                    try {
                        for (int i = 0; i < handoffs; i++) {
                            Object entry;
                            while ((entry = toRelease.getAndSet(null)) == null)
                                Thread.onSpinWait();
                            boundaryAccess.remove(entry);
                            freed.set(true);
                        }
                    } catch (Throwable failure) {
                        mismatches.incrementAndGet();
                    }
                });
                Thread reserver = Thread.ofPlatform().start(() -> {
                    for (int i = 0; i < handoffs; i++) {
                        while (!freed.compareAndSet(true, false))
                            Thread.onSpinWait();
                        try {
                            Object mine = boundaryAccess.registerRequest();
                            if (boundaryAccess.find(boundaryAccess.tokenOf(mine)) != mine)
                                mismatches.incrementAndGet();
                            toRelease.set(mine);
                        } catch (ZlinkSubmitException failure) {
                            if (failure.getResult() == SubmitResult.OUT_OF_MEMORY)
                                spuriousEnomem.incrementAndGet();
                            else
                                mismatches.incrementAndGet();
                            toRelease.set(occupied.get(0));
                        } catch (Throwable failure) {
                            mismatches.incrementAndGet();
                            toRelease.set(occupied.get(0));
                        }
                    }
                });
                releaser.join(10_000);
                reserver.join(10_000);
                assertEquals(0, spuriousEnomem.get());
                assertEquals(0, mismatches.get());
                Object finalEntry = toRelease.get();
                assertNotNull(finalEntry);
                boundaryAccess.remove(finalEntry);
                for (Object entry : occupied)
                    boundaryAccess.remove(entry);
            }
        }
    }

    @Test
    void movingFreeSlotNoSpuriousSegmentGrowth() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            var owner = new CompletionOwner(socket, socket.socketCore());
            var access = new OwnerAccess(owner);
            int seg01Limit = CompletionOwner.Registry.slotLimitFor(2); // 192 slots
            var entries = new Object[seg01Limit];
            for (int i = 0; i < seg01Limit; i++)
                entries[i] = access.registerRequest();

            // Free 2 slots in segment 1 (indices 64 and 128).
            access.remove(entries[64]);
            access.remove(entries[128]);
            entries[64] = null;
            entries[128] = null;

            var segOverflows = new AtomicInteger();
            owner.pending.hook = new CompletionOwner.RegistryHook() {
                @Override
                public void beforeSegmentAllocate(int segment) {
                    if (segment >= 2) {
                        segOverflows.incrementAndGet();
                        throw new OutOfMemoryError("unexpected segment " + segment + " allocation");
                    }
                }
            };

            var stop = new AtomicBoolean(false);
            var mismatches = new AtomicInteger();
            Thread shuttle = Thread.ofPlatform().start(() -> {
                try {
                    while (!stop.get()) {
                        Object mine = access.registerRequest();
                        long tok = access.tokenOf(mine);
                        if (access.find(tok) != mine)
                            mismatches.incrementAndGet();
                        access.remove(mine);
                    }
                } catch (Throwable failure) {
                    mismatches.incrementAndGet();
                }
            });

            for (int iter = 0; iter < 20_000; iter++) {
                Object mine = access.registerRequest();
                long tok = access.tokenOf(mine);
                int idx = CompletionOwner.Registry.decodeKey(tok, owner.pending.slotLimit());
                if (idx < 0 || idx >= seg01Limit || access.find(tok) != mine)
                    mismatches.incrementAndGet();
                access.remove(mine);
            }
            stop.set(true);
            shuttle.join(10_000);
            owner.pending.hook = CompletionOwner.RegistryHook.NONE;

            assertEquals(0, segOverflows.get());
            assertEquals(0, mismatches.get());
            assertEquals(seg01Limit, owner.pending.allocatedCount());
            for (Object entry : entries) {
                if (entry != null)
                    access.remove(entry);
            }
        }
    }

    @Test
    void multipleJoinersAllWakeOnPublishAndFinish() throws Throwable {
        TestSupport.assumeNative();
        try (var context = Zlink.createContext();
             var socket = new NativeSocketRuntime(context, SocketType.DEALER)) {
            var access = new OwnerAccess(socket.completionOwner());
            int joinerCount = 4;

            // Case 1: publish(REPLY) wakes all concurrent joiners.
            Object entry1 = access.registerRequest();
            var start1 = new CyclicBarrier(joinerCount);
            var done1 = new CountDownLatch(joinerCount);
            var states1 = new AtomicReference[joinerCount];
            var threads1 = new Thread[joinerCount];
            for (int i = 0; i < joinerCount; i++) {
                int slot = i;
                states1[slot] = new AtomicReference<>();
                threads1[slot] = Thread.ofPlatform().start(() -> {
                    try {
                        start1.await(5, TimeUnit.SECONDS);
                        states1[slot].set(access.awaitPublication.invoke(entry1));
                    } catch (Throwable failure) {
                        states1[slot].set(failure);
                    } finally {
                        done1.countDown();
                    }
                });
            }
            awaitAllParked(threads1);
            access.publish.invoke(entry1, access.replyPhase, 42L, false);
            assertTrue(done1.await(5, TimeUnit.SECONDS), "all joiners must wake on publish");
            for (int i = 0; i < joinerCount; i++) {
                threads1[i].join(2_000);
                Object state = states1[i].get();
                assertNotNull(state);
                assertFalse(state instanceof Throwable, () -> "joiner failed: " + state);
                assertEquals(access.replyPhase, CompletionNativeFixture.field(state, "phase"));
                assertEquals(42L, CompletionNativeFixture.field(state, "id"));
            }
            access.finish.invoke(entry1, null, null, false);

            // Case 2: finish() wakes all concurrent joiners.
            Object entry2 = access.registerRequest();
            var start2 = new CyclicBarrier(joinerCount);
            var done2 = new CountDownLatch(joinerCount);
            var states2 = new AtomicReference[joinerCount];
            var threads2 = new Thread[joinerCount];
            for (int i = 0; i < joinerCount; i++) {
                int slot = i;
                states2[slot] = new AtomicReference<>();
                threads2[slot] = Thread.ofPlatform().start(() -> {
                    try {
                        start2.await(5, TimeUnit.SECONDS);
                        states2[slot].set(access.awaitPublication.invoke(entry2));
                    } catch (Throwable failure) {
                        states2[slot].set(failure);
                    } finally {
                        done2.countDown();
                    }
                });
            }
            awaitAllParked(threads2);
            access.finish.invoke(entry2, null,
                new ZlinkSubmitException(SubmitResult.TERMINATED, NativeErrno.ESHUTDOWN), false);
            assertTrue(done2.await(5, TimeUnit.SECONDS), "all joiners must wake on finish");
            for (int i = 0; i < joinerCount; i++) {
                threads2[i].join(2_000);
                Object state = states2[i].get();
                assertNotNull(state);
                assertFalse(state instanceof Throwable, () -> "joiner failed: " + state);
                assertEquals("DONE", CompletionNativeFixture.field(state, "phase").toString());
            }
        }
    }

    private static void awaitAllParked(Thread[] threads) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            boolean allParked = true;
            for (Thread thread : threads) {
                if (thread.getState() != Thread.State.WAITING) {
                    allParked = false;
                    break;
                }
            }
            if (allParked)
                return;
            Thread.sleep(1);
        }
        fail("joiners did not park within timeout");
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
            assertEquals(0, owner.pending.allocatedCount());
            assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
        }
    }
}
