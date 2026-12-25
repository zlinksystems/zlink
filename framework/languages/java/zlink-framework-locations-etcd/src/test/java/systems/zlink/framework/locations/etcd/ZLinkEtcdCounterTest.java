package systems.zlink.framework.locations.etcd;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.locations.etcd.ZLinkEtcdProviderTest.*;

import com.google.protobuf.ByteString;

import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.etcd.internal.proto.etcdserverpb.Rpc.RequestOp;
import systems.zlink.framework.locations.etcd.internal.proto.etcdserverpb.Rpc.TxnRequest;
import systems.zlink.framework.locations.etcd.internal.proto.etcdserverpb.Rpc.TxnResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class ZLinkEtcdCounterTest {
    @Test
    void counterRevisionRaceReevaluatesInsideProvider() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            backend.record(KEY.value(), decimal("1"), null);
            var attempts = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request) && attempts.getAndIncrement() == 0)
                            backend.record(KEY.value(), decimal("2"), null);
                        backend.transact(request, out);
                    };

            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    await(
                            store.write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(
                                                    new ZLinkStoreSumAtMostCondition(
                                                            List.of(KEY), 1, 3)),
                                            List.of(new ZLinkStoreAdd(KEY, 1))),
                                    NEVER)));
            assertEquals(2, attempts.get());
            assertArrayEquals(decimal("3"), found(store, KEY.value()).value().bytes());

            assertInstanceOf(
                    ZLinkStoreWriteConflict.class,
                    await(
                            store.write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(
                                                    new ZLinkStoreSumAtMostCondition(
                                                            List.of(KEY), 1, 3)),
                                            List.of(new ZLinkStoreAdd(KEY, 1))),
                                    NEVER)));
            assertEquals(2, attempts.get());
        }
    }

    @Test
    void corruptCounterBatchLeavesOpaqueRowsUnchanged() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            var opaque = new ZLinkStoreKey("opaque");

            assertInstanceOf(
                    ZLinkStoreWriteCorrupt.class,
                    await(
                            store.write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(),
                                            List.of(
                                                    new ZLinkStorePut(opaque, new byte[] {1}, null),
                                                    new ZLinkStoreAdd(KEY, -1))),
                                    NEVER)));
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(opaque, NEVER)));
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(KEY, NEVER)));
        }
    }

    @Test
    void queuedAddWritesMergeIntoOneTransactionAndNonAddWritesBypassQueue() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            var holder = holdFirstTxn(backend, true);
            var first = store.write(add(KEY, 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            // Non-Add write proceeds immediately without waiting for the held Add write.
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    await(store.write(put("plain", new byte[] {7}, null), NEVER)));

            var queued = new ArrayList<CompletionStage<ZLinkStoreWriteResult>>();
            for (int i = 0; i < 4; i++) queued.add(store.write(add(KEY, 1), NEVER));

            var applyRequests = new ArrayList<TxnRequest>();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            synchronized (applyRequests) {
                                applyRequests.add(request);
                            }
                        }
                        backend.transact(request, out);
                    };
            holder.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            for (var stage : queued) assertInstanceOf(ZLinkStoreWriteApplied.class, await(stage));

            assertArrayEquals(decimal("5"), found(store, KEY.value()).value().bytes());
            // One apply for the first held write's successor batch (4 merged into 1).
            assertEquals(1, applyRequests.size());
            long payloadPuts =
                    applyRequests.get(0).getSuccessList().stream()
                            .filter(
                                    op ->
                                            op.hasRequestPut()
                                                    && op.getRequestPut()
                                                            .getKey()
                                                            .equals(
                                                                    EtcdTestServer.bytes(
                                                                            "test\0p\0k")))
                            .count();
            assertEquals(1, payloadPuts);
        }
    }

    @Test
    void mergedSumAtMostEnforcesExactLimitAndDefersConflictUntilApplied() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            var holder = holdFirstTxn(backend, true);
            var first = store.write(add(new ZLinkStoreKey("other"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var applyEntered = new CountDownLatch(1);
            var applyCount = new AtomicInteger();
            var groupRequest = new AtomicReference<TxnRequest>();
            var groupOut = new AtomicReference<StreamObserver<TxnResponse>>();
            var waiters = new ArrayList<CompletionStage<ZLinkStoreWriteResult>>();
            for (int i = 0; i < 5; i++) waiters.add(store.write(reserve(KEY, 2), NEVER));

            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            applyCount.incrementAndGet();
                            groupRequest.set(request);
                            groupOut.set(out);
                            applyEntered.countDown();
                            return;
                        }
                        backend.transact(request, out);
                    };
            holder.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            assertTrue(applyEntered.await(2, TimeUnit.SECONDS));

            // Rejected writes must not complete before the accepted apply finishes.
            for (var waiter : waiters) assertFalse(waiter.toCompletableFuture().isDone());

            backend.transact(groupRequest.get(), groupOut.get());

            int applied = 0;
            int conflicts = 0;
            for (var waiter : waiters) {
                var result = await(waiter);
                if (result instanceof ZLinkStoreWriteApplied) applied++;
                else if (result instanceof ZLinkStoreWriteConflict) conflicts++;
            }
            assertEquals(2, applied);
            assertEquals(3, conflicts);
            assertEquals(1, applyCount.get());
            assertArrayEquals(decimal("2"), found(store, KEY.value()).value().bytes());
        }
    }

    @Test
    void deferredCorruptWaitsForApplyAndZeroAcceptedSkipsApply() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            backend.record(KEY.value(), decimal("1"), null);
            var holder = holdFirstTxn(backend, true);
            var first = store.write(add(new ZLinkStoreKey("other"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var applyEntered = new CountDownLatch(1);
            var groupRequest = new AtomicReference<TxnRequest>();
            var groupOut = new AtomicReference<StreamObserver<TxnResponse>>();
            var w1 = store.write(add(KEY, -1), NEVER);
            var w2 = store.write(add(KEY, -1), NEVER);

            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            groupRequest.set(request);
                            groupOut.set(out);
                            applyEntered.countDown();
                            return;
                        }
                        backend.transact(request, out);
                    };
            holder.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            assertTrue(applyEntered.await(2, TimeUnit.SECONDS));

            assertFalse(w2.toCompletableFuture().isDone());
            backend.transact(groupRequest.get(), groupOut.get());

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(w1));
            assertInstanceOf(ZLinkStoreWriteCorrupt.class, await(w2));
            assertArrayEquals(decimal("0"), found(store, KEY.value()).value().bytes());

            // When no entry is accepted, no apply txn is sent.
            var applyCount = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) applyCount.incrementAndGet();
                        backend.transact(request, out);
                    };
            var c1 = store.write(reserve(KEY, 0), NEVER);
            var c2 = store.write(reserve(KEY, 0), NEVER);
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(c1));
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(c2));
            assertEquals(0, applyCount.get());
        }
    }

    @Test
    void failedApplyReevaluatesAllEntriesFromScratch() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            backend.record(KEY.value(), decimal("1"), null);
            var holder = holdFirstTxn(backend, true);
            var first = store.write(add(new ZLinkStoreKey("other"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var w1 = store.write(add(KEY, -1), NEVER);
            var w2 = store.write(add(KEY, -1), NEVER);
            var applyCount = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request) && applyCount.getAndIncrement() == 0)
                            backend.record(KEY.value(), decimal("2"), null);
                        backend.transact(request, out);
                    };
            holder.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(w1));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(w2));
            assertEquals(2, applyCount.get());
            assertArrayEquals(decimal("0"), found(store, KEY.value()).value().bytes());

            // Conflict case: on retry, limit is already reached so no second apply is sent.
            backend.record(KEY.value(), decimal("0"), null);
            var holder2 = holdFirstTxn(backend, true);
            var first2 = store.write(add(new ZLinkStoreKey("other"), 1), NEVER);
            assertTrue(holder2.entered.await(2, TimeUnit.SECONDS));

            var r1 = store.write(reserve(KEY, 1), NEVER);
            var r2 = store.write(reserve(KEY, 1), NEVER);
            var applyCount2 = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request) && applyCount2.getAndIncrement() == 0)
                            backend.record(KEY.value(), decimal("1"), null);
                        backend.transact(request, out);
                    };
            holder2.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first2));
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(r1));
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(r2));
            assertEquals(1, applyCount2.get());
        }
    }

    @Test
    void conflictingOpaqueAndCounterMutationsAreDeferredToNextBatch() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            var opaque = new ZLinkStoreKey("opaque");
            var other = new ZLinkStoreKey("other");
            backend.record(KEY.value(), decimal("0"), null);
            var v0 = found(store, KEY.value()).value().version();

            var holder = holdFirstTxn(backend, true);
            var gate = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var applies = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) applies.incrementAndGet();
                        backend.transact(request, out);
                    };

            // Opaque Put followed by Missing on same opaque key -> 2 batches.
            var o1 =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(opaque, new byte[] {1}, null),
                                            new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            var o2 =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreMissingCondition(opaque)),
                                    List.of(new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            // Counter Put, Value, Version, Delete after Add on KEY -> deferred.
            var cPut =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(KEY, decimal("5"), null),
                                            new ZLinkStoreAdd(other, 1))),
                            NEVER);
            var cVal =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreValueCondition(KEY, decimal("5"))),
                                    List.of(new ZLinkStoreAdd(other, 1))),
                            NEVER);
            var cVer =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreVersionCondition(KEY, v0)),
                                    List.of(new ZLinkStoreAdd(other, 1))),
                            NEVER);
            var cDel =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStoreDelete(KEY),
                                            new ZLinkStoreAdd(other, 1))),
                            NEVER);
            holder.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(o1));
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(o2));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(cPut));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(cVal));
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(cVer));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(cDel));
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(KEY, NEVER)));
            assertTrue(applies.get() >= 3);
        }
    }

    @Test
    void groupCutsAtEncodedByteAndKeyLimits() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            // Byte limit: 4 writes of 1 MiB each must split (3 + 1).
            var holder = holdFirstTxn(backend, true);
            var gate = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var byteApplies = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) byteApplies.incrementAndGet();
                        backend.transact(request, out);
                    };
            byte[] oneMiB = new byte[ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES];
            var big = new ArrayList<CompletionStage<ZLinkStoreWriteResult>>();
            for (int i = 0; i < 4; i++) {
                big.add(
                        store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey("b" + i), oneMiB, null),
                                                new ZLinkStoreAdd(KEY, 1))),
                                NEVER));
            }
            holder.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate));
            for (var stage : big) assertInstanceOf(ZLinkStoreWriteApplied.class, await(stage));
            assertEquals(2, byteApplies.get());
            assertArrayEquals(decimal("4"), found(store, KEY.value()).value().bytes());

            // Key limit: 2049 distinct opaque keys + 1 counter -> split cleanly into >= 2 applies.
            var keyCounter = new ZLinkStoreKey("kc");
            var holder2 = holdFirstTxn(backend, true);
            var gate2 = store.write(add(new ZLinkStoreKey("gate2"), 1), NEVER);
            assertTrue(holder2.entered.await(2, TimeUnit.SECONDS));

            var keyApplies = new AtomicInteger();
            var maxPuts = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            keyApplies.incrementAndGet();
                            long payloadPuts =
                                    request.getSuccessList().stream()
                                                    .filter(RequestOp::hasRequestPut)
                                                    .count()
                                            / 2;
                            maxPuts.accumulateAndGet((int) payloadPuts, Math::max);
                        }
                        backend.transact(request, out);
                    };
            var many = new ArrayList<CompletionStage<ZLinkStoreWriteResult>>();
            for (int i = 0; i < ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS + 1; i++) {
                many.add(
                        store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey("m" + i),
                                                        new byte[] {1},
                                                        null),
                                                new ZLinkStoreAdd(keyCounter, 1))),
                                NEVER));
            }
            holder2.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate2));
            for (var stage : many) assertInstanceOf(ZLinkStoreWriteApplied.class, await(stage));
            assertTrue(keyApplies.get() >= 2);
            assertTrue(maxPuts.get() <= ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS);
            assertArrayEquals(
                    decimal(Integer.toString(ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS + 1)),
                    found(store, keyCounter.value()).value().bytes());
        }
    }

    @Test
    void cancellationIsolationAndLostApplyFailEveryoneInGroup() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            // Cancelled while waiting in queue: fails before next batch runs and is excluded.
            var holder = holdFirstTxn(backend, true);
            var gate = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var cancelQueued = new AtomicBoolean();
            var queuedCancelled = store.write(add(KEY, 1), cancelQueued::get);
            var queuedAlive = store.write(add(KEY, 1), NEVER);
            cancelQueued.set(true);
            assertFailure(CancellationException.class, () -> await(queuedCancelled));
            holder.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(queuedAlive));
            assertArrayEquals(decimal("1"), found(store, KEY.value()).value().bytes());

            // Cancelled after apply is sent: only cancelled entry fails, sibling succeeds.
            var holder2 = holdFirstTxn(backend, true);
            var gate2 = store.write(add(new ZLinkStoreKey("gate2"), 1), NEVER);
            assertTrue(holder2.entered.await(2, TimeUnit.SECONDS));

            var cancelInApply = new AtomicBoolean();
            var rpcCancelled = new AtomicBoolean();
            var applyEntered = new CountDownLatch(1);
            var applyRequest = new AtomicReference<TxnRequest>();
            var applyOut = new AtomicReference<StreamObserver<TxnResponse>>();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            Context.current()
                                    .addListener(ctx -> rpcCancelled.set(true), Runnable::run);
                            applyRequest.set(request);
                            applyOut.set(out);
                            applyEntered.countDown();
                            return;
                        }
                        backend.transact(request, out);
                    };
            var w1 = store.write(add(KEY, 1), cancelInApply::get);
            var w2 = store.write(add(KEY, 1), NEVER);
            holder2.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate2));
            assertTrue(applyEntered.await(2, TimeUnit.SECONDS));

            cancelInApply.set(true);
            assertFailure(IOException.class, () -> await(w1));
            assertFalse(rpcCancelled.get());
            backend.transact(applyRequest.get(), applyOut.get());
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(w2));
            assertArrayEquals(decimal("3"), found(store, KEY.value()).value().bytes());

            // Lost apply reply fails every entry in the group (including held Conflict).
            var holder3 = holdFirstTxn(backend, true);
            var gate3 = store.write(add(new ZLinkStoreKey("gate3"), 1), NEVER);
            assertTrue(holder3.entered.await(2, TimeUnit.SECONDS));

            var applyAttempts = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            applyAttempts.incrementAndGet();
                            out.onError(
                                    Status.UNAVAILABLE
                                            .withDescription("connection lost")
                                            .asRuntimeException());
                            return;
                        }
                        backend.transact(request, out);
                    };
            var lost1 = store.write(reserve(KEY, 4), NEVER);
            var lost2 = store.write(reserve(KEY, 4), NEVER);
            holder3.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate3));
            assertFailure(IOException.class, () -> await(lost1));
            assertFailure(IOException.class, () -> await(lost2));
            assertEquals(1, applyAttempts.get());
        }
    }

    @Test
    void timeoutCountsFromEnqueueWithoutCancellingSibling() throws Exception {
        try (var backend = new EtcdTestServer();
                var store =
                        new ZLinkEtcdLocationStore(
                                backend.options().setOperationTimeout(Duration.ofMillis(300)))) {
            var holder = holdFirstTxn(backend, true);
            var gate = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var early = store.write(add(KEY, 1), NEVER);
            Thread.sleep(200);
            var applyEntered = new CountDownLatch(1);
            var rpcCancelled = new AtomicBoolean();
            var applyRequest = new AtomicReference<TxnRequest>();
            var applyOut = new AtomicReference<StreamObserver<TxnResponse>>();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            Context.current()
                                    .addListener(ctx -> rpcCancelled.set(true), Runnable::run);
                            applyRequest.set(request);
                            applyOut.set(out);
                            applyEntered.countDown();
                            return;
                        }
                        backend.transact(request, out);
                    };
            var late = store.write(add(KEY, 1), NEVER);
            holder.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate));
            assertTrue(applyEntered.await(2, TimeUnit.SECONDS));

            // early's 300ms timeout started at enqueue, so it expires before late.
            assertFailure(IOException.class, () -> await(early));
            assertFalse(rpcCancelled.get());
            backend.transact(applyRequest.get(), applyOut.get());
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(late));
        }
    }

    @Test
    void corruptKeyInOneEntryDoesNotFailSiblings() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            // Corrupt metadata format tag.
            var badMeta = new ZLinkStoreKey("bad-meta");
            byte[] invalidTag = new byte[14];
            invalidTag[0] = 0x7f;
            backend.put(EtcdTestServer.bytes("test\0m\0bad-meta"), ByteString.copyFrom(invalidTag));

            // Missing payload while metadata exists.
            var badPayload = new ZLinkStoreKey("bad-payload");
            backend.put(
                    EtcdTestServer.bytes("test\0m\0bad-payload"),
                    EtcdTestServer.metadata(false, 0, 1));

            var holder = holdFirstTxn(backend, true);
            var gate = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var ok1 = store.write(add(KEY, 1), NEVER);
            var failMeta =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreMissingCondition(badMeta)),
                                    List.of(new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            var okReadsMissingPayload =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreMissingCondition(badPayload)),
                                    List.of(new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            var failPayload =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(
                                            new ZLinkStoreValueCondition(
                                                    badPayload, new byte[] {1})),
                                    List.of(new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            holder.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(ok1));
            assertFailure(IOException.class, () -> await(failMeta));
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(okReadsMissingPayload));
            assertFailure(IOException.class, () -> await(failPayload));
            assertArrayEquals(decimal("1"), found(store, KEY.value()).value().bytes());
        }
    }

    @Test
    void closeFailsQueuedAddWritesAndDrainsActiveTransaction() throws Exception {
        try (var backend = new EtcdTestServer()) {
            var store = new ZLinkEtcdLocationStore(backend.options());
            var holder = holdFirstTxn(backend, true);
            var active = store.write(add(KEY, 1), NEVER);
            assertTrue(holder.entered.await(2, TimeUnit.SECONDS));

            var q1 = store.write(add(KEY, 1), NEVER);
            var q2 = store.write(add(KEY, 1), NEVER);
            var closer = Executors.newSingleThreadExecutor();
            try {
                var closing =
                        closer.submit(
                                () -> {
                                    store.close();
                                    return null;
                                });
                assertFailure(IllegalStateException.class, () -> await(q1));
                assertFailure(IllegalStateException.class, () -> await(q2));
                assertFalse(closing.isDone());
                holder.release();
                assertInstanceOf(ZLinkStoreWriteApplied.class, await(active));
                closing.get(5, TimeUnit.SECONDS);
                assertArrayEquals(
                        decimal("1"),
                        backend.records
                                .get(EtcdTestServer.bytes("test\0p\0k"))
                                .getValue()
                                .toByteArray());
            } finally {
                holder.release();
                closer.shutdownNow();
                store.close();
            }
        }
    }

    @Test
    void deferredWriteCancelsWithoutWaitingForRunningBatch() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            var opaque = new ZLinkStoreKey("opaque");
            var gateHolder = holdFirstTxn(backend, true);
            var gate = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(gateHolder.entered.await(2, TimeUnit.SECONDS));

            var w1Entered = new CountDownLatch(1);
            var w1Req = new AtomicReference<TxnRequest>();
            var w1Out = new AtomicReference<StreamObserver<TxnResponse>>();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            w1Req.set(request);
                            w1Out.set(out);
                            w1Entered.countDown();
                            return;
                        }
                        backend.transact(request, out);
                    };

            // w1 mutates opaque; w2 reads opaque so pollNextBatch defers w2 back to waiting.
            var w1 =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(opaque, new byte[] {1}, null),
                                            new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            var cancelW2 = new AtomicBoolean();
            var w2 =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreMissingCondition(opaque)),
                                    List.of(new ZLinkStoreAdd(KEY, 1))),
                            cancelW2::get);

            gateHolder.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate));
            assertTrue(w1Entered.await(2, TimeUnit.SECONDS));

            // w2 must cancel immediately while w1's apply transaction is still held.
            cancelW2.set(true);
            assertFailure(CancellationException.class, () -> await(w2));
            assertFalse(w1.toCompletableFuture().isDone());

            backend.transact(w1Req.get(), w1Out.get());
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(w1));
            assertArrayEquals(decimal("1"), found(store, KEY.value()).value().bytes());
        }
    }

    @Test
    void deferredWriteExpiresWithoutWaitingForRunningBatch() throws Exception {
        try (var backend = new EtcdTestServer();
                var store =
                        new ZLinkEtcdLocationStore(
                                backend.options().setOperationTimeout(Duration.ofMillis(350)))) {
            var opaque = new ZLinkStoreKey("opaque");
            var gateHolder = holdFirstTxn(backend, true);
            var gate = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(gateHolder.entered.await(2, TimeUnit.SECONDS));

            var heldEntered = new CountDownLatch(1);
            var heldReq = new AtomicReference<TxnRequest>();
            var heldOut = new AtomicReference<StreamObserver<TxnResponse>>();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            heldReq.set(request);
                            heldOut.set(out);
                            heldEntered.countDown();
                            return;
                        }
                        backend.transact(request, out);
                    };
            var first =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(opaque, new byte[] {2}, null),
                                            new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            var deferred =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreMissingCondition(opaque)),
                                    List.of(new ZLinkStoreAdd(KEY, 1))),
                            NEVER);
            // Enqueue a later non-conflicting write so the running group (first + late) stays open
            // after deferred's deadline elapses.
            Thread.sleep(200);
            var late = store.write(add(KEY, 1), NEVER);
            gateHolder.release();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(gate));
            assertTrue(heldEntered.await(2, TimeUnit.SECONDS));

            // deferred must time out on its own while late's batch is still held in apply.
            assertFailure(IOException.class, () -> await(deferred));
            assertFalse(late.toCompletableFuture().isDone());
            backend.transact(heldReq.get(), heldOut.get());
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(late));
            first.toCompletableFuture().handle((ignored, error) -> null).get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void initialDecisionFetchesCounterPayloadOnceAndFailedApplyRetriesInOneRpc() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            backend.record(KEY.value(), decimal("1"), null);

            // Uncontended counter write: 1 combined decide+payload + 1 apply = 2 txns.
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class, await(store.write(reserve(KEY, 5), NEVER)));
            assertEquals(2, backend.txnCalls.get());
            assertArrayEquals(decimal("2"), found(store, KEY.value()).value().bytes());

            // Contended counter write: failed apply returns clock+metadata+counter payload in its
            // failure branch, so retry goes straight to the next apply (total 3 txns, not 6).
            backend.txnCalls.set(0);
            var attempts = new AtomicInteger();
            var sawFailureReads = new AtomicBoolean();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request) && attempts.getAndIncrement() == 0) {
                            sawFailureReads.set(
                                    request.getFailureList().stream()
                                            .anyMatch(
                                                    op ->
                                                            op.hasRequestRange()
                                                                    && op.getRequestRange()
                                                                            .getKey()
                                                                            .equals(
                                                                                    EtcdTestServer
                                                                                            .bytes(
                                                                                                    "test\0p\0k"))));
                            backend.record(KEY.value(), decimal("3"), null);
                        }
                        backend.transact(request, out);
                    };
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class, await(store.write(reserve(KEY, 5), NEVER)));
            assertTrue(sawFailureReads.get());
            assertEquals(2, attempts.get());
            assertEquals(3, backend.txnCalls.get());
            assertArrayEquals(decimal("4"), found(store, KEY.value()).value().bytes());

            // Value condition retry: initial decide does NOT fetch Value payload; failed apply's
            // failure branch fetches Value payload so Conflict returns without another read txn.
            backend.txnCalls.set(0);
            var valKey = new ZLinkStoreKey("val");
            backend.record(valKey.value(), new byte[] {1}, null);
            var valAttempts = new AtomicInteger();
            var decideFetchedValPayload = new AtomicBoolean();
            var applyFailureFetchedValPayload = new AtomicBoolean();
            backend.txnFault =
                    (request, out) -> {
                        ByteString valPayloadKey = EtcdTestServer.bytes("test\0p\0val");
                        if (applying(request)) {
                            if (valAttempts.getAndIncrement() == 0) {
                                applyFailureFetchedValPayload.set(
                                        request.getFailureList().stream()
                                                .anyMatch(
                                                        op ->
                                                                op.hasRequestRange()
                                                                        && op.getRequestRange()
                                                                                .getKey()
                                                                                .equals(
                                                                                        valPayloadKey)));
                                backend.record(valKey.value(), new byte[] {2}, null);
                            }
                        } else if (backend.txnCalls.get() == 1) {
                            decideFetchedValPayload.set(
                                    request.getSuccessList().stream()
                                            .anyMatch(
                                                    op ->
                                                            op.hasRequestRange()
                                                                    && op.getRequestRange()
                                                                            .getKey()
                                                                            .equals(
                                                                                    valPayloadKey)));
                        }
                        backend.transact(request, out);
                    };
            assertInstanceOf(
                    ZLinkStoreWriteConflict.class,
                    await(
                            store.write(
                                    put(
                                            "out",
                                            new byte[] {9},
                                            null,
                                            new ZLinkStoreValueCondition(valKey, new byte[] {1})),
                                    NEVER)));
            assertFalse(decideFetchedValPayload.get());
            assertTrue(applyFailureFetchedValPayload.get());
            // 1 decide + 1 historical Value payload read + 1 failed apply = 3 txns.
            assertEquals(3, backend.txnCalls.get());
        }
    }

    @Test
    void oversizeCounterAndManyValueConditionsRespectByteAndReceiveLimits() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            // 20-byte non-counter payload is still rejected as Corrupt.
            var wide = new ZLinkStoreKey("wide");
            backend.record(wide.value(), decimal("12345678901234567890"), null);
            assertInstanceOf(ZLinkStoreWriteCorrupt.class, await(store.write(add(wide, 1), NEVER)));

            // Version condition on a 1 MiB opaque value never fetches its payload in decide.
            var big = new ZLinkStoreKey("big");
            byte[] oneMiB = new byte[ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES];
            backend.record(big.value(), oneMiB, null);
            var bigVer = found(store, big.value()).value().version();
            var fetchedBig = new AtomicBoolean();
            backend.txnFault =
                    (request, out) -> {
                        ByteString bigPayload = EtcdTestServer.bytes("test\0p\0big");
                        if (request.getSuccessList().stream()
                                        .anyMatch(
                                                op ->
                                                        op.hasRequestRange()
                                                                && op.getRequestRange()
                                                                        .getKey()
                                                                        .equals(bigPayload))
                                || request.getFailureList().stream()
                                        .anyMatch(
                                                op ->
                                                        op.hasRequestRange()
                                                                && op.getRequestRange()
                                                                        .getKey()
                                                                        .equals(bigPayload)))
                            fetchedBig.set(true);
                        backend.transact(request, out);
                    };
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    await(
                            store.write(
                                    put(
                                            "ok",
                                            new byte[] {1},
                                            null,
                                            new ZLinkStoreVersionCondition(big, bigVer)),
                                    NEVER)));
            assertFalse(fetchedBig.get());

            // 10 Value conditions expecting 1 byte when stored values are 1 MiB each must return
            // Conflict without exceeding the 8 MiB receive bound (neither on decide nor retry).
            var conditions = new ArrayList<ZLinkStoreCondition>();
            for (int i = 0; i < 10; i++) {
                var k = new ZLinkStoreKey("huge" + i);
                backend.record(k.value(), new byte[] {1}, null);
                conditions.add(new ZLinkStoreValueCondition(k, new byte[] {1}));
            }
            var flipped = new AtomicBoolean();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request) && flipped.compareAndSet(false, true)) {
                            for (int i = 0; i < 10; i++) backend.record("huge" + i, oneMiB, null);
                        }
                        backend.transact(request, out);
                    };
            assertInstanceOf(
                    ZLinkStoreWriteConflict.class,
                    await(
                            store.write(
                                    new ZLinkStoreWriteRequest(
                                            conditions,
                                            List.of(
                                                    new ZLinkStorePut(
                                                            new ZLinkStoreKey("dest"),
                                                            new byte[] {1},
                                                            null))),
                                    NEVER)));
            assertTrue(flipped.get());
        }
    }

    @Test
    void acceptedEntryCancelledBeforeStartReevaluatesEvenIfListenerRemovedFirst() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            backend.record(KEY.value(), decimal("0"), null);
            var gate = holdFirstTxn(backend, true);
            var first = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(gate.entered.await(2, TimeUnit.SECONDS));

            var startEntered = new AtomicBoolean();
            var listenerAllowed = new AtomicBoolean();
            var listenerFired = new CountDownLatch(1);
            var aRef = new AtomicReference<CompletionStage<ZLinkStoreWriteResult>>();
            var walker = StackWalker.getInstance();
            ZLinkStoreCancellation aCancel =
                    () -> {
                        if (Thread.currentThread().getName().equals("zlink-etcd-cancellation")) {
                            if (listenerAllowed.get()) {
                                listenerFired.countDown();
                                return true;
                            }
                            return false;
                        }
                        if (!startEntered.get()) return false;
                        boolean inOperationStart =
                                walker.walk(
                                        frames ->
                                                frames.anyMatch(
                                                        f ->
                                                                f.getClassName()
                                                                                .endsWith(
                                                                                        "EtcdClient$Operation")
                                                                        && f.getMethodName()
                                                                                .equals("start")));
                        if (!inOperationStart) return false;
                        listenerAllowed.set(true);
                        try {
                            assertTrue(listenerFired.await(2, TimeUnit.SECONDS));
                            var stage = aRef.get();
                            if (stage != null)
                                stage.toCompletableFuture()
                                        .handle((ignored, error) -> null)
                                        .get(2, TimeUnit.SECONDS);
                        } catch (Exception error) {
                            throw new RuntimeException(error);
                        }
                        return true;
                    };

            // A adds 1 unconditionally; B requires KEY + 1 <= 1 and adds 1.
            // Evaluated together, A is accepted and B conflicts. When A's cancellation listener
            // removes A from live before A's start() finishes, B must re-evaluate against 0.
            var a = store.write(add(KEY, 1), aCancel);
            aRef.set(a);
            var b =
                    store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(new ZLinkStoreSumAtMostCondition(List.of(KEY), 1, 1)),
                                    List.of(new ZLinkStoreAdd(KEY, 1))),
                            NEVER);

            backend.txnFault =
                    (request, out) -> {
                        if (!applying(request)) startEntered.set(true);
                        backend.transact(request, out);
                    };
            gate.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            assertFailure(CancellationException.class, () -> await(a));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(b));
            assertArrayEquals(decimal("1"), found(store, KEY.value()).value().bytes());
        }
    }

    @Test
    void closeInsideFirstWriteCallbackInBatchFinishesWithoutDeadlock() throws Exception {
        try (var backend = new EtcdTestServer()) {
            var store = new ZLinkEtcdLocationStore(backend.options());
            var gate = holdFirstTxn(backend, true);
            var first = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(gate.entered.await(2, TimeUnit.SECONDS));

            var a =
                    store.write(add(KEY, 1), NEVER)
                            .thenApply(
                                    result -> {
                                        store.close();
                                        return result;
                                    });
            var b = store.write(add(KEY, 1), NEVER);
            gate.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(a));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(b));
            assertArrayEquals(
                    decimal("2"),
                    backend.records
                            .get(EtcdTestServer.bytes("test\0p\0k"))
                            .getValue()
                            .toByteArray());
            assertFailure(
                    IllegalStateException.class, () -> await(store.write(add(KEY, 1), NEVER)));
        }
    }

    @Test
    void callbackExceptionAndReentrantWriteDoNotBlockSiblings() throws Exception {
        try (var backend = new EtcdTestServer();
                var store = new ZLinkEtcdLocationStore(backend.options())) {
            var gate = holdFirstTxn(backend, true);
            var first = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(gate.entered.await(2, TimeUnit.SECONDS));

            var reentrant = new AtomicReference<CompletionStage<ZLinkStoreWriteResult>>();
            var a = store.write(add(KEY, 1), NEVER);
            a.thenRun(
                    () -> {
                        reentrant.set(store.write(add(KEY, 1), NEVER));
                        throw new IllegalStateException("callback boom");
                    });
            var b = store.write(add(KEY, 1), NEVER);
            gate.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(a));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(b));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(reentrant.get()));
            assertArrayEquals(decimal("3"), found(store, KEY.value()).value().bytes());
        }
    }

    @Test
    void closeInsideFirstStoppedWriteCallbackInQueueDrainsWithoutDeadlock() throws Exception {
        try (var backend = new EtcdTestServer()) {
            var store = new ZLinkEtcdLocationStore(backend.options());
            var gate = holdFirstTxn(backend, true);
            var first = store.write(add(new ZLinkStoreKey("gate"), 1), NEVER);
            assertTrue(gate.entered.await(2, TimeUnit.SECONDS));

            var armed = new AtomicBoolean();
            ZLinkStoreCancellation cancelOnDrain =
                    () ->
                            armed.get()
                                    && !Thread.currentThread()
                                            .getName()
                                            .equals("zlink-etcd-cancellation");
            var closeDone = new CountDownLatch(1);
            var s1 = store.write(add(KEY, 1), cancelOnDrain);
            var s2 = store.write(add(KEY, 1), cancelOnDrain);
            s1.handle(
                    (ignored, error) -> {
                        store.close();
                        closeDone.countDown();
                        return null;
                    });
            armed.set(true);
            gate.release();

            assertInstanceOf(ZLinkStoreWriteApplied.class, await(first));
            assertFailure(CancellationException.class, () -> await(s1));
            assertFailure(CancellationException.class, () -> await(s2));
            assertTrue(closeDone.await(5, TimeUnit.SECONDS));
        }
    }

    private record Hold(
            CountDownLatch entered,
            AtomicReference<TxnRequest> request,
            AtomicReference<StreamObserver<TxnResponse>> out,
            EtcdTestServer backend) {
        void release() {
            var req = request.getAndSet(null);
            var observer = out.getAndSet(null);
            if (req != null && observer != null) backend.transact(req, observer);
        }
    }

    private static Hold holdFirstTxn(EtcdTestServer backend, boolean onlyApplying) {
        var entered = new CountDownLatch(1);
        var held = new AtomicBoolean();
        var reqRef = new AtomicReference<TxnRequest>();
        var outRef = new AtomicReference<StreamObserver<TxnResponse>>();
        backend.txnFault =
                (request, out) -> {
                    if ((!onlyApplying || applying(request)) && held.compareAndSet(false, true)) {
                        reqRef.set(request);
                        outRef.set(out);
                        entered.countDown();
                        return;
                    }
                    backend.transact(request, out);
                };
        return new Hold(entered, reqRef, outRef, backend);
    }

    private static ZLinkStoreWriteRequest add(ZLinkStoreKey key, long delta) {
        return new ZLinkStoreWriteRequest(List.of(), List.of(new ZLinkStoreAdd(key, delta)));
    }

    private static ZLinkStoreWriteRequest reserve(ZLinkStoreKey key, long limit) {
        return new ZLinkStoreWriteRequest(
                List.of(new ZLinkStoreSumAtMostCondition(List.of(key), 1, limit)),
                List.of(new ZLinkStoreAdd(key, 1)));
    }

    private static byte[] decimal(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }
}
