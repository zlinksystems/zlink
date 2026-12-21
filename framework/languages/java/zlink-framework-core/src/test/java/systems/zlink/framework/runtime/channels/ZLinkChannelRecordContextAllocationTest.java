package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.testsupport.ChildJvm;
import systems.zlink.framework.testsupport.JfrAllocations;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies that {@link ZLinkApplicationExecutionScheduler.ChannelRecord#run()} does not allocate
 * {@code Scope} lambdas/objects in {@link ZLinkSuspendInvocationContext} or {@link
 * ZLinkApplicationJobContext}.
 */
public final class ZLinkChannelRecordContextAllocationTest {
    private static final int WARMUP = 200;
    private static final int SAMPLES = 100;
    private static final CompletableFuture<Void> COMPLETED =
            CompletableFuture.completedFuture(null);

    @Test
    void channelRecordRunAllocatesZeroContextScopes() throws Exception {
        ChildJvm.runInAllocationJvm(getClass());
    }

    @Test
    void synchronousExceptionRestoresOuterTurnAndJobBeforeOnFailure() throws Exception {
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(8L),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var outerTurn = new Object();
            var outerPermit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            var innerPermit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            var failureSeen = new java.util.concurrent.atomic.AtomicBoolean();
            var turnInFailure = new java.util.concurrent.atomic.AtomicReference<>();
            var permitInFailure =
                    new java.util.concurrent.atomic.AtomicReference<
                            ZLinkApplicationJobQueue.Permit>();

            var record =
                    new ZLinkApplicationExecutionScheduler.ChannelRecord(
                            null,
                            innerPermit,
                            null,
                            null,
                            Runnable::run,
                            r -> {
                                assertEquals(
                                        r,
                                        ZLinkSuspendInvocationContext
                                                .currentSerialExecutionTurn());
                                assertEquals(
                                        innerPermit,
                                        ZLinkApplicationJobContext.current().orElseThrow());
                                throw new IllegalStateException("sync-boom");
                            },
                            (r, current, failure) -> {
                                failureSeen.set(true);
                                turnInFailure.set(
                                        ZLinkSuspendInvocationContext.currentSerialExecutionTurn());
                                permitInFailure.set(
                                        ZLinkApplicationJobContext.current().orElse(null));
                            });

            try (var outerTurnScope =
                            ZLinkSuspendInvocationContext.enterSerialExecutionTurn(outerTurn);
                    var outerJobScope = ZLinkApplicationJobContext.enter(outerPermit)) {
                record.run();
                assertEquals(true, failureSeen.get());
                assertEquals(
                        outerTurn,
                        turnInFailure.get(),
                        "onFailure must see outer turn after synchronous throw");
                assertEquals(
                        outerPermit,
                        permitInFailure.get(),
                        "onFailure must see outer job permit after synchronous throw");
                assertEquals(
                        outerTurn, ZLinkSuspendInvocationContext.currentSerialExecutionTurn());
                assertEquals(
                        outerPermit, ZLinkApplicationJobContext.current().orElse(null));
            } finally {
                outerPermit.close();
            }
            assertEquals(0L, queue.snapshot().permitsInUse());
        }
    }

    public static void main(String[] args) throws Exception {
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(WARMUP + SAMPLES + 16L),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            AtomicInteger executed = new AtomicInteger();

            for (int i = 0; i < WARMUP; i++) {
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                var record =
                        new ZLinkApplicationExecutionScheduler.ChannelRecord(
                                null,
                                permit,
                                null,
                                null,
                                Runnable::run,
                                r -> {
                                    ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                                    executed.incrementAndGet();
                                    return COMPLETED;
                                },
                                null);
                record.run();
            }

            var records = new ZLinkApplicationExecutionScheduler.ChannelRecord[SAMPLES];
            for (int i = 0; i < SAMPLES; i++) {
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                records[i] =
                        new ZLinkApplicationExecutionScheduler.ChannelRecord(
                                null,
                                permit,
                                null,
                                null,
                                Runnable::run,
                                r -> {
                                    ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                                    executed.incrementAndGet();
                                    return COMPLETED;
                                },
                                null);
            }

            int before = executed.get();
            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (var record : records) {
                                    record.run();
                                }
                            });
            int after = executed.get();
            assertEquals(SAMPLES, after - before);
            assertEquals(0L, queue.snapshot().permitsInUse());

            long suspendEnterAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.passesThrough(
                                            ZLinkSuspendInvocationContext.class.getName(),
                                            "enter"));
            long jobEnterAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.passesThrough(
                                            ZLinkApplicationJobContext.class.getName(),
                                            "enter"));
            System.out.printf(
                    "CHANNEL_RECORD_CONTEXT_ALLOC samples=%d suspendEnterAllocs=%d"
                            + " jobEnterAllocs=%d%n",
                    SAMPLES, suspendEnterAllocs, jobEnterAllocs);
            assertEquals(
                    0L,
                    suspendEnterAllocs,
                    "ChannelRecord.run() must allocate 0 Scopes in"
                            + " ZLinkSuspendInvocationContext.enter");
            assertEquals(
                    0L,
                    jobEnterAllocs,
                    "ChannelRecord.run() must allocate 0 Scopes in"
                            + " ZLinkApplicationJobContext.enter");
        }
    }
}
