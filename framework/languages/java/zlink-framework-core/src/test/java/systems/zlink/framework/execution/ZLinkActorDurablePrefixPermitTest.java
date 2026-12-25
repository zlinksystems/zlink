package systems.zlink.framework.execution;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess.fixtureRecord;

import org.junit.jupiter.params.ParameterizedTest;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

final class ZLinkActorDurablePrefixPermitTest {
    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("booleanCases")
    void canonicalDurableOwnerReturnsInitialReservation(boolean acceptedBeforeSeal) {
        var executor = new ManualExecutor();
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var seal =
                    acceptedBeforeSeal
                            ? null
                            : serial.trySealRelocation().toCompletableFuture().join().orElseThrow();
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var events = new ArrayList<String>();
            CompletableFuture<Void> terminal;
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                terminal =
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        serial,
                                        fixtureRecord(new byte[] {1}),
                                        () -> {
                                            ZLinkApplicationJobContext
                                                    .beforeFirstApplicationInstruction();
                                            events.add("P");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        () -> {},
                                        null)
                                .toCompletableFuture();
            } finally {
                permit.abandonReservation();
            }
            if (acceptedBeforeSeal)
                seal = serial.trySealRelocation().toCompletableFuture().join().orElseThrow();
            try {
                assertEquals(List.of(), events);
                assertFalse(terminal.isDone());
                assertEquals(acceptedBeforeSeal ? 1 : 0, seal.captured().size());
                assertEquals(
                        0,
                        jobs.snapshot().permitsInUse(),
                        "canonical durable payload owner must return initial reservation before execution");
            } finally {
                assertTrue(serial.abortRelocation(seal).toCompletableFuture().join());
                executor.drain();
                assertTrue(terminal.isDone());
                terminal.join();
                serial.close();
                assertEquals(List.of("P"), events);
                assertEquals(0, jobs.snapshot().permitsInUse());
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("booleanCases")
    void cancellingDurableHeadReturnsPendingAndGrantedReservations(boolean granted) {
        var executor = new ManualExecutor();
        var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(gate);
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var foreign =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var calls = new ArrayList<Integer>();
            var admitted =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    actor,
                                    List.of(
                                            new ZLinkQueuedWireRecord(
                                                    1, fixtureRecord(new byte[] {1})),
                                            new ZLinkQueuedWireRecord(
                                                    2, fixtureRecord(new byte[] {2}))),
                                    (record, terminalResult) ->
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add((int) record.payload().payload()[0]);
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture();
            executor.drain();
            assertTrue(admitted.isDone());
            var terminal = admitted.join();
            // Spec §3 (04-application-job-queue-and-backpressure.ko.md:142-151,187-190):
            // durable records becoming runnable again acquire permits without waiting while
            // still counting in queued jobs and job memory.
            assertEquals(0, jobs.snapshot().capacityWaiters());
            // Spec §3: durable head acquires immediately without waiting on foreign permits.
            assertEquals(List.of(1, 2), calls);
            var control = gate.controlAsync(() -> "control").toCompletableFuture();
            executor.drain();
            assertTrue(control.isDone());
            assertEquals("control", control.join(), "a permit waiter cannot hold the shared gate");
            if (granted) foreign.close();
            terminal.forEach(entry -> entry.cancel(false));
            executor.drain();
            // Both durable records acquire immediately without waiting on foreign under spec §3.
            assertEquals(List.of(1, 2), calls);
            assertEquals(0, jobs.snapshot().capacityWaiters());
            foreign.close();
            executor.drain();
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            actor.close();
            spot.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void nextHandoffOwnsWaitingSuffixAfterOldTerminalCleanup() {
        var executor = new ManualExecutor();
        var source =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var target =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var foreign =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var calls = new ArrayList<String>();
            var terminal =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    source,
                                    List.of(
                                            new ZLinkQueuedWireRecord(
                                                    1, fixtureRecord(new byte[] {1})),
                                            new ZLinkQueuedWireRecord(
                                                    2, fixtureRecord(new byte[] {2}))),
                                    (record, terminalResult) ->
                                            () -> {
                                                calls.add("old");
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture()
                            .join();
            executor.drain();
            // Spec §3 (04-application-job-queue-and-backpressure.ko.md:142-151,187-190):
            // durable head acquires immediately without waiting on foreign permits.
            assertEquals(0, jobs.snapshot().capacityWaiters());
            assertEquals(List.of("old", "old"), calls);
            var seal =
                    ZLinkSpotCloseCallAccess.trySealRelocation(source, null)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            assertEquals(List.of(), seal.captured());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            terminal.forEach(entry -> assertTrue(entry.isDone()));
            CompletableFuture.allOf(terminal.toArray(CompletableFuture[]::new)).join();
            ZLinkSpotCloseCallAccess.commitRelocation(source, seal)
                    .toCompletableFuture()
                    .join()
                    .orElseThrow();
            foreign.close();
            executor.drain();
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            source.close();
            target.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void durableOwnershipIsDetachedBeforeItsEntryBecomesVisible() throws Exception {
        var executor = new ManualExecutor();
        var observations = new ArrayList<Boolean>();
        var intercepted =
                new ArrayDeque<ZLinkSerialExecutionQueue.Entry>() {
                    @Override
                    public void addLast(ZLinkSerialExecutionQueue.Entry entry) {
                        var ownership = entry.applicationJobOwnership;
                        observations.add(
                                ownership != null
                                        && ownership.isDurable()
                                        && !ownership.isRunnable());
                        super.addLast(entry);
                    }
                };
        var actor =
                new ZLinkSerialExecutionQueue(
                        executor,
                        ZLinkExecutionLanePolicy.actorDelivery(),
                        ZLinkSerialExecutionQueue.DEFAULT_LIFECYCLE_BURST_LIMIT,
                        ZLinkSerialExecutionQueue.DEFAULT_OWNER_TIME_BUDGET,
                        intercepted);
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var calls = new ArrayList<Integer>();
            var prefix =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    actor,
                                    List.of(
                                            new ZLinkQueuedWireRecord(
                                                    1, fixtureRecord(new byte[] {1}))),
                                    (record, terminal) ->
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add(1);
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture();
            assertTrue(prefix.isDone());
            var prefixTerminal = prefix.join().getFirst();
            CompletableFuture<Void> ordinary;
            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                ordinary =
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        actor,
                                        fixtureRecord(new byte[] {2}),
                                        () -> {
                                            ZLinkApplicationJobContext
                                                    .beforeFirstApplicationInstruction();
                                            calls.add(2);
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        () -> {},
                                        null)
                                .toCompletableFuture();
            } finally {
                permit.abandonReservation();
            }
            try {
                assertEquals(
                        List.of(true, true),
                        observations,
                        "every published durable Entry must already have detached its runnable reservation");
                assertEquals(List.of(), calls);
            } finally {
                executor.drain();
                assertTrue(prefixTerminal.isDone());
                prefixTerminal.join();
                assertTrue(ordinary.isDone());
                ordinary.join();
                assertEquals(List.of(1, 2), calls);
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().capacityWaiters());
                actor.close();
            }
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void sharedExecutorRejectionSettlesAnAlreadyAcceptedDurablePrefix() {
        var executor = new ManualExecutor();
        var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(gate);
        var release = new CompletableFuture<Void>();
        var accepted =
                new java.util.concurrent.atomic.AtomicReference<List<CompletableFuture<Void>>>();
        var calls = new ArrayList<Integer>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var outer =
                    spot.enqueue(
                                    () -> {
                                        var prefix =
                                                ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                                                actor,
                                                                List.of(
                                                                        new ZLinkQueuedWireRecord(
                                                                                1,
                                                                                fixtureRecord(
                                                                                        new byte[] {
                                                                                            1
                                                                                        }))),
                                                                (record, terminal) ->
                                                                        () -> {
                                                                            ZLinkApplicationJobContext
                                                                                    .beforeFirstApplicationInstruction();
                                                                            calls.add(1);
                                                                            return CompletableFuture
                                                                                    .completedFuture(
                                                                                            null);
                                                                        },
                                                                jobs)
                                                        .toCompletableFuture();
                                        assertTrue(prefix.isDone());
                                        accepted.set(prefix.join());
                                        return release;
                                    },
                                    null)
                            .toCompletableFuture();
            try {
                executor.drain();
                assertNotNull(accepted.get());
                executor.reject = true;
                release.complete(null);
                assertTrue(
                        accepted.get().getFirst().isCompletedExceptionally(),
                        "executor rejection must settle an accepted head without acquiring its permit");
                assertEquals(List.of(), calls);
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().capacityWaiters());
            } finally {
                executor.reject = false;
                release.complete(null);
                if (accepted.get() != null)
                    accepted.get().forEach(terminal -> terminal.cancel(false));
                executor.drain();
                var actorQuiet = actor.awaitQuiescence().toCompletableFuture();
                var spotQuiet = spot.awaitQuiescence().toCompletableFuture();
                executor.drain();
                assertTrue(actorQuiet.isDone());
                actorQuiet.join();
                assertTrue(spotQuiet.isDone());
                spotQuiet.join();
                assertTrue(outer.isDone());
                outer.join();
                assertEquals(List.of(), calls);
                assertEquals(0, jobs.snapshot().permitsInUse());
                actor.close();
                spot.close();
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("booleanCases")
    void offOwnerIngressSettlesReservationBeforeTheHandlerGate(boolean durablePrefix) {
        var executor = new ManualExecutor();
        var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(gate);
        var release = new CompletableFuture<Void>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var calls = new ArrayList<Integer>();
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var outer =
                    spot.enqueue(
                                    () -> {
                                        if (durablePrefix) {
                                            var admitted =
                                                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                                                    actor,
                                                                    List.of(
                                                                            new ZLinkQueuedWireRecord(
                                                                                    1,
                                                                                    fixtureRecord(
                                                                                            new byte
                                                                                                    [] {
                                                                                                1
                                                                                            }))),
                                                                    (record, terminalResult) ->
                                                                            () -> {
                                                                                ZLinkApplicationJobContext
                                                                                        .beforeFirstApplicationInstruction();
                                                                                calls.add(1);
                                                                                return CompletableFuture
                                                                                        .completedFuture(
                                                                                                null);
                                                                            },
                                                                    jobs)
                                                            .toCompletableFuture();
                                            assertTrue(admitted.isDone());
                                            admitted.join();
                                        }
                                        return release;
                                    },
                                    null)
                            .toCompletableFuture();
            executor.drain();
            CompletableFuture<Void> completed;
            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                completed =
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        actor,
                                        fixtureRecord(new byte[] {2}),
                                        () -> {
                                            ZLinkApplicationJobContext
                                                    .beforeFirstApplicationInstruction();
                                            calls.add(2);
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        () -> {},
                                        null)
                                .toCompletableFuture();
            } finally {
                permit.abandonReservation();
            }
            try {
                assertEquals(
                        durablePrefix ? 0 : 1,
                        jobs.snapshot().permitsInUse(),
                        "ingress settles durable ownership before waiting for the occupied handler gate");
                assertEquals(List.of(), calls);
            } finally {
                release.complete(null);
                executor.drain();
                assertTrue(outer.isDone());
                outer.join();
                assertTrue(completed.isDone());
                completed.join();
                assertEquals(durablePrefix ? List.of(1, 2) : List.of(2), calls);
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().capacityWaiters());
                actor.close();
                spot.close();
            }
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void rejectedSharedOwnerPublicationReturnsTransferredReservation() {
        var executor = new ManualExecutor();
        executor.reject = true;
        var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(gate);
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            CompletableFuture<Void> completed;
            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                completed =
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        actor,
                                        fixtureRecord(new byte[] {1}),
                                        () -> {
                                            fail(
                                                    "rejected owner publication cannot invoke its handler");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        () -> {},
                                        null)
                                .toCompletableFuture();
            } finally {
                permit.abandonReservation();
            }
            assertTrue(completed.isCompletedExceptionally());
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            actor.close();
            spot.close();
        }
    }

    @org.junit.jupiter.api.Test
    void sealWinningBeforeHeadStartsMovesDurableRecordOnceToTarget() {
        var executor = new ManualExecutor();
        var source =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var target =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var foreign =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var sourceCalls = new ArrayList<String>();
            var targetCalls = new ArrayList<String>();
            ZLinkSpotCloseCallAccess.admitDurablePrefix(
                            source,
                            List.of(new ZLinkQueuedWireRecord(1, fixtureRecord(new byte[] {1}))),
                            (record, terminalResult) ->
                                    () -> {
                                        ZLinkApplicationJobContext
                                                .beforeFirstApplicationInstruction();
                                        sourceCalls.add("source");
                                        return CompletableFuture.completedFuture(null);
                                    },
                            jobs)
                    .toCompletableFuture()
                    .join();
            // Seal before executor.drain() runs the durable head: seal deterministically wins.
            var seal =
                    ZLinkSpotCloseCallAccess.trySealRelocation(source, null)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var next =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    target,
                                    seal.captured(),
                                    (record, terminalResult) ->
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                targetCalls.add("target");
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture()
                            .join();
            ZLinkSpotCloseCallAccess.commitRelocation(source, seal)
                    .toCompletableFuture()
                    .join()
                    .orElseThrow();
            executor.drain();
            next.forEach(entry -> assertTrue(entry.isDone()));
            CompletableFuture.allOf(next.toArray(CompletableFuture[]::new)).join();
            assertEquals(List.of(), sourceCalls);
            assertEquals(List.of("target"), targetCalls);
            foreign.close();
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            source.close();
            target.close();
        }
    }

    @org.junit.jupiter.api.Test
    void sealLosingAfterHeadStartsLeavesRecordRunningOnceOnSource() throws Exception {
        var executor = new ManualExecutor();
        var source =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var target =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var entered = new CompletableFuture<Void>();
        var released = new CompletableFuture<Void>();
        var blockNext = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.function.LongSupplier clock =
                () -> {
                    if (blockNext.compareAndSet(true, false)) {
                        entered.complete(null);
                        released.join();
                    }
                    return 1;
                };
        try (var jobs =
                ZLinkApplicationJobQueueTesting.withClock(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        clock)) {
            var foreign =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var sourceCalls = new ArrayList<String>();
            ZLinkSpotCloseCallAccess.admitDurablePrefix(
                            source,
                            List.of(new ZLinkQueuedWireRecord(1, fixtureRecord(new byte[] {1}))),
                            (record, terminalResult) ->
                                    () -> {
                                        ZLinkApplicationJobContext
                                                .beforeFirstApplicationInstruction();
                                        sourceCalls.add("source");
                                        return CompletableFuture.completedFuture(null);
                                    },
                            jobs)
                    .toCompletableFuture()
                    .join();
            blockNext.set(true);
            var worker = CompletableFuture.runAsync(executor::drain);
            try {
                // Wait until the non-waiting durable head has entered queued() transition.
                entered.get(3, TimeUnit.SECONDS);
                var seal =
                        ZLinkSpotCloseCallAccess.trySealRelocation(source, null)
                                .toCompletableFuture()
                                .join();
                assertTrue(seal.isEmpty(), "seal must lose once durable head has started");
            } finally {
                released.complete(null);
                worker.get(3, TimeUnit.SECONDS);
            }
            foreign.close();
            executor.drain();
            assertEquals(List.of("source"), sourceCalls);
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            source.close();
            target.close();
        }
    }

    @org.junit.jupiter.api.Test
    void cancelAfterDurableHeadStartsStillRunsHeadAndTailOnceInOrder() throws Exception {
        var executor = new ManualExecutor();
        var source =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var entered = new CompletableFuture<Void>();
        var released = new CompletableFuture<Void>();
        var blockNext = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.function.LongSupplier clock =
                () -> {
                    if (blockNext.compareAndSet(true, false)) {
                        entered.complete(null);
                        released.join();
                    }
                    return 1;
                };
        try (var jobs =
                ZLinkApplicationJobQueueTesting.withClock(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        clock)) {
            var foreign =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var calls = new ArrayList<String>();
            var terminals =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    source,
                                    List.of(
                                            new ZLinkQueuedWireRecord(
                                                    1, fixtureRecord(new byte[] {1})),
                                            new ZLinkQueuedWireRecord(
                                                    2, fixtureRecord(new byte[] {2}))),
                                    (record, terminalResult) ->
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add(
                                                        record.payload().payload()[0] == 1
                                                                ? "head"
                                                                : "tail");
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture()
                            .join();
            blockNext.set(true);
            var worker = CompletableFuture.runAsync(executor::drain);
            try {
                entered.get(3, TimeUnit.SECONDS);
                terminals.getFirst().cancel(false);
            } finally {
                released.complete(null);
                worker.get(3, TimeUnit.SECONDS);
            }
            foreign.close();
            executor.drain();
            assertTrue(terminals.getFirst().isDone());
            terminals.get(1).join();
            assertEquals(List.of("head", "tail"), calls);
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            source.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void cancelledDurableHeadReleaseFailureDoesNotStopFollowingRecord() {
        var executor = new ManualExecutor();
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var calls = new ArrayList<String>();
        var releases = new java.util.concurrent.atomic.AtomicInteger();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            CompletableFuture<Void> head;
            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                head =
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        serial,
                                        fixtureRecord(new byte[] {1}),
                                        () -> {
                                            fail("cancelled head must not run");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        () -> {
                                            releases.incrementAndGet();
                                            throw new IllegalStateException(
                                                    "payload release failed");
                                        },
                                        null)
                                .toCompletableFuture();
            } finally {
                permit.abandonReservation();
            }
            var seal = serial.trySealRelocation().toCompletableFuture().join().orElseThrow();
            CompletableFuture<Void> tail;
            try (var scope = ZLinkApplicationJobContext.enterDurable(jobs)) {
                tail =
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        serial,
                                        fixtureRecord(new byte[] {2}),
                                        () -> {
                                            ZLinkApplicationJobContext
                                                    .beforeFirstApplicationInstruction();
                                            calls.add("tail");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        () -> {},
                                        null)
                                .toCompletableFuture();
            }
            var foreign =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            try {
                assertTrue(serial.abortRelocation(seal).toCompletableFuture().join());
                // Cancel before drain so the durable head's release throws before acquiring.
                assertTrue(head.cancel(false));
                assertEquals(1, releases.get());
                executor.drain();
                assertEquals(0, jobs.snapshot().capacityWaiters());
                foreign.close();
                executor.drain();
                assertTrue(tail.isDone());
                tail.join();
                assertEquals(List.of("tail"), calls);
            } finally {
                foreign.close();
                executor.drain();
                if (!tail.isDone()) {
                    var cleanup =
                            serial.trySealRelocation().toCompletableFuture().join().orElseThrow();
                    serial.commitRelocation(cleanup).toCompletableFuture().join().orElseThrow();
                }
                executor.drain();
                assertTrue(tail.isDone());
                tail.join();
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().capacityWaiters());
                var quiescent = serial.awaitQuiescence().toCompletableFuture();
                assertTrue(quiescent.isDone());
                quiescent.join();
                serial.close();
            }
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void propagatedSpotCarrierRetainsItsQueueRecordUntilActorAdmissionCompletes() {
        var executor = new ManualExecutor();
        var carriers = new ArrayDeque<Runnable>();
        var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(gate);
        var carrierFinished = new CompletableFuture<Void>();
        var accepted = new java.util.concurrent.atomic.AtomicReference<CompletableFuture<Void>>();
        var calls = new ArrayList<String>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var outer =
                    spot.enqueue(
                                    () -> {
                                        ZLinkSerialExecutionQueue.propagateCurrent(
                                                        carriers::addLast)
                                                .execute(
                                                        () -> {
                                                            assertTrue(
                                                                    spot.isCurrent(),
                                                                    "carrier must resume the owning Spot record");
                                                            try (var scope =
                                                                    ZLinkApplicationJobContext
                                                                            .enter(permit)) {
                                                                accepted.set(
                                                                        ZLinkSpotCloseCallAccess
                                                                                .enqueueRelocatable(
                                                                                        actor,
                                                                                        fixtureRecord(
                                                                                                new byte
                                                                                                        [] {
                                                                                                    1
                                                                                                }),
                                                                                        () -> {
                                                                                            ZLinkApplicationJobContext
                                                                                                    .beforeFirstApplicationInstruction();
                                                                                            calls
                                                                                                    .add(
                                                                                                            "actor");
                                                                                            return CompletableFuture
                                                                                                    .completedFuture(
                                                                                                            null);
                                                                                        },
                                                                                        () -> {},
                                                                                        null)
                                                                                .toCompletableFuture());
                                                            } finally {
                                                                permit.abandonReservation();
                                                                carrierFinished.complete(null);
                                                            }
                                                        });
                                        return carrierFinished;
                                    },
                                    null)
                            .toCompletableFuture();
            var following =
                    spot.enqueue(
                                    () -> {
                                        calls.add("spot");
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();
            try {
                executor.drain();
                assertEquals(1, carriers.size());
                assertFalse(outer.isDone());
                assertFalse(following.isDone(), "callback result retains the owning Spot record");
                assertTrue(calls.isEmpty());
                assertDoesNotThrow(() -> carriers.removeFirst().run());
                assertNotNull(accepted.get());
                assertFalse(
                        accepted.get().isCompletedExceptionally(),
                        "carrier admission must use the same existing owner authority as controlAsync");
                executor.drain();
                assertTrue(outer.isDone());
                outer.join();
                assertTrue(accepted.get().isDone());
                accepted.get().join();
                assertTrue(following.isDone());
                following.join();
                assertEquals(List.of("actor", "spot"), calls.stream().sorted().toList());
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().capacityWaiters());
            } finally {
                carrierFinished.complete(null);
                executor.drain();
                permit.close();
                var actorDone = actor.awaitQuiescence().toCompletableFuture();
                var spotDone = spot.awaitQuiescence().toCompletableFuture();
                executor.drain();
                assertTrue(actorDone.isDone());
                assertTrue(spotDone.isDone());
                actorDone.join();
                spotDone.join();
                assertEquals(0, jobs.snapshot().permitsInUse());
                actor.close();
                spot.close();
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void cancelledOrdinaryResultReacquiresAdmissionBeforeItsAcceptedOperationRuns(
            boolean deadline) {
        var executor = new ManualExecutor();
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var calls = new ArrayList<String>();
        var running = new CompletableFuture<Void>();
        serial.enqueue(() -> running, null);
        executor.drain();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            CompletableFuture<Void> terminal;
            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                terminal =
                        ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                        serial,
                                        fixtureRecord(new byte[] {1}),
                                        () -> {
                                            ZLinkApplicationJobContext
                                                    .beforeFirstApplicationInstruction();
                                            calls.add("head");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        () -> {},
                                        null)
                                .toCompletableFuture();
            } finally {
                permit.abandonReservation();
            }
            var observed = terminal.handle((value, failure) -> jobs.snapshot());
            assertTrue(
                    deadline
                            ? terminal.completeExceptionally(
                                    new java.util.concurrent.TimeoutException())
                            : terminal.cancel(false));
            assertEquals(0, observed.join().permitsInUse());
            assertEquals(0, observed.join().capacityWaiters());
            assertEquals(0, jobs.snapshot().permitsInUse());
            var occupied =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            try {
                running.complete(null);
                executor.drain();
                // Spec §3 (04-application-job-queue-and-backpressure.ko.md:142-151,187-190):
                // durable head reacquires permit without waiting on occupied permits.
                assertEquals(List.of("head"), calls);
                assertEquals(0, jobs.snapshot().capacityWaiters());
            } finally {
                occupied.close();
                executor.drain();
            }
            assertEquals(List.of("head"), calls);
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
        } finally {
            running.complete(null);
            executor.drain();
            serial.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void cancelledOrdinaryResultKeepsItsAcceptedOperationAndFollowingRecordRunnable() {
        var executor = new ManualExecutor();
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var calls = new ArrayList<String>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(2),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var terminals = new ArrayList<CompletableFuture<Void>>();
            for (String name : List.of("head", "tail")) {
                var permit =
                        jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                .toCompletableFuture()
                                .join();
                try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                    terminals.add(
                            ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                            serial,
                                            fixtureRecord(new byte[] {1}),
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add(name);
                                                return CompletableFuture.completedFuture(null);
                                            },
                                            () -> {},
                                            null)
                                    .toCompletableFuture());
                } finally {
                    permit.abandonReservation();
                }
            }
            try {
                terminals.getFirst().cancel(false);
                executor.drain();
                assertTrue(terminals.getFirst().isCancelled());
                assertTrue(
                        terminals.getLast().isDone(),
                        "cancelled ordinary result must not block its accepted FIFO operation");
                terminals.getLast().join();
                assertEquals(List.of("head", "tail"), calls);
                assertEquals(0, jobs.snapshot().permitsInUse());
            } finally {
                if (!terminals.getLast().isDone()) {
                    var seal =
                            serial.trySealRelocation().toCompletableFuture().join().orElseThrow();
                    serial.commitRelocation(seal).toCompletableFuture().join().orElseThrow();
                }
                executor.drain();
                assertTrue(terminals.getLast().isDone());
                terminals.getLast().join();
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().queuedApplicationJobs());
                var quiescent = serial.awaitQuiescence().toCompletableFuture();
                assertTrue(quiescent.isDone());
                quiescent.join();
                serial.close();
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void callerTerminalKeepsSharedActorClaimUntilAcceptedOperationFinishes(boolean deadline) {
        var executor = new ManualExecutor();
        var spot =
                new ZLinkSerialExecutionQueue(
                        executor, ZLinkExecutionLanePolicy.spotReturningGate());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var actor =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(gate);
        var running = new CompletableFuture<Void>();
        var physical = new CompletableFuture<Void>();
        actor.enqueue(() -> running, null);
        executor.drain();
        var calls = new ArrayList<String>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            CompletableFuture<Void> tail = null;
            for (String name : List.of("head", "tail")) {
                var permit =
                        jobs.acquire(ZLinkApplicationJobQueue.Origin.LOCAL)
                                .toCompletableFuture()
                                .join();
                CompletableFuture<Void> result;
                try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                    result =
                            ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                            actor,
                                            fixtureRecord(new byte[] {1}),
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add(name);
                                                return name.equals("head")
                                                        ? physical
                                                        : CompletableFuture.completedFuture(null);
                                            },
                                            () -> {},
                                            null)
                                    .toCompletableFuture();
                } finally {
                    permit.abandonReservation();
                }
                if (name.equals("head")) {
                    assertTrue(
                            deadline
                                    ? result.completeExceptionally(
                                            new java.util.concurrent.TimeoutException())
                                    : result.cancel(false));
                } else tail = result;
            }
            running.complete(null);
            executor.drain();
            assertEquals(List.of("head"), calls);
            assertFalse(tail.isDone());
            physical.complete(null);
            executor.drain();
            tail.join();
            assertEquals(List.of("head", "tail"), calls);
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
        } finally {
            running.complete(null);
            physical.complete(null);
            executor.drain();
            actor.close();
            spot.close();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void callerTerminalTransfersFollowingReservationToTheSameFifo(boolean deadline) {
        var executor = new ManualExecutor();
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var running = new CompletableFuture<Void>();
        serial.enqueue(() -> running, null);
        executor.drain();
        var calls = new ArrayList<String>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            CompletableFuture<Void> head = null;
            CompletableFuture<Void> tail = null;
            for (String name : List.of("head", "tail")) {
                var permit =
                        jobs.acquire(ZLinkApplicationJobQueue.Origin.LOCAL)
                                .toCompletableFuture()
                                .join();
                CompletableFuture<Void> terminal;
                try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                    terminal =
                            ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                            serial,
                                            fixtureRecord(new byte[] {1}),
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add(name);
                                                return CompletableFuture.completedFuture(null);
                                            },
                                            () -> {},
                                            null)
                                    .toCompletableFuture();
                } finally {
                    permit.abandonReservation();
                }
                if (head == null) {
                    head = terminal;
                    assertTrue(
                            deadline
                                    ? head.completeExceptionally(
                                            new java.util.concurrent.TimeoutException())
                                    : head.cancel(false));
                } else tail = terminal;
                assertEquals(0, jobs.snapshot().permitsInUse());
            }
            running.complete(null);
            executor.drain();
            tail.join();
            assertEquals(List.of("head", "tail"), calls);
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
        } finally {
            running.complete(null);
            executor.drain();
            serial.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void abortRestoresHeldHeadBeforeItsInitialClaimSettlement() throws Exception {
        var executor = new ManualExecutor();
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var terminal = new CompletableFuture<Void>();
        var calls = new ArrayList<String>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var seal = serial.trySealRelocation().toCompletableFuture().join().orElseThrow();
            var permit =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            Object entry;
            try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                synchronized (serial) {
                    entry =
                            serial.holdRelocationIngress(
                                    fixtureRecord(new byte[] {1}),
                                    (java.util.function.Supplier<
                                                    java.util.concurrent.CompletionStage<Void>>)
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add("held");
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    (Runnable) () -> {},
                                    null,
                                    null,
                                    terminal);
                }
            }
            try {
                // Spec §1: a detached pre-claim REMOTE reservation is not counted in permitsInUse.
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertTrue(serial.abortRelocation(seal).toCompletableFuture().join());
                executor.drain();
                assertFalse(
                        terminal.isDone(), "head is restored while its initial claim is detached");
                assertEquals(0, jobs.snapshot().capacityWaiters());
                serial.settleOwnership((ZLinkSerialExecutionQueue.Entry) entry);
                executor.drain();
                assertTrue(
                        terminal.isDone(),
                        "settlement must return progress responsibility to the restored FIFO head");
                terminal.join();
                assertEquals(List.of("held"), calls);
            } finally {
                serial.settleOwnership((ZLinkSerialExecutionQueue.Entry) entry);
                permit.abandonReservation();
                if (!terminal.isDone())
                    serial.enqueuePreviouslyAccepted(() -> CompletableFuture.completedFuture(null));
                executor.drain();
                assertTrue(terminal.isDone());
                terminal.join();
                var quiescent = serial.awaitQuiescence().toCompletableFuture();
                assertTrue(quiescent.isDone());
                quiescent.join();
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().capacityWaiters());
                serial.close();
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("booleanCases")
    void failedPrefixPreparationCompletesCreatedTerminalsWithoutPartialPublication(
            boolean closing) {
        var executor = new ManualExecutor();
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        if (closing) serial.sealClosingAdmission();
        var observed = new ArrayList<CompletableFuture<Void>>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var admission =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    serial,
                                    List.of(
                                            new ZLinkQueuedWireRecord(
                                                    1, fixtureRecord(new byte[] {1})),
                                            new ZLinkQueuedWireRecord(
                                                    2, fixtureRecord(new byte[] {2}))),
                                    (record, terminal) -> {
                                        observed.add(terminal);
                                        if (!closing && record.sequence() == 2)
                                            throw new IllegalArgumentException(
                                                    "factory failed before publication");
                                        return () -> {
                                            fail("rejected prefix must not run");
                                            return CompletableFuture.completedFuture(null);
                                        };
                                    },
                                    jobs)
                            .toCompletableFuture();
            assertTrue(admission.isCompletedExceptionally());
            assertEquals(2, observed.size());
            observed.forEach(terminal -> assertTrue(terminal.isCompletedExceptionally()));
            executor.drain();
            var quiescent = serial.awaitQuiescence().toCompletableFuture();
            assertTrue(quiescent.isDone());
            quiescent.join();
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            serial.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void nonsharedRejectionFinishesUnreservedDurablePrefix() {
        var executor = new ManualExecutor();
        executor.reject = true;
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var accepted =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    serial,
                                    List.of(
                                            new ZLinkQueuedWireRecord(
                                                    1, fixtureRecord(new byte[] {1})),
                                            new ZLinkQueuedWireRecord(
                                                    2, fixtureRecord(new byte[] {2}))),
                                    (record, terminalResult) ->
                                            () -> {
                                                fail("rejected executor must not start a handler");
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture();
            assertTrue(accepted.isDone());
            accepted.join().forEach(terminal -> assertTrue(terminal.isCompletedExceptionally()));
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            var quiescent = serial.awaitQuiescence().toCompletableFuture();
            assertTrue(quiescent.isDone());
            quiescent.join();
            serial.close();
        }
    }

    @org.junit.jupiter.api.RepeatedTest(20)
    void inlineExecutorDrainsDurablePrefixWithoutPerRecordWorkerRecursion() {
        var executor = new ManualExecutor();
        executor.inline = true;
        var serial =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.actorDelivery());
        var opened = new CompletableFuture<Void>();
        serial.enqueueBarrierNext(() -> opened, null);
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var calls = new ArrayList<Integer>();
            var records =
                    java.util.stream.IntStream.range(0, 2048)
                            .mapToObj(
                                    i ->
                                            new ZLinkQueuedWireRecord(
                                                    i + 1, fixtureRecord(new byte[] {(byte) i})))
                            .toList();
            var accepted =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    serial,
                                    records,
                                    (record, terminalResult) ->
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add((int) record.sequence());
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture()
                            .join();
            assertTrue(calls.isEmpty());
            opened.complete(null);
            assertEquals(2048, calls.size());
            assertEquals(java.util.stream.IntStream.rangeClosed(1, 2048).boxed().toList(), calls);
            accepted.forEach(terminal -> assertTrue(terminal.isDone()));
            assertEquals(0, jobs.snapshot().permitsInUse());
            assertEquals(0, jobs.snapshot().capacityWaiters());
            var quiescent = serial.awaitQuiescence().toCompletableFuture();
            assertTrue(quiescent.isDone());
            quiescent.join();
            serial.close();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void activationPreparationDoesNotAcquireCapacityForBlockedApplication(boolean shared) {
        var executor = new ManualExecutor();
        var spot = new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        if (shared) new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        var prepared = spot.prepareActivation(() -> CompletableFuture.completedFuture(null));
        executor.drain();
        assertTrue(prepared.toCompletableFuture().isDone());
        var calls = new ArrayList<Long>();
        try (var jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var foreign =
                    jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var admitted =
                    ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                    spot,
                                    List.of(
                                            new ZLinkQueuedWireRecord(
                                                    1, fixtureRecord(new byte[] {1}))),
                                    (record, terminal) ->
                                            () -> {
                                                ZLinkApplicationJobContext
                                                        .beforeFirstApplicationInstruction();
                                                calls.add(record.sequence());
                                                return CompletableFuture.completedFuture(null);
                                            },
                                    jobs)
                            .toCompletableFuture();
            try {
                executor.drain();
                assertTrue(admitted.isDone());
                assertEquals(
                        0,
                        jobs.snapshot().capacityWaiters(),
                        "capacity preparation must not select application work before activation admission");
                assertTrue(calls.isEmpty());
                var finished = spot.finishActivationPreparation().toCompletableFuture();
                executor.drain();
                assertTrue(finished.isDone());
                // Spec §3 (04-application-job-queue-and-backpressure.ko.md:142-151,187-190):
                // once activation preparation ends, durable head acquires without waiting.
                assertEquals(0, jobs.snapshot().capacityWaiters());
                foreign.close();
                executor.drain();
                assertEquals(List.of(1L), calls);
                admitted.join().forEach(terminal -> terminal.join());
                assertEquals(0, jobs.snapshot().permitsInUse());
                assertEquals(0, jobs.snapshot().capacityWaiters());
            } finally {
                spot.finishActivationPreparation();
                foreign.close();
                executor.drain();
                spot.close();
            }
        }
    }

    private static java.util.stream.Stream<Boolean> booleanCases() {
        return java.util.stream.IntStream.range(0, 20)
                .boxed()
                .flatMap(ignored -> java.util.stream.Stream.of(false, true));
    }

    private static final class ManualExecutor extends AbstractExecutorService {
        private final ArrayDeque<Runnable> pending = new ArrayDeque<>();
        private boolean shutdown;
        private boolean reject;
        private boolean inline;

        public void execute(Runnable command) {
            if (reject)
                throw new java.util.concurrent.RejectedExecutionException(
                        "test owner rejects publication");
            if (inline) command.run();
            else pending.addLast(command);
        }

        void drain() {
            while (!pending.isEmpty()) pending.removeFirst().run();
        }

        public void shutdown() {
            shutdown = true;
        }

        public List<Runnable> shutdownNow() {
            throw new UnsupportedOperationException();
        }

        public boolean isShutdown() {
            return shutdown;
        }

        public boolean isTerminated() {
            return shutdown && pending.isEmpty();
        }

        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return isTerminated();
        }
    }
}
