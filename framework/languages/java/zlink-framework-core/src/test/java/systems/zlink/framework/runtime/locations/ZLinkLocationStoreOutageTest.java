package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.time.*;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/** What one object and its host do while the Store fails, by the rules of Location runtime §5.1. */
public final class ZLinkLocationStoreOutageTest {
    private static final Duration TTL = Duration.ofSeconds(30);

    @Test
    void discardedLocalCompletionKeepsItsOwnerAcrossRepeatedCallsAndStop() {
        try (var f = new Fixture(false)) {
            var pending = new CompletableFuture<Void>();
            var calls = new AtomicInteger();
            var execution =
                    f.runtime.executionAsync(
                            () -> null,
                            () -> true,
                            () -> false,
                            () -> null,
                            () -> {
                                calls.incrementAndGet();
                                return pending;
                            });
            var discarded = execution.discardAsync();
            assertSame(discarded, execution.discardAsync());
            assertEquals(1, calls.get());
            assertFalse(discarded.toCompletableFuture().isDone());
            f.runtime.stop().toCompletableFuture().join();
            assertSame(discarded, execution.discardAsync());
            var failure = new IllegalStateException("local disposal failed");
            pending.completeExceptionally(failure);
            assertSame(
                    failure,
                    assertThrows(
                                    CompletionException.class,
                                    () -> discarded.toCompletableFuture().join())
                            .getCause());
        }
        try (var f = new Fixture(false)) {
            var calls = new AtomicInteger();
            var execution = f.runtime.execution(() -> true, calls::incrementAndGet);
            f.runtime.stop().toCompletableFuture().join();
            execution.discardAsync().toCompletableFuture().join();
            assertEquals(0, calls.get(), "host shutdown owns cleanup after stop");
        }
    }

    @RepeatedTest(100)
    void outageContract() {
        for (boolean provider : new boolean[] {false, true}) {
            failedRenewalsKeepTheHostOpen(provider);
            aStalledHostClosesUntilARenewalEnds(provider);
            aRefusedLeaseIsClaimedAgainAndALateAnswerChangesNothing(provider);
            anUnsettledClaimKeepsTheHostClosed(provider);
        }
    }

    private void failedRenewalsKeepTheHostOpen(boolean provider) {
        try (var f = new Fixture(provider)) {
            var token = f.runtime.currentOwnerToken();
            f.failRenewal();
            assertTrue(f.runtime.isOwnerAdmissionOpen());

            var response = new CompletableFuture<ZLinkOwnerLeaseRenewResult>();
            f.store.response = response;
            var renewal = f.runtime.renewOwnerLeaseOnce();
            f.now.addAndGet(Duration.ofSeconds(3).toNanos());
            response.completeExceptionally(new TimeoutException("provider renew timed out"));
            assertFalse(renewal.toCompletableFuture().join());
            assertTrue(f.runtime.isOwnerAdmissionOpen());

            f.store.synchronousRenewFailure = true;
            assertFalse(f.runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
            assertEquals("provider renew failed synchronously", f.runtime.lastError());
            assertTrue(f.runtime.isOwnerAdmissionOpen());

            f.store.synchronousRenewFailure = false;
            f.recover();
            assertNull(f.runtime.lastError());
            assertEquals(token, f.runtime.currentOwnerToken());
        }
    }

    private void aStalledHostClosesUntilARenewalEnds(boolean provider) {
        try (var f = new Fixture(provider)) {
            var token = f.runtime.currentOwnerToken();
            f.stall();
            assertFalse(f.runtime.isOwnerAdmissionOpen());
            var closed =
                    assertThrows(
                            ZLinkFrameworkException.class, f.runtime::ensureOwnerAdmissionOpen);
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, closed.kind());
            assertEquals("The owner lease admission is closed.", closed.getMessage());
            assertEquals(Optional.empty(), f.runtime.admittedOwnerToken());
            assertTrue(f.runtime.holdsOwnerLease(), "closing alone does not end the lease");

            var response = new CompletableFuture<ZLinkOwnerLeaseRenewResult>();
            f.store.response = response;
            var renewal = f.runtime.renewOwnerLeaseOnce();
            assertFalse(f.runtime.isOwnerAdmissionOpen(), "a started renewal confirms nothing");
            response.completeExceptionally(new IllegalStateException("provider unavailable"));
            assertFalse(renewal.toCompletableFuture().join());
            assertTrue(f.runtime.isOwnerAdmissionOpen(), "the renewal ended after the stall");
            assertEquals(token, f.runtime.currentOwnerToken());
        }
    }

    private void aRefusedLeaseIsClaimedAgainAndALateAnswerChangesNothing(boolean provider) {
        try (var f = new Fixture(provider)) {
            var token = f.runtime.currentOwnerToken();
            var late = new CompletableFuture<ZLinkOwnerLeaseRenewResult>();
            f.store.response = late;
            var pending = f.runtime.renewOwnerLeaseOnce();
            f.failRenewal();
            f.replaceLease();
            var replacement = f.runtime.currentOwnerToken();
            assertEquals(token.ownerId(), replacement.ownerId());
            assertNotEquals(token, replacement);
            late.complete(new ZLinkOwnerLeaseRenewed(Instant.EPOCH.plus(TTL), Instant.EPOCH));
            assertFalse(pending.toCompletableFuture().join());
            assertEquals(replacement, f.runtime.currentOwnerToken());
            assertTrue(f.runtime.isOwnerAdmissionOpen());
        }
    }

    private void anUnsettledClaimKeepsTheHostClosed(boolean provider) {
        for (var read : UnsettledRead.values()) {
            try (var f = new Fixture(provider)) {
                f.store.response =
                        CompletableFuture.completedFuture(new ZLinkOwnerLeaseRenewStale());
                f.store.claimResponse =
                        CompletableFuture.completedFuture(new ZLinkOwnerLeaseClaimConflict());
                switch (read) {
                    case MISSING ->
                            f.store.readResponse =
                                    CompletableFuture.completedFuture(new ZLinkOwnerLeaseMissing());
                    case FAILED ->
                            f.store.readResponse =
                                    CompletableFuture.failedFuture(
                                            new TimeoutException("read timed out"));
                    case FAILED_SYNCHRONOUSLY -> f.store.synchronousReadFailure = true;
                }
                assertFalse(f.runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
                assertFalse(f.runtime.isOwnerAdmissionOpen());
                assertFalse(f.runtime.holdsOwnerLease());
                assertNotNull(f.runtime.lastError());
                f.store.claimResponse = null;
                f.store.readResponse = null;
                f.store.synchronousReadFailure = false;
                f.recover();
                assertTrue(f.runtime.isOwnerAdmissionOpen());
            }
        }
    }

    private enum UnsettledRead {
        MISSING,
        FAILED,
        FAILED_SYNCHRONOUSLY
    }

    /** §5.1: the elapsed time is judged right before a turn, also if no timer has fired. */
    @RepeatTest(100)
    void aTurnJudgesThePassedTimeWithoutATimer() {
        for (boolean provider : new boolean[] {false, true}) {
            try (var f = new Fixture(provider)) {
                var spot = spotQueue();
                var actor =
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.actorDelivery());
                var timer = ZLinkSerialExecutionQueue.spotTimer(Runnable::run, spot);
                bind(f.runtime, spot, () -> true, () -> discard(spot));
                bind(f.runtime, actor, () -> true, () -> discard(actor));
                var calls = new AtomicInteger();
                for (var queue : List.of(spot, actor, timer)) turn(queue, calls).join();
                assertEquals(3, calls.get());

                f.now.addAndGet(ZLinkTimerAdmissionTestRuntime.STALL.toNanos());
                var held = List.of(turn(spot, calls), turn(actor, calls));
                held.forEach(turn -> assertFalse(turn.isDone()));
                assertEquals(3, calls.get());

                f.recover();
                held.forEach(CompletableFuture::join);
                assertEquals(5, calls.get());
            }
        }
    }

    @RepeatTest(100)
    void executionGateContract() {
        for (boolean provider : new boolean[] {false, true}) {
            aClosedHostKeepsAcceptedWork(provider);
            aLostLeaseDiscardsTheIncarnation(provider);
            aLateCompletionDoesNotEnterADiscardedTurn(provider);
            anUnsettledObjectEndsAfterItsOwnLifecycle(provider);
            anEntrySpotPausesAndRunsUnderTheNextLease(provider);
        }
    }

    private void aClosedHostKeepsAcceptedWork(boolean provider) {
        try (var f = new Fixture(provider)) {
            var queue = spotQueue();
            var creating = spotQueue();
            var cleaned = new AtomicInteger();
            bind(f.runtime, queue, () -> true, cleaned::incrementAndGet);
            bind(f.runtime, creating, () -> false, cleaned::incrementAndGet);
            var release = new CompletableFuture<Void>();
            var active = heldTurn(queue, release);
            var calls = new AtomicInteger();
            var pending = turn(queue, calls);
            f.stall();
            var accepted = turn(creating, calls);
            release.complete(null);
            active.join();
            assertFalse(pending.isDone());
            assertFalse(accepted.isDone());
            assertEquals(0, calls.get(), "no new turn starts while the host is closed");
            f.recover();
            pending.join();
            accepted.join();
            assertEquals(2, calls.get());
            assertEquals(0, cleaned.get());
            queue.close();
            creating.close();
        }
    }

    private void aLostLeaseDiscardsTheIncarnation(boolean provider) {
        try (var f = new Fixture(provider)) {
            var queue = spotQueue();
            var timer = ZLinkSerialExecutionQueue.spotTimer(Runnable::run, queue);
            var cleaned = new AtomicInteger();
            bind(
                    f.runtime,
                    queue,
                    () -> true,
                    () -> {
                        cleaned.incrementAndGet();
                        discard(queue);
                    });
            var calls = new AtomicInteger();
            f.failRenewal();
            turn(queue, calls).join();
            turn(timer, calls).join();
            assertEquals(2, calls.get(), "a failed renewal alone does not stop the object");
            var release = new CompletableFuture<Void>();
            var active = heldTurn(queue, release);
            var queued = turn(queue, calls);

            f.replaceLease();
            assertEquals(1, cleaned.get(), "the incarnation ends without another turn");
            assertTrue(queued.isDone(), "accepted queue entries are disposed with it");
            assertNotFound(queued::join);
            release.complete(null);
            active.join();
            assertNotFound(() -> turn(timer, calls).join());
            assertNotFound(() -> turn(queue, calls).join());

            // The new lease is open, and neither another renewal nor another lease revives it.
            assertTrue(f.runtime.isOwnerAdmissionOpen());
            f.recover();
            assertNotFound(() -> turn(queue, calls).join());
            f.replaceLease();
            assertNotFound(() -> turn(queue, calls).join());
            assertNotFound(
                    () ->
                            queue.enqueueLifecycleBarrier(
                                            () -> {
                                                calls.incrementAndGet();
                                                return CompletableFuture.completedFuture(null);
                                            })
                                    .toCompletableFuture()
                                    .join());
            assertEquals(1, cleaned.get());
            assertEquals(2, calls.get());
        }
    }

    private void aLateCompletionDoesNotEnterADiscardedTurn(boolean provider) {
        try (var f = new Fixture(provider)) {
            var queue =
                    new ZLinkSerialExecutionQueue(
                            Runnable::run, ZLinkExecutionLanePolicy.spotReturningGate());
            bind(f.runtime, queue, () -> true, () -> discard(queue));
            var remote = new CompletableFuture<Void>();
            var started = new CompletableFuture<Void>();
            var resumed = new AtomicInteger();
            var result =
                    queue.enqueue(
                            () -> {
                                started.complete(null);
                                return ZLinkSerialExecutionQueue.manageCurrentInTurn(remote)
                                        .thenRun(resumed::incrementAndGet);
                            },
                            null);
            started.join();
            f.replaceLease();
            remote.complete(null);
            assertThrows(CompletionException.class, () -> result.toCompletableFuture().join());
            assertEquals(0, resumed.get(), "late completion cannot enter a disposed handler turn");
        }
    }

    /** §9: a relocation settles before the object that it moves is discarded. */
    private void anUnsettledObjectEndsAfterItsOwnLifecycle(boolean provider) {
        try (var f = new Fixture(provider)) {
            var queue = spotQueue();
            var moving = new AtomicBoolean(true);
            var cleaned = new AtomicInteger();
            var execution =
                    f.runtime.executionAsync(
                            () -> null,
                            () -> !moving.get(),
                            moving::get,
                            () -> null,
                            () -> {
                                cleaned.incrementAndGet();
                                return queue.discardApplications();
                            });
            execution.ready().toCompletableFuture().join();
            ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
            f.replaceLease();
            assertEquals(0, cleaned.get());
            var calls = new AtomicInteger();
            var held = turn(queue, calls);
            assertFalse(held.isDone(), "the object waits for the result of its relocation");
            moving.set(false);
            f.recover();
            assertEquals(1, cleaned.get());
            assertThrows(RuntimeException.class, held::join);
            assertEquals(0, calls.get());
        }
    }

    private void anEntrySpotPausesAndRunsUnderTheNextLease(boolean provider) {
        try (var f = new Fixture(provider)) {
            var queue = spotQueue();
            var cleaned = new AtomicInteger();
            var execution = f.runtime.execution(() -> true, cleaned::incrementAndGet);
            execution.ready().toCompletableFuture().join();
            ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
            f.stall();
            var calls = new AtomicInteger();
            var held = turn(queue, calls);
            assertFalse(held.isDone());
            f.replaceLease();
            held.join();
            assertEquals(1, calls.get());
            assertEquals(0, cleaned.get());
            queue.close();
        }
    }

    /**
     * §5.1 rule 4: after the renew interval and its timeout without a new renewal, no application
     * turn starts, even when no Store failure has been observed (for example after a pause).
     */
    @Test
    void aStallWithoutAStoreFailureClosesNewApplicationTurns() {
        try (var f = new Fixture(false)) {
            var execution = f.runtime.execution(() -> true, () -> {});
            execution.ready().toCompletableFuture().join();
            f.now.addAndGet(ZLinkTimerAdmissionTestRuntime.STALL.toNanos() - 1);
            execution.check(true);
            f.now.incrementAndGet();
            var closed = assertThrows(ZLinkFrameworkException.class, () -> execution.check(true));
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, closed.kind());
            assertTrue(ZLinkLocationRuntime.isExecutionPaused(closed));
        }
    }

    /** §5.1: work for a discarded incarnation ends with {@code NOT_FOUND}. */
    private static void assertNotFound(Executable work) {
        Throwable failure = assertThrows(RuntimeException.class, work);
        while (failure instanceof CompletionException && failure.getCause() != null)
            failure = failure.getCause();
        assertEquals(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                assertInstanceOf(ZLinkFrameworkException.class, failure).kind());
    }

    private static ZLinkSerialExecutionQueue spotQueue() {
        return new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
    }

    private static CompletableFuture<Void> turn(
            ZLinkSerialExecutionQueue queue, AtomicInteger calls) {
        return queue.enqueue(
                        () -> {
                            calls.incrementAndGet();
                            return CompletableFuture.<Void>completedFuture(null);
                        },
                        null)
                .toCompletableFuture();
    }

    private static CompletableFuture<Void> heldTurn(
            ZLinkSerialExecutionQueue queue, CompletableFuture<Void> release) {
        var entered = new CompletableFuture<Void>();
        var turn =
                queue.enqueue(
                        () -> {
                            entered.complete(null);
                            return release;
                        },
                        null);
        entered.join();
        return turn.toCompletableFuture();
    }

    private static void bind(
            ZLinkLocationRuntime runtime,
            ZLinkSerialExecutionQueue queue,
            BooleanSupplier steady,
            Runnable cleanup) {
        var execution = objectExecution(runtime, steady, cleanup);
        execution.ready().toCompletableFuture().join();
        ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
    }

    /** An object that this host created. It ends with the lease, unlike an Entry Spot. */
    public static ZLinkLocationRuntime.Execution objectExecution(
            ZLinkLocationRuntime runtime, BooleanSupplier steady, Runnable cleanup) {
        return runtime.executionAsync(
                () -> null,
                steady,
                () -> false,
                () -> null,
                () -> {
                    cleanup.run();
                    return CompletableFuture.completedFuture(null);
                });
    }

    private static void discard(ZLinkSerialExecutionQueue queue) {
        queue.discardApplications().toCompletableFuture().join();
    }

    public static final class Fixture implements AutoCloseable {
        public final AtomicLong now = new AtomicLong(100);
        final LeaseStore store;
        public final ZLinkLocationRuntime runtime;

        public Fixture(boolean provider) {
            var clock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
            ZLinkLocationRepository backing =
                    provider
                            ? new ZLinkProviderLocationRepository(
                                    systems.zlink.framework.locations
                                            .ZLinkInMemoryLocationStoreTestAccess.create(clock))
                            : new ZLinkInMemoryLocationRepository(clock);
            store = new LeaseStore(backing);
            runtime =
                    new ZLinkLocationRuntime(
                            ZLinkRegisteredLocationStores.fromUnified(store),
                            "outage-owner",
                            TTL,
                            ZLinkTimerAdmissionTestRuntime.RENEW_INTERVAL,
                            ZLinkTimerAdmissionTestRuntime.RENEW_TIMEOUT,
                            now::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
        }

        public void failRenewal() {
            store.response =
                    CompletableFuture.failedFuture(
                            new IllegalStateException("provider unavailable"));
            assertFalse(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
        }

        /** The Store answers again, and one renewal applies. */
        public void recover() {
            store.response = null;
            assertTrue(runtime.renewOwnerLeaseOnce().toCompletableFuture().join());
        }

        /** Closes the host until the next renewal (§5.1 rule 4). Its objects stay. */
        public void stall() {
            ZLinkTimerAdmissionTestRuntime.stall(runtime, now);
        }

        /** The Store refuses the lease, so this host claims another one (§5.1 rule 1). */
        public void replaceLease() {
            store.inner
                    .releaseOwnerLease(runtime.descriptorPublicationOwnerToken())
                    .toCompletableFuture()
                    .join();
            recover();
        }

        /** §5.1 rule 3: this host stayed closed alone long enough, but nothing judged it yet. */
        public void leaveTheEndOfTheRightToTheNextCheck() {
            now.addAndGet(TTL.plusSeconds(30).toNanos());
            assertFalse(runtime.isOwnerAdmissionOpen());
            now.addAndGet(Duration.ofSeconds(15).toNanos());
        }

        public void close() {
            runtime.close();
        }
    }

    private static final class LeaseStore extends ZLinkLocationStoreTestAdapter {
        final ZLinkLocationRepository inner;
        CompletionStage<ZLinkOwnerLeaseRenewResult> response;
        CompletionStage<ZLinkOwnerLeaseReadResult> readResponse;
        CompletionStage<ZLinkOwnerLeaseClaimResult> claimResponse;
        boolean synchronousReadFailure;
        boolean synchronousRenewFailure;

        LeaseStore(ZLinkLocationRepository inner) {
            this.inner = inner;
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                String owner, Duration ttl) {
            return claimResponse == null ? inner.claimOwnerLease(owner, ttl) : claimResponse;
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String owner) {
            if (synchronousReadFailure)
                throw new IllegalStateException("provider read failed synchronously");
            return readResponse == null ? inner.readOwnerLease(owner) : readResponse;
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                ZLinkLocationOwnerToken token, Duration ttl) {
            if (synchronousRenewFailure)
                throw new IllegalStateException("provider renew failed synchronously");
            return response == null ? inner.renewOwnerLease(token, ttl) : response;
        }

        @Override
        public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken token) {
            return inner.removeAllByOwner(token);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                ZLinkLocationOwnerToken token) {
            return inner.releaseOwnerLease(token);
        }
    }
}
