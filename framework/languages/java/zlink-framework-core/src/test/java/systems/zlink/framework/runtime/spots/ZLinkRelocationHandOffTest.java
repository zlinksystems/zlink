package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

final class ZLinkRelocationHandOffTest {
    @Test
    void sourcePreserveSettlesRetainedWorkWhileRelayAdmissionIsPending() {
        var relayAdmission = new CompletableFuture<Void>();
        var settleCalls = new AtomicInteger();
        var result =
                run(
                        client(settleCalls),
                        request(),
                        () -> relayAdmission,
                        Duration.ofSeconds(1),
                        Instant.now());

        assertEquals(1, settleCalls.get());
        assertEquals(
                ZLinkRelocationTransitionClient.Settlement.SOURCE_PRESERVED,
                result.toCompletableFuture().getNow(null));
        assertTrue(relayAdmission.isCancelled());
    }

    @Test
    void sourcePreserveSettlesRetainedWorkWhenRelayAdmissionThrows() {
        var settleCalls = new AtomicInteger();
        var result =
                run(
                        client(settleCalls),
                        request(),
                        () -> {
                            throw new IllegalStateException("relay admission rejected");
                        },
                        Duration.ofSeconds(1),
                        Instant.now());

        assertEquals(1, settleCalls.get());
        assertEquals(
                ZLinkRelocationTransitionClient.Settlement.SOURCE_PRESERVED,
                result.toCompletableFuture().getNow(null));
    }

    @Test
    void sourcePreserveCarriesRecordedPreReadyFailureKindAcrossDeadline() {
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                runPreserveFailureKind(
                        ZLinkRelocationTransitionClient.Preparation.UNKNOWN_UNAVAILABLE));
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                runPreserveFailureKind(ZLinkRelocationTransitionClient.Preparation.UNKNOWN));
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                runPreserveFailureKind(ZLinkRelocationTransitionClient.Preparation.READY));
    }

    private static systems.zlink.framework.errors.ZLinkFrameworkErrorKind runPreserveFailureKind(
            ZLinkRelocationTransitionClient.Preparation preparation) {
        var observed =
                new java.util.concurrent.atomic.AtomicReference<
                        ZLinkRelocationTransitionClient.AuthoritySettlement>();
        var req = request();
        ZLinkRelocationHandOff.run(
                        clientWithPreparation(preparation),
                        req,
                        settlement -> CompletableFuture.completedFuture(null),
                        Duration.ofSeconds(1),
                        Instant.EPOCH,
                        new ZLinkRelocationMetricOperation(req, System.nanoTime()),
                        null,
                        null,
                        () -> CompletableFuture.completedFuture(null),
                        () -> CompletableFuture.completedFuture(null),
                        (restore, cause) -> CompletableFuture.failedFuture(cause),
                        () -> CompletableFuture.completedFuture(null),
                        settlement -> {
                            observed.set(settlement);
                            return CompletableFuture.completedFuture(null);
                        },
                        settled -> settled)
                .toCompletableFuture()
                .join();
        return observed.get().preserveFailureKind();
    }

    private static ZLinkRelocationTransitionClient clientWithPreparation(
            ZLinkRelocationTransitionClient.Preparation preparation) {
        return new ZLinkRelocationTransitionClient() {
            @Override
            public CompletionStage<Void> stage(
                    RoutingId rid,
                    ZLinkSpotRetireControl.StageRequest value,
                    Duration timeout,
                    Instant deadline) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletionStage<Preparation> stageForHandoff(
                    RoutingId rid,
                    ZLinkSpotRetireControl.StageRequest value,
                    Duration timeout,
                    Instant deadline) {
                return CompletableFuture.completedFuture(preparation);
            }

            @Override
            public CompletionStage<Void> relay(
                    RoutingId rid,
                    ZLinkSpotRetireControl.Fence value,
                    WireRecord record,
                    Duration timeout) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletionStage<Void> publish(
                    RoutingId rid, ZLinkSpotRetireControl.Fence value, Duration timeout) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletionStage<Settlement> settle(
                    RoutingId rid, ZLinkSpotRetireControl.Fence value, Instant preserveAt) {
                return CompletableFuture.completedFuture(Settlement.SOURCE_PRESERVED);
            }

            @Override
            public CompletionStage<AuthoritySettlement> settleAuthority(
                    RoutingId rid,
                    ZLinkSpotRetireControl.Fence value,
                    Instant preserveAt,
                    java.util.function.Consumer<
                                    systems.zlink.framework.runtime.internal.relocation
                                            .ZLinkAuthorityUnsettledAtStopException>
                            onStopDeadline,
                    ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt,
                    boolean preserveImmediately) {
                return CompletableFuture.completedFuture(
                        new AuthoritySettlement(Settlement.SOURCE_PRESERVED, null));
            }

            @Override
            public CompletionStage<Void> abort(
                    RoutingId rid, ZLinkSpotRetireControl.Fence value, Duration timeout) {
                return CompletableFuture.completedFuture(null);
            }
        };
    }

    @Test
    void targetCommitOwnsTheCutoverSubmitTerminal() {
        var cutover = new CompletableFuture<Void>();
        var result =
                run(
                        client(
                                new AtomicInteger(),
                                ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                                cutover),
                        request(),
                        () -> CompletableFuture.completedFuture(null),
                        Duration.ofSeconds(1),
                        Instant.now());

        assertFalse(result.toCompletableFuture().isDone());
        cutover.complete(null);
        assertEquals(
                ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                result.toCompletableFuture().getNow(null));
    }

    @Test
    void sourcePreserveCancelsPendingCutoverSubmit() {
        var cutover = new CompletableFuture<Void>();
        var settlement = new CompletableFuture<ZLinkRelocationTransitionClient.Settlement>();
        var result =
                run(
                        client(new AtomicInteger(), settlement, cutover),
                        request(),
                        () -> CompletableFuture.completedFuture(null),
                        Duration.ofSeconds(1),
                        Instant.now());

        settlement.complete(ZLinkRelocationTransitionClient.Settlement.SOURCE_PRESERVED);
        assertEquals(
                ZLinkRelocationTransitionClient.Settlement.SOURCE_PRESERVED,
                result.toCompletableFuture().getNow(null));
        assertTrue(cutover.isCancelled());
    }

    @Test
    void recordsOneRelocationAndSourceLocalInterruptionAtCutoverTerminal() throws Exception {
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            var cutover = new CompletableFuture<Void>();
            var result =
                    run(
                            client(
                                    new AtomicInteger(),
                                    ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                                    cutover),
                            request(),
                            () -> CompletableFuture.completedFuture(null),
                            Duration.ofSeconds(1),
                            Instant.now());
            assertEquals(1, metrics.count("zlink.relocation.started"));
            assertEquals(0, metrics.count("zlink.relocation.completed"));
            assertEquals(0, metrics.count("zlink.relocation.interruption"));
            cutover.complete(null);
            assertEquals(
                    ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                    result.toCompletableFuture().join());
            assertEquals(
                    "completed", metrics.only("zlink.relocation.completed").tags().get("outcome"));
            assertEquals(1, metrics.count("zlink.relocation.duration"));
            assertEquals(1, metrics.count("zlink.relocation.bytes"));
            assertTrue(metrics.only("zlink.relocation.interruption").value() >= 0);
            metrics.assertContractLabels();
        }
    }

    @Test
    void cleanupFailureAfterConfirmedCommitCannotReplaceCompleted() throws Exception {
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            var result =
                    run(
                            client(
                                    new AtomicInteger(),
                                    ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                                    CompletableFuture.failedFuture(
                                            new IllegalStateException("cutover cleanup failed"))),
                            request(),
                            () -> CompletableFuture.completedFuture(null),
                            Duration.ofSeconds(1),
                            Instant.now());
            assertEquals(
                    ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                    result.toCompletableFuture().join());
            assertEquals(
                    "completed", metrics.only("zlink.relocation.completed").tags().get("outcome"));
            assertEquals(1, metrics.count("zlink.relocation.duration"));
        }
    }

    private static ZLinkSpotRetireControl.StageRequest request() {
        RoutingId source = RoutingId.from("source");
        RoutingId target = RoutingId.from("target");
        var fence = new ZLinkSpotRetireControl.Fence(UUID.randomUUID(), 1);
        return new ZLinkSpotRetireControl.StageRequest(
                fence,
                source,
                1,
                "source-owner",
                1,
                target,
                1,
                "target-owner",
                1,
                "mesh",
                "actor",
                "player",
                false,
                true,
                ZLinkRelocationStreamFixture.placeholder(),
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                "actor", 1, "actor", "player", true, 1, 1)));
    }

    /** Relocation §4.4, §9: before relay readiness a failure restores the source. */
    @Test
    void failureBeforeRelayReadinessAbortsTheTargetAndThenTheSource() {
        var failure = new IllegalStateException("target stage failed");
        var steps = new ArrayList<String>();
        var result =
                relocate(
                        client(
                                CompletableFuture.failedFuture(failure),
                                steps,
                                () -> new CompletableFuture<>()),
                        steps);

        assertSame(failure, failureOf(result));
        assertEquals(List.of("abort target", "abort source"), steps);
    }

    @Test
    void explicitFailureBeforeRelayReadinessResumesTheSource() {
        var failure = new IllegalStateException("target rejected relocation");
        var explicit = new ZLinkRelocationHandOff.ExplicitFailure(failure);
        var steps = new ArrayList<String>();
        var result =
                relocate(
                        client(
                                CompletableFuture.failedFuture(explicit),
                                steps,
                                () -> new CompletableFuture<>()),
                        steps);

        assertSame(failure, failureOf(result));
        assertEquals(List.of("resume source"), steps);
    }

    @Test
    void unansweredPrepareRequiresTheAbortedRecord() {
        var failure = new java.util.concurrent.TimeoutException("prepare reply deadline elapsed");
        var storeFailure = new IllegalStateException("store is unreachable");
        var steps = new ArrayList<String>();
        var result =
                relocate(
                        client(
                                CompletableFuture.failedFuture(failure),
                                steps,
                                () -> new CompletableFuture<>()),
                        steps,
                        () -> {
                            steps.add("abort record");
                            return CompletableFuture.failedFuture(storeFailure);
                        });

        assertSame(failure, failureOf(result));
        assertArrayEquals(new Throwable[] {storeFailure}, failure.getSuppressed());
        assertEquals(List.of("abort target", "abort record", "release source"), steps);
    }

    @Test
    void failedTargetAbortBeforeRelayReadinessReleasesTheSource() {
        var failure = new IllegalStateException("target stage failed");
        var abortFailure = new IllegalStateException("target abort transport closed");
        var steps = new ArrayList<String>();
        var result =
                relocate(
                        client(
                                CompletableFuture.failedFuture(failure),
                                steps,
                                () -> new CompletableFuture<>(),
                                CompletableFuture.completedFuture(null),
                                CompletableFuture.failedFuture(abortFailure)),
                        steps);

        assertSame(failure, failureOf(result));
        assertArrayEquals(new Throwable[] {abortFailure}, failure.getSuppressed());
        assertEquals(List.of("abort target", "release source"), steps);
    }

    @Test
    void failedExplicitResumeBeforeRelayReadinessReleasesTheSource() {
        var failure = new IllegalStateException("target rejected relocation");
        var explicit = new ZLinkRelocationHandOff.ExplicitFailure(failure);
        var resumeFailure = new IllegalStateException("source resume failed");
        var steps = new ArrayList<String>();
        var result =
                ZLinkRelocationHandOff.relocate(
                        client(
                                CompletableFuture.failedFuture(explicit),
                                steps,
                                () -> new CompletableFuture<>()),
                        request(),
                        ignored -> CompletableFuture.completedFuture(null),
                        Duration.ofSeconds(1),
                        Instant.now(),
                        new ZLinkRelocationMetricOperation(request(), 0L),
                        () -> step(steps, "abort source"),
                        () -> {
                            steps.add("resume source");
                            return CompletableFuture.failedFuture(resumeFailure);
                        },
                        () -> step(steps, "release source"),
                        settlement -> step(steps, settlement.outcome().name()));

        assertSame(failure, failureOf(result));
        assertArrayEquals(new Throwable[] {resumeFailure}, failure.getSuppressed());
        assertEquals(List.of("resume source", "release source"), steps);
    }

    @Test
    void runBeforeReadyAbortFailureReleasesTheSource() {
        var failure = new IllegalStateException("prepare failed");
        var abortFailure = new IllegalStateException("store deadline expired");
        var steps = new ArrayList<String>();
        var result =
                ZLinkRelocationHandOff.run(
                        client(
                                CompletableFuture.failedFuture(failure),
                                steps,
                                () -> new CompletableFuture<>()),
                        request(),
                        ignored -> CompletableFuture.completedFuture(null),
                        Duration.ofSeconds(1),
                        Instant.now(),
                        new ZLinkRelocationMetricOperation(request(), 0L),
                        null,
                        null,
                        () -> step(steps, "resume source"),
                        () -> {
                            steps.add("abort source");
                            return CompletableFuture.failedFuture(abortFailure);
                        },
                        (restore, cause) -> ZLinkRelocationHandOff.failAfter(restore.get(), cause),
                        () -> step(steps, "release source"),
                        settlement -> step(steps, settlement.outcome().name()),
                        settled -> settled);

        assertSame(failure, failureOf(result));
        assertArrayEquals(new Throwable[] {abortFailure}, failure.getSuppressed());
        assertEquals(List.of("abort source", "release source"), steps);
    }

    /** Relocation §4.4: after relay readiness only a decided authority reopens the source. */
    @Test
    void failedSettlementReleasesTheSourceWithoutAnAbort() {
        var failure = new IllegalStateException("source settlement failed");
        for (boolean thrown : new boolean[] {false, true}) {
            var steps = new ArrayList<String>();
            var result =
                    relocate(
                            client(
                                    CompletableFuture.completedFuture(null),
                                    steps,
                                    () -> {
                                        if (thrown) throw failure;
                                        return CompletableFuture.failedFuture(failure);
                                    }),
                            steps);

            assertSame(failure, failureOf(result));
            assertEquals(List.of("release source"), steps);
        }
    }

    @Test
    void decidedAuthorityIsAppliedOnce() {
        for (var settlement : ZLinkRelocationTransitionClient.Settlement.values()) {
            var steps = new ArrayList<String>();
            relocate(
                            client(
                                    CompletableFuture.completedFuture(null),
                                    steps,
                                    () -> CompletableFuture.completedFuture(settlement)),
                            steps)
                    .toCompletableFuture()
                    .join();

            assertEquals(List.of(settlement.name()), steps);
        }
    }

    private static CompletionStage<Void> relocate(
            ZLinkRelocationTransitionClient client, List<String> steps) {
        return relocate(client, steps, () -> step(steps, "abort source"));
    }

    private static CompletionStage<Void> relocate(
            ZLinkRelocationTransitionClient client,
            List<String> steps,
            Supplier<CompletionStage<Void>> abortSource) {
        return ZLinkRelocationHandOff.relocate(
                client,
                request(),
                ignored -> CompletableFuture.completedFuture(null),
                Duration.ofSeconds(1),
                Instant.now(),
                new ZLinkRelocationMetricOperation(request(), 0L),
                abortSource,
                () -> step(steps, "resume source"),
                () -> step(steps, "release source"),
                settlement -> step(steps, settlement.outcome().name()));
    }

    private static CompletionStage<Void> step(List<String> steps, String step) {
        steps.add(step);
        return CompletableFuture.completedFuture(null);
    }

    private static Throwable failureOf(CompletionStage<Void> result) {
        return assertThrows(CompletionException.class, () -> result.toCompletableFuture().join())
                .getCause();
    }

    private static CompletionStage<ZLinkRelocationTransitionClient.Settlement> run(
            ZLinkRelocationTransitionClient client,
            ZLinkSpotRetireControl.StageRequest request,
            Supplier<CompletionStage<Void>> relay,
            Duration timeout,
            Instant restoreDeadline) {
        var outcome =
                new java.util.concurrent.atomic.AtomicReference<
                        ZLinkRelocationTransitionClient.Settlement>();
        return ZLinkRelocationHandOff.run(
                client,
                request,
                ignored -> relay.get(),
                timeout,
                restoreDeadline,
                new ZLinkRelocationMetricOperation(request, System.nanoTime()),
                null,
                null,
                () -> CompletableFuture.completedFuture(null),
                () -> CompletableFuture.completedFuture(null),
                (restore, failure) -> ZLinkRelocationHandOff.failAfter(restore.get(), failure),
                () -> CompletableFuture.completedFuture(null),
                settlement -> {
                    outcome.set(settlement.outcome());
                    return CompletableFuture.completedFuture(null);
                },
                settled -> settled.thenApply(ignored -> outcome.get()));
    }

    private static ZLinkRelocationTransitionClient client(AtomicInteger settleCalls) {
        return client(
                settleCalls,
                ZLinkRelocationTransitionClient.Settlement.SOURCE_PRESERVED,
                CompletableFuture.completedFuture(null));
    }

    private static ZLinkRelocationTransitionClient client(
            AtomicInteger settleCalls,
            ZLinkRelocationTransitionClient.Settlement settlement,
            CompletionStage<Void> cutover) {
        return client(settleCalls, CompletableFuture.completedFuture(settlement), cutover);
    }

    private static ZLinkRelocationTransitionClient client(
            AtomicInteger settleCalls,
            CompletionStage<ZLinkRelocationTransitionClient.Settlement> settlement,
            CompletionStage<Void> cutover) {
        return client(settleCalls, () -> settlement, cutover);
    }

    private static ZLinkRelocationTransitionClient client(
            AtomicInteger settleCalls,
            Supplier<CompletionStage<ZLinkRelocationTransitionClient.Settlement>> settlement,
            CompletionStage<Void> cutover) {
        return client(
                CompletableFuture.completedFuture(null),
                new ArrayList<>(),
                () -> {
                    settleCalls.incrementAndGet();
                    return settlement.get();
                },
                cutover);
    }

    private static ZLinkRelocationTransitionClient client(
            CompletionStage<Void> stage,
            List<String> steps,
            Supplier<CompletionStage<ZLinkRelocationTransitionClient.Settlement>> settlement) {
        return client(stage, steps, settlement, CompletableFuture.completedFuture(null));
    }

    private static ZLinkRelocationTransitionClient client(
            CompletionStage<Void> stage,
            List<String> steps,
            Supplier<CompletionStage<ZLinkRelocationTransitionClient.Settlement>> settlement,
            CompletionStage<Void> cutover) {
        return client(stage, steps, settlement, cutover, CompletableFuture.completedFuture(null));
    }

    private static ZLinkRelocationTransitionClient client(
            CompletionStage<Void> stage,
            List<String> steps,
            Supplier<CompletionStage<ZLinkRelocationTransitionClient.Settlement>> settlement,
            CompletionStage<Void> cutover,
            CompletionStage<Void> abort) {
        return new ZLinkRelocationTransitionClient() {
            @Override
            public CompletionStage<Void> stage(
                    RoutingId rid,
                    ZLinkSpotRetireControl.StageRequest value,
                    Duration timeout,
                    java.time.Instant deadline) {
                return stage;
            }

            @Override
            public CompletionStage<Void> relay(
                    RoutingId rid,
                    ZLinkSpotRetireControl.Fence value,
                    WireRecord record,
                    Duration timeout) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletionStage<Void> publish(
                    RoutingId rid, ZLinkSpotRetireControl.Fence value, Duration timeout) {
                return cutover;
            }

            @Override
            public CompletionStage<Settlement> settle(
                    RoutingId rid, ZLinkSpotRetireControl.Fence value, Instant preserveAt) {
                return settlement.get();
            }

            @Override
            public CompletionStage<AuthoritySettlement> settleAuthority(
                    RoutingId rid,
                    ZLinkSpotRetireControl.Fence value,
                    Instant preserveAt,
                    java.util.function.Consumer<
                                    systems.zlink.framework.runtime.internal.relocation
                                            .ZLinkAuthorityUnsettledAtStopException>
                            onStopDeadline,
                    ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt,
                    boolean preserveImmediately) {
                return settlement
                        .get()
                        .thenApply(outcome -> new AuthoritySettlement(outcome, null));
            }

            @Override
            public CompletionStage<Void> abort(
                    RoutingId rid, ZLinkSpotRetireControl.Fence value, Duration timeout) {
                steps.add("abort target");
                return abort;
            }
        };
    }
}
