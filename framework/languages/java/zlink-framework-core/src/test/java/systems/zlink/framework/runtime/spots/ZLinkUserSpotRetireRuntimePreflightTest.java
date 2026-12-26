package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

final class ZLinkUserSpotRetireRuntimePreflightTest {
    @Test
    void deadlineFailureRemainsFailureWhileShutdownStopsBeforeNextUnit() {
        var plan =
                new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                        List.of(), List.of(), List.of("spot-a"));
        var timeout = new java.util.concurrent.TimeoutException("original deadline");
        var starts = new AtomicInteger();
        var failed =
                executePlan(
                        plan,
                        ignored -> CompletableFuture.completedFuture(null),
                        ignored -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        ignored -> {
                            starts.incrementAndGet();
                            return CompletableFuture.failedFuture(timeout);
                        },
                        ignored -> CompletableFuture.completedFuture(null));
        var failure =
                assertThrows(CompletionException.class, () -> failed.toCompletableFuture().join());
        org.junit.jupiter.api.Assertions.assertSame(timeout, failure.getCause());
        assertEquals(1, starts.get());
        // spec/server/05-location-relocation/05-host-relocation-flow.ko.md:763:
        // Shutdown ends the relocation waiter as Blocked/ShutdownRequested.
        var shutdown =
                executePlan(
                                plan,
                                ignored -> CompletableFuture.completedFuture(null),
                                ignored -> CompletableFuture.completedFuture(null),
                                () -> {},
                                () -> true,
                                ignored -> {
                                    starts.incrementAndGet();
                                    return CompletableFuture.completedFuture(null);
                                },
                                ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture();
        var shutdownFailure = assertThrows(CompletionException.class, shutdown::join);
        var blocked =
                org.junit.jupiter.api.Assertions.assertInstanceOf(
                        ZLinkUserSpotRetireRuntime.RelocationBlockedException.class,
                        shutdownFailure.getCause());
        assertEquals(ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED, blocked.reason());
        assertEquals(1, starts.get());
    }

    @Test
    void laterTargetFailurePreventsEveryRelocationUnitFromStarting() {
        var events = new ArrayList<String>();
        var stateTransitions = new AtomicInteger();
        var relocationStarts = new AtomicInteger();
        var plan =
                new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                        List.of(), List.of("actor-c"), List.of("spot-a", "spot-b"));

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                executePlan(
                                                plan,
                                                spotId -> {
                                                    events.add("preflight:" + spotId);
                                                    return spotId.equals("spot-b")
                                                            ? CompletableFuture.failedFuture(
                                                                    new ZLinkUserSpotRetireRuntime
                                                                            .RelocationBlockedException(
                                                                            ZLinkFrameworkRelocationReason
                                                                                    .TARGET_UNAVAILABLE,
                                                                            "no target"))
                                                            : CompletableFuture.completedFuture(
                                                                    null);
                                                },
                                                actorId -> {
                                                    events.add("preflight:" + actorId);
                                                    return CompletableFuture.completedFuture(null);
                                                },
                                                stateTransitions::incrementAndGet,
                                                () -> false,
                                                spotId -> {
                                                    relocationStarts.incrementAndGet();
                                                    return CompletableFuture.completedFuture(null);
                                                },
                                                actorId -> {
                                                    relocationStarts.incrementAndGet();
                                                    return CompletableFuture.completedFuture(null);
                                                })
                                        .toCompletableFuture()
                                        .join());

        assertEquals(
                ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE,
                ((ZLinkUserSpotRetireRuntime.RelocationBlockedException) failure.getCause())
                        .reason());
        assertEquals(List.of("preflight:spot-a", "preflight:spot-b"), events);
        assertEquals(0, stateTransitions.get());
        assertEquals(0, relocationStarts.get());
    }

    @Test
    void allUnitsPassPreflightBeforeHostStateOrRelocationChanges() {
        var events = new ArrayList<String>();
        var plan =
                new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                        List.of(), List.of("actor-c"), List.of("spot-a", "spot-b"));

        executePlan(
                        plan,
                        spotId -> {
                            events.add("preflight:" + spotId);
                            return CompletableFuture.completedFuture(null);
                        },
                        actorId -> {
                            events.add("preflight:" + actorId);
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> events.add("host-state"),
                        () -> false,
                        spotId -> {
                            events.add("relocate:" + spotId);
                            return CompletableFuture.completedFuture(null);
                        },
                        actorId -> {
                            events.add("relocate:" + actorId);
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .join();

        assertEquals(
                List.of(
                        "preflight:spot-a",
                        "preflight:spot-b",
                        "preflight:actor-c",
                        "preflight:spot-a",
                        "preflight:spot-b",
                        "preflight:actor-c",
                        "host-state",
                        "relocate:actor-c",
                        "relocate:spot-a",
                        "relocate:spot-b"),
                events);
    }

    @Test
    void relocationWaitsForAwaitedHostAdmissionPublication() {
        var events = new ArrayList<String>();
        var publication = new CompletableFuture<Void>();
        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of(), List.of("spot-a")),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {
                            events.add("publication-started");
                            return publication;
                        },
                        () -> false,
                        spotId -> {
                            events.add("relocation-started");
                            return CompletableFuture.completedFuture(null);
                        },
                        actorId -> CompletableFuture.completedFuture(null));

        assertEquals(List.of("publication-started"), events);
        assertEquals(false, completion.toCompletableFuture().isDone());

        publication.complete(null);
        completion.toCompletableFuture().join();
        assertEquals(List.of("publication-started", "relocation-started"), events);
    }

    @Test
    void spotWidePrepareStartsAfterEntryActorBatchCompletes() {
        var actorTerminal = new CompletableFuture<Void>();
        var prepareStarts = new AtomicInteger();
        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of("entry-actor"), List.of("spot-wide")),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        spotId -> {
                            prepareStarts.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        actorId -> actorTerminal);

        assertEquals(0, prepareStarts.get(), "SpotWide PREPARE before Entry Actor terminal");
        assertEquals(false, completion.toCompletableFuture().isDone());

        actorTerminal.complete(null);
        completion.toCompletableFuture().join();

        assertEquals(1, prepareStarts.get(), "SpotWide PREPARE after Entry Actor terminal");
    }

    @Test
    void entryActorRejectionPreventsSpotWidePrepareWhileStartedActorsSettle() {
        var rejected = new CompletableFuture<Void>();
        var settling = new CompletableFuture<Void>();
        var startedActors = new ArrayList<String>();
        var prepareStarts = new AtomicInteger();
        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of("entry-a", "entry-b"), List.of("spot-wide")),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        spotId -> {
                            prepareStarts.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        actorId -> {
                            startedActors.add(actorId);
                            return actorId.equals("entry-a") ? rejected : settling;
                        });

        assertEquals(List.of("entry-a", "entry-b"), startedActors);
        rejected.completeExceptionally(new IllegalStateException("Entry Actor PREPARE rejected"));
        assertEquals(false, completion.toCompletableFuture().isDone());
        int preparesDuringSettlement = prepareStarts.get();

        settling.complete(null);
        var failure =
                assertThrows(
                        CompletionException.class, () -> completion.toCompletableFuture().join());
        var split =
                assertInstanceOf(
                        ZLinkUserSpotRetireRuntime.RelocationAuthorityErrorException.class,
                        failure.getCause());
        assertEquals("Entry Actor PREPARE rejected", split.getCause().getMessage());
        assertEquals(0, preparesDuringSettlement, "SpotWide PREPARE during Batch 2 settlement");
        assertEquals(0, prepareStarts.get(), "SpotWide PREPARE after Batch 2 rejection");
    }

    @Test
    void spotWideFailurePreservesEntryActorCommitInHostOutcome() {
        var rejected = new IllegalStateException("SpotWide PREPARE rejected");
        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of("entry-actor"), List.of("spot-wide")),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        spotId -> CompletableFuture.failedFuture(rejected),
                        actorId -> CompletableFuture.completedFuture(null));

        var failure =
                assertThrows(
                        CompletionException.class, () -> completion.toCompletableFuture().join());
        var split =
                assertInstanceOf(
                        ZLinkUserSpotRetireRuntime.RelocationAuthorityErrorException.class,
                        failure.getCause());
        org.junit.jupiter.api.Assertions.assertSame(rejected, split.getCause());
    }

    @Test
    void readyUnitsRelocateWithoutWaitingForAnEarlierUnitToFinish() {
        var first = new CompletableFuture<Void>();
        var events = new ArrayList<String>();
        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of(), List.of("spot-a", "spot-b", "spot-c")),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        spotId -> {
                            events.add("start:" + spotId);
                            return spotId.equals("spot-a")
                                    ? first
                                    : CompletableFuture.completedFuture(null);
                        },
                        actorId -> CompletableFuture.completedFuture(null));

        assertEquals(List.of("start:spot-a", "start:spot-b", "start:spot-c"), events);
        assertEquals(false, completion.toCompletableFuture().isDone());

        first.complete(null);
        completion.toCompletableFuture().join();
    }

    // Relocation has no separate unit-concurrency correctness bound.
    @Test
    void executePlanStartsEveryUnitWithoutASecondConcurrencyBound() {
        var held = new ArrayList<CompletableFuture<Void>>();
        var started = new ArrayList<String>();
        var spotIds = new ArrayList<String>();
        for (int index = 0; index < 64; index++) {
            spotIds.add("waiting-" + index);
        }
        spotIds.add("ready");

        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of(), List.copyOf(spotIds)),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        spotId -> {
                            started.add(spotId);
                            if (spotId.equals("ready")) {
                                return CompletableFuture.completedFuture(null);
                            }
                            var turnBoundary = new CompletableFuture<Void>();
                            held.add(turnBoundary);
                            return turnBoundary;
                        },
                        actorId -> CompletableFuture.completedFuture(null));

        assertEquals(
                spotIds.size(),
                started.size(),
                "every unit must reach its own admission point; " + "started=" + started);
        assertEquals(false, completion.toCompletableFuture().isDone());

        held.forEach(turnBoundary -> turnBoundary.complete(null));
        completion.toCompletableFuture().join();
    }

    //  A unit that fails does not strand the others. Every unit still reaches a
    //  terminal state and the first failure is the reported one.
    @Test
    void executePlanReportsTheFirstFailureAfterEveryUnitSettles() {
        var second = new CompletableFuture<Void>();
        var settled = new ArrayList<String>();

        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of(), List.of("spot-a", "spot-b")),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        spotId -> {
                            settled.add(spotId);
                            return spotId.equals("spot-a")
                                    ? CompletableFuture.failedFuture(
                                            new IllegalStateException("first"))
                                    : second;
                        },
                        actorId -> CompletableFuture.completedFuture(null));

        assertEquals(List.of("spot-a", "spot-b"), settled);
        assertEquals(false, completion.toCompletableFuture().isDone());

        second.complete(null);
        var failure =
                assertThrows(
                        CompletionException.class, () -> completion.toCompletableFuture().join());
        //  spot-b completed (target commit confirmed) while spot-a stayed on the source:
        //  authority is split across source and target, so the host enters Error with
        //  Blocked/RelocationFailed (spec 30 §13); the first unit failure is the cause.
        var split =
                assertInstanceOf(
                        ZLinkUserSpotRetireRuntime.RelocationAuthorityErrorException.class,
                        failure.getCause());
        assertEquals("first", split.getCause().getMessage());
    }

    @Test
    void executePlanKeepsTheFirstFailureWhenNoUnitCommitted() {
        var completion =
                executePlan(
                        new ZLinkUserSpotRetireRuntime.RelocationPlan<>(
                                List.of(), List.of(), List.of("spot-a", "spot-b")),
                        spotId -> CompletableFuture.completedFuture(null),
                        actorId -> CompletableFuture.completedFuture(null),
                        () -> {},
                        () -> false,
                        spotId ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                spotId.equals("spot-a") ? "first" : "second")),
                        actorId -> CompletableFuture.completedFuture(null));

        var failure =
                assertThrows(
                        CompletionException.class, () -> completion.toCompletableFuture().join());
        assertEquals("first", failure.getCause().getMessage());
    }

    private static CompletionStage<Void> executePlan(
            ZLinkUserSpotRetireRuntime.RelocationPlan<String> plan,
            Function<String, CompletionStage<Void>> spotPreflight,
            Function<String, CompletionStage<Void>> actorPreflight,
            Runnable onPreflightPassed,
            BooleanSupplier stopBeforeNextUnit,
            Function<String, CompletionStage<Void>> spotRelocation,
            Function<String, CompletionStage<Void>> actorRelocation) {
        return executePlan(
                plan,
                spotPreflight,
                actorPreflight,
                () -> {
                    onPreflightPassed.run();
                    return CompletableFuture.completedFuture(null);
                },
                stopBeforeNextUnit,
                spotRelocation,
                actorRelocation);
    }

    /** Runs a workload that does not change through the preflight and then through its batches. */
    private static CompletionStage<Void> executePlan(
            ZLinkUserSpotRetireRuntime.RelocationPlan<String> plan,
            Function<String, CompletionStage<Void>> spotPreflight,
            Function<String, CompletionStage<Void>> actorPreflight,
            Supplier<CompletionStage<Void>> onPreflightPassed,
            BooleanSupplier stopBeforeNextUnit,
            Function<String, CompletionStage<Void>> spotRelocation,
            Function<String, CompletionStage<Void>> actorRelocation) {
        var units = new ArrayList<>(plan.shellSpotIds());
        units.addAll(plan.aggregateSpotIds());
        units.addAll(plan.actorIds());
        var workload =
                new ZLinkRelocationPreflight.Workload<String>() {
                    @Override
                    public List<String> read(boolean settledOnly) {
                        return units;
                    }

                    @Override
                    public void closePlacement() {}

                    @Override
                    public CompletionStage<Void> awaitAccepted() {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public boolean hasInFlightPlacement() {
                        return false;
                    }
                };
        // The caller's thread runs the whole plan, so the tests read its order without waiting.
        return new ZLinkRelocationPreflight<>(
                        workload,
                        () -> CompletableFuture.completedFuture(null),
                        unit ->
                                plan.actorIds().contains(unit)
                                        ? actorPreflight.apply(unit)
                                        : spotPreflight.apply(unit),
                        new CompletableFuture<>(),
                        Runnable::run)
                .run()
                .thenCompose(ignored -> onPreflightPassed.get())
                .thenCompose(
                        ignored ->
                                ZLinkUserSpotRetireRuntime.executePlan(
                                        plan,
                                        stopBeforeNextUnit,
                                        id -> spotRelocation.apply(id).thenApply(done -> true),
                                        id -> actorRelocation.apply(id).thenApply(done -> true),
                                        () -> CompletableFuture.completedFuture(null)));
    }
}
