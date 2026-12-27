package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime.RelocationBlockedException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** Host relocation §4 and §7: the check follows the workload and ends with its inventory. */
final class ZLinkRelocationPreflightTest {
    private final Host host = new Host();
    private final CompletableFuture<Void> cancellation = new CompletableFuture<>();

    @Test
    void openAndClosedRoundsFollowTheInventory() {
        host.units.addAll(List.of("a", "b"));
        host.onCheck =
                unit -> {
                    if (!host.closed && unit.equals("a")) host.units.add("late");
                };

        assertEquals(List.of("a", "b", "late"), run().join());
        assertEquals(
                List.of("target", "check:a", "check:b", "check:late", "close", "target"),
                host.events);
    }

    @Test
    void unitThatEndsDuringItsCheckIsNotAFailure() {
        host.units.addAll(List.of("a", "b"));
        host.onCheck =
                unit -> {
                    if (unit.equals("a")) {
                        host.units.remove("a");
                        throw new IllegalStateException("not active locally");
                    }
                };

        assertEquals(List.of("b"), run().join());
        assertEquals(List.of("target", "check:a", "check:b", "close", "target"), host.events);
    }

    @Test
    void checkedUnitThatEndsIsNotListed() {
        host.units.addAll(List.of("a", "b"));
        host.onCheck =
                unit -> {
                    if (unit.equals("b")) host.units.remove("a");
                };

        assertEquals(List.of("b"), run().join());
    }

    @Test
    void failureOfAPresentUnitEndsTheCheckWhilePlacementStaysOpen() {
        host.units.addAll(List.of("a", "b", "c"));
        var failure = new IllegalStateException("no target");
        host.onCheck =
                unit -> {
                    // The unit after the failed one ends, which says nothing about the failure.
                    host.units.remove("c");
                    if (unit.equals("b")) throw failure;
                };

        assertSame(failure, failureOf(run()));
        assertEquals(List.of("target", "check:a", "check:b"), host.events);
    }

    @Test
    void changedUnitIsCheckedAgain() {
        host.units.addAll(List.of("room[]", "actor"));
        host.onCheck =
                unit -> {
                    if (unit.equals("actor")) {
                        host.units.clear();
                        host.units.add("room[actor]");
                    }
                };

        assertEquals(List.of("room[actor]"), run().join());
        assertEquals(
                List.of(
                        "target",
                        "check:room[]",
                        "check:actor",
                        "check:room[actor]",
                        "close",
                        "target"),
                host.events);
    }

    @Test
    void workThatKeepsArrivingClosesPlacementAndEnds() {
        host.units.add("unit-0");
        host.onCheck =
                unit -> {
                    if (!host.closed) host.units.add("unit-" + host.units.size());
                };

        assertEquals(List.of("unit-0", "unit-1"), run().join());
        assertEquals(
                List.of("target", "check:unit-0", "close", "check:unit-1", "target"), host.events);
    }

    @Test
    void placementAcceptedBeforeTheCloseIsCheckedAndListed() {
        host.units.add("a");
        var accepted = host.accepted = new CompletableFuture<>();

        var inventory = run();
        assertEquals(List.of("target", "check:a", "close"), host.events);
        assertFalse(inventory.isDone(), "an accepted placement still runs");
        host.units.add("accepted");
        accepted.complete(null);

        assertEquals(List.of("a", "accepted"), inventory.join());
        assertEquals(
                List.of("target", "check:a", "close", "check:accepted", "target"), host.events);
    }

    @Test
    void unsettledUnitIsLeftForTheClosedRound() {
        host.units.add("a");
        host.unsettled.add("moving");
        host.onClose = () -> host.unsettled.replaceAll(unit -> "moved");

        assertEquals(List.of("a", "moved"), run().join());
        assertEquals(List.of("target", "check:a", "close", "check:moved", "target"), host.events);
    }

    @Test
    void unitThatEndsAfterTheCloseIsNotAFailure() {
        host.unsettled.addAll(List.of("a", "b"));
        host.onCheck =
                unit -> {
                    if (unit.equals("a")) {
                        host.unsettled.remove("a");
                        throw new IllegalStateException("not active locally");
                    }
                };

        assertEquals(List.of("b"), run().join());
        assertEquals(List.of("close", "target", "check:a", "check:b", "target"), host.events);
    }

    @Test
    void unitThatCannotMoveEndsTheCheckAfterTheClose() {
        host.unsettled.add("a");
        var failure = new IllegalStateException("no target");
        host.onCheck =
                unit -> {
                    throw failure;
                };

        assertSame(failure, failureOf(run()));
    }

    @Test
    void hostWithoutUnitsNeedsNoTarget() {
        assertEquals(List.of(), run().join());
        assertEquals(List.of("close"), host.events);
    }

    @Test
    void inFlightPlacementChecksTargetBeforeClosingPlacement() {
        host.inFlightPlacement = true;
        host.onClose = () -> host.units.add("created");

        assertEquals(List.of("created"), run().join());
        assertEquals(List.of("target", "close", "check:created", "target"), host.events);
    }

    @Test
    void inFlightPlacementWithoutTargetLeavesPlacementOpen() {
        host.inFlightPlacement = true;
        var unavailable =
                new RelocationBlockedException(
                        ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE, "no target");

        var stage =
                new ZLinkRelocationPreflight<>(
                                host,
                                units -> {
                                    host.events.add("target");
                                    return CompletableFuture.failedFuture(unavailable);
                                },
                                host::check,
                                cancellation,
                                Runnable::run)
                        .run()
                        .toCompletableFuture();

        assertSame(unavailable, failureOf(stage));
        assertFalse(host.closed);
        assertEquals(List.of("target"), host.events);
    }

    @Test
    void unitSettlingBetweenReadAndInFlightCheckStillChecksTargetFirst() {
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var settlingHost =
                new ZLinkRelocationPreflight.Workload<String>() {
                    final List<String> events = new ArrayList<>();

                    @Override
                    public List<String> read(boolean settledOnly) {
                        return reads.getAndIncrement() == 0 ? List.of() : List.of("settled");
                    }

                    @Override
                    public void closePlacement() {
                        events.add("close");
                    }

                    @Override
                    public CompletionStage<Void> awaitAccepted() {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public boolean hasInFlightPlacement() {
                        return false;
                    }
                };

        var result =
                new ZLinkRelocationPreflight<>(
                                settlingHost,
                                units -> {
                                    settlingHost.events.add("target");
                                    return CompletableFuture.completedFuture(null);
                                },
                                unit -> {
                                    settlingHost.events.add("check:" + unit);
                                    return CompletableFuture.completedFuture(null);
                                },
                                cancellation,
                                Runnable::run)
                        .run()
                        .toCompletableFuture()
                        .join();

        assertEquals(List.of("settled"), result);
        assertEquals(List.of("target", "close", "check:settled", "target"), settlingHost.events);
    }

    @Test
    void closedRoundSkipsClosingUnitStillListedAfterAuthorityRecheck() {
        host.units.addAll(List.of("closing", "ready"));
        var checks = new HashMap<String, Runnable>();
        var confirmed = new ArrayList<String>();
        // The local owner missed the CAS reply and its first read. Cleanup has since finished.
        ZLinkAuthorityReadResult removed = new ZLinkAuthorityMissing(Instant.EPOCH);
        var read = CompletableFuture.completedFuture(removed);
        var sealed = new IllegalStateException("sealed by Close");
        var inventory =
                new ZLinkRelocationPreflight<>(
                                host,
                                units -> {
                                    ZLinkRelocationPreflight.targetChecks(units, checks)
                                            .forEach(Runnable::run);
                                    return CompletableFuture.completedFuture(null);
                                },
                                unit -> {
                                    if (unit.equals("ready")) {
                                        checks.put(unit, () -> confirmed.add(unit));
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    return ZLinkRelocationClosingRace.settle(
                                                    () -> null,
                                                    () -> read,
                                                    current -> current == removed,
                                                    () -> false,
                                                    () -> CompletableFuture.failedFuture(sealed))
                                            .thenAccept(result -> assertTrue(result.isEmpty()));
                                },
                                cancellation,
                                Runnable::run)
                        .run()
                        .toCompletableFuture()
                        .join();

        assertEquals(List.of("closing", "ready"), inventory);
        assertEquals(List.of("ready"), confirmed);
    }

    @Test
    void closedRoundRechecksTargetWhenPreviouslyPassedUnitRemains() {
        host.units.add("existing");
        var accepted = host.accepted = new CompletableFuture<>();
        var unavailable =
                new RelocationBlockedException(
                        ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE, "target gone");
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var stage =
                new ZLinkRelocationPreflight<>(
                                host,
                                units -> {
                                    host.events.add("target");
                                    return checks.getAndIncrement() == 0
                                            ? CompletableFuture.completedFuture(null)
                                            : CompletableFuture.failedFuture(unavailable);
                                },
                                host::check,
                                cancellation,
                                Runnable::run)
                        .run()
                        .toCompletableFuture();

        assertEquals(List.of("target", "check:existing", "close"), host.events);
        assertFalse(stage.isDone());
        accepted.complete(null);

        assertSame(unavailable, failureOf(stage));
        assertEquals(List.of("target", "check:existing", "close", "target"), host.events);
    }

    @Test
    void closedRoundWithoutRemainingUnitsSkipsTargetRecheck() {
        host.units.add("existing");
        var accepted = host.accepted = new CompletableFuture<>();
        var stage = run();

        assertEquals(List.of("target", "check:existing", "close"), host.events);
        host.units.clear();
        accepted.complete(null);

        assertEquals(List.of(), stage.join());
        assertEquals(List.of("target", "check:existing", "close"), host.events);
    }

    @Test
    void shutdownAndDeadlineEndTheWaitWithTheirReason() {
        host.accepted = new CompletableFuture<>();
        var stopped = run();
        cancellation.complete(null);
        assertEquals(
                ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED,
                assertInstanceOf(RelocationBlockedException.class, failureOf(stopped)).reason());

        var timeout = new TimeoutException("deadline");
        var expired = new CompletableFuture<Void>();
        var late = run(expired);
        assertFalse(late.isDone());
        expired.completeExceptionally(timeout);
        assertSame(timeout, failureOf(late));
        host.accepted.complete(null);
        assertTrue(host.checked().isEmpty());
    }

    @Test
    void finalSnapshotCoversEachRemainingUnitWithoutRepeatingItsCheck() {
        for (int count : List.of(1, 10)) {
            var source = new Host();
            for (int i = 0; i < count; i++) source.units.add("actor-" + i);
            var snapshots = new ArrayList<List<String>>();
            var inventory =
                    new ZLinkRelocationPreflight<>(
                                    source,
                                    units -> {
                                        if (source.closed) snapshots.add(units);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    source::check,
                                    cancellation,
                                    Runnable::run)
                            .run()
                            .toCompletableFuture()
                            .join();

            assertEquals(count, source.checked().size());
            assertEquals(List.of(source.units), snapshots);
            assertEquals(source.units, inventory);
        }
    }

    private CompletableFuture<List<String>> run() {
        return run(cancellation);
    }

    private CompletableFuture<List<String>> run(CompletableFuture<Void> cancellationSignal) {
        return new ZLinkRelocationPreflight<>(
                        host,
                        units -> {
                            host.events.add("target");
                            return CompletableFuture.completedFuture(null);
                        },
                        host::check,
                        cancellationSignal,
                        Runnable::run)
                .run()
                .toCompletableFuture();
    }

    private static Throwable failureOf(CompletableFuture<?> stage) {
        assertTrue(stage.isDone());
        Throwable failure = assertThrows(CompletionException.class, stage::join);
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure;
    }

    private static final class Host implements ZLinkRelocationPreflight.Workload<String> {
        final List<String> units = new ArrayList<>();
        final List<String> unsettled = new ArrayList<>();
        final List<String> events = new ArrayList<>();
        CompletableFuture<Void> accepted = CompletableFuture.completedFuture(null);
        Consumer<String> onCheck = unit -> {};
        Runnable onClose = () -> {};
        boolean inFlightPlacement;
        boolean closed;

        CompletionStage<Void> check(String unit) {
            events.add("check:" + unit);
            onCheck.accept(unit);
            return CompletableFuture.completedFuture(null);
        }

        List<String> checked() {
            return events.stream().filter(event -> event.startsWith("check:")).toList();
        }

        @Override
        public List<String> read(boolean settledOnly) {
            var read = new ArrayList<>(units);
            if (!settledOnly) read.addAll(unsettled);
            return read;
        }

        @Override
        public void closePlacement() {
            closed = true;
            events.add("close");
            onClose.run();
        }

        @Override
        public CompletionStage<Void> awaitAccepted() {
            return accepted;
        }

        @Override
        public boolean hasInFlightPlacement() {
            return inFlightPlacement;
        }
    }
}
