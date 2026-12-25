package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime.RelocationBlockedException;

import java.util.ArrayList;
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
    void unitThatAppearsDuringTheCheckIsCheckedOnceAndListed() {
        host.units.addAll(List.of("a", "b"));
        host.onCheck =
                unit -> {
                    if (unit.equals("a")) host.units.add("late");
                };

        assertEquals(List.of("a", "b", "late"), run().join());
        assertEquals(List.of("target", "check:a", "check:b", "check:late", "close"), host.events);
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
        assertEquals(List.of("target", "check:a", "check:b", "close"), host.events);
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
                List.of("target", "check:room[]", "check:actor", "check:room[actor]", "close"),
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
        assertEquals(List.of("target", "check:unit-0", "close", "check:unit-1"), host.events);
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
        assertEquals(List.of("target", "check:a", "close", "check:accepted"), host.events);
    }

    @Test
    void unsettledUnitIsLeftForTheClosedRound() {
        host.units.add("a");
        host.unsettled.add("moving");
        host.onClose = () -> host.unsettled.replaceAll(unit -> "moved");

        assertEquals(List.of("a", "moved"), run().join());
        assertEquals(List.of("target", "check:a", "close", "check:moved"), host.events);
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
        assertEquals(List.of("close", "target", "check:a", "check:b"), host.events);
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

    private CompletableFuture<List<String>> run() {
        return run(cancellation);
    }

    private CompletableFuture<List<String>> run(CompletableFuture<Void> cancellationSignal) {
        return new ZLinkRelocationPreflight<>(
                        host,
                        () -> {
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
    }
}
