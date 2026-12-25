package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistryTestAccess;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

final class InstanceSpotReadDeadlineTest {
    @Test
    void anEarlyTimerWakeLeavesTheAuthorityReadPending() {
        var clock = new ReadClock();
        var wakes = new ArrayDeque<Wake>();
        var deadline =
                new ZLinkSpotRuntime.InstanceSpotReadDeadline(
                        10,
                        clock,
                        (delay, command) -> {
                            var wake = new Wake(delay, command);
                            wakes.addLast(wake);
                            return wake;
                        });
        try {
            var read = new CompletableFuture<ZLinkAuthorityReadResult>();
            var bounded = deadline.bound(read).toCompletableFuture();

            var firstWake = wakes.removeFirst();
            assertEquals(Duration.ofMillis(10), firstWake.delay);
            clock.now = Instant.ofEpochMilli(9);
            firstWake.run();

            assertFalse(
                    deadline.isCancellationRequested(),
                    () ->
                            "Store cancellation before the deadline: "
                                    + bounded.handle((value, failure) -> failure).getNow(null));
            assertFalse(bounded.isDone(), "Authority read completed before the deadline");
            var finalWake = wakes.removeFirst();
            assertEquals(Duration.ofMillis(1), finalWake.delay);
            clock.now = Instant.ofEpochMilli(10);
            finalWake.run();

            assertTrue(deadline.isCancellationRequested());
            assertTrue(bounded.isDone(), "Authority read remained bounded by the deadline");
            var failure = assertThrows(ExecutionException.class, bounded::get);
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertFalse(read.isDone(), "The Store owns completion of its own read");
            assertTrue(wakes.isEmpty());
        } finally {
            deadline.close();
        }
    }

    @Test
    void endedCallerCancelsAuthorityReadBeforeDeadlineAndCompletionDispatch() {
        var clock = new ReadClock();
        var wakes = new ArrayDeque<Wake>();
        var caller =
                ZLinkServiceOperationRegistry.<Void>prepareOperation(
                        ZLinkServiceOperationIds.next());
        var deadline =
                new ZLinkSpotRuntime.InstanceSpotReadDeadline(
                        10,
                        clock,
                        (delay, command) -> {
                            var wake = new Wake(delay, command);
                            wakes.addLast(wake);
                            return wake;
                        },
                        caller);
        try {
            var read = new CompletableFuture<ZLinkAuthorityReadResult>();
            var bounded = deadline.bound(read).toCompletableFuture();

            assertFalse(deadline.isCancellationRequested());
            ZLinkServiceOperationRegistryTestAccess.markEndedForTest(caller);
            assertFalse(caller.isDone());
            assertTrue(deadline.isCancellationRequested());

            read.complete(null);
            var failure = assertThrows(ExecutionException.class, bounded::get);
            assertInstanceOf(CancellationException.class, failure.getCause());
        } finally {
            deadline.close();
        }
    }

    private static final class ReadClock extends Clock {
        private Instant now = Instant.EPOCH;

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(now, zone);
        }
    }

    private static final class Wake extends FutureTask<Void> implements ScheduledFuture<Void> {
        private final Duration delay;

        Wake(Duration delay, Runnable command) {
            super(command, null);
            this.delay = delay;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(delay);
        }

        @Override
        public int compareTo(Delayed other) {
            return Long.compare(
                    getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
        }
    }
}
