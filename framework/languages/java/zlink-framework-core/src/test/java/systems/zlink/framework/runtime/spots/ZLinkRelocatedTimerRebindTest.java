package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.framework.spots.ZLinkTimerOptions;
import systems.zlink.framework.spots.ZLinkTimerOverrunPolicy;
import systems.zlink.framework.spots.ZLinkTimerTick;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Delayed;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

final class ZLinkRelocatedTimerRebindTest {
    private static final String RESTORED_KEY = "restored";
    private static final Duration PERIOD = Duration.ofDays(1);
    private static final Instant STARTED_AT = Instant.now();
    private static final Instant NEXT_AT = STARTED_AT.plus(PERIOD.multipliedBy(12));
    private static final ZLinkTimerOptions OPTIONS =
            new ZLinkTimerOptions(ZLinkTimerOverrunPolicy.SKIP_LATE_TICKS, 1, false);
    private static final ZLinkServiceRelocationEnvelopeCodec.TimerRegistration GOLDEN_TIMER =
            new ZLinkServiceRelocationEnvelopeCodec.TimerRegistration(
                    3,
                    "heartbeat",
                    "HeartbeatTimer",
                    1_000,
                    ServiceWireV1.TimerOverrunPolicyKind.TIMER_OVERRUN_POLICY_KIND_SKIP_LATE_TICKS,
                    1,
                    false,
                    4,
                    5,
                    1_760_000_000_000L);
    private static final ZLinkServiceRelocationEnvelopeCodec.PendingTimerTick GOLDEN_PENDING =
            new ZLinkServiceRelocationEnvelopeCodec.PendingTimerTick(
                    3, 2, "heartbeat", 5, 6, 1_760_000_000_000L, 1);

    @Test
    void selectedPendingTickEncodesTheGoldenCompletedCursor() {
        var fixture = GOLDEN_TIMER;
        var pending = GOLDEN_PENDING;
        var period = Duration.ofMillis(fixture.periodMilliseconds());
        var scheduledAt = Instant.ofEpochMilli(pending.scheduledAtUnixMilliseconds());
        var schedule =
                new ZLinkSpotTimerSchedule(
                        new ZLinkSpotTimerSchedule.State(
                                fixture.name(),
                                period,
                                OPTIONS,
                                scheduledAt.minus(period.multipliedBy(pending.scheduledIndex())),
                                fixture.lastCompletedDeliveryIndex(),
                                fixture.lastCompletedScheduledIndex()));
        var selected =
                schedule.nextTick(
                        period.multipliedBy(pending.scheduledIndex()).toNanos(), scheduledAt);
        var frozen =
                new ZLinkSpotTimerRegistry.FrozenTimers(
                        List.of(
                                new ZLinkSpotTimerRegistry.TimerSnapshot(
                                        fixture.name(),
                                        TickHandler.class,
                                        schedule.snapshot(),
                                        Optional.empty(),
                                        Optional.of(selected))));
        var canonical =
                ZLinkSpotTimerRelocationEnvelope.canonicalize(
                                ZLinkSpotTimerRelocationEnvelope.encode(frozen))
                        .getFirst();

        assertEquals(fixture.lastCompletedDeliveryIndex(), canonical.lastCompletedDeliveryIndex());
        assertEquals(
                fixture.lastCompletedScheduledIndex(), canonical.lastCompletedScheduledIndex());
        assertEquals(pending.deliveryIndex(), canonical.pending().deliveryIndex());
        assertEquals(pending.scheduledIndex(), canonical.pending().scheduledIndex());
        assertEquals(
                pending.scheduledAtUnixMilliseconds(),
                canonical.pending().scheduledAtUnixMilliseconds());
        assertEquals(fixture.periodMilliseconds(), canonical.periodMilliseconds());
    }

    @Test
    void goldenPendingDecodeAdvancesTheCompletedCursorBeforeTheFollowingTick() throws Exception {
        var fixture = GOLDEN_TIMER;
        var pending = GOLDEN_PENDING;
        var canonical =
                new ZLinkSpotTimerRelocationEnvelope.CanonicalTimer(
                        fixture.name(),
                        TickHandler.class.getName(),
                        fixture.periodMilliseconds(),
                        fixture.overrunPolicy(),
                        fixture.maxCatchUpTicks(),
                        fixture.stopOnUnhandledException(),
                        fixture.lastCompletedDeliveryIndex(),
                        fixture.lastCompletedScheduledIndex(),
                        fixture.nextScheduledAtUnixMilliseconds(),
                        new ZLinkSpotTimerRelocationEnvelope.CanonicalPending(
                                pending.deliveryIndex(),
                                pending.scheduledIndex(),
                                pending.scheduledAtUnixMilliseconds(),
                                pending.skippedTicks()));
        var encoded = ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of(canonical));
        assertEquals(List.of(canonical), ZLinkSpotTimerRelocationEnvelope.canonicalize(encoded));
        var restored =
                ZLinkSpotTimerRelocationEnvelope.decode(encoded, ignored -> TickHandler.class)
                        .timers()
                        .getFirst();
        var schedule = new ZLinkSpotTimerSchedule(restored.schedule());
        var restoredPending = restored.pendingTick().orElseThrow();
        assertEquals(pending.deliveryIndex(), restoredPending.tick().deliveryIndex());
        assertEquals(pending.scheduledIndex(), restoredPending.tick().scheduledIndex());
        assertEquals(pending.skippedTicks(), restoredPending.tick().skippedTicks());
        schedule.markDelivered(restoredPending);
        var next = schedule.nextTick(0, Instant.EPOCH).tick();

        assertEquals(pending.deliveryIndex() + 1, next.deliveryIndex());
        assertEquals(pending.scheduledIndex() + 1, next.scheduledIndex());
        assertEquals(0, next.skippedTicks());
    }

    @Test
    void relocatedHandlerSeesTheSamePendingAndFollowingIndexesAsSourceContinuation()
            throws Exception {
        for (var policy : ZLinkTimerOverrunPolicy.values()) {
            var period = Duration.ofDays(1);
            var options = new ZLinkTimerOptions(policy, 3, false);
            var schedule =
                    new ZLinkSpotTimerSchedule(
                            new ZLinkSpotTimerSchedule.State(
                                    RESTORED_KEY, period, options, Instant.now(), 4, 4));
            var selected = schedule.nextTick(period.multipliedBy(9).toNanos(), Instant.now());
            var sourceState =
                    new ZLinkSpotTimerRegistry.FrozenTimers(
                            List.of(
                                    new ZLinkSpotTimerRegistry.TimerSnapshot(
                                            RESTORED_KEY,
                                            TickHandler.class,
                                            schedule.snapshot(),
                                            Optional.empty(),
                                            Optional.of(selected))));
            var canonical =
                    ZLinkSpotTimerRelocationEnvelope.canonicalize(
                            ZLinkSpotTimerRelocationEnvelope.encode(sourceState));
            var movedState =
                    ZLinkSpotTimerRelocationEnvelope.decode(
                            ZLinkSpotTimerRelocationEnvelope.encodeCanonical(canonical),
                            ignored -> TickHandler.class);
            var source = deliveredIndexes(sourceState);
            var moved = deliveredIndexes(movedState);
            assertEquals(
                    source.stream()
                            .map(
                                    tick ->
                                            List.of(
                                                    tick.deliveryIndex(),
                                                    tick.scheduledIndex(),
                                                    tick.skippedTicks()))
                            .toList(),
                    moved.stream()
                            .map(
                                    tick ->
                                            List.of(
                                                    tick.deliveryIndex(),
                                                    tick.scheduledIndex(),
                                                    tick.skippedTicks()))
                            .toList(),
                    policy.name());
            assertEquals(
                    List.of(5L, 6L),
                    moved.stream().map(ZLinkTimerTick::deliveryIndex).toList(),
                    policy.name());
            assertEquals(selected.tick().scheduledIndex(), moved.getFirst().scheduledIndex());
            assertEquals(selected.tick().skippedTicks(), moved.getFirst().skippedTicks());
            assertEquals(moved.getFirst().scheduledIndex() + 1, moved.getLast().scheduledIndex());
            assertEquals(0, moved.getLast().skippedTicks());
        }
    }

    private static List<ZLinkTimerTick> deliveredIndexes(ZLinkSpotTimerRegistry.FrozenTimers state)
            throws InterruptedException {
        var deliveries = new ArrayList<ZLinkTimerTick>();
        var callbacks = new LinkedBlockingQueue<Supplier<CompletionStage<Void>>>();
        try (var scheduler = new ManualScheduler();
                var registry =
                        new ZLinkSpotTimerRegistry(
                                "continuation",
                                scheduler,
                                ignored -> new TickHandler(deliveries),
                                List.of(),
                                "test",
                                (name, callback) -> {
                                    callbacks.add(callback);
                                    return CompletableFuture.completedFuture(null);
                                })) {
            registry.setSpot(new Object());
            registry.stageRestore(state);
            registry.publishStagedRestore();
            for (int index = 0; index < 2; index++) {
                if (index != 0 || state.timers().getFirst().pendingTick().isEmpty()) {
                    var due = scheduler.due.poll(3, TimeUnit.SECONDS);
                    assertNotNull(due, "next schedule must be published after completion");
                    due.run();
                }
                var callback = callbacks.poll(3, TimeUnit.SECONDS);
                assertNotNull(callback, "selected tick must reach dispatch");
                var result = callback.get().toCompletableFuture();
                result.join();
            }
        }
        return deliveries;
    }

    @Test
    void goldenRelocationStreamPreservesTimerRegistrationAndPendingTick() throws Exception {
        var path = ZLinkWireFiles.golden("relocation-envelope-v2.json");
        var fixture = new ObjectMapper().readTree(Files.readString(path));
        var canonical = fixture.required("canonical").required(0);
        assertEquals("envelopeStream", canonical.required("name").asText());
        var reader =
                new ZLinkServiceRelocationEnvelopeCodec.StreamReader(
                        canonical.required("streamLength").asLong(),
                        canonical.required("streamCrc32c").asLong());
        reader.push(HexFormat.of().parseHex(canonical.required("streamHex").asText()));
        var envelope = reader.finish().envelope();
        assertEquals(List.of(GOLDEN_TIMER), envelope.timerRegistrations());
        assertEquals(List.of(GOLDEN_PENDING), envelope.pendingTimerTicks());
    }

    @Test
    void initializationReattachesRestoredCursorAndHandleWithDifferentPeriodAndOptions() {
        for (boolean pending : List.of(false, true)) {
            try (var scheduler = new ManualScheduler();
                    var registry = registry(scheduler)) {
                var snapshot = snapshot(pending);
                registry.stageRestore(snapshot);
                ZLinkTimer first = initializeAdd(registry, RESTORED_KEY, TickHandler.class);
                ZLinkTimer second = initializeAdd(registry, RESTORED_KEY, TickHandler.class);
                assertSame(first, second);
                assertFalse(first.isDisposed());
                assertEquals(snapshot, registry.freeze());
                assertTrue(scheduler.due.isEmpty(), "no scheduling before Ready");
            }
        }
    }

    @Test
    void pendingTickRunsExactlyOnceWithRestoredIndexesAfterPublication() {
        try (var scheduler = new ManualScheduler()) {
            var deliveries = new ArrayList<ZLinkTimerTick>();
            var dispatched = new CompletableFuture<Void>();
            try (var registry =
                    new ZLinkSpotTimerRegistry(
                            "target",
                            scheduler,
                            ignored -> new TickHandler(deliveries),
                            List.of(),
                            "test",
                            (name, callback) -> {
                                var result = callback.get();
                                result.whenComplete(
                                        (ignored, failure) -> {
                                            if (failure == null) dispatched.complete(null);
                                            else dispatched.completeExceptionally(failure);
                                        });
                                return result;
                            })) {
                registry.setSpot(new Object());
                var snapshot = snapshot(true);
                registry.stageRestore(snapshot);
                initializeAdd(registry, RESTORED_KEY, TickHandler.class);
                assertTrue(deliveries.isEmpty());
                registry.publishStagedRestore();
                dispatched.join();
                assertEquals(
                        List.of(snapshot.timers().getFirst().pendingTick().orElseThrow().tick()),
                        deliveries);
                assertTrue(registry.hasActiveTimers());
            }
        }
    }

    @Test
    void handlerTypeMismatchFailsOnlyRegistrationWithoutReplacingRestoredTimer() {
        try (var scheduler = new ManualScheduler();
                var registry = registry(scheduler)) {
            var snapshot = snapshot(false);
            registry.stageRestore(snapshot);
            var failed =
                    assertThrows(
                            CompletionException.class,
                            () -> initializeAdd(registry, RESTORED_KEY, OtherHandler.class));
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, failed.getCause()).kind());
            assertEquals(snapshot, registry.freeze());
        }
    }

    @Test
    void ignoredMismatchDoesNotPoisonInitializationOrChangeTheRestoredHandle() {
        try (var scheduler = new ManualScheduler();
                var registry = registry(scheduler)) {
            var snapshot = snapshot(false);
            registry.stageRestore(snapshot);
            ZLinkTimer restored = initializeAdd(registry, RESTORED_KEY, TickHandler.class);
            var rejected = new CompletableFuture<ZLinkTimer>();
            registry.runRelocationInitialization(
                            () -> {
                                registry.add(RESTORED_KEY, PERIOD, OtherHandler.class, OPTIONS)
                                        .whenComplete(
                                                (timer, failure) -> {
                                                    if (failure == null) rejected.complete(timer);
                                                    else rejected.completeExceptionally(failure);
                                                })
                                        .handle((timer, failure) -> null)
                                        .toCompletableFuture()
                                        .join();
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .join();
            var failure = assertThrows(CompletionException.class, rejected::join);
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertSame(restored, initializeAdd(registry, RESTORED_KEY, TickHandler.class));
            assertFalse(restored.isDisposed());
            assertEquals(snapshot, registry.freeze());
        }
    }

    @Test
    void invalidArgumentsStillFailBeforeRestoredReattachment() {
        try (var scheduler = new ManualScheduler();
                var registry = registry(scheduler)) {
            registry.stageRestore(snapshot(false));
            assertThrows(
                    CompletionException.class,
                    () ->
                            registry.runRelocationInitialization(
                                            () ->
                                                    registry.add(
                                                            RESTORED_KEY,
                                                            Duration.ZERO,
                                                            TickHandler.class,
                                                            OPTIONS))
                                    .toCompletableFuture()
                                    .join());
            assertThrows(
                    CompletionException.class,
                    () ->
                            registry.runRelocationInitialization(
                                            () ->
                                                    registry.add(
                                                            RESTORED_KEY,
                                                            PERIOD,
                                                            TickHandler.class,
                                                            new ZLinkTimerOptions(
                                                                    ZLinkTimerOverrunPolicy
                                                                            .CATCH_UP_BOUNDED,
                                                                    0,
                                                                    false)))
                                    .toCompletableFuture()
                                    .join());
        }
    }

    @Test
    void newKeyRetainsGenerationReplacementAndWaitsForReady() throws InterruptedException {
        try (var scheduler = new ManualScheduler();
                var registry = registry(scheduler)) {
            registry.stageRestore(snapshot(false));
            var first = initializeAdd(registry, "new", TickHandler.class);
            var second = initializeAdd(registry, "new", OtherHandler.class);
            assertNotSame(first, second);
            assertTrue(registry.hasActiveTimers());
            assertTrue(first.isDisposed());
            assertFalse(second.isDisposed());
            assertTrue(scheduler.due.isEmpty(), "no scheduling before Ready");
            registry.publishStagedRestore();
            scheduler.assertScheduledTasks(2);
        }
    }

    @Test
    void otherCallbackBeforeReadyUsesOrdinaryGenerationRule() throws InterruptedException {
        try (var scheduler = new ManualScheduler();
                var registry = registry(scheduler)) {
            registry.stageRestore(snapshot(false));
            var restored = initializeAdd(registry, RESTORED_KEY, TickHandler.class);
            var replaced =
                    registry.add(RESTORED_KEY, PERIOD, OtherHandler.class, OPTIONS)
                            .toCompletableFuture()
                            .join();
            assertNotSame(restored, replaced);
            assertTrue(registry.hasActiveTimers());
            assertTrue(restored.isDisposed());
            assertTrue(scheduler.due.isEmpty(), "no scheduling before Ready");
            registry.publishStagedRestore();
            scheduler.assertScheduledTasks(1);
        }
    }

    @Test
    void readyEndsReattachmentAndQueuedOldGenerationCannotRun() throws InterruptedException {
        try (var scheduler = new ManualScheduler()) {
            var deliveries = new ArrayList<ZLinkTimerTick>();
            var queued = new LinkedBlockingQueue<Supplier<CompletionStage<Void>>>();
            try (var registry =
                    new ZLinkSpotTimerRegistry(
                            "target",
                            scheduler,
                            ignored -> new TickHandler(deliveries),
                            List.of(),
                            "test",
                            (name, callback) -> {
                                queued.add(callback);
                                return CompletableFuture.completedFuture(null);
                            })) {
                registry.stageRestore(snapshot(true));
                var restored = initializeAdd(registry, RESTORED_KEY, TickHandler.class);
                assertTrue(queued.isEmpty(), "no dispatch before Ready");
                registry.publishStagedRestore();
                var oldCallback = queued.poll(3, TimeUnit.SECONDS);
                assertNotNull(oldCallback, "restored pending tick must reach dispatch after Ready");
                assertTrue(queued.isEmpty(), "only one pending tick may reach dispatch");
                var replacement =
                        registry.add(RESTORED_KEY, PERIOD, TickHandler.class, OPTIONS)
                                .toCompletableFuture()
                                .join();
                assertNotSame(restored, replacement);
                // Exercise the queued tick before observing disposal on the old handle.
                oldCallback.get().toCompletableFuture().join();
                assertTrue(deliveries.isEmpty(), "old generation must not invoke handler");
                assertTrue(restored.isDisposed());
                var replaced = registry.freeze().timers().getFirst();
                assertEquals(0, replaced.schedule().deliveryIndex());
                assertEquals(0, replaced.schedule().lastScheduledIndex());
                assertTrue(replaced.pendingTick().isEmpty());
            }
        }
    }

    @Test
    void asynchronousInitializationKeepsReattachmentUntilItsTerminal() {
        try (var scheduler = new ManualScheduler();
                var registry = registry(scheduler)) {
            registry.stageRestore(snapshot(false));
            var release = new CompletableFuture<Void>();
            var initialized = registry.runRelocationInitialization(() -> release);
            var first =
                    registry.add(RESTORED_KEY, PERIOD, TickHandler.class, OPTIONS)
                            .toCompletableFuture()
                            .join();
            var second =
                    registry.add(RESTORED_KEY, PERIOD, TickHandler.class, OPTIONS)
                            .toCompletableFuture()
                            .join();
            assertSame(first, second);
            release.complete(null);
            initialized.toCompletableFuture().join();
            var replacement =
                    registry.add(RESTORED_KEY, PERIOD, TickHandler.class, OPTIONS)
                            .toCompletableFuture()
                            .join();
            assertNotSame(first, replacement);
        }
    }

    @Test
    void sourceFreezeContinuesToRejectRegistration() {
        try (var scheduler = new ManualScheduler();
                var registry = registry(scheduler)) {
            registry.freeze();
            assertThrows(
                    CompletionException.class,
                    () ->
                            registry.add("new", PERIOD, TickHandler.class, OPTIONS)
                                    .toCompletableFuture()
                                    .join());
        }
    }

    private static ZLinkTimer initializeAdd(
            ZLinkSpotTimerRegistry registry, String key, Class<?> type) {
        return registry.runRelocationInitialization(
                        () ->
                                registry.add(
                                        key,
                                        Duration.ofSeconds(2),
                                        type,
                                        new ZLinkTimerOptions(
                                                ZLinkTimerOverrunPolicy.DELAY_NEXT_TICK, 1, true)))
                .toCompletableFuture()
                .join();
    }

    private static ZLinkSpotTimerRegistry registry(ManualScheduler scheduler) {
        return registry(scheduler, new ArrayList<>());
    }

    private static ZLinkSpotTimerRegistry registry(
            ManualScheduler scheduler, List<ZLinkTimerTick> deliveries) {
        var registry =
                new ZLinkSpotTimerRegistry(
                        "target",
                        scheduler,
                        type ->
                                type == TickHandler.class
                                        ? new TickHandler(deliveries)
                                        : new OtherHandler(),
                        List.of(),
                        "test",
                        (name, callback) -> callback.get());
        registry.setSpot(new Object());
        return registry;
    }

    static ZLinkSpotTimerRegistry.FrozenTimers snapshot(boolean pending) {
        var state =
                new ZLinkSpotTimerSchedule.State(RESTORED_KEY, PERIOD, OPTIONS, STARTED_AT, 7, 11);
        var tick =
                new ZLinkTimerTick(
                        RESTORED_KEY,
                        8,
                        12,
                        PERIOD,
                        NEXT_AT,
                        NEXT_AT,
                        PERIOD.multipliedBy(12),
                        PERIOD.multipliedBy(12),
                        Duration.ZERO,
                        0);
        return new ZLinkSpotTimerRegistry.FrozenTimers(
                List.of(
                        new ZLinkSpotTimerRegistry.TimerSnapshot(
                                RESTORED_KEY,
                                TickHandler.class,
                                state,
                                pending ? Optional.empty() : Optional.of(NEXT_AT),
                                pending
                                        ? Optional.of(
                                                new ZLinkSpotTimerSchedule.PendingTick(12, tick))
                                        : Optional.empty())));
    }

    public static final class TickHandler {
        private final List<ZLinkTimerTick> deliveries;

        public TickHandler() {
            this(new ArrayList<>());
        }

        TickHandler(List<ZLinkTimerTick> deliveries) {
            this.deliveries = deliveries;
        }

        public CompletionStage<Void> handle(Object spot, ZLinkTimerTick tick) {
            deliveries.add(tick);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class OtherHandler {
        public CompletionStage<Void> handle(Object spot, ZLinkTimerTick tick) {
            return CompletableFuture.completedFuture(null);
        }
    }

    static final class ManualScheduler extends ScheduledThreadPoolExecutor {
        final LinkedBlockingQueue<Runnable> due = new LinkedBlockingQueue<>();

        ManualScheduler() {
            super(1);
        }

        void assertScheduledTasks(int expected) throws InterruptedException {
            for (int index = 0; index < expected; index++) {
                assertNotNull(due.poll(3, TimeUnit.SECONDS), "timer must be scheduled after Ready");
            }
            assertTrue(due.isEmpty(), "unexpected timer scheduled after Ready");
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            // The tests advance Spot ticks manually and let activation deadlines run normally.
            if (unit != TimeUnit.NANOSECONDS) {
                return super.schedule(command, delay, unit);
            }
            var task = new ManualFuture(command, delay);
            due.add(task);
            return task;
        }
    }

    private static final class ManualFuture extends FutureTask<Void>
            implements ScheduledFuture<Void> {
        private final long delayNanos;

        ManualFuture(Runnable command, long delayNanos) {
            super(command, null);
            this.delayNanos = delayNanos;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(delayNanos, TimeUnit.NANOSECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            return Long.compare(delayNanos, other.getDelay(TimeUnit.NANOSECONDS));
        }
    }
}
