package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.streams.ZLinkStreamRuntimeIngressTest.PEER_A;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamReceived;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

class ZLinkStreamReaderLivenessTest {
    private static final class ReadBarrier {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void pause() {
            entered.countDown();
            try {
                assertTrue(released.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError(failure);
            }
        }

        void awaitEntry() throws InterruptedException {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
        }

        void release() {
            released.countDown();
        }
    }

    @Test
    void readerResumesSessionTimersAcrossPermitGrants() throws Exception {
        var fixture = new ZLinkStreamRuntimeIngressTest();
        var clock = new AtomicLong();
        var stream = new ZLinkStreamRuntimeIngressTest.FakeStream();
        int peers = 100;
        var closed = new CountDownLatch(peers);
        var reasons = new CopyOnWriteArrayList<String>();
        try (var metrics =
                ZLinkStreamRuntimeIngressTest.installClosedMetricSink(reasons, closed::countDown)) {
            var runtime =
                    fixture.startDeterministic(
                            stream,
                            clock,
                            builder ->
                                    builder.heartbeat(Duration.ofSeconds(2), Duration.ofSeconds(5))
                                            .idleTimeout(Duration.ofMillis(500)));
            try {
                var queue = (ZLinkApplicationJobQueue) field(runtime, "applicationJobQueue");
                var reader = (ExecutorService) field(runtime, "receiveExecutor");
                var scheduler = (ManualScheduledExecutor) field(runtime, "livenessExecutor");
                var commands = (java.util.Queue<?>) field(scheduler, "scheduledCommands");
                for (int i = 0; i < peers; i++) {
                    var id = RoutingId.from("peer-" + i);
                    stream.errorHandler.handle(id, MonitorEventType.CONNECTION_READY, 0, "ready");
                }
                byte[] pong =
                        ZLinkStreamFrameCodec.encode(ZLinkStreamHeader.HEARTBEAT_PONG, new byte[0]);
                for (long millis : List.of(600L, 700L, 800L)) {
                    var held = new ArrayList<ZLinkApplicationJobQueue.Permit>();
                    var resumed = new CountDownLatch(1);
                    try {
                        var origin = ZLinkApplicationJobQueue.Origin.UNPAUSABLE;
                        for (var permit = queue.reserveAvailable(origin);
                                permit != null;
                                permit = queue.reserveAvailable(origin)) {
                            held.add(permit);
                        }
                        stream.enqueue(RoutingId.from("peer-0"), pong);
                        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (queue.snapshot().capacityWaiters() == 0) {
                            assertTrue(System.nanoTime() < limit);
                            Thread.yield();
                        }
                        reader.submit(() -> {}).get(5, TimeUnit.SECONDS);
                        stream.readabilityObserver = resumed::countDown;
                        clock.set(TimeUnit.MILLISECONDS.toNanos(millis));
                        fixture.fireLivenessTimers(runtime);
                        assertTrue(scheduler.hasTimerDueAt(TimeUnit.MILLISECONDS.toNanos(1100)));
                        assertEquals(peers, commands.size());
                    } finally {
                        held.forEach(ZLinkApplicationJobQueue.Permit::close);
                    }
                    assertTrue(resumed.await(5, TimeUnit.SECONDS));
                    assertEquals(peers, commands.size());
                    assertEquals(0, stream.sessionClosingSends.get());
                }

                clock.set(TimeUnit.MILLISECONDS.toNanos(1100));
                fixture.fireLivenessTimers(runtime);
                stream.awaitReaderProgress();
                assertEquals(0, stream.sessionClosingSends.get());
                assertTrue(scheduler.hasTimerDueAt(TimeUnit.MILLISECONDS.toNanos(1300)));
                clock.set(TimeUnit.MILLISECONDS.toNanos(1300));
                fixture.fireLivenessTimers(runtime);
                assertTrue(closed.await(5, TimeUnit.SECONDS));
                assertEquals(peers, reasons.size());
                assertTrue(reasons.stream().allMatch("idle_timeout"::equals));
            } finally {
                fixture.resetSessionProbe();
            }
        }
    }

    private static Object field(Object owner, String name) throws ReflectiveOperationException {
        var field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    @ParameterizedTest
    @ValueSource(strings = {"heartbeat", "limit", "join", "empty", "idle", "early", "turn"})
    void readerConfirmsExpiryAcrossReceiveTurns(String scenario) throws Exception {
        var fixture = new ZLinkStreamRuntimeIngressTest();
        var clock = new AtomicLong();
        var initialPoll = new ReadBarrier();
        var firstFrame = new ReadBarrier();
        var earlyEmpty = new ReadBarrier();
        var nextProbe = new ReadBarrier();
        var afterIdleHeartbeat = new ReadBarrier();
        var beforeLimit = new ReadBarrier();
        var afterLimit = new ReadBarrier();
        var lastPoll = new ReadBarrier();
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    private final AtomicLong attempts = new AtomicLong();

                    @Override
                    public boolean waitForReadable(Duration timeout) {
                        long attempt = attempts.get();
                        if (scenario.equals("idle") && timeout.isZero() && attempt == 66) {
                            return true;
                        }
                        if (scenario.equals("early") && attempt == 1) {
                            nextProbe.pause();
                        }
                        return super.waitForReadable(timeout);
                    }

                    @Override
                    public ZLinkBackendStreamReceived recv() {
                        long attempt = attempts.incrementAndGet();
                        if (scenario.equals("idle") && attempt == 67) {
                            afterIdleHeartbeat.pause();
                        }
                        if (attempt == 128) beforeLimit.pause();
                        if (attempt == 129) afterLimit.pause();
                        if (scenario.equals("turn") && attempt == 130) lastPoll.pause();
                        if (scenario.equals("early")) {
                            if (attempt == 1) earlyEmpty.pause();
                            return null;
                        }
                        var received = super.recv();
                        if (scenario.equals("turn") && attempt == 1) firstFrame.pause();
                        return received;
                    }
                };
        stream.readabilityObserver = initialPoll::pause;
        var reasons = new CopyOnWriteArrayList<String>();
        var closed = new CountDownLatch(1);
        try (var metrics =
                ZLinkStreamRuntimeIngressTest.installClosedMetricSink(reasons, closed::countDown)) {
            var runtime =
                    fixture.startDeterministic(
                            stream,
                            clock,
                            builder ->
                                    builder.idleTimeout(
                                            scenario.equals("idle")
                                                    ? Duration.ofSeconds(5)
                                                    : Duration.ZERO));
            try {
                initialPoll.awaitEntry();
                var other = RoutingId.from("peer-b");
                stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
                clock.set(Duration.ofSeconds(1).toNanos());
                stream.errorHandler.handle(other, MonitorEventType.CONNECTION_READY, 0, "ready");
                byte[] pong =
                        ZLinkStreamFrameCodec.encode(ZLinkStreamHeader.HEARTBEAT_PONG, new byte[0]);
                boolean turn = scenario.equals("turn");
                boolean heartbeat = scenario.equals("heartbeat");
                int count =
                        switch (scenario) {
                            case "limit", "join", "turn" -> 129;
                            case "early" -> 1;
                            default -> 65;
                        };
                for (int i = 0; i < count; i++) {
                    stream.enqueue(other, pong);
                }
                if (heartbeat || scenario.equals("idle")) {
                    stream.enqueue(PEER_A, pong);
                }
                if (heartbeat) {
                    for (int i = 66; i < 129; i++) {
                        stream.enqueue(other, pong);
                    }
                }
                if (turn) {
                    clock.set(Duration.ofSeconds(5).toNanos() - 1);
                    initialPoll.release();
                    firstFrame.awaitEntry();
                }
                if (scenario.equals("early")) {
                    initialPoll.release();
                    earlyEmpty.awaitEntry();
                }
                clock.set(Duration.ofSeconds(5).toNanos());
                if (scenario.equals("join")) {
                    var third = RoutingId.from("peer-c");
                    stream.errorHandler.handle(
                            third, MonitorEventType.CONNECTION_READY, 0, "ready");
                } else if (!scenario.equals("limit")) {
                    fixture.fireLivenessTimers(runtime);
                }
                firstFrame.release();
                initialPoll.release();
                if (scenario.equals("idle")) {
                    afterIdleHeartbeat.awaitEntry();
                    assertEquals(0, stream.sessionClosingSends.get());
                    assertEquals(List.of(), reasons);
                    afterIdleHeartbeat.release();
                }
                if (scenario.equals("early")) {
                    earlyEmpty.release();
                    nextProbe.awaitEntry();
                    assertEquals(List.of(), reasons);
                    nextProbe.release();
                }
                if (scenario.equals("limit") || scenario.equals("join") || heartbeat || turn) {
                    beforeLimit.awaitEntry();
                    assertEquals(0, stream.sessionClosingSends.get());
                    assertEquals(List.of(), reasons);
                    beforeLimit.release();
                    afterLimit.awaitEntry();
                    if (turn) {
                        assertEquals(0, stream.sessionClosingSends.get());
                        assertEquals(List.of(), reasons);
                        afterLimit.release();
                        lastPoll.awaitEntry();
                    }
                    if (!heartbeat) {
                        assertEquals(List.of("heartbeat_timeout"), reasons);
                    }
                }
                if (heartbeat) {
                    assertEquals(0, stream.sessionClosingSends.get());
                    assertEquals(List.of(), reasons);
                } else {
                    assertTrue(closed.await(5, TimeUnit.SECONDS));
                    String reason = scenario.equals("idle") ? "idle_timeout" : "heartbeat_timeout";
                    assertEquals(List.of(reason), reasons);
                }
            } finally {
                initialPoll.release();
                firstFrame.release();
                earlyEmpty.release();
                nextProbe.release();
                afterIdleHeartbeat.release();
                beforeLimit.release();
                afterLimit.release();
                lastPoll.release();
                fixture.resetSessionProbe();
            }
        }
    }

    @Test
    void readerConfirmsSessionExpiryAcrossMultipleConnections() throws Exception {
        var fixture = new ZLinkStreamRuntimeIngressTest();
        var clock = new AtomicLong();
        var initialPoll = new ReadBarrier();
        var firstEmpty = new ReadBarrier();
        var afterFirstEmpty = new ReadBarrier();
        var secondEmpty = new ReadBarrier();
        var beforeHeartbeat = new ReadBarrier();
        var receiveAttempts = new AtomicLong();
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    @Override
                    public boolean waitForReadable(Duration timeout) {
                        if (timeout.isZero()) {
                            long attempt = receiveAttempts.get();
                            if (attempt == 1 || attempt == 3) {
                                return true;
                            }
                            if (attempt == 2) afterFirstEmpty.pause();
                            if (attempt == 4) beforeHeartbeat.pause();
                        }
                        return super.waitForReadable(timeout);
                    }

                    @Override
                    public ZLinkBackendStreamReceived recv() {
                        var received = super.recv();
                        long attempt = receiveAttempts.incrementAndGet();
                        if (received == null && attempt == 2) firstEmpty.pause();
                        if (received == null && attempt == 4) secondEmpty.pause();
                        return received;
                    }
                };
        stream.readabilityObserver = initialPoll::pause;
        var reasons = new CopyOnWriteArrayList<String>();
        var closed = new CountDownLatch(2);
        try (var metrics =
                ZLinkStreamRuntimeIngressTest.installClosedMetricSink(reasons, closed::countDown)) {
            var runtime =
                    fixture.startDeterministic(
                            stream,
                            clock,
                            builder ->
                                    builder.heartbeat(
                                            Duration.ofSeconds(2), Duration.ofSeconds(5)));
            try {
                initialPoll.awaitEntry();
                var peerB = RoutingId.from("peer-b");
                var peerC = RoutingId.from("peer-c");
                stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
                clock.set(Duration.ofSeconds(1).toNanos());
                stream.errorHandler.handle(peerB, MonitorEventType.CONNECTION_READY, 0, "ready");
                clock.set(Duration.ofSeconds(2).toNanos());
                stream.errorHandler.handle(peerC, MonitorEventType.CONNECTION_READY, 0, "ready");

                clock.set(Duration.ofSeconds(5).toNanos());
                fixture.fireLivenessTimers(runtime);
                clock.set(Duration.ofMillis(5500).toNanos());
                stream.enqueueEmptyParts(null);
                initialPoll.release();
                firstEmpty.awaitEntry();

                clock.set(Duration.ofSeconds(6).toNanos());
                fixture.fireLivenessTimers(runtime);
                firstEmpty.release();
                afterFirstEmpty.awaitEntry();

                clock.set(Duration.ofMillis(6500).toNanos());
                stream.enqueueEmptyParts(null);
                afterFirstEmpty.release();
                secondEmpty.awaitEntry();

                clock.set(Duration.ofSeconds(8).toNanos());
                secondEmpty.release();
                beforeHeartbeat.awaitEntry();
                byte[] ping =
                        ZLinkStreamFrameCodec.encode(ZLinkStreamHeader.HEARTBEAT_PING, new byte[0]);
                stream.enqueue(peerC, ping);
                beforeHeartbeat.release();

                assertTrue(stream.heartbeatPongAsyncAttempted.await(5, TimeUnit.SECONDS));
                assertTrue(closed.await(5, TimeUnit.SECONDS));
                assertEquals(List.of("heartbeat_timeout", "heartbeat_timeout"), reasons);
                assertEquals(2, stream.sessionClosingSends.get());
            } finally {
                initialPoll.release();
                firstEmpty.release();
                afterFirstEmpty.release();
                secondEmpty.release();
                beforeHeartbeat.release();
                fixture.resetSessionProbe();
            }
        }
    }

    @Test
    void readerTracksActiveSessionsDuringDisconnect() throws Exception {
        var fixture = new ZLinkStreamRuntimeIngressTest();
        var clock = new AtomicLong();
        var disconnect = new ReadBarrier();
        var wakes = new AtomicLong();
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    @Override
                    public void wakeReceive() {
                        wakes.incrementAndGet();
                        super.wakeReceive();
                    }
                };
        var runtime = fixture.startDeterministic(stream, clock);
        ZLinkStreamRuntimeIngressTest.TestSession.onDisconnectedHook = disconnect::pause;
        try {
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            clock.set(Duration.ofSeconds(5).toNanos());
            fixture.fireLivenessTimers(runtime);
            disconnect.awaitEntry();
            byte[] pong =
                    ZLinkStreamFrameCodec.encode(ZLinkStreamHeader.HEARTBEAT_PONG, new byte[0]);
            stream.enqueue(PEER_A, pong);
            stream.awaitReaderProgress();
            long before = wakes.get();
            clock.set(Duration.ofSeconds(10).toNanos());
            stream.errorHandler.handle(
                    RoutingId.from("peer-b"), MonitorEventType.CONNECTION_READY, 0, "ready");
            assertEquals(before, wakes.get());
            assertEquals(1, stream.sessionClosingSends.get());
        } finally {
            disconnect.release();
            fixture.resetSessionProbe();
        }
    }

    @Test
    void readerMaintainsIndependentExpiryConfirmations() throws Exception {
        var fixture = new ZLinkStreamRuntimeIngressTest();
        var clock = new AtomicLong();
        var initialPoll = new ReadBarrier();
        var beforePong = new ReadBarrier();
        var beforeIdleLimit = new ReadBarrier();
        var afterIdleLimit = new ReadBarrier();
        var stream =
                new ZLinkStreamRuntimeIngressTest.FakeStream() {
                    private int attempts;

                    @Override
                    public ZLinkBackendStreamReceived recv() {
                        attempts++;
                        if (attempts == 128) beforePong.pause();
                        if (attempts == 256) beforeIdleLimit.pause();
                        if (attempts == 257) afterIdleLimit.pause();
                        return super.recv();
                    }
                };
        stream.readabilityObserver = initialPoll::pause;
        var reasons = new CopyOnWriteArrayList<String>();
        var closed = new CountDownLatch(1);
        try (var metrics =
                ZLinkStreamRuntimeIngressTest.installClosedMetricSink(reasons, closed::countDown)) {
            var runtime =
                    fixture.startDeterministic(
                            stream,
                            clock,
                            builder ->
                                    builder.heartbeat(Duration.ofSeconds(2), Duration.ofSeconds(5))
                                            .idleTimeout(Duration.ofSeconds(6)));
            try {
                initialPoll.awaitEntry();
                var peerB = RoutingId.from("peer-b");
                stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
                clock.set(Duration.ofSeconds(2).toNanos());
                stream.errorHandler.handle(peerB, MonitorEventType.CONNECTION_READY, 0, "ready");
                byte[] pong =
                        ZLinkStreamFrameCodec.encode(ZLinkStreamHeader.HEARTBEAT_PONG, new byte[0]);

                clock.set(Duration.ofSeconds(5).toNanos());
                fixture.fireLivenessTimers(runtime);
                for (int i = 0; i < 127; i++) stream.enqueue(peerB, pong);
                stream.enqueue(PEER_A, pong);
                for (int i = 0; i < 129; i++) stream.enqueue(peerB, pong);
                initialPoll.release();
                beforePong.awaitEntry();
                assertEquals(0, stream.sessionClosingSends.get());

                clock.set(Duration.ofSeconds(6).toNanos() + 1);
                fixture.fireLivenessTimers(runtime);
                beforePong.release();
                beforeIdleLimit.awaitEntry();
                assertEquals(0, stream.sessionClosingSends.get());
                assertEquals(List.of(), reasons);

                beforeIdleLimit.release();
                afterIdleLimit.awaitEntry();
                assertTrue(closed.await(5, TimeUnit.SECONDS));
                assertEquals(1, stream.sessionClosingSends.get());
                assertEquals(List.of("idle_timeout"), reasons);
            } finally {
                initialPoll.release();
                beforePong.release();
                beforeIdleLimit.release();
                afterIdleLimit.release();
                fixture.resetSessionProbe();
            }
        }
    }

    @ParameterizedTest(name = "complete ping = {0}")
    @ValueSource(booleans = {true, false})
    void inboundDeadlineUsesCompleteFramesAvailableToReader(boolean complete) throws Exception {
        var fixture = new ZLinkStreamRuntimeIngressTest();
        var stream = new ZLinkStreamRuntimeIngressTest.FakeStream();
        var clock = new AtomicLong();
        var pollEntered = new CountDownLatch(1);
        var releasePoll = new CountDownLatch(1);
        stream.readabilityObserver =
                () -> {
                    pollEntered.countDown();
                    try {
                        assertTrue(releasePoll.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                };
        var closedReasons = new CopyOnWriteArrayList<String>();
        var closeReasonRecorded = new CountDownLatch(1);
        try (var metrics =
                ZLinkStreamRuntimeIngressTest.installClosedMetricSink(
                        closedReasons, closeReasonRecorded::countDown)) {
            var runtime = fixture.startDeterministic(stream, clock);
            try {
                assertTrue(pollEntered.await(5, TimeUnit.SECONDS));
                stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
                byte[] ping =
                        ZLinkStreamFrameCodec.encode(ZLinkStreamHeader.HEARTBEAT_PING, new byte[0]);
                byte[] arrived = complete ? ping : Arrays.copyOf(ping, ping.length - 1);
                // The PACKET backend only makes complete frames readable.
                ZLinkStreamFrameCodec.tryDecode(arrived)
                        .ifPresent(frame -> stream.enqueue(PEER_A, arrived));
                clock.set(Duration.ofSeconds(5).toNanos());
                fixture.fireLivenessTimers(runtime);

                if (complete) {
                    assertEquals(0, stream.sessionClosingSends.get(), closedReasons::toString);
                    releasePoll.countDown();
                    assertTrue(stream.heartbeatPongAsyncAttempted.await(5, TimeUnit.SECONDS));
                    stream.awaitReaderProgress();
                    assertEquals(List.of(), closedReasons);
                } else {
                    releasePoll.countDown();
                    // Recording the reason doesn't prove the asynchronous send reached the stream.
                    assertTrue(closeReasonRecorded.await(5, TimeUnit.SECONDS));
                    assertTrue(stream.awaitSessionClosingSendAttempt(5, TimeUnit.SECONDS));
                    assertEquals(1, stream.sessionClosingSends.get());
                    assertEquals(List.of("heartbeat_timeout"), closedReasons);
                }
            } finally {
                releasePoll.countDown();
                fixture.resetSessionProbe();
            }
        }
    }
}
