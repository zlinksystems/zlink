/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static systems.zlink.perf.PerfUtil.PHASE_ACTIVE;
import static systems.zlink.perf.PerfUtil.PHASE_LATENCY;
import static systems.zlink.perf.PerfUtil.PHASE_WARMUP;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.TopicMessage;
import systems.zlink.contracts.sockets.PubSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.SocketType;
import systems.zlink.contracts.sockets.SubSocket;
import systems.zlink.perf.PerfControl;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfUtil;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

final class PerfMultiPubSub {
    private static final String TOPIC = "bench";
    private static final MonitorEventType READY_EVENT = MonitorEventType.CONNECTION_READY;
    private static final long NS_PER_MS = 1_000_000L;
    private static final long NS_PER_SECOND = 1_000_000_000L;
    // PERF_MULTI_TEST_POLICY.md §5.1 bounds both PUBSUB drain phases.
    private static final long DRAIN_TIMEOUT_NS = 60 * NS_PER_SECOND;
    private static final long DRAIN_QUIET_NS = 50 * NS_PER_MS;
    private static final int RECEIVE_POLL_MS = 10;
    private static final int MAX_BURST_PER_SUBSCRIBER = 64;
    private static final int MAX_PACED_WAIT_MS = 50;
    private static final double TARGET_FRACTION = 0.8;
    private static final long CATCH_UP_WINDOW_NS = 500 * NS_PER_MS;
    private static final long RECEIVE_QUANTUM = 1;

    private PerfMultiPubSub() {}

    static PerfUtil.Result runServer(PerfUtil.Config config) {
        try (Context ctx = PerfUtil.newContext(config);
                PubSocket pub = ctx.createPubSocket()) {
            PerfUtil.applySocketOptions(pub, config);
            PerfUtil.configureServerTls(pub, config.transport());
            byte[] payloadBuffer = PerfUtil.preparePayloadBuffer(config.size());
            pub.bind(config.endpoint());
            PerfControl.emitReady(config.endpoint());
            PerfControl.awaitStart(config.size(), "pubsub server");
            // C parity: PerfUtil.newContext applies the benchmark message size
            // as the context auto-HWM message unit. Recalculate AFTER the start
            // signal, once all SUB clients have connected, so the PUB's
            // per-connection fan-out send queues are resized.
            PerfUtil.recalculateAutoHwm(ctx);
            PerfUtil.printMultiSocketAutoHwm(config, pub, "server", "server", SocketType.PUB);
            PhaseControl control = new PhaseControl(config.size());
            long activeEnd = PerfUtil.nowNs() + config.durationSeconds() * NS_PER_SECOND;
            while (PerfUtil.nowNs() < activeEnd) {
                publishPayload(
                        pub,
                        payloadBuffer,
                        config.size(),
                        PHASE_ACTIVE,
                        PerfUtil.nextSequence(),
                        PerfUtil.nowNs());
            }
            finishPublishing(pub, payloadBuffer, config.size(), PHASE_ACTIVE);
            long controlTimeout = config.connectReadyTimeoutMs() * NS_PER_MS + DRAIN_TIMEOUT_NS;
            Signal paced = control.await("PHASE_PACED", controlTimeout);
            if (paced.value() <= 0) {
                throw new IllegalStateException("pubsub_invalid_paced_count");
            }
            long latencyNs = latencyDurationNs(config);
            long late =
                    publishPaced(
                            pub,
                            payloadBuffer,
                            config.size(),
                            targetRate(paced.value(), config),
                            latencyNs,
                            control);
            finishPublishing(pub, payloadBuffer, config.size(), PHASE_LATENCY);
            control.await("PHASE_COMPLETE", controlTimeout + latencyNs);
            System.out.printf(
                    Locale.ROOT,
                    "REFERENCE,current,PUBSUB,%s,%d,sender_late,%d%n",
                    config.transport(),
                    config.size(),
                    late);
            return PerfUtil.Result.silent(config);
        }
    }

    static PerfUtil.Result runClient(PerfUtil.Config config) {
        PerfUtil.Metrics metrics = new PerfUtil.Metrics(config);
        List<SubSocket> subscribers = new ArrayList<>(config.clients());
        List<SocketMonitor> monitors = new ArrayList<>(config.clients());
        List<TopicMessage> receivedSlots = new ArrayList<>(config.clients());
        Context ctx = PerfUtil.newContext(config);
        try {
            for (int i = 0; i < config.clients(); i++) {
                SubSocket sub = ctx.createSubSocket();
                SocketMonitor monitor = sub.monitorOpen(config.monitorHwm(), READY_EVENT);
                PerfUtil.applySocketOptions(sub, config);
                PerfUtil.configureClientTls(sub, config.transport());
                // C parity: perf_multi_client_helpers.hpp subscribes SUB
                // clients to "" (k_subscribe_all). A specific-topic
                // subscription makes the core SUB side run a trie/filter
                // match per delivered message on every one of the 100
                // fan-out connections.
                sub.setSubscription("");
                subscribers.add(sub);
                monitors.add(monitor);
                receivedSlots.add(new TopicMessage());
            }
            // C parity: perf_multi_client_helpers.hpp applies
            // apply_benchmark_socket_options (auto-HWM) BEFORE zlink_connect
            // (~308 vs ~380). Recalculate the context auto-HWM here, before
            // any connect, so the per-message sizing is in effect when each
            // SUB transport pipe is created. Connecting first and recalcing
            // afterwards left tcp SUB pipes on the pre-recalc default and
            // collapsed PUBSUB/tcp ~10x while tls/ws/wss were far less
            // affected.
            PerfUtil.recalculateAutoHwm(ctx);
            for (SubSocket sub : subscribers) {
                sub.connect(config.endpoint());
            }
            // C parity: refresh_connected_client_auto_hwm (~394) re-applies
            // after connect.
            PerfUtil.recalculateAutoHwm(ctx);
            for (int i = 0; i < monitors.size(); i++) {
                PerfUtil.printMultiMonitorAutoHwm(
                        config, monitors.get(i), "client", "client[" + i + "]", SocketType.SUB);
            }
            Duration readyTimeout = Duration.ofMillis(config.connectReadyTimeoutMs());
            for (int i = 0; i < monitors.size(); i++) {
                PerfUtil.waitForMonitorEvent(
                        monitors.get(i),
                        READY_EVENT,
                        1,
                        readyTimeout,
                        "pubsub client ready[" + i + "]");
                monitors.get(i).close();
            }
            monitors.clear();
            long activeNs = config.durationSeconds() * NS_PER_SECOND;
            long latencyNs = latencyDurationNs(config);
            long caseBudgetMs =
                    (activeNs + 2 * latencyNs + 2 * DRAIN_TIMEOUT_NS) / NS_PER_MS
                            + config.connectReadyTimeoutMs();
            System.out.println("PUBSUB_CASE_BUDGET_MS," + config.size() + "," + caseBudgetMs);
            PerfControl.emitClientReady(config.size());
            PerfControl.awaitStart(config.size(), "pubsub client");
            PhaseControl control = new PhaseControl(config.size());

            List<Socket> pollSockets = new ArrayList<>(subscribers);
            try (PerfSocketPollSet pollSet =
                    PerfSocketPollSet.fromSockets(pollSockets, PollEventFlags.POLLIN)) {
                long activeEnd = PerfUtil.nowNs() + activeNs;
                long[] activeReceived = new long[subscribers.size()];
                if (!receivePhase(
                        subscribers,
                        receivedSlots,
                        pollSet,
                        config.size(),
                        PHASE_ACTIVE,
                        activeEnd,
                        control,
                        metrics,
                        null,
                        activeReceived)) {
                    throw new IllegalStateException("pubsub_active_drain_timeout");
                }
                long minActive = minCount(activeReceived);
                System.out.printf(
                        Locale.ROOT,
                        "PUBSUB_DRAIN_DIAG,%d,active,%.3f%n",
                        config.size(),
                        Math.max(0L, PerfUtil.nowNs() - activeEnd) / (double) NS_PER_MS);
                if (minActive == 0) {
                    throw new IllegalStateException("pubsub_subscriber_without_active_samples");
                }

                PacedReceive paced =
                        new PacedReceive(config, latencyNs, targetRate(minActive, config));
                System.out.println("PHASE_DRAINED," + config.size() + "," + minActive);
                long[] latencyReceived = new long[subscribers.size()];
                boolean pacedDrained =
                        receivePhase(
                                subscribers,
                                receivedSlots,
                                pollSet,
                                config.size(),
                                PHASE_LATENCY,
                                PerfUtil.nowNs() + 2 * latencyNs,
                                control,
                                metrics,
                                paced,
                                latencyReceived);
                System.out.println(
                        "PHASE_COMPLETE," + config.size() + "," + minCount(latencyReceived));

                PerfUtil.Result result = metrics.finishMulti(config);
                if (!pacedDrained || paced.sampleCount == 0) {
                    paced.printReference(config);
                    return result.withInvalidLatency(
                            pacedDrained ? "receiver_not_caught_up_by_deadline" : "paced_drain_timeout");
                }
                return result;
            }
        } finally {
            for (TopicMessage received : receivedSlots) {
                try {
                    received.close();
                } catch (RuntimeException ignored) {
                }
            }
            for (SocketMonitor monitor : monitors) {
                try {
                    monitor.close();
                } catch (RuntimeException ignored) {
                }
            }
            for (SubSocket sub : subscribers) {
                try {
                    sub.disconnect(config.endpoint());
                } catch (RuntimeException ignored) {
                }
                try {
                    sub.close();
                } catch (RuntimeException ignored) {
                }
            }
            // This benchmark process exits after one size case. Closing the
            // native context here can wait behind one-way PUB/SUB teardown and
            // hide the already-finished RESULT from the runner.
        }
    }

    private static void publish(PubSocket pub, Message message) {
        if (PerfUtil.measurementPartCount() == 2) {
            pub.publish(TOPIC).message(message).message(PerfUtil.measurementTail()).submit();
        } else {
            pub.publish(TOPIC).message(message).submit();
        }
    }

    private static long latencyDurationNs(PerfUtil.Config config) {
        int seconds =
                PerfUtil.intEnv("PERF_MULTI_LATENCY_DURATION_SECONDS", config.durationSeconds());
        if (seconds <= 0) {
            throw new IllegalArgumentException("pubsub_invalid_latency_duration");
        }
        return seconds * NS_PER_SECOND;
    }

    private static double targetRate(long minActive, PerfUtil.Config config) {
        return minActive / (double) config.durationSeconds() * TARGET_FRACTION;
    }

    private static void publishPayload(
            PubSocket pub, byte[] buffer, int size, int phase, long seq, long timestamp) {
        try (Message message =
                PerfUtil.resetAndWritePayload(null, buffer, size, (byte) phase, seq, timestamp)) {
            publish(pub, message);
        }
    }

    private static void finishPublishing(PubSocket pub, byte[] buffer, int size, int phase) {
        publishPayload(pub, buffer, size, phase, 0, 0);
        System.out.println("PHASE_DONE," + size + "," + phase);
    }

    private static long publishPaced(
            PubSocket pub,
            byte[] buffer,
            int size,
            double rate,
            long latencyNs,
            PhaseControl control) {
        long epoch = PerfUtil.nowNs();
        long catchUpDeadline = epoch + latencyNs;
        long end = catchUpDeadline + latencyNs;
        long caughtUpAt = 0;
        long sent = 0;
        long late = 0;
        while (true) {
            long now = PerfUtil.nowNs();
            if (now >= end) {
                return late;
            }
            Signal signal = control.poll();
            if (signal != null) {
                signal.require("PHASE_CATCHUP");
                if (signal.atNs() <= catchUpDeadline) {
                    caughtUpAt = signal.atNs();
                    end = caughtUpAt + latencyNs;
                    continue;
                }
            }
            long next = epoch + (long) (sent * (double) NS_PER_SECOND / rate);
            if (now < next) {
                long waitMs = Math.min(MAX_PACED_WAIT_MS, (Math.min(end, next) - now) / NS_PER_MS);
                if (waitMs > 0) {
                    control.pause(waitMs);
                }
                continue;
            }
            int phase = caughtUpAt == 0 ? PHASE_WARMUP : PHASE_LATENCY;
            publishPayload(pub, buffer, size, phase, PerfUtil.nextSequence(), PerfUtil.nowNs());
            if (PerfUtil.nowNs() - next > NS_PER_MS) {
                late++;
            }
            sent++;
        }
    }

    private static boolean receivePhase(
            List<SubSocket> subscribers,
            List<TopicMessage> slots,
            PerfSocketPollSet pollSet,
            int size,
            int phase,
            long deadline,
            PhaseControl control,
            PerfUtil.Metrics metrics,
            PacedReceive paced,
            long[] measured) {
        long drainDeadline = deadline + DRAIN_TIMEOUT_NS;
        boolean[] stopped = new boolean[subscribers.size()];
        int stoppedCount = 0;
        long doneAt = 0;
        long lastPayloadAt = PerfUtil.nowNs();
        while (true) {
            long now = PerfUtil.nowNs();
            Signal signal = control.poll();
            if (signal != null) {
                signal.require("PHASE_DONE");
                if (signal.value() != phase) {
                    throw new IllegalStateException("pubsub_unexpected_done_phase");
                }
                if (signal.atNs() < drainDeadline) {
                    doneAt = signal.atNs();
                }
            }
            if (doneAt != 0 && stoppedCount == subscribers.size()) {
                return true;
            }
            // PUB may drop the marker. Confirm the poller is empty after the quiet interval.
            boolean quiet =
                    doneAt != 0
                            && now >= deadline
                            && Math.min(now, drainDeadline) - Math.max(lastPayloadAt, doneAt)
                                    >= DRAIN_QUIET_NS;
            int readyCount = quiet ? pollSet.poll(0) : 0;
            if (quiet && readyCount == 0) {
                return true;
            }
            if (now >= drainDeadline) {
                return false;
            }
            if (!quiet) {
                readyCount = pollSet.poll(RECEIVE_POLL_MS);
            }
            for (int offset = 0; offset < readyCount; offset++) {
                if (!pollSet.readyHasEventAt(offset, PollEventFlags.POLLIN)) {
                    continue;
                }
                int index = pollSet.readyIndexAt(offset);
                SubSocket sub = subscribers.get(index);
                TopicMessage message = slots.get(index);
                for (int received = 0;
                        received < MAX_BURST_PER_SUBSCRIBER
                                && sub.subscribe(message, RecvFlags.DONT_WAIT);
                        received++) {
                    long receivedAt = PerfUtil.nowNs();
                    if (receivedAt >= drainDeadline) {
                        break;
                    }
                    lastPayloadAt = receivedAt;
                    Message payload = PerfUtil.measurementPayload(message.parts());
                    if (payload == null) {
                        throw new IllegalStateException("pubsub_invalid_measurement_parts");
                    }
                    PerfUtil.Header header = PerfUtil.decodeHeader(payload, size, receivedAt);
                    if (header == null) {
                        continue;
                    }
                    if (header.sentTsNanos() == 0) {
                        if (header.phase() == phase && !stopped[index]) {
                            stopped[index] = true;
                            stoppedCount++;
                        }
                        continue;
                    }
                    if (paced == null) {
                        if (header.phase() == PHASE_ACTIVE && receivedAt < deadline) {
                            measured[index]++;
                            metrics.recordEvent();
                        }
                    } else if (paced.record(index, header, receivedAt, metrics)) {
                        measured[index]++;
                    }
                }
            }
            if (paced != null && paced.observe(PerfUtil.nowNs())) {
                System.out.println("PHASE_CATCHUP," + size);
                System.out.printf(
                        Locale.ROOT,
                        "PUBSUB_CATCHUP_DIAG,%d,%.6f,%d%n",
                        size,
                        (PerfUtil.nowNs() - paced.epoch) / (double) NS_PER_SECOND,
                        paced.windowInFlight);
            }
        }
    }

    private static long minCount(long[] counts) {
        long min = Long.MAX_VALUE;
        for (long count : counts) {
            min = Math.min(min, count);
        }
        return min;
    }

    static final class PacedReceive {
        private final long[] received;
        private final long[] windowReceived;
        private final PerfUtil.Metrics reference;
        private final long latencyNs;
        private final double rate;
        private long epoch;
        private long windowStart;
        private long windowScheduled;
        private long windowInFlight;
        private long nextProgress;
        private long inflightFloor = Long.MAX_VALUE;
        private boolean caughtUp;
        private long sampleCount;

        PacedReceive(PerfUtil.Config config, long latencyNs, double rate) {
            received = new long[config.clients()];
            windowReceived = new long[received.length];
            reference = new PerfUtil.Metrics(config);
            this.latencyNs = latencyNs;
            this.rate = rate;
        }

        boolean record(
                int index, PerfUtil.Header header, long receivedAt, PerfUtil.Metrics metrics) {
            if (header.phase() != PHASE_WARMUP && header.phase() != PHASE_LATENCY) {
                return false;
            }
            received[index]++;
            long sentAt = header.sentTsNanos();
            if (sentAt <= 0 || sentAt > receivedAt) {
                return false;
            }
            if (epoch == 0) {
                epoch = sentAt;
            }
            reference.recordLatencySampleNanos(header.latencyNanos());
            if (caughtUp && header.phase() == PHASE_LATENCY) {
                metrics.recordLatencySampleNanos(header.latencyNanos());
                sampleCount++;
                return true;
            }
            return false;
        }

        boolean observe(long now) {
            if (caughtUp || epoch == 0 || now - epoch > latencyNs) {
                return false;
            }
            long scheduled = (long) (rate * ((now - epoch) / (double) NS_PER_SECOND));
            long inFlight = Math.max(0L, scheduled - minCount(received));
            if (now >= nextProgress) {
                inflightFloor = Math.min(inflightFloor, inFlight);
                nextProgress = now + NS_PER_SECOND;
            }
            if (windowStart != 0 && inFlight <= windowInFlight) {
                if (now - windowStart < CATCH_UP_WINDOW_NS) {
                    return false;
                }
                long minDelta = Long.MAX_VALUE;
                for (int index = 0; index < received.length; index++) {
                    minDelta = Math.min(minDelta, received[index] - windowReceived[index]);
                }
                if (minDelta + RECEIVE_QUANTUM >= scheduled - windowScheduled) {
                    caughtUp = true;
                    return true;
                }
            }
            windowStart = now;
            windowInFlight = inFlight;
            windowScheduled = scheduled;
            System.arraycopy(received, 0, windowReceived, 0, received.length);
            return false;
        }

        void printReference(PerfUtil.Config config) {
            double[] percentiles = reference.latencyPercentilesNanos(0.50, 0.99);
            long floor = inflightFloor == Long.MAX_VALUE ? 0 : inflightFloor;
            String prefix = "REFERENCE,current,PUBSUB," + config.transport() + "," + config.size();
            System.out.printf(
                    Locale.ROOT, "%s,latency_ref_p50,%.6f%n", prefix, percentiles[0] / NS_PER_MS);
            System.out.printf(
                    Locale.ROOT, "%s,latency_ref_p99,%.6f%n", prefix, percentiles[1] / NS_PER_MS);
            System.out.println(prefix + ",inflight_floor," + floor);
            System.out.printf(
                    Locale.ROOT, "%s,inflight_floor_ms,%.6f%n", prefix, floor / rate * 1000.0);
        }
    }

    private record Signal(String name, long value, long atNs) {
        void require(String expected) {
            if (!expected.equals(name)) {
                throw new IllegalStateException(
                        "pubsub_expected_" + expected + "_received_" + name);
            }
        }
    }

    private static final class PhaseControl {
        private final BlockingQueue<Signal> signals = new LinkedBlockingQueue<>();

        PhaseControl(int size) {
            PerfControl.watchInput(
                    "pubsub",
                    line -> {
                        String[] fields = line.split(",", -1);
                        String name = fields[0];
                        if ("STOP".equals(name) || "QUIT".equals(name)) {
                            stop();
                        } else if (fields.length >= 2 && Integer.toString(size).equals(fields[1])) {
                            long value = fields.length == 3 ? Long.parseLong(fields[2]) : 0;
                            signals.add(new Signal(name, value, PerfUtil.nowNs()));
                        }
                    },
                    this::stop);
        }

        private void stop() {
            signals.add(new Signal("STOP", 0, PerfUtil.nowNs()));
        }

        Signal poll() {
            return signals.poll();
        }

        Signal await(String expected, long timeoutNs) {
            try {
                Signal signal = signals.poll(timeoutNs, TimeUnit.NANOSECONDS);
                if (signal == null) {
                    throw new IllegalStateException("pubsub_timeout_" + expected);
                }
                signal.require(expected);
                return signal;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("pubsub_control_interrupted", ex);
            }
        }

        void pause(long waitMs) {
            try {
                Thread.sleep(waitMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("pubsub_pacing_interrupted", ex);
            }
        }
    }
}
