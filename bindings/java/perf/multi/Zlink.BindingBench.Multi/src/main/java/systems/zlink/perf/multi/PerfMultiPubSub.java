/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static systems.zlink.perf.multi.PerfMultiPacing.NS_PER_MS;
import static systems.zlink.perf.multi.PerfMultiPacing.NS_PER_SECOND;
import static systems.zlink.perf.multi.PerfMultiPacing.SETTLE_NS;
import static systems.zlink.perf.PerfUtil.PHASE_ACTIVE;
import static systems.zlink.perf.PerfUtil.PHASE_LATENCY;
import static systems.zlink.perf.PerfUtil.PHASE_WARMUP;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.perf.PerfErrno;
import systems.zlink.perf.PerfStopToken;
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
import systems.zlink.perf.multi.PerfMultiPacing.PhaseControl;
import systems.zlink.perf.multi.PerfMultiPacing.Signal;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

final class PerfMultiPubSub {
    private static final String TOPIC = "bench";
    private static final MonitorEventType READY_EVENT = MonitorEventType.CONNECTION_READY;
    // PERF_MULTI_TEST_POLICY.md 짠5.1 bounds both PUBSUB drain phases.
    private static final long DRAIN_TIMEOUT_NS = 60 * NS_PER_SECOND;
    private static final long DRAIN_QUIET_NS = 50 * NS_PER_MS;
    private static final int RECEIVE_POLL_MS = 10;

    private PerfMultiPubSub() {}

    static PerfUtil.Result runServer(PerfUtil.Config config) {
        try (Context ctx = PerfUtil.newContext(config);
                PubSocket pub = ctx.createPubSocket()) {
            PerfUtil.applySocketOptions(pub, config);
            int noDrop = PerfUtil.intEnv("PERF_MULTI_PUBSUB_XPUB_NODROP", 0);
            if (noDrop != 0 && noDrop != 1) {
                throw new IllegalArgumentException("PERF_MULTI_PUBSUB_XPUB_NODROP must be 0 or 1");
            }
            pub.options().noDrop(noDrop == 1);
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
            PhaseControl control = new PhaseControl("pubsub", config.size());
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
            finishPublishing(pub, config.size(), PHASE_ACTIVE);
            long controlTimeout = config.connectReadyTimeoutMs() * NS_PER_MS + DRAIN_TIMEOUT_NS;
            Signal paced = control.await("PHASE_PACED", controlTimeout);
            if (paced.value() <= 0) {
                throw new IllegalStateException("pubsub_invalid_paced_count");
            }
            long latencyNs = PerfMultiPacing.latencyDurationNs(config);
            long late =
                    publishPaced(
                            pub,
                            payloadBuffer,
                            config.size(),
                            PerfMultiPacing.targetRate(paced.value(), config.durationSeconds()),
                            latencyNs,
                            control);
            finishPublishing(pub, config.size(), PHASE_LATENCY);
            control.await("PHASE_COMPLETE", controlTimeout);
            if (late > 0) {
                System.out.printf(
                        Locale.ROOT,
                        "REFERENCE,current,PUBSUB,%s,%d,sender_late,%d%n",
                        config.transport(),
                        config.size(),
                        late);
            }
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
            long latencyNs = PerfMultiPacing.latencyDurationNs(config);
            long pacedNs = SETTLE_NS + latencyNs;
            long caseBudgetMs =
                    (activeNs + pacedNs + 2 * DRAIN_TIMEOUT_NS) / NS_PER_MS
                            + config.connectReadyTimeoutMs();
            System.out.println("PUBSUB_CASE_BUDGET_MS," + config.size() + "," + caseBudgetMs);
            PerfControl.emitClientReady(config.size());
            PerfControl.awaitStart(config.size(), "pubsub client");
            PhaseControl control = new PhaseControl("pubsub", config.size());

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

                System.out.println("PHASE_DRAINED," + config.size() + "," + minActive);
                long[] latencyReceived = new long[subscribers.size()];
                boolean pacedDrained =
                        receivePhase(
                                subscribers,
                                receivedSlots,
                                pollSet,
                                config.size(),
                                PHASE_LATENCY,
                                PerfUtil.nowNs() + pacedNs,
                                control,
                                metrics,
                                latencyReceived);
                System.out.println(
                        "PHASE_COMPLETE," + config.size() + "," + minCount(latencyReceived));

                PerfUtil.Result result = metrics.finishMulti(config);
                return pacedDrained ? result : result.withInvalidLatency("paced_drain_timeout");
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

    private static void publishPayload(
            PubSocket pub, byte[] buffer, int size, int phase, long seq, long timestamp) {
        boolean marker = timestamp == 0;
        for (int attempt = 1; ; attempt++) {
            try (Message message = PerfUtil.payload(buffer, size, (byte) phase, seq, timestamp);
                    Message tail = PerfUtil.measurementPartCount() == 2
                            ? PerfUtil.measurementTail() : null) {
                var publication = pub.publish(TOPIC).message(message);
                if (tail != null) {
                    publication.message(tail);
                }
                publication.flags(marker ? SendFlags.NONE : SendFlags.DONT_WAIT).submit();
                return;
            } catch (ZlinkSubmitException failure) {
                int errno = failure.getNativeErrno();
                boolean blocked = errno == PerfErrno.EAGAIN || errno == PerfErrno.EWOULDBLOCK_WIN;
                if (marker) {
                    if (attempt < PerfStopToken.SEND_MAX_ATTEMPTS
                            && (blocked || errno == PerfErrno.EINTR || errno == PerfErrno.ETIMEDOUT)) {
                        continue;
                    }
                    throw failure;
                }
                if (!blocked) {
                    throw failure;
                }
                try (var poller = PerfSocketPollSet.fromSockets(List.of(pub), PollEventFlags.POLLOUT)) {
                    while (poller.poll(100) == 0) {
                        // Preserve the original stamp and retry only on POLLOUT.
                    }
                }
            }
        }
    }

    private static void finishPublishing(PubSocket pub, int size, int phase) {
        pub.options().sendTimeout(PerfStopToken.SEND_TIMEOUT);
        publishPayload(pub, new byte[PerfUtil.HEADER_SIZE], size, phase, 0, 0);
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
        var schedule = new PerfMultiPacing.Schedule(epoch, rate);
        long sampleStart = epoch + SETTLE_NS;
        long end = sampleStart + latencyNs;
        long sent = 0;
        long late = 0;
        while (true) {
            long now = PerfUtil.nowNs();
            if (now >= end) {
                return late;
            }
            Signal signal = control.poll();
            if (signal != null) {
                throw new IllegalStateException("pubsub_paced_interrupted_" + signal.name());
            }
            long next = schedule.dueAt(sent);
            if (now < next) {
                int waitMs = PerfMultiPacing.waitMillis(now, Math.min(end, next));
                if (waitMs > 0) {
                    control.pause(waitMs);
                }
                continue;
            }
            int phase = pacedPhase(now, sampleStart, end);
            publishPayload(pub, buffer, size, phase, PerfUtil.nextSequence(), now);
            if (PerfMultiPacing.isLate(PerfUtil.nowNs(), next)) {
                late++;
            }
            sent++;
        }
    }

    static int pacedPhase(long sentAt, long sampleStart, long sampleEnd) {
        return sentAt >= sampleStart && sentAt < sampleEnd ? PHASE_LATENCY : PHASE_WARMUP;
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
            // A lossy publisher may drop the marker.
            boolean quiet =
                    doneAt != 0
                            && (phase == PHASE_LATENCY || now >= deadline)
                            && Math.min(now, drainDeadline) - Math.max(lastPayloadAt, doneAt)
                                    >= DRAIN_QUIET_NS;
            if (quiet) {
                return true;
            }
            if (now >= drainDeadline) {
                return false;
            }
            int readyCount = pollSet.poll(RECEIVE_POLL_MS);
            for (int offset = 0; offset < readyCount; offset++) {
                if (!pollSet.readyHasEventAt(offset, PollEventFlags.POLLIN)) {
                    continue;
                }
                int index = pollSet.readyIndexAt(offset);
                SubSocket sub = subscribers.get(index);
                TopicMessage message = slots.get(index);
                for (int received = 0;
                        received < PerfMultiPacing.MAX_BURST_PER_SENDER
                                && sub.subscribe(message, RecvFlags.DONT_WAIT);
                        received++) {
                    long receivedAt = PerfUtil.nowNs();
                    if (receivedAt >= drainDeadline) {
                        break;
                    }
                    lastPayloadAt = receivedAt;
                    if (message.getRoutingId().isPresent() || !TOPIC.equals(message.topic())) {
                        continue;
                    }
                    Message payload = PerfUtil.measurementPayload(message.parts());
                    if (payload == null) {
                        throw new IllegalStateException("pubsub_invalid_measurement_parts");
                    }
                    if (PerfUtil.isPubSubMarker(payload, size, phase)) {
                        if (!stopped[index]) {
                            stopped[index] = true;
                            stoppedCount++;
                        }
                        continue;
                    }
                    if (phase == PHASE_ACTIVE) {
                        if (receivedAt < deadline && PerfUtil.isActivePubSubPayload(payload, size)) {
                            measured[index]++;
                            metrics.recordEvent();
                        }
                    } else {
                        PerfUtil.Header header = PerfUtil.decodeHeader(payload, size, receivedAt);
                        if (header != null && header.sentTsNanos() != 0
                                && PerfMultiPacing.recordLatencySample(metrics, header, receivedAt)) {
                            measured[index]++;
                        }
                    }
                }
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
}
