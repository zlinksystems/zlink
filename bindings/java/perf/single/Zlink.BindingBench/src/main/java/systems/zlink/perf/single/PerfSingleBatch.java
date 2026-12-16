/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.SendOperation;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.perf.PerfUtil;
import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

final class PerfSingleBatch {
    static final RoutingId SENDER = RoutingId.from("SENDER");
    static final RoutingId RECEIVER = RoutingId.from("RECEIVER");

    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 (fixed warmup).
    static final long SINGLE_WARMUP_MS = 1_000;
    static final Duration WAIT_FOREVER = Duration.ofMillis(-1);
    private static final long NANOS_PER_MILLI = 1_000_000;

    private final PerfUtil.Config config;
    private final PerfUtil.Metrics metrics;
    private final int size;
    private final byte[] payloadBuffer;
    private final long finishTimeoutNanos;
    private byte phase;
    private long start;
    private long deadline;
    private long sequence;

    PerfSingleBatch(PerfUtil.Config config) {
        this.config = config;
        metrics = new PerfUtil.Metrics(config);
        size = config.batchSize();
        payloadBuffer = PerfUtil.preparePayloadBuffer(config.size());
        finishTimeoutNanos = Duration.ofMillis(config.recvTimeoutMs()).toNanos();
    }

    int size() {
        return size;
    }

    void connect(Socket binder, Socket connector, Consumer<String> bind,
                 Consumer<String> connect) {
        connect(binder, connector, bind, connect, false);
    }

    void connect(Socket binder, Socket connector, Consumer<String> bind,
                 Consumer<String> connect, boolean binderSends) {
        PerfUtil.applySocketOptions(binder, config);
        PerfUtil.applySocketOptions(connector, config);
        String transport = config.transport();
        PerfUtil.configureServerTls(binder, transport);
        PerfUtil.configureClientTls(connector, transport);
        String endpoint = PerfUtil.endpoint(transport, config.pattern());
        var ready = MonitorEventType.CONNECTION_READY;
        try (var boundMonitor = binder.monitorOpen(config.monitorHwm(), ready);
             var connectedMonitor = connector.monitorOpen(config.monitorHwm(), ready)) {
            bind.accept(PerfUtil.bindEndpoint(endpoint, transport));
            connect.accept(PerfUtil.connectedEndpoint(binder, endpoint, transport));
            waitReady(binder, boundMonitor, "binder");
            waitReady(connector, connectedMonitor, "connector");
        }
        reportOptions(binder, binderSends ? "sender" : "receiver");
        reportOptions(connector, binderSends ? "receiver" : "sender");
    }

    private void waitReady(Socket socket, SocketMonitor monitor, String role) {
        try (var poller = Zlink.createPoller()) {
            poller.add(monitor, 0, PollEventFlags.POLLIN);
            // ROUTER route setup processes socket commands during polling.
            if (socket instanceof RouterSocket) {
                poller.add(socket, 1, PollEventFlags.POLLIN);
            }
            var events = new PollEvents(poller.size());
            long end = PerfUtil.nowNs()
                + Duration.ofMillis(config.connectReadyTimeoutMs()).toNanos();
            for (long remaining = end - PerfUtil.nowNs(); remaining > 0;
                 remaining = end - PerfUtil.nowNs()) {
                int count = poller.wait(events, Duration.ofMillis(
                    Math.max(1, Duration.ofNanos(remaining).toMillis())));
                for (int index = 0; index < count; index++) {
                    if (events.slot(index) == 0) {
                        var event = monitor.recv(RecvFlags.DONT_WAIT);
                        if (event != null && event.event() == MonitorEventType.CONNECTION_READY) {
                            return;
                        }
                    }
                }
            }
        }
        throw new IllegalStateException(role + " connection ready timed out");
    }

    private void reportOptions(Socket socket, String role) {
        var options = socket.options();
        long sendHwm = options.sendHwm();
        long recvHwm = options.recvHwm();
        System.err.printf("SOCKET_OPTIONS,%s,%s,%s,%d%n", role,
            Long.toUnsignedString(sendHwm), Long.toUnsignedString(recvHwm), size);
        if ((sendHwm != 0 || recvHwm != 0) && !PerfUtil.singleManualSocketOverridesEnabled()) {
            throw new IllegalStateException(role + " socket must have SNDHWM=0 and RCVHWM=0");
        }
    }

    PerfUtil.Result run(Consumer<PerfSingleBatch> batch) {
        runPhase(batch, PerfUtil.PHASE_WARMUP, Duration.ofMillis(SINGLE_WARMUP_MS).toNanos());
        runPhase(batch, PerfUtil.PHASE_ACTIVE,
            Duration.ofSeconds(config.durationSeconds()).toNanos());
        return metrics.finishSingle(config);
    }

    private void runPhase(Consumer<PerfSingleBatch> batch, int nextPhase, long nanos) {
        phase = (byte) nextPhase;
        start = PerfUtil.nowNs();
        deadline = start + nanos;
        while (PerfUtil.nowNs() < deadline) {
            batch.accept(this);
        }
    }

    Message payload() {
        return PerfUtil.payload(payloadBuffer, config.size(), phase,
            sequence++, PerfUtil.nowNs());
    }

    void record(List<Message> parts, long receivedAt) {
        if (phase != PerfUtil.PHASE_ACTIVE || receivedAt >= deadline) {
            return;
        }
        PerfUtil.recordActiveLatency(metrics, PerfUtil.measurementPayload(parts),
            config.size(), start, receivedAt);
    }

    static void validateSource(Received received, RoutingId expected, boolean request) {
        if (!java.util.Objects.equals(expected, received.getRoutingId().orElse(null))
            || received.replyToken().isPresent() != request) {
            throw new IllegalStateException("invalid single receive metadata");
        }
    }

    @FunctionalInterface
    interface Receive {
        boolean receive(RecvFlags flags);
    }

    Duration receiveWaitTimeout() {
        // A wait begun before the active deadline stays unbounded in the
        // benchmark. The runner's case timeout handles a stalled process.
        if (phase != PerfUtil.PHASE_ACTIVE) {
            return WAIT_FOREVER;
        }
        long elapsed = PerfUtil.nowNs() - deadline;
        if (elapsed < 0) {
            return WAIT_FOREVER;
        }
        long remaining = Math.max(0, finishTimeoutNanos - elapsed);
        // Core accepts whole milliseconds. Round down to keep the wait
        // within the remaining budget, including the final partial ms.
        return Duration.ofMillis(remaining / NANOS_PER_MILLI);
    }

    void receiveBatchMessage(Socket receiver, Receive receive, boolean first) {
        boolean blockFirst = first
            && (phase != PerfUtil.PHASE_ACTIVE || PerfUtil.nowNs() - deadline < 0);
        if (!blockFirst && receive.receive(RecvFlags.DONT_WAIT)) {
            return;
        }
        Duration timeout = blockFirst ? WAIT_FOREVER : receiveWaitTimeout();
        if (timeout.isZero()) {
            throw new IllegalStateException("batch receive timed out");
        }
        if (timeout != WAIT_FOREVER) {
            receiver.options().recvTimeout(timeout);
        }
        try {
            if (receive.receive(RecvFlags.NONE)) {
                return;
            }
        } catch (ZlinkRecvException failure) {
            if (timeout == WAIT_FOREVER || failure.getResult() != RecvResult.NO_DATA) {
                throw failure;
            }
        }
        throw new IllegalStateException(timeout == WAIT_FOREVER
            ? "batch receive failed" : "batch receive timed out");
    }

    static void send(SendOperation operation, Message payload) {
        try (Message tail = PerfUtil.measurementPartCount() == 2
                ? PerfUtil.measurementTail() : null) {
            var send = operation.message(payload);
            if (tail != null) {
                send.message(tail);
            }
            send.submit_sync();
        }
    }

    PerfUtil.Result runOneWay(Socket receiver, Consumer<Message> send, Receive receive,
                             Received received, RoutingId expected) {
        return runOneWay(receiver, send, flags -> {
            if (!receive.receive(flags)) {
                return false;
            }
            validateSource(received, expected, false);
            return true;
        }, received::parts, received::close);
    }

    PerfUtil.Result runOneWay(Socket receiver, Consumer<Message> send, Receive receive,
                             Supplier<List<Message>> parts, Runnable closeReceived) {
        receiver.options().recvTimeout(WAIT_FOREVER);
        return run(batch -> {
            for (int index = 0; index < size; index++) {
                try (Message payload = payload()) {
                    send.accept(payload);
                }
            }
            for (int index = 0; index < size; index++) {
                receiveBatchMessage(receiver, receive, index == 0);
                recordReceived(parts, closeReceived);
            }
        });
    }

    private void recordReceived(Supplier<List<Message>> parts, Runnable closeReceived) {
        long receivedAt = PerfUtil.nowNs();
        try {
            record(parts.get(), receivedAt);
        } finally {
            closeReceived.run();
        }
    }
}
