/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.SocketType;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.contracts.errors.ZlinkException;
import systems.zlink.perf.PerfControl;
import systems.zlink.perf.PerfErrno;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfStopToken;
import systems.zlink.perf.PerfUtil;
import systems.zlink.perf.multi.PerfMultiPacing.PhaseControl;
import systems.zlink.perf.multi.PerfMultiPacing.Schedule;

import static systems.zlink.perf.multi.PerfMultiPacing.NS_PER_SECOND;
import static systems.zlink.perf.multi.PerfMultiPacing.SETTLE_NS;
import static systems.zlink.perf.PerfUtil.PHASE_ACTIVE;
import static systems.zlink.perf.PerfUtil.PHASE_LATENCY;
import static systems.zlink.perf.PerfUtil.PHASE_WARMUP;
import java.util.ArrayList;
import java.time.Duration;
import java.util.List;

final class PerfMultiDealerDealer {
    private static final MonitorEventType READY_EVENT = MonitorEventType.CONNECTION_READY;

    private PerfMultiDealerDealer() {
    }

    static PerfUtil.Result runServer(PerfUtil.Config config) {
        long activeNs = config.durationSeconds() * NS_PER_SECOND;
        long pacedNs = SETTLE_NS + PerfMultiPacing.latencyDurationNs(config);
        try (Context ctx = PerfUtil.newContext(config);
             DealerSocket server = ctx.createDealerSocket();
             PerfSocketPollSet pollSet = PerfSocketPollSet.fromSockets(List.of(server),
                 PollEventFlags.POLLIN);
             Received received = new Received()) {
            PerfUtil.applySocketOptions(server, config);
            PerfUtil.configureServerTls(server, config.transport());
            server.bind(config.endpoint());
            PerfControl.emitReady(server.options().lastEndpoint());
            PerfControl.awaitStart(config.size(), "dealer/dealer server");
            PerfUtil.recalculateAutoHwm(ctx);
            PerfUtil.printMultiSocketAutoHwm(config, server, "server",
                "server", SocketType.DEALER);
            PerfUtil.Metrics metrics = new PerfUtil.Metrics(config);
            receivePhase(server, received, pollSet, config, metrics, PHASE_ACTIVE, activeNs);
            if (metrics.eventCount() == 0) {
                throw new IllegalStateException("dealer_dealer_no_active_messages");
            }
            System.out.println("PHASE_DRAINED," + config.size() + "," + metrics.eventCount());
            long pacedReceived =
                receivePhase(server, received, pollSet, config, metrics, PHASE_LATENCY, pacedNs);
            PerfMultiPacing.requireSamples(metrics);
            System.out.println("PHASE_COMPLETE," + config.size() + "," + pacedReceived);
            return metrics.finishMulti(config);
        }
    }

    private static long drainNs(int size, long phaseNs) {
        // Match the C DD receive window's size-dependent drain bound.
        return size >= 65536 ? Math.max(10 * NS_PER_SECOND, phaseNs * 2)
            : Math.max(2 * NS_PER_SECOND, phaseNs);
    }

    private static long receivePhase(DealerSocket server, Received received,
                                     PerfSocketPollSet pollSet, PerfUtil.Config config,
                                     PerfUtil.Metrics metrics, int phase, long phaseNs) {
        long epoch = System.nanoTime();
        long measureEnd = epoch + phaseNs;
        long sampleStart = epoch + SETTLE_NS;
        long drainEnd = measureEnd + drainNs(config.size(), phaseNs);
        long pacedReceived = 0;
        int stops = 0;
        while (System.nanoTime() < drainEnd) {
            boolean inWindow = System.nanoTime() < measureEnd;
            if (!PerfUtil.recvNoWait(server, received)) {
                pollSet.poll(10);
                continue;
            }
            long receivedAt = System.nanoTime();
            if (received.getRoutingId().isPresent() || received.parts().isEmpty()) {
                throw new IllegalStateException("dealer_dealer_invalid_metadata");
            }
            if (PerfStopToken.isStopTokenMessage(received.firstPart())) {
                if (received.parts().size() != 1) {
                    throw new IllegalStateException("dealer_dealer_invalid_stop");
                }
                if (++stops == config.clients()) {
                    return pacedReceived;
                }
                continue;
            }

            Message payload = PerfUtil.measurementPayload(received.parts());
            if (payload == null) {
                throw new IllegalStateException("dealer_dealer_invalid_parts");
            }
            if (phase == PHASE_ACTIVE) {
                if (inWindow
                    && PerfUtil.headerPhase(payload, config.size()) == PHASE_ACTIVE) {
                    metrics.recordEvent();
                }
            } else {
                // The sender marks the stamp window; samples may arrive during drain.
                PerfUtil.Header header = PerfUtil.decodeHeader(payload, config.size(), receivedAt);
                if (header != null) {
                    if (receivedAt >= sampleStart && inWindow
                        && (header.phase() == PHASE_LATENCY || header.phase() == PHASE_WARMUP)) {
                        pacedReceived++;
                    }
                    PerfMultiPacing.recordLatencySample(metrics, header, receivedAt);
                }
            }
        }
        throw new IllegalStateException("dealer_dealer_drain_timeout,phase=" + phase);
    }

    static PerfUtil.Result runClient(PerfUtil.Config config) {
        List<SocketMonitor> monitors = new ArrayList<>(config.clients());
        List<DealerSocket> clients = new ArrayList<>(config.clients());
        Context ctx = PerfUtil.newContext(config);
        try {
            for (int i = 0; i < config.clients(); i++) {
                DealerSocket client = ctx.createDealerSocket();
                SocketMonitor monitor = client.monitorOpen(
                    config.monitorHwm(), MonitorEventType.CONNECTION_READY);
                PerfUtil.applySocketOptions(client, config);
                PerfUtil.configureClientTls(client, config.transport());
                client.connect(config.endpoint());
                clients.add(client);
                monitors.add(monitor);
            }
            Duration readyTimeout = Duration.ofMillis(config.connectReadyTimeoutMs());
            for (int i = 0; i < monitors.size(); i++) {
                PerfUtil.waitForMonitorEvent(monitors.get(i), READY_EVENT, 1,
                    readyTimeout, "dealer/dealer client ready");
            }
            PerfUtil.recalculateAutoHwm(ctx);
            for (int i = 0; i < monitors.size(); i++) {
                PerfUtil.printMultiMonitorAutoHwm(config, monitors.get(i),
                    "client", "client[" + i + "]", SocketType.DEALER);
            }
            byte[][] payloadBuffers = new byte[clients.size()][];
            for (int index = 0; index < clients.size(); index++) {
                payloadBuffers[index] = PerfUtil.preparePayloadBuffer(config.size());
            }
            PerfControl.emitClientReady(config.size());
            PerfControl.awaitStart(config.size(), "dealer/dealer client");
            PhaseControl control = new PhaseControl("dealer_dealer", config.size());
            long activeNs = config.durationSeconds() * NS_PER_SECOND;
            long latencyNs = PerfMultiPacing.latencyDurationNs(config);
            long pacedNs = SETTLE_NS + latencyNs;
            long activeEnd = System.nanoTime() + activeNs;
            List<systems.zlink.contracts.sockets.Socket> completionSockets =
                new ArrayList<>(clients);
            try (PerfSocketPollSet completionPoller =
                     PerfSocketPollSet.fromSockets(completionSockets,
                         PollEventFlags.POLLCOMPLETION)) {
                var active = PerfMultiRoutedSendCoordinator.runAdmissions(clients.size(),
                    activeEnd, completionPoller::poll,
                    index -> sendOne(clients.get(index), config.size(),
                        payloadBuffers[index], PHASE_ACTIVE, System.nanoTime()),
                    PerfMultiRoutedSendCoordinator.sendDrainTimeout(),
                    "multi dealer/dealer async sends");
                sendPhaseStops(clients);

                long controlSlack = config.connectReadyTimeoutMs() * PerfMultiPacing.NS_PER_MS;
                long activeReceived = control.await("PHASE_PACED",
                    drainNs(config.size(), activeNs) + controlSlack).value();
                if (activeReceived <= 0) {
                    throw new IllegalStateException("dealer_dealer_invalid_paced_count");
                }
                long epoch = System.nanoTime();
                long sampleStart = epoch + SETTLE_NS;
                long pacedEnd = epoch + pacedNs;
                var schedule = new Schedule(epoch,
                    PerfMultiPacing.targetRate(activeReceived, config.durationSeconds()));
                var paced = PerfMultiRoutedSendCoordinator.runAdmissions(clients.size(),
                    pacedEnd, completionPoller::poll,
                    index -> {
                        long now = System.nanoTime();
                        int phase = now >= sampleStart && now < pacedEnd
                            ? PHASE_LATENCY : PHASE_WARMUP;
                        return sendOne(clients.get(index), config.size(),
                            payloadBuffers[index], phase, now);
                    },
                    PerfMultiRoutedSendCoordinator.sendDrainTimeout(),
                    "multi dealer/dealer paced sends", schedule);
                long pacedDrain = drainNs(config.size(), pacedNs);
                sendPhaseStops(clients);
                long pacedReceived = control.await("PHASE_COMPLETE", pacedDrain + controlSlack).value();
                PerfMultiPacing.printDiagnostics(config, active.admittedCount(), schedule.rate(),
                    paced.admittedCount(), paced.lateCount(), activeReceived, pacedReceived,
                    (int) (latencyNs / NS_PER_SECOND));
            }
            PerfControl.emitClientDone(config.size());
            return PerfUtil.Result.silent(config);
        } finally {
            for (SocketMonitor monitor : monitors) {
                try {
                    monitor.close();
                } catch (Exception e) {
                    System.err.println("[multi-dealer-dealer] cleanup failed: " + e);
                }
            }
            for (DealerSocket client : clients) {
                try {
                    client.disconnect(config.endpoint());
                } catch (Exception e) {
                    System.err.println("[multi-dealer-dealer] cleanup failed: " + e);
                }
                try {
                    client.close();
                } catch (Exception e) {
                    System.err.println("[multi-dealer-dealer] cleanup failed: " + e);
                }
            }
            try {
                ctx.close();
            } catch (Exception e) {
                System.err.println("[multi-dealer-dealer] cleanup failed: " + e);
            }
        }
    }

    private static SendSubmission sendOne(DealerSocket socket, int size,
                                          byte[] payloadBuffer, int phase, long now) {
        try (Message payload = PerfUtil.payload(payloadBuffer, size,
                 (byte) phase, PerfUtil.nextSequence(), now);
             Message tail = PerfUtil.measurementPartCount() == 2
                 ? PerfUtil.measurementTail() : null) {
            if (tail != null) {
                return socket.send().message(payload).message(tail).submit();
            }
            return socket.send().message(payload).submit();
        }
    }

    private static void sendPhaseStops(List<DealerSocket> clients) {
        for (DealerSocket client : clients) {
            sendStopTokenBlocking(client);
        }
    }

    private static void sendStopTokenBlocking(DealerSocket socket) {
        socket.options().sendTimeout(PerfStopToken.SEND_TIMEOUT);
        for (int attempt = 0; attempt < PerfStopToken.SEND_MAX_ATTEMPTS; attempt++) {
            try (Message stop = PerfStopToken.newMessage()) {
                socket.send().message(stop).submit_sync();
                return;
            } catch (ZlinkException ex) {
                if (!isTransient(ex)) {
                    throw ex;
                }
            }
        }
        throw new IllegalStateException("dealer_dealer_stop_send_timeout");
    }

    private static boolean isTransient(ZlinkException ex) {
        int errno = ex.getNativeErrno();
        return errno == PerfErrno.EINTR || errno == PerfErrno.EAGAIN
            || errno == PerfErrno.EWOULDBLOCK_WIN || errno == PerfErrno.ETIMEDOUT
            || (ex instanceof ZlinkSubmitException submit
                && submit.getResult() == SubmitResult.BACKPRESSURED);
    }
}
