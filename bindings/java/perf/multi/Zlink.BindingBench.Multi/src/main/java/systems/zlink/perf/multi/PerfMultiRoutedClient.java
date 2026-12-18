/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.util.List;
import java.util.concurrent.TimeUnit;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfUtil;

/** Shared active and paced phases for the two routed SENDSEND clients. */
final class PerfMultiRoutedClient {
    private PerfMultiRoutedClient() {}

    static void run(List<? extends Socket> sockets, PerfUtil.Config config,
                    PerfUtil.Metrics metrics, PayloadSender sender, Receiver receiver,
                    String label) {
        int size = config.size();
        int activeSeconds = config.durationSeconds();
        int latencySeconds = PerfUtil.intEnv("PERF_MULTI_LATENCY_DURATION_SECONDS",
            activeSeconds);
        int socketCount = sockets.size();
        boolean multipart = PerfUtil.measurementPartCount() == 2;
        byte[][] buffers = new byte[socketCount][];
        for (int index = 0; index < socketCount; index++) {
            buffers[index] = PerfUtil.preparePayloadBuffer(size);
        }
        long pacedDrainNs = Math.max(
            PerfMultiRoutedSendCoordinator.sendDrainTimeout().toNanos(),
            TimeUnit.SECONDS.toNanos(activeSeconds * 3L));

        boolean router = sockets.getFirst() instanceof RouterSocket;
        try (Received reply = new Received();
             PerfSocketPollSet pollSet = PerfSocketPollSet.fromSockets(
                 List.copyOf(sockets), PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION)) {
            long activeEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(activeSeconds);
            var replies = new PerfMultiRoutedReplyMetrics(metrics, size, activeEnd,
                TimeUnit.SECONDS.toNanos(latencySeconds));
            long activeDrainEnd = activeEnd + PerfMultiPacing.PHASE_DRAIN_LIMIT_NS;
            var drainer = replyDrainer(reply, receiver, replies, router);
            var active = PerfMultiRoutedSendCoordinator.run(socketCount, activeEnd, pollSet,
                index -> send(index, size, buffers[index], multipart, PerfUtil.PHASE_ACTIVE, sender),
                drainer, () -> activeDrainEnd, label, null);

            long activeReceived = metrics.eventCount();
            if (activeReceived == 0) {
                throw new IllegalStateException("multi routed client had no active replies");
            }
            replies.startFence();
            PerfMultiRoutedSendCoordinator.drainFences(socketCount, activeDrainEnd, pollSet,
                index -> send(index, size, buffers[index], multipart, PerfUtil.PHASE_DRAIN_FENCE, sender),
                drainer, label + " drain fence");
            var schedule = new PerfMultiPacing.Schedule(System.nanoTime(),
                PerfMultiPacing.targetRate(activeReceived, activeSeconds));
            long pacedEnd = replies.startPaced(schedule.epoch());
            var paced = PerfMultiRoutedSendCoordinator.run(socketCount, pacedEnd, pollSet,
                index -> send(index, size, buffers[index], multipart, PerfUtil.PHASE_LATENCY, sender),
                drainer, () -> System.nanoTime() + pacedDrainNs, label + " paced", schedule);

            PerfMultiPacing.printDiagnostics(config, active.admittedCount(), schedule.rate(),
                paced.admittedCount(), paced.lateCount(), activeReceived, replies.pacedReceived(),
                latencySeconds);
        }
    }

    private static SendSubmission send(int index, int size, byte[] buffer,
                                       boolean multipart, int phase, PayloadSender sender) {
        try (Message payload = PerfUtil.payload(buffer, size, (byte) phase,
                 PerfUtil.nextSequence(), System.nanoTime());
             Message tail = multipart ? PerfUtil.measurementTail() : null) {
            return sender.submit(index, payload, tail);
        }
    }

    static PerfMultiRoutedSendCoordinator.ReplyDrainer replyDrainer(
            Received reply, Receiver receiver, PerfMultiRoutedReplyMetrics replies, boolean router) {
        return (index, draining, onReply) -> {
            int matched = 0;
            while (receiver.receive(index, reply)) {
                Message payload = PerfUtil.measurementPayload(reply.parts());
                if (payload == null || (router ? reply.replyToken().isPresent()
                        : reply.getRoutingId().isPresent())) {
                    throw new IllegalStateException("invalid echo metadata");
                }
                if (replies.recordReply(payload, System.nanoTime())) {
                    matched++;
                }
                if (onReply != null) {
                    onReply.run();
                }
            }
            return matched;
        };
    }

    @FunctionalInterface
    interface PayloadSender {
        SendSubmission submit(int index, Message payload, Message tail);
    }

    @FunctionalInterface
    interface Receiver {
        boolean receive(int index, Received reply);
    }
}
