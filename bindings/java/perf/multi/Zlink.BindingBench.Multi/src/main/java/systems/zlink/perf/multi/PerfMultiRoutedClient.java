/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.SendSubmission;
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
        // Match C's bounded terminal drain for both phases.
        Duration drainTimeout = PerfMultiRoutedSendCoordinator.sendDrainTimeout();
        Duration durationDrain = Duration.ofSeconds(activeSeconds * 3L);
        if (durationDrain.compareTo(drainTimeout) > 0) {
            drainTimeout = durationDrain;
        }

        try (Received reply = new Received();
             PerfSocketPollSet pollSet = PerfSocketPollSet.fromSockets(
                 List.copyOf(sockets), PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION)) {
            long activeEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(activeSeconds);
            var replies = new PerfMultiRoutedReplyMetrics(metrics, size, activeEnd,
                TimeUnit.SECONDS.toNanos(latencySeconds));
            var active = PerfMultiRoutedSendCoordinator.run(socketCount, activeEnd, pollSet,
                index -> send(index, size, buffers[index], multipart, PerfUtil.PHASE_ACTIVE, sender),
                replyDrainer(reply, receiver, replies, activeEnd),
                drainTimeout, label, null);

            long activeReceived = metrics.eventCount();
            if (activeReceived == 0) {
                throw new IllegalStateException("multi routed client had no active replies");
            }
            var schedule = new PerfMultiPacing.Schedule(System.nanoTime(),
                PerfMultiPacing.targetRate(activeReceived, activeSeconds));
            long pacedEnd = replies.startPaced(schedule.epoch());
            var paced = PerfMultiRoutedSendCoordinator.run(socketCount, pacedEnd, pollSet,
                index -> send(index, size, buffers[index], multipart, PerfUtil.PHASE_LATENCY, sender),
                replyDrainer(reply, receiver, replies, pacedEnd),
                drainTimeout, label + " paced", schedule);

            PerfMultiPacing.printDiagnostics(config, active.admittedCount(), schedule.rate(),
                paced.admittedCount(), paced.lateCount(), activeReceived, replies.pacedReceived(),
                latencySeconds);
            PerfMultiPacing.requireSamples(metrics);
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
            Received reply, Receiver receiver, PerfMultiRoutedReplyMetrics replies, long phaseEnd) {
        return (index, draining, turn) ->
            drain(index, reply, receiver, replies, phaseEnd, draining, turn);
    }

    private static int drain(int index, Received reply, Receiver receiver,
                             PerfMultiRoutedReplyMetrics replies, long phaseEnd,
                             boolean draining, Runnable onReply) {
        int matched = 0;
        for (int received = 0;
             (!draining || received < PerfMultiPacing.MAX_BURST_PER_SENDER)
                 && receiver.receive(index, reply); received++) {
            long receivedAt = System.nanoTime();
            if (replies.recordReply(PerfUtil.measurementPayload(reply.parts()), receivedAt)) {
                matched++;
            }
            if (onReply != null) {
                onReply.run();
            }
            if (!draining && receivedAt >= phaseEnd) {
                break;
            }
        }
        return matched;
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
