/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkException;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfErrno;
import systems.zlink.perf.PerfSocketPollSet;

/** Common asynchronous routed echo relay used by SENDSEND multi benchmarks. */
final class PerfMultiRoutedRelay {
    private static final int ENOTCONN_WIN = 10057;
    private static final int EHOSTUNREACH_WIN = 10065;

    private PerfMultiRoutedRelay() {
    }

    static void run(RouterSocket server,
                    AtomicBoolean stopRequested) {
        var replies = new PerfMultiRoutedReplyQueue<Received>(reply -> {
            var submission = submitReply(server, reply.getRoutingId().orElseThrow(), reply.parts());
            reply.close();
            return submission;
        }, Received::close, cause -> isStaleRoute(cause) || stopRequested.get());
        Received[] receivedSlot = { new Received() };
        try (replies;
             PerfSocketPollSet pollSet = PerfSocketPollSet.fromSockets(List.of(server),
                 PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION)) {
            while (!stopRequested.get() && !replies.hasFailure()) {
                replies.resume();
                if (replies.hasFailure()) {
                    break;
                }
                if (replies.reservationFull()) {
                    pollSet.setEvents(0, PollEventFlags.POLLCOMPLETION);
                } else {
                    pollSet.setEvents(0, PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION);
                }
                int readyCount = pollSet.poll(100);
                replies.resume();
                if (readyCount == 0 || !pollSet.readyHasEventAt(0, PollEventFlags.POLLIN)) {
                    continue;
                }
                drainBurst(server, receivedSlot, replies, stopRequested);
            }
            pollSet.setEvents(0, PollEventFlags.POLLCOMPLETION);
            if (!replies.drain(PerfMultiRoutedSendCoordinator.sendDrainTimeout(), pollSet::poll)
                && !replies.hasFailure()) {
                throw new IllegalStateException("relay drain timed out, pending=" + replies.pendingCount());
            }
        } finally {
            receivedSlot[0].close();
        }

        Throwable error = replies.failure();
        if (error != null) {
            String detail = describe(error);
            // The FAIL line keeps only the deepest non-blank message, and a
            // zlink exception carries none. Name the result and errno here and
            // in the server log so the reason is never lost.
            System.err.println("RELAY_FAILURE_DETAIL," + detail);
            throw new IllegalStateException(
                "multi routed relay failed:" + detail, error);
        }
    }

    static boolean drainBurst(RouterSocket server,
                                Received[] receivedSlot,
                                PerfMultiRoutedReplyQueue<Received> replies,
                                AtomicBoolean stopRequested) {
        for (int burst = 0; burst < PerfMultiPacing.MAX_BURST_PER_SENDER; burst++) {
            if (stopRequested.get() || replies.hasFailure() || replies.reservationFull()) {
                return false;
            }
            if (!receive(server, receivedSlot[0])) {
                return true;
            }
            if (receivedSlot[0].replyToken().isPresent() || receivedSlot[0].parts().isEmpty()) {
                throw new IllegalStateException("invalid relay request");
            }
            if (replies.submit(receivedSlot[0])) {
                receivedSlot[0] = new Received();
            }
        }
        return false;
    }

    private static boolean receive(RouterSocket server, Received received) {
        try {
            return server.recv(received, RecvFlags.DONT_WAIT);
        } catch (ZlinkRecvException error) {
            if (error.getResult() == RecvResult.NO_DATA || error.getResult() == RecvResult.BUSY) {
                return false;
            }
            throw error;
        }
    }

    static SendSubmission submitReply(RouterSocket server,
                                      RoutingId routingId,
                                      List<Message> parts) {
        var send = server.send(routingId).message(parts.getFirst());
        for (int i = 1; i < parts.size(); i++) {
            send.message(parts.get(i));
        }
        return send.submit();
    }

    /** Renders a submit failure so the FAIL reason names result and errno. */
    static String describe(Throwable error) {
        if (error == null) {
            return "unknown";
        }
        StringBuilder text = new StringBuilder(
            error.getClass().getSimpleName());
        if (error instanceof ZlinkSubmitException submit) {
            text.append(":result=").append(submit.getResult());
        }
        if (error instanceof ZlinkException zlink) {
            text.append(":errno=").append(zlink.getNativeErrno());
        }
        String message = error.getMessage();
        if (message != null && !message.isBlank()) {
            text.append(':').append(message);
        }
        return text.toString();
    }

    static boolean isStaleRoute(Throwable error) {
        if (!(error instanceof ZlinkException zlink)) {
            return false;
        }
        if (zlink instanceof ZlinkSubmitException submit
            && (submit.getResult() == SubmitResult.NOT_CONNECTED
                || submit.getResult() == SubmitResult.NOT_FOUND)) {
            return true;
        }
        int errno = zlink.getNativeErrno();
        return errno == PerfErrno.ENOTCONN
            || errno == PerfErrno.EHOSTUNREACH
            || errno == ENOTCONN_WIN
            || errno == EHOSTUNREACH_WIN;
    }
}
