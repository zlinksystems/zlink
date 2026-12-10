/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.messaging.StreamPacket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.SocketType;
import systems.zlink.contracts.sockets.StreamRecvMode;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfControl;
import systems.zlink.perf.PerfErrno;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfStopToken;
import systems.zlink.perf.PerfUtil;

final class PerfMultiStream {
    private PerfMultiStream() {
    }

    static PerfUtil.Result runServer(PerfUtil.Config config) {
        try (Context ctx = PerfUtil.newContext(config);
             StreamSocket server = ctx.createStreamSocket();
             var monitor = server.monitorOpen(config.monitorHwm(),
                 MonitorEventType.CONNECTION_READY)) {
            PerfUtil.applySocketOptions(server, config);
            PerfUtil.configureServerTls(server, config.transport());
            server.options().recvMode(StreamRecvMode.PACKET);
            server.bind(config.endpoint());
            Runnable awaitConnections = PerfUtil.beginMonitorEventWait(monitor,
                MonitorEventType.CONNECTION_READY, config.clients(),
                Duration.ofMillis(config.connectReadyTimeoutMs()),
                "multi stream server connections ready");
            PerfControl.emitReady(config.endpoint());
            if (!PerfControl.awaitStartOrStop(config.size(),
                    "multi stream server")) {
                return PerfUtil.Result.silent(config);
            }
            awaitConnections.run();
            PerfUtil.recalculateAutoHwm(ctx);
            // Core permits one monitor per socket. Close the connection-ready
            // monitor before opening the diagnostic snapshot monitor. C takes
            // the same snapshot directly while its single monitor is active.
            monitor.close();
            PerfUtil.printMultiSocketAutoHwm(config, server, "server",
                "server-connected", SocketType.STREAM);
            PerfControl.emitServerStartReady(config.size());

            AtomicBoolean stopRequested =
                PerfControl.watchStopSignal("multi stream server");
            runPullEcho(server, stopRequested, config.clients());
            return PerfUtil.Result.silent(config);
        }
    }

    static PerfUtil.Result runClient(PerfUtil.Config config) {
        throw new UnsupportedOperationException(
            "STREAM uses the external raw stream client");
    }

    private static void runPullEcho(StreamSocket server,
                                    AtomicBoolean stopRequested,
                                    int targetConnections) {
        try (PerfSocketPollSet poller = PerfSocketPollSet.fromSockets(List.of(server),
                 PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION);
             StreamPacket packet = new StreamPacket();
             EchoDispatcher dispatcher = new EchoDispatcher(targetConnections,
                 stopRequested, () -> readEcho(server, packet, stopRequested),
                 echo -> server.send(echo.routingId()).message(echo.frame()).submit());
             var executor = Executors.newSingleThreadExecutor(
                 Thread.ofPlatform().daemon().name("stream-echo").factory())) {
            new EchoTurn(executor, poller, dispatcher, stopRequested, drainTimeoutMs())
                .start().join();
        }
    }

    private static int drainTimeoutMs() {
        int defaultMs;
        try (var resource = PerfMultiStream.class.getResourceAsStream(
                "/stream_drain_timeout_ms.txt")) {
            if (resource == null) {
                throw new IllegalStateException("missing STREAM drain timeout resource");
            }
            defaultMs = Integer.parseInt(new String(resource.readAllBytes(),
                StandardCharsets.US_ASCII).strip());
        } catch (IOException failure) {
            throw new IllegalStateException("cannot read STREAM drain timeout resource", failure);
        }
        String override = System.getenv("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS");
        if (override == null || override.isEmpty()) {
            override = System.getenv("PERF_SERVER_SHUTDOWN_TIMEOUT_MS");
        }
        if (override != null) {
            try {
                int configuredMs = Integer.parseInt(override);
                if (configuredMs >= 0) {
                    return Math.min(defaultMs, configuredMs);
                }
            } catch (NumberFormatException ignored) {
                // A direct invocation with an invalid override uses the policy limit.
            }
        }
        return defaultMs;
    }

    private static PendingEcho readEcho(StreamSocket server, StreamPacket packet,
                                        AtomicBoolean stopRequested) {
        if (!recvPacket(server, packet)) {
            return null;
        }
        if (PerfStopToken.isStopTokenMessage(packet.body())) {
            stopRequested.set(true);
            return null;
        }
        return new PendingEcho(packet.routingId().orElseThrow(),
            buildPacketFrame(packet.header(), packet.body()));
    }

    /**
     * One finite readiness wait and dispatch per active task on the echo executor.
     */
    private static final class EchoTurn implements Runnable {
        private final Executor executor;
        private final PerfSocketPollSet poller;
        private final EchoDispatcher dispatcher;
        private final AtomicBoolean stopRequested;
        private final int drainTimeoutMs;
        private final CompletableFuture<Void> finished = new CompletableFuture<>();

        EchoTurn(Executor executor, PerfSocketPollSet poller, EchoDispatcher dispatcher,
                 AtomicBoolean stopRequested, int drainTimeoutMs) {
            this.executor = executor;
            this.poller = poller;
            this.dispatcher = dispatcher;
            this.stopRequested = stopRequested;
            this.drainTimeoutMs = drainTimeoutMs;
        }

        CompletableFuture<Void> start() {
            schedule();
            return finished;
        }

        private void schedule() {
            executor.execute(this);
        }

        @Override
        public void run() {
            try {
                if (!stopRequested.get()) {
                    pollActive();
                }
                if (stopRequested.get()) {
                    drainPending();
                    finished.complete(null);
                } else {
                    schedule();
                }
            } catch (RuntimeException | Error failure) {
                finished.completeExceptionally(failure);
            }
        }

        private void pollActive() {
            if (dispatcher.hasRoom()) {
                poller.setEvents(0, PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION);
            } else {
                poller.setEvents(0, PollEventFlags.POLLCOMPLETION);
            }
            int ready = poller.poll(50);
            dispatcher.submitQueued();
            if (ready > 0 && poller.readyHasEventAt(0, PollEventFlags.POLLIN)) {
                dispatcher.drainReady();
            }
        }

        private void drainPending() {
            long drainDeadlineNanos =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(drainTimeoutMs);
            poller.setEvents(0, PollEventFlags.POLLCOMPLETION);
            while (dispatcher.hasPendingEchoes()) {
                // Reconcile a completed admission even at the deadline.
                dispatcher.submitQueued(drainDeadlineNanos);
                if (!dispatcher.hasPendingEchoes()) {
                    return;
                }
                long remainingNanos = drainDeadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    String reason = "stream_stop_undelivered";
                    System.err.println("multi_server_error:stream_echo:" + reason);
                    throw new IllegalStateException(reason);
                }
                poller.poll((int) (TimeUnit.NANOSECONDS.toMillis(remainingNanos - 1) + 1));
            }
        }
    }

    record PendingEcho(RoutingId routingId, Message frame) {}

    static final class EchoDispatcher implements AutoCloseable {
        private final int capacity;
        private final AtomicBoolean stopRequested;
        private final Supplier<PendingEcho> receive;
        private final Function<PendingEcho, SendSubmission> submit;
        private final ArrayDeque<PendingEcho> fifo = new ArrayDeque<>();
        private CompletableFuture<Void> admission;

        EchoDispatcher(int capacity, AtomicBoolean stopRequested,
                       Supplier<PendingEcho> receive,
                       Function<PendingEcho, SendSubmission> submit) {
            this.capacity = capacity;
            this.stopRequested = stopRequested;
            this.receive = receive;
            this.submit = submit;
        }

        boolean hasRoom() {
            return fifo.size() < capacity;
        }

        void drainReady() {
            while (!stopRequested.get() && hasRoom()) {
                PendingEcho echo = receive.get();
                if (echo == null) {
                    return;
                }
                fifo.addLast(echo);
                submitQueued();
            }
        }

        boolean hasPendingEchoes() {
            return !fifo.isEmpty();
        }

        void submitQueued() {
            submitQueued(null);
        }

        private void submitQueued(Long drainDeadlineNanos) {
            while (hasPendingEchoes()) {
                try {
                    if (admission == null) {
                        boolean maySubmit = drainDeadlineNanos == null
                            ? !stopRequested.get() : System.nanoTime() - drainDeadlineNanos < 0;
                        if (!maySubmit) {
                            return;
                        }
                        SendSubmission submission = submit.apply(fifo.getFirst());
                        if (PerfMultiAsyncSendLoop.isBackpressured(submission)) {
                            // The binding owns the frame and its WRITABLE retry.
                            // The echo turn observes admission and releases the FIFO slot.
                            admission = submission.admitted().toCompletableFuture();
                            return;
                        }
                    } else {
                        if (!admission.isDone()) {
                            return;
                        }
                        admission.getNow(null);
                    }
                } catch (ZlinkSubmitException | CompletionException failure) {
                    if (!isStaleRoute(PerfMultiAsyncSendLoop.completionCause(failure))) {
                        throw failure;
                    }
                }
                admission = null;
                fifo.removeFirst().frame().close();
            }
        }

        @Override
        public void close() {
            while (!fifo.isEmpty()) {
                fifo.removeFirst().frame().close();
            }
        }
    }

    private static boolean isStaleRoute(Throwable failure) {
        return failure instanceof ZlinkSubmitException submit
            && (submit.getResult() == SubmitResult.NOT_CONNECTED
                || submit.getResult() == SubmitResult.NOT_FOUND);
    }

    private static boolean recvPacket(StreamSocket server,
                                      StreamPacket packet) {
        try {
            return server.recvPacket(packet, RecvFlags.DONT_WAIT);
        } catch (ZlinkRecvException error) {
            if (error.getResult() == RecvResult.NO_DATA
                || error.getResult() == RecvResult.BUSY
                || PerfErrno.isRetryableRecv(error.getNativeErrno())) {
                return false;
            }
            throw error;
        }
    }

    private static Message buildPacketFrame(Message header, Message body) {
        int headerSize = header.size();
        int bodySize = body.size();
        Message frame = Message.allocate(6 + headerSize + bodySize);
        frame.writeShortBe(0, (short) headerSize);
        frame.writeIntBe(2, bodySize);
        frame.copyFrom(header, 0, 6, headerSize);
        frame.copyFrom(body, 0, 6 + headerSize, bodySize);
        return frame;
    }
}
