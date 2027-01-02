// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison;

import static systems.zlink.perf.comparison.Comparison.JSON;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.comparison.Comparison.EchoRequest;
import systems.zlink.perf.comparison.Comparison.Handling;
import systems.zlink.perf.comparison.Comparison.PeerWindow;
import systems.zlink.perf.comparison.Comparison.Tally;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

final class JavaRouterPeer {
    private static final Duration WAIT_FOREVER = Duration.ofMillis(-1);

    @FunctionalInterface
    interface MessageHandler {
        void handle(Received envelope) throws Exception;
    }

    static void run(String mode, int size, String runId, String cell, String handling)
            throws Exception {
        var window = new PeerWindow(size, runId, Handling.of(handling));
        String payload = Comparison.payload(size);
        try (var context = Comparison.createContext();
                var socket = context.createRouterSocket()) {
            socket.options().recvTimeout(WAIT_FOREVER);
            socket.options().sendTimeout(WAIT_FOREVER);
            socket.bind("tcp://127.0.0.1:*");
            var ready = Comparison.runtime();
            ready.put("endpoint", socket.options().lastEndpoint());
            Comparison.print(ready);
            MessageHandler handler =
                    envelope -> handle(socket, mode, cell, payload, window, envelope);
            try {
                Comparison.print(serve(socket, context, window, handler, Comparison::endProcess));
            } catch (Throwable error) {
                Comparison.endProcess(error);
            }
        }
    }

    /** Serves one cell and returns the target result once the stop barrier settles. */
    static Map<String, Object> serve(
            RouterSocket socket,
            Context context,
            PeerWindow window,
            MessageHandler handler,
            Consumer<Throwable> workerFailed)
            throws Exception {
        return switch (window.handling) {
            case RECEIVE_THREAD -> serveOnReceiveThread(socket, context, window, handler);
            case WORKERS -> serveWithWorkers(socket, context, window, handler, workerFailed);
        };
    }

    private static Map<String, Object> serveOnReceiveThread(
            RouterSocket socket, Context context, PeerWindow window, MessageHandler handler)
            throws Exception {
        var tally = window.tally();
        try (var envelope = new Received()) {
            while (true) {
                receive(socket, envelope);
                if (isControl(envelope)) {
                    control(socket, window, envelope);
                } else {
                    handler.handle(envelope);
                    tally.add();
                }
                var result = window.settle(socket.options()::sendHwm, context);
                if (result != null) return result;
            }
        }
    }

    /**
     * Passes a fixed set of envelopes around: free, received by this thread, handled by a worker,
     * free again. One thread holds an envelope at a time, and the size of the set is the queue
     * limit.
     */
    private static Map<String, Object> serveWithWorkers(
            RouterSocket socket,
            Context context,
            PeerWindow window,
            MessageHandler handler,
            Consumer<Throwable> workerFailed)
            throws Exception {
        int limit = window.handling.queueLimit();
        var free = new ArrayBlockingQueue<Received>(limit);
        var work = new ArrayBlockingQueue<Received>(limit);
        for (int i = 0; i < limit; i++) free.add(new Received());
        for (int i = 0; i < window.handling.workers; i++) {
            var tally = window.tally();
            // Daemon threads: they wait for work until the process ends after the stop barrier.
            Thread.ofPlatform()
                    .name("target-worker-" + i)
                    .daemon()
                    .start(() -> handleWork(work, free, handler, tally, workerFailed));
        }
        while (true) {
            var envelope = free.take();
            receive(socket, envelope);
            if (isControl(envelope)) {
                awaitFree(free, limit - 1);
                control(socket, window, envelope);
                free.add(envelope);
            } else {
                work.add(envelope);
                if (!window.barrierPending()) continue;
                awaitFree(free, limit);
            }
            var result = window.settle(socket.options()::sendHwm, context);
            if (result != null) {
                free.forEach(Received::close);
                return result;
            }
        }
    }

    private static void handleWork(
            BlockingQueue<Received> work,
            BlockingQueue<Received> free,
            MessageHandler handler,
            Tally tally,
            Consumer<Throwable> workerFailed) {
        try {
            while (true) {
                var envelope = work.take();
                handler.handle(envelope);
                tally.add();
                free.add(envelope);
            }
        } catch (Throwable error) {
            workerFailed.accept(error);
        }
    }

    /** Waits until {@code count} envelopes are free, so no worker holds one of them. */
    private static void awaitFree(BlockingQueue<Received> free, int count)
            throws InterruptedException {
        var idle = new ArrayList<Received>(count);
        while (idle.size() < count) idle.add(free.take());
        free.addAll(idle);
    }

    private static void receive(RouterSocket socket, Received envelope) {
        if (!socket.recv(envelope, RecvFlags.NONE))
            throw new IllegalStateException("target receive ended before stop");
    }

    private static boolean isControl(Received envelope) {
        var part = envelope.singlePartOrThrow();
        return !part.isEmpty() && part.readByte(0) == '!';
    }

    private static void control(RouterSocket socket, PeerWindow window, Received envelope) {
        // The barrier can reply after this envelope is reused, so its reply address is taken now.
        var rid = envelope.getRoutingId().orElseThrow();
        var token = envelope.replyToken().orElseThrow();
        window.control(
                envelope.singlePartOrThrow().toUtf8String(),
                () -> {
                    try (var ok = Message.from("OK")) {
                        socket.reply(rid, token).message(ok).submit();
                    }
                });
    }

    /** Parses and validates one workload message and answers a request. */
    static void handle(
            RouterSocket socket,
            String mode,
            String cell,
            String payload,
            PeerWindow window,
            Received envelope)
            throws Exception {
        String received = mode.equals("request") ? Long.toString(System.nanoTime()) : null;
        var token = envelope.replyToken();
        if (token.isPresent() != mode.equals("request"))
            throw new IllegalStateException("unexpected workload operation kind");
        var request = JSON.readValue(envelope.singlePartOrThrow().data(), EchoRequest.class);
        request.validate(window.runId, cell, window.phase, window.streams, payload);
        if (token.isPresent()) {
            var reply = request.reply(received, "binding-java-monotonic");
            try (var echo = Message.from(JSON.writeValueAsBytes(reply))) {
                socket.reply(envelope.getRoutingId().orElseThrow(), token.get())
                        .message(echo)
                        .submit();
            }
        }
    }

    private JavaRouterPeer() {}
}
