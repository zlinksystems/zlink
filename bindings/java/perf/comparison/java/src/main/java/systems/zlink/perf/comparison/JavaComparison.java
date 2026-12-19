// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison;

import static systems.zlink.perf.comparison.Comparison.JSON;

import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.perf.comparison.Comparison.EchoReply;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public final class JavaComparison {
    private static final String CLOCK = "binding-java-monotonic";
    private static final Duration POLL_WAIT = Duration.ofMillis(10);

    private record Window(
            long completed, double seconds, long appliedHwm, InflightWindow inflight) {}

    private final String mode;
    private final int size;
    private final Duration timeout;
    private final String payload;
    private final String runId;
    private final String cellId;
    private final long[] sequences;
    private final ObjectNode[] streamRequests;
    private long submitted;
    private int peak;

    private JavaComparison(
            String mode, int size, int streams, int timeout, String runId, String cellId) {
        this.mode = mode;
        this.size = size;
        this.timeout = Duration.ofMillis(timeout);
        payload = Comparison.payload(size);
        this.runId = runId;
        this.cellId = cellId;
        sequences = new long[streams];
        streamRequests = new ObjectNode[streams];
        for (int stream = 0; stream < streams; stream++) {
            streamRequests[stream] =
                    Comparison.streamRequest(runId, cellId, stream, CLOCK, payload);
        }
    }

    public static void main(String[] args) throws Exception {
        if ((args.length != 4 && args.length != 9)
                || args[args.length - 2].isBlank()
                || args[args.length - 1].isBlank()) {
            throw new IllegalArgumentException(
                    "expected target or source workload arguments with run and cell IDs");
        }
        if (args.length == 4) {
            JavaRouterPeer.run(args[0], Integer.parseInt(args[1]), args[2], args[3]);
        } else {
            new JavaComparison(
                            args[0],
                            Integer.parseInt(args[1]),
                            Integer.parseInt(args[2]),
                            Integer.parseInt(args[5]),
                            args[7],
                            args[8])
                    .run(Integer.parseInt(args[3]), Integer.parseInt(args[4]), args[6]);
        }
    }

    private void run(int warmup, int duration, String endpoint) throws Exception {
        try (var context = Comparison.createContext();
                var socket = context.createDealerSocket();
                var poller = Zlink.createPoller()) {
            poller.add(socket, 0, PollEventFlags.POLLCOMPLETION);
            var events = new PollEvents(1);
            socket.connect(endpoint);
            Comparison.print(Comparison.runtime());
            if (!"START".equals(new BufferedReader(new InputStreamReader(System.in)).readLine()))
                throw new IllegalStateException("comparison start was not authorized");
            barrier(socket, poller, events, "!start " + runId + " " + sequences.length);
            window(context, socket, poller, events, "warmup", warmup);
            barrier(socket, poller, events, "!reset " + submitted);
            var measured = window(context, socket, poller, events, "measured", duration);
            barrier(socket, poller, events, "!stop " + submitted);
            Comparison.print(
                    Comparison.sourceResult(
                            mode,
                            size,
                            sequences.length,
                            warmup,
                            duration,
                            (int) timeout.toMillis(),
                            submitted,
                            measured.completed,
                            peak,
                            measured.seconds,
                            socket.options().sendHwm(),
                            measured.appliedHwm,
                            measured.inflight.metrics()));
        }
    }

    private void barrier(DealerSocket socket, Poller poller, PollEvents events, String text) {
        try (var message = Message.from(text)) {
            var pending = request(socket, message);
            long deadline = System.nanoTime() + timeout.toNanos();
            while (!pending.isDone()) {
                if (System.nanoTime() >= deadline)
                    throw new IllegalStateException("comparison barrier timed out");
                poller.wait(events, POLL_WAIT);
            }
            var parts = pending.join();
            try {
                if (parts.size() != 1 || !"OK".equals(parts.getFirst().toUtf8String()))
                    throw new IllegalStateException("invalid comparison barrier reply");
            } finally {
                parts.forEach(Message::close);
            }
        }
    }

    private CompletableFuture<List<Message>> request(DealerSocket socket, Message message) {
        var pending = socket.request().message(message).timeout(timeout).submit();
        return pending.admitted()
                .toCompletableFuture()
                .thenCombine(pending.reply(), (ignored, parts) -> parts);
    }

    private Window window(
            Context context,
            DealerSocket socket,
            Poller poller,
            PollEvents events,
            String phase,
            int duration)
            throws Exception {
        var ready = new ArrayDeque<Integer>();
        var settled = new java.util.concurrent.ConcurrentLinkedQueue<Integer>();
        var running =
                new ArrayList<CompletableFuture<Long>>(Collections.nCopies(sequences.length, null));
        for (int stream = 0; stream < sequences.length; stream++) ready.add(stream);
        long start = System.nanoTime();
        long end = start + Duration.ofSeconds(duration).toNanos();
        long appliedHwm = context.coreHwmBudgetSnapshot().totalAppliedHwmBytes();
        var inflight = new InflightWindow(start, end);
        long completed = 0;
        int active = 0;
        for (int stream = 0; stream < streamRequests.length; stream++) {
            Comparison.setPhase(streamRequests[stream], phase);
        }
        while (System.nanoTime() < end || active > 0) {
            Integer stream;
            while ((stream = settled.poll()) != null) {
                long terminal = running.set(stream, null).join();
                if (terminal < end) completed++;
                inflight.change(-1, terminal);
                active--;
                ready.add(stream);
            }
            while (!ready.isEmpty() && System.nanoTime() < end) {
                int slot = ready.remove();
                long issued = System.nanoTime();
                ObjectNode dto = streamRequests[slot];
                String serial = Long.toUnsignedString(++sequences[slot]);
                try (var message =
                        Message.from(
                                Comparison.encodeOperation(
                                        dto, cellId, phase, slot, serial, issued))) {
                    CompletableFuture<Long> terminal;
                    if (mode.equals("request")) {
                        terminal =
                                request(socket, message)
                                        .thenApply(
                                                parts -> {
                                                    try {
                                                        if (parts.size() != 1)
                                                            throw new IllegalStateException(
                                                                    "expected one reply part");
                                                        EchoReply echo =
                                                                JSON.readValue(
                                                                        parts.getFirst().data(),
                                                                        EchoReply.class);
                                                        Comparison.validateReply(dto, echo);
                                                        return System.nanoTime();
                                                    } catch (java.io.IOException error) {
                                                        throw new java.io.UncheckedIOException(
                                                                error);
                                                    } finally {
                                                        parts.forEach(Message::close);
                                                    }
                                                });
                    } else {
                        terminal =
                                socket.send()
                                        .message(message)
                                        .submit()
                                        .admitted()
                                        .thenApply(ignored -> System.nanoTime())
                                        .toCompletableFuture();
                    }
                    running.set(slot, terminal);
                    terminal.whenComplete((ignored, error) -> settled.add(slot));
                }
                inflight.change(1, issued);
                peak = Math.max(peak, ++active);
                submitted++;
            }
            if (active > 0 && settled.isEmpty()) {
                if (System.nanoTime() >= end + timeout.toNanos())
                    throw new IllegalStateException("comparison drain timed out");
                poller.wait(events, POLL_WAIT);
            }
        }
        return new Window(completed, (end - start) / 1e9, appliedHwm, inflight);
    }
}
