// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison;

import static systems.zlink.perf.comparison.Comparison.JSON;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.perf.comparison.Comparison.EchoReply;
import systems.zlink.perf.comparison.Comparison.StreamRequest;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.LongSupplier;

public final class JavaComparison {
    private static final String CLOCK = "binding-java-monotonic";
    private static final Duration POLL_WAIT = Duration.ofMillis(10);

    record Window(
            long submitted,
            long completed,
            int peak,
            double seconds,
            long appliedHwm,
            InflightWindow inflight) {}

    record PendingOperation(
            CompletionStage<Void> admitted, CompletionStage<List<Message>> reply) {}

    @FunctionalInterface
    interface OperationSubmitter {
        PendingOperation submit(byte[] body, Duration timeout);
    }

    @FunctionalInterface
    interface EventWaiter {
        void await(Duration wait, long deadline);
    }

    private record Settled(long issued, CompletableFuture<Long> future) {}

    private final String mode;
    private final int size;
    private final Duration timeout;
    private final String payload;
    private final String runId;
    private final String cellId;
    private final long[] sequences;
    private final StreamRequest[] streamRequests;
    private long submitted;
    private int peak;
    private double windowCpuSeconds;

    private JavaComparison(
            String mode, int size, int streams, int timeout, String runId, String cellId) {
        this.mode = mode;
        this.size = size;
        this.timeout = Duration.ofMillis(timeout);
        payload = Comparison.payload(size);
        this.runId = runId;
        this.cellId = cellId;
        sequences = new long[streams];
        streamRequests = new StreamRequest[streams];
        for (int stream = 0; stream < streams; stream++) {
            streamRequests[stream] =
                    Comparison.streamRequest(runId, cellId, stream, CLOCK, payload);
        }
    }

    public static void main(String[] args) throws Exception {
        int runIdIndex = args.length == 5 ? 2 : 7;
        if ((args.length != 5 && args.length != 9)
                || args[runIdIndex].isBlank()
                || args[runIdIndex + 1].isBlank()) {
            throw new IllegalArgumentException(
                    "expected target workload arguments with run and cell IDs and a handling, "
                            + "or source workload arguments with run and cell IDs");
        }
        if (args.length == 5) {
            JavaRouterPeer.run(args[0], Integer.parseInt(args[1]), args[2], args[3], args[4]);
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
                            windowCpuSeconds,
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

    private static RequestSubmission submitRequest(
            DealerSocket socket, Message message, Duration timeout) {
        return socket.request().message(message).timeout(timeout).submit();
    }

    private CompletableFuture<List<Message>> request(DealerSocket socket, Message message) {
        var pending = submitRequest(socket, message, timeout);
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
        long start = System.nanoTime();
        long end = start + Duration.ofSeconds(duration).toNanos();
        var cpuSeconds = Comparison.cpuSecondsUntil(end);
        long appliedHwm = context.coreHwmBudgetSnapshot().totalAppliedHwmBytes();
        boolean isRequest = mode.equals("request");
        OperationSubmitter submitter =
                (body, limit) -> {
                    try (var message = Message.from(body)) {
                        if (isRequest) {
                            var pending = submitRequest(socket, message, limit);
                            return new PendingOperation(pending.admitted(), pending.reply());
                        }
                        return new PendingOperation(
                                socket.send().message(message).submit().admitted(), null);
                    }
                };
        EventWaiter waiter =
                (wait, deadline) -> {
                    if (System.nanoTime() >= deadline)
                        throw new IllegalStateException("comparison drain timed out");
                    poller.wait(events, wait);
                };
        Window result =
                runWindow(
                        cellId,
                        phase,
                        start,
                        end,
                        timeout,
                        appliedHwm,
                        streamRequests,
                        sequences,
                        submitter,
                        waiter,
                        System::nanoTime);
        submitted += result.submitted;
        peak = Math.max(peak, result.peak);
        windowCpuSeconds = cpuSeconds.join();
        return result;
    }

    static Window runWindow(
            String cellId,
            String phase,
            long start,
            long end,
            Duration timeout,
            long appliedHwm,
            StreamRequest[] streamRequests,
            long[] sequences,
            OperationSubmitter submitter,
            EventWaiter waiter,
            LongSupplier clock)
            throws Exception {
        var ready = new ArrayDeque<Integer>();
        // Newly admitted slots wait for the next outer iteration, which settles operations first.
        var admitted = new ConcurrentLinkedQueue<Integer>();
        var replies = new ConcurrentLinkedQueue<Settled>();
        for (int stream = 0; stream < sequences.length; stream++) ready.add(stream);
        var inflight = new InflightWindow(start, end);
        long completed = 0;
        long windowSubmitted = 0;
        int active = 0;
        int windowPeak = 0;
        // Completions arrive only through the poller, so it runs once per submitsPerPoll messages.
        int submitsPerPoll = sequences.length;
        int submitsSincePoll = 0;
        for (StreamRequest request : streamRequests) {
            Comparison.setPhase(request, phase);
        }
        while (clock.getAsLong() < end || active > 0) {
            // A send settles before it releases its slot, so taking the slots first means every slot in
            // ready has its previous send already counted below. The other order counts a stream twice.
            Integer released;
            while ((released = admitted.poll()) != null) {
                ready.add(released);
            }
            Settled done;
            while ((done = replies.poll()) != null) {
                long terminal = done.future.join();
                if (terminal < end) completed++;
                inflight.complete(done.issued, terminal);
                active--;
            }
            while (submitsSincePoll < submitsPerPoll
                    && !ready.isEmpty()
                    && clock.getAsLong() < end) {
                int slot = ready.remove();
                long issued = clock.getAsLong();
                StreamRequest dto = streamRequests[slot];
                String serial = Long.toUnsignedString(++sequences[slot]);
                byte[] body =
                        Comparison.encodeOperation(dto, cellId, phase, slot, serial, issued);
                // Capture per-operation identity before admission can release the reused request DTO.
                String expectedCorrelation = dto.correlationId;
                PendingOperation pending = submitter.submit(body, timeout);
                if (pending.reply != null) {
                    CompletableFuture<Long> reply =
                            pending.reply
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
                                                    Comparison.validateReply(
                                                            dto, serial, expectedCorrelation, echo);
                                                    return clock.getAsLong();
                                                } catch (java.io.IOException error) {
                                                    throw new java.io.UncheckedIOException(error);
                                                } finally {
                                                    parts.forEach(Message::close);
                                                }
                                            })
                                    .toCompletableFuture();
                    var settled = new Settled(issued, reply);
                    reply.whenComplete((ignored, error) -> replies.add(settled));
                    pending.admitted.handle(
                            (ignored, error) -> {
                                admitted.add(slot);
                                return null;
                            });
                } else {
                    CompletableFuture<Long> terminal =
                            pending.admitted
                                    .thenApply(ignored -> clock.getAsLong())
                                    .toCompletableFuture();
                    var settled = new Settled(issued, terminal);
                    // One callback keeps the order: separate callbacks of one future may run in any order.
                    terminal.whenComplete(
                            (ignored, error) -> {
                                replies.add(settled);
                                admitted.add(slot);
                            });
                }
                inflight.begin(issued);
                windowPeak = Math.max(windowPeak, ++active);
                windowSubmitted++;
                submitsSincePoll++;
            }
            boolean pollDue = submitsSincePoll == submitsPerPoll;
            boolean canSubmit = !ready.isEmpty() && clock.getAsLong() < end;
            boolean idle = active > 0 && !canSubmit && replies.isEmpty() && admitted.isEmpty();
            if (pollDue || idle) {
                waiter.await(idle ? POLL_WAIT : Duration.ZERO, end + timeout.toNanos());
                submitsSincePoll = 0;
            }
        }
        return new Window(
                windowSubmitted, completed, windowPeak, (end - start) / 1e9, appliedHwm, inflight);
    }
}
