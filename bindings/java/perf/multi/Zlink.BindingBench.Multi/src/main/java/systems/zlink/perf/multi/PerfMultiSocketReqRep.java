/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static systems.zlink.perf.multi.PerfMultiPacing.NS_PER_MS;
import static systems.zlink.perf.multi.PerfMultiPacing.NS_PER_SECOND;
import static systems.zlink.perf.PerfUtil.PHASE_ACTIVE;
import static systems.zlink.perf.PerfUtil.PHASE_LATENCY;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.perf.PerfControl;
import systems.zlink.perf.PerfErrno;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfUtil;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

final class PerfMultiSocketReqRep {
    private static final RoutingId SERVER_RID = RoutingId.from(
        "SERVER".getBytes(StandardCharsets.UTF_8));
    /** C reference perf_aux_poll_wait_ms() (perf_multi_poll.hpp:39). */
    private static final int AUX_POLL_WAIT_MS = 100;
    /**
     * Opt-in submit instrumentation. Off by default so measured runs keep the
     * plain submission and completion callbacks.
     */
    private static final boolean DIAGNOSTICS = diagnosticsEnabled();

    private PerfMultiSocketReqRep() {
    }

    static PerfUtil.Result runServer(PerfUtil.Config config) {
        try (Context ctx = PerfUtil.newContext(config);
             RouterSocket server = ctx.createRouterSocket()) {
            server.setRoutingId(SERVER_RID);
            server.options().mandatory(true);
            PerfUtil.applySocketOptions(server, config);
            PerfUtil.configureServerTls(server, config.transport());
            server.bind(config.endpoint());
            // PERF_POLICY.md:481, PERF_MULTI_TEST_POLICY.md:380,383 — the
            // request/reply server shuts down on the runner stdin STOP/QUIT
            // exactly like the C reference
            // (bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:1090-1127),
            // not on a wire stop token. The 100 ms wait is the same auxiliary
            // teardown wait C uses (bindings/c/perf/multi/common/perf_multi_poll.hpp:78).
            // C retains backpressured replies at :1046-1086 and flushes them at :981-998.
            AtomicBoolean stopRequested =
                PerfControl.watchStopSignal("socket reqrep server");
            PerfControl.emitReady(config.endpoint());
            PerfUtil.recalculateAutoHwm(ctx);

            runServerLoop(server, stopRequested);
            return PerfUtil.Result.silent(config);
        }
    }

    static void runServerLoop(RouterSocket server, AtomicBoolean stopRequested) {
        var pending = new LinkedHashMap<RoutingId, ArrayDeque<Received>>();
        Received received = new Received();
        try (var poller = PerfSocketPollSet.fromSockets(List.of(server), PollEventFlags.POLLIN)) {
            while (!stopRequested.get()) {
                if (pending.isEmpty()) {
                    poller.setEvents(0, PollEventFlags.POLLIN);
                } else {
                    poller.setEvents(0, PollEventFlags.POLLIN, PollEventFlags.POLLOUT);
                }
                if (poller.poll(AUX_POLL_WAIT_MS) == 0 || stopRequested.get()) {
                    continue;
                }
                if (poller.readyHasEventAt(0, PollEventFlags.POLLIN)) {
                    while (server.recv(received, RecvFlags.DONT_WAIT)) {
                        if (received.replyToken().isEmpty()
                            || !PerfUtil.measurementPartsValid(received.parts())) {
                            received.close();
                            continue;
                        }
                        RoutingId route = pending.isEmpty()
                            ? null : received.getRoutingId().orElseThrow();
                        var replies = route == null ? null : pending.get(route);
                        if (replies == null && tryReply(received, stopRequested)) {
                            received.close();
                        } else {
                            if (route == null) {
                                route = received.getRoutingId().orElseThrow();
                            }
                            // The receive result owns the reply token and parts while queued.
                            pending.computeIfAbsent(route, ignored -> new ArrayDeque<>())
                                .addLast(received);
                            received = new Received();
                        }
                    }
                }
                if (!pending.isEmpty() && poller.readyHasEventAt(0, PollEventFlags.POLLOUT)) {
                    var route = pending.firstEntry();
                    var replies = route.getValue();
                    if (tryReply(replies.getFirst(), stopRequested)) {
                        replies.removeFirst().close();
                        if (replies.isEmpty()) {
                            pending.pollFirstEntry();
                        }
                    } else {
                        pending.putLast(route.getKey(), replies);
                    }
                }
            }
        } finally {
            received.close();
            for (var replies : pending.values()) {
                replies.forEach(Received::close);
            }
        }
    }

    private static boolean tryReply(Received received, AtomicBoolean stopRequested) {
        var parts = received.parts();
        var reply = received.reply().message(parts.getFirst());
        try {
            if (parts.size() == 2) {
                reply.message(parts.get(1));
            }
            reply.submit();
            return true;
        } catch (ZlinkSubmitException failure) {
            int errno = failure.getNativeErrno();
            if (failure.getResult() == SubmitResult.BACKPRESSURED
                && (errno == PerfErrno.EAGAIN || errno == PerfErrno.EWOULDBLOCK_WIN)) {
                return false;
            }
            if (stopRequested.get() && (errno == PerfErrno.ENOTCONN || errno == 0)) {
                return true;
            }
            throw failure;
        }
    }

    static PerfUtil.Result runClient(PerfUtil.Config config,
                                     boolean routedClients) {
        PerfUtil.Metrics metrics = new PerfUtil.Metrics(config);
        List<Socket> clients = new ArrayList<>(config.clients());
        List<SocketMonitor> monitors = new ArrayList<>(config.clients());
        Context ctx = PerfUtil.newContext(config);
        try {
            for (int i = 0; i < config.clients(); i++) {
                Socket client = routedClients ? ctx.createRouterSocket()
                                              : ctx.createDealerSocket();
                if (client instanceof RouterSocket router) {
                    byte[] rid = ("CLIENT-" + i).getBytes(StandardCharsets.UTF_8);
                    router.setRoutingId(RoutingId.from(rid));
                    router.options().setConnectRoutingId(SERVER_RID);
                    router.options().mandatory(true);
                } else {
                    byte[] rid = ("CLIENT-" + i).getBytes(StandardCharsets.UTF_8);
                    ((DealerSocket) client).setRoutingId(RoutingId.from(rid));
                }
                SocketMonitor monitor = client.monitorOpen(
                    config.monitorHwm(), MonitorEventType.CONNECTION_READY);
                PerfUtil.applySocketOptions(client, config);
                PerfUtil.configureClientTls(client, config.transport());
                if (client instanceof RouterSocket router) {
                    router.connect(config.endpoint());
                } else {
                    ((DealerSocket) client).connect(config.endpoint());
                }
                clients.add(client);
                monitors.add(monitor);
            }
            Duration readyTimeout = Duration.ofMillis(config.connectReadyTimeoutMs());
            for (SocketMonitor monitor : monitors) {
                PerfUtil.waitForMonitorEvent(monitor,
                    MonitorEventType.CONNECTION_READY, 1, readyTimeout,
                    "socket reqrep client ready");
                monitor.close();
            }
            monitors.clear();
            PerfUtil.recalculateAutoHwm(ctx);
            runClients(clients, config, routedClients, metrics);
            if (DIAGNOSTICS && !clients.isEmpty()) {
                // Diagnostic only: the applied byte send-HWM and the pending
                // send bytes explain how wide the admission window really is
                // at this payload size.
                PerfUtil.printMultiSocketAutoHwm(config, clients.get(0),
                    "client", "reqrep_client_0",
                    routedClients ? systems.zlink.contracts.sockets.SocketType.ROUTER
                                  : systems.zlink.contracts.sockets.SocketType.DEALER);
            }
            PerfUtil.Result result = metrics.finishMulti(config);
            String resultLine = result.toLine("current");
            if (!resultLine.isEmpty()) {
                System.out.println(resultLine);
            }
            // PERF_MULTI_TEST_POLICY.md:379,386-388 / PERF_POLICY.md:483-486 —
            // emit CLIENT_DONE, keep the request completion target sockets
            // open, and close them only after the runner has stopped the
            // server and sent STOP. C reference:
            // bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:792,:722-731.
            PerfControl.emitClientDone(config.size());
            PerfControl.awaitStop("multi socket reqrep client");
            return PerfUtil.Result.silent(config);
        } finally {
            for (SocketMonitor monitor : monitors) {
                try {
                    monitor.close();
                } catch (Exception ignored) {
                }
            }
            for (Socket client : clients) {
                try {
                    client.close();
                } catch (Exception ignored) {
                }
            }
            ctx.close();
        }
    }

    private static void runClients(List<Socket> clients,
                                   PerfUtil.Config config,
                                   boolean routedClients,
                                   PerfUtil.Metrics metrics) {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicLong outstanding = new AtomicLong();
        AtomicLong pendingAdmissions = new AtomicLong();
        AtomicLong timeouts = new AtomicLong();
        AtomicIntegerArray backpressured = new AtomicIntegerArray(
            clients.size());
        RequestPayloadTemplates payloadTemplates =
            new RequestPayloadTemplates(config.size(), clients.size());
        long activeStart = System.nanoTime();
        long activeEnd = activeStart
            + config.durationSeconds() * NS_PER_SECOND;
        int latencySeconds = PerfUtil.intEnv("PERF_MULTI_LATENCY_DURATION_SECONDS",
            config.durationSeconds());
        CompletionMetrics completions = new CompletionMetrics(metrics,
            config.size(), activeEnd, latencySeconds * NS_PER_SECOND);
        AtomicLong activeAccepted = new AtomicLong();
        int requestTimeoutMs = resolveRequestTimeoutMs();
        Duration timeout = Duration.ofMillis(requestTimeoutMs);
        int clientCount = clients.size();
        java.util.function.BiConsumer<List<Message>, Throwable> completion =
            (parts, error) -> {
            try {
                long receivedAt = System.nanoTime();
                Message payload = error == null
                    ? PerfUtil.measurementPayload(parts) : null;
                if (payload != null) {
                    completions.recordCompletion(payload, receivedAt);
                } else if (error != null) {
                    Throwable cause = PerfMultiAsyncSendLoop.completionCause(
                        error);
                    if (isExpectedRequestFailure(cause)) {
                        // Reported as TIMEOUTS at the end of the run. The
                        // aggregate never counts a timed-out request.
                        timeouts.incrementAndGet();
                    } else {
                        failure.compareAndSet(null, cause);
                    }
                }
            } catch (Throwable ex) {
                failure.compareAndSet(null, ex);
            } finally {
                if (parts != null) {
                    Message.closeAll(parts);
                }
                outstanding.decrementAndGet();
            }
        };

        SubmitDiagnostics diagnostics = DIAGNOSTICS
            ? new SubmitDiagnostics(clientCount, completion) : null;

        // Submit once per socket per turn, then progress admission and reply
        // completions through the public poller before the next turn. An OK
        // socket remains eligible; only BACKPRESSURED parks that socket until
        // its exact admitted() stage completes.
        try (payloadTemplates;
             PerfSocketPollSet completionPoller = PerfSocketPollSet.fromSockets(clients, PollEventFlags.POLLCOMPLETION)) {
            while (System.nanoTime() < activeEnd && failure.get() == null) {
                boolean submitted = false;
                for (int i = 0; i < clients.size(); i++) {
                    if (System.nanoTime() >= activeEnd) {
                        break;
                    }
                    if (backpressured.get(i) != 0) {
                        continue;
                    }
                    payloadTemplates.prepare(i,
                        (byte) PerfUtil.PHASE_ACTIVE, System.nanoTime());
                    RequestSubmission submission = submit(clients.get(i),
                        routedClients,
                        payloadTemplates.copyForSubmit(i), timeout,
                        outstanding,
                        diagnostics == null ? completion
                                            : diagnostics.beforeSubmit(i));
                    submitted = true;
                    SubmitResult result = submission.result();
                    if (result == SubmitResult.OK) {
                        if (System.nanoTime() < activeEnd) {
                            activeAccepted.incrementAndGet();
                        }
                    } else {
                        if (result != SubmitResult.BACKPRESSURED) {
                            throw new IllegalStateException(
                                "async request returned " + result);
                        }
                        backpressured.set(i, 1);
                        pendingAdmissions.incrementAndGet();
                        if (diagnostics != null) {
                            diagnostics.recordBackpressure();
                        }
                        int socketIndex = i;
                        submission.admitted().whenComplete((ignored, error) -> {
                            if (error != null) {
                                failure.compareAndSet(null,
                                    PerfMultiAsyncSendLoop.completionCause(error));
                            } else if (System.nanoTime() < activeEnd) {
                                activeAccepted.incrementAndGet();
                            }
                            backpressured.set(socketIndex, 0);
                            pendingAdmissions.decrementAndGet();
                        });
                    }
                }

                // This nonblocking drain is the Java equivalent of Rust's
                // completion poll after each round-robin submission turn.
                completionPoller.poll(0);
                if (!submitted && failure.get() == null
                    && System.nanoTime() < activeEnd) {
                    completionPoller.poll(Math.min(50,
                        remainingTimeoutMs(activeEnd)));
                }
            }
            long drainEnd = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                Math.max(1_000, requestTimeoutMs * 4));
            while ((outstanding.get() > 0 || pendingAdmissions.get() > 0)
                   && failure.get() == null
                   && System.nanoTime() < drainEnd) {
                completionPoller.poll(remainingTimeoutMs(drainEnd));
            }
            if (outstanding.get() != 0 || pendingAdmissions.get() != 0
                || failure.get() != null) {
                System.err.println("TIMEOUTS," + timeouts.get());
                if (diagnostics != null) {
                    diagnostics.report(config, System.err);
                }
                throw new IllegalStateException("multi socket reqrep failed",
                    failure.get());
            }
            long completedActive = metrics.eventCount();
            if (completedActive <= 0) {
                throw new IllegalStateException("multi socket reqrep had no active replies");
            }
            long epoch = System.nanoTime();
            long pacedEnd = completions.startPaced(epoch);
            var schedule = new PerfMultiPacing.Schedule(epoch,
                PerfMultiPacing.targetRate(completedActive, config.durationSeconds()));
            PacedAdmissions pacedAdmissions = new PacedAdmissions();
            int nextSender = 0;
            long pacedSubmitted = 0;
            while (System.nanoTime() < pacedEnd && failure.get() == null) {
                long now = System.nanoTime();
                long sendDue = schedule.dueAt(pacedSubmitted);
                if (now < sendDue) {
                    completionPoller.poll(PerfMultiPacing.waitMillis(now, sendDue));
                    continue;
                }
                int selected = -1;
                for (int attempt = 0; attempt < clients.size(); attempt++) {
                    int candidate = (nextSender + attempt) % clients.size();
                    if (backpressured.get(candidate) == 0) {
                        selected = candidate;
                        nextSender = (candidate + 1) % clients.size();
                        break;
                    }
                }
                if (selected < 0) {
                    completionPoller.poll(1);
                    continue;
                }
                payloadTemplates.prepare(selected, (byte) PHASE_LATENCY,
                    System.nanoTime());
                RequestSubmission submission = submit(clients.get(selected),
                    routedClients, payloadTemplates.copyForSubmit(selected),
                    timeout, outstanding, diagnostics == null ? completion
                        : diagnostics.beforeSubmit(selected));
                pacedSubmitted++;
                SubmitResult result = submission.result();
                if (result == SubmitResult.BACKPRESSURED) {
                    backpressured.set(selected, 1);
                    pendingAdmissions.incrementAndGet();
                    if (diagnostics != null) {
                        diagnostics.recordBackpressure();
                    }
                    int socketIndex = selected;
                    submission.admitted().whenComplete((ignored, error) -> {
                        if (error != null) {
                            failure.compareAndSet(null,
                                PerfMultiAsyncSendLoop.completionCause(error));
                        } else {
                            pacedAdmissions.record(sendDue);
                        }
                        backpressured.set(socketIndex, 0);
                        pendingAdmissions.decrementAndGet();
                    });
                } else if (result == SubmitResult.OK) {
                    pacedAdmissions.record(sendDue);
                } else {
                    throw new IllegalStateException("async request returned " + result);
                }
                completionPoller.poll(0);
            }
            long pacedDrainEnd = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                Math.max(1_000, requestTimeoutMs * 4));
            while ((outstanding.get() > 0 || pendingAdmissions.get() > 0)
                   && failure.get() == null && System.nanoTime() < pacedDrainEnd) {
                completionPoller.poll(remainingTimeoutMs(pacedDrainEnd));
            }
            if (outstanding.get() != 0 || pendingAdmissions.get() != 0
                || failure.get() != null) {
                throw new IllegalStateException("multi socket reqrep paced phase failed",
                    failure.get());
            }
            PerfMultiPacing.printDiagnostics(config, activeAccepted.get(), schedule.rate(),
                pacedAdmissions.accepted.get(), pacedAdmissions.late.get(), completedActive,
                completions.pacedReceived.get(), latencySeconds);
        }
        // Diagnostic only: the aggregate never sees this line. A timed-out
        // request is dropped from the measurement, so the count states how
        // much of the submitted load never produced a reply.
        System.err.println("TIMEOUTS," + timeouts.get());
        if (diagnostics != null) {
            diagnostics.report(config, System.err);
        }
        PerfMultiPacing.requireSamples(metrics);
        // No wire stop token here: PERF_POLICY.md:481 keeps STOP a runner
        // orchestration command, and the C request/reply server terminates on
        // the runner stdin STOP alone.
    }

    static final class CompletionMetrics {
        private final PerfUtil.Metrics metrics;
        private final int size;
        private final long activeEnd;
        private final long latencyNs;
        private final AtomicLong pacedReceived = new AtomicLong();
        private volatile long sampleStart;

        CompletionMetrics(PerfUtil.Metrics metrics, int size, long activeEnd,
                          long latencyNs) {
            this.metrics = metrics;
            this.size = size;
            this.activeEnd = activeEnd;
            this.latencyNs = latencyNs;
        }

        long startPaced(long epoch) {
            long start = epoch + PerfMultiPacing.SETTLE_NS;
            sampleStart = start;
            return start + latencyNs;
        }

        void recordCompletion(Message payload, long receivedAt) {
            int phase = PerfUtil.headerPhase(payload, size);
            if (phase == PHASE_ACTIVE && receivedAt < activeEnd) {
                metrics.recordEvent();
            } else if (phase == PHASE_LATENCY) {
                long sentAt = PerfUtil.decodeHeader(payload, size, receivedAt).sentTsNanos();
                long start = sampleStart;
                long end = start + latencyNs;
                if (receivedAt >= start && receivedAt < end) {
                    pacedReceived.incrementAndGet();
                }
                if (sentAt >= start && sentAt < end && receivedAt >= sentAt) {
                    metrics.recordLatencySampleNanos((receivedAt - sentAt) / 2L);
                }
            }
        }
    }

    private static final class PacedAdmissions {
        private final AtomicLong accepted = new AtomicLong();
        private final AtomicLong late = new AtomicLong();

        void record(long due) {
            if (PerfMultiPacing.isLate(System.nanoTime(), due)) {
                late.incrementAndGet();
            }
            accepted.incrementAndGet();
        }
    }

    /**
     * Opt-in counters that expose the per-socket inflight depth and exact
     * BACKPRESSURED result count without changing the submit loop.
     */
    private static final class SubmitDiagnostics {
        private final java.util.function.BiConsumer<List<Message>, Throwable>[]
            consumers;
        private final AtomicLong[] inflight;
        private final long[] maxInflight;
        private long submits;
        private long backpressured;

        @SuppressWarnings("unchecked")
        private SubmitDiagnostics(int clientCount,
                                  java.util.function.BiConsumer<List<Message>,
                                      Throwable> delegate) {
            consumers = new java.util.function.BiConsumer[clientCount];
            inflight = new AtomicLong[clientCount];
            maxInflight = new long[clientCount];
            for (int i = 0; i < clientCount; i++) {
                AtomicLong slot = new AtomicLong();
                inflight[i] = slot;
                consumers[i] = (parts, error) -> {
                    try {
                        delegate.accept(parts, error);
                    } finally {
                        slot.decrementAndGet();
                    }
                };
            }
        }

        private java.util.function.BiConsumer<List<Message>, Throwable>
            beforeSubmit(int index) {
            long depth = inflight[index].incrementAndGet();
            if (depth > maxInflight[index]) {
                maxInflight[index] = depth;
            }
            submits++;
            return consumers[index];
        }

        private void recordBackpressure() {
            backpressured++;
        }

        private void report(PerfUtil.Config config, java.io.PrintStream out) {
            long deepest = 0;
            long residual = 0;
            for (int i = 0; i < inflight.length; i++) {
                deepest = Math.max(deepest, maxInflight[i]);
                residual += inflight[i].get();
            }
            out.println("REQREP_DIAG,size=" + config.size()
                + ",clients=" + inflight.length
                + ",submits=" + submits
                + ",backpressured=" + backpressured
                + ",max_inflight_per_socket=" + deepest
                + ",residual_inflight=" + residual);
        }
    }

    private static RequestSubmission submit(Socket client,
                                            boolean routedClients,
                                            Message payload,
                                            Duration timeout,
                                            AtomicLong outstanding,
                                            java.util.function.BiConsumer<
                                                List<Message>, Throwable>
                                                completion) {
        RequestSubmission submission;
        try (payload;
             Message tail = PerfUtil.measurementPartCount() == 2
                 ? PerfUtil.measurementTail() : null) {
            if (routedClients) {
                if (tail != null) {
                    submission = ((RouterSocket) client).request(SERVER_RID)
                        .message(payload).message(tail).timeout(timeout)
                        .submit();
                } else {
                    submission = ((RouterSocket) client).request(SERVER_RID)
                        .message(payload).timeout(timeout).submit();
                }
            } else if (tail != null) {
                submission = ((DealerSocket) client).request().message(payload)
                    .message(tail).timeout(timeout).submit();
            } else {
                submission = ((DealerSocket) client).request().message(payload)
                    .timeout(timeout).submit();
            }
        }

        outstanding.incrementAndGet();
        submission.reply().whenComplete(completion);
        return submission;
    }

    /** One native template per requester supplies independently owned submits. */
    private static final class RequestPayloadTemplates implements AutoCloseable {
        private final Message[] templates;

        private RequestPayloadTemplates(int size, int clientCount) {
            templates = new Message[clientCount];
            for (int index = 0; index < clientCount; index++) {
                templates[index] = PerfUtil.payloadTemplate(size);
            }
        }

        private void prepare(int index, byte phase, long sentNanoTime) {
            PerfUtil.writePayload(templates[index], templates[index].size(),
                phase, sentNanoTime);
        }

        private Message copyForSubmit(int index) {
            // The binding may retain this clone through WRITABLE admission;
            // it must not alias a later template rewrite.
            return Message.from(templates[index]);
        }

        @Override
        public void close() {
            Message.closeAll(templates);
        }
    }

    private static boolean isExpectedRequestFailure(Throwable error) {
        return error instanceof ZlinkRequestException request
            && request.getResult() == RequestResult.TIMED_OUT;
    }

    private static boolean diagnosticsEnabled() {
        String configured = System.getenv("PERF_MULTI_REQREP_DIAG");
        return configured != null && !configured.isBlank()
            && !configured.equals("0");
    }

    private static int resolveRequestTimeoutMs() {
        String configured = System.getenv("PERF_MULTI_REQREP_TIMEOUT_MS");
        if (configured == null || configured.isBlank()) {
            return 200;
        }
        return Math.max(1, Integer.parseInt(configured));
    }

    private static int remainingTimeoutMs(long deadline) {
        long remainingNs = deadline - System.nanoTime();
        if (remainingNs <= 0L) {
            return 0;
        }
        return (int) Math.min(Integer.MAX_VALUE,
            (remainingNs + NS_PER_MS - 1) / NS_PER_MS);
    }
}
