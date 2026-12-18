/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static systems.zlink.perf.multi.PerfMultiPacing.NS_PER_MS;
import static systems.zlink.perf.multi.PerfMultiPacing.NS_PER_SECOND;
import static systems.zlink.perf.PerfUtil.PHASE_ACTIVE;
import static systems.zlink.perf.PerfUtil.PHASE_DRAIN_FENCE;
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

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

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
        var pending = new ArrayDeque<Received>();
        var byRoute = new HashMap<RoutingId, Integer>();
        Received received = new Received();
        long drainEnd = 0;
        try (var poller = PerfSocketPollSet.fromSockets(List.of(server), PollEventFlags.POLLIN)) {
            while (!stopRequested.get() || !pending.isEmpty()) {
                int wait = AUX_POLL_WAIT_MS;
                if (stopRequested.get()) {
                    if (drainEnd == 0) {
                        drainEnd = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    }
                    wait = PerfMultiPacing.pollWaitMillis(drainEnd, AUX_POLL_WAIT_MS);
                    if (wait == 0) {
                        throw new IllegalStateException("reqrep_server_drain_timeout");
                    }
                    poller.setEvents(0, PollEventFlags.POLLOUT);
                } else if (pending.isEmpty()) {
                    poller.setEvents(0, PollEventFlags.POLLIN);
                } else {
                    poller.setEvents(0, PollEventFlags.POLLIN, PollEventFlags.POLLOUT);
                }
                if (poller.poll(wait) == 0) {
                    continue;
                }
                if (poller.readyHasEventAt(0, PollEventFlags.POLLIN)) {
                    while (!stopRequested.get() && server.recv(received, RecvFlags.DONT_WAIT)) {
                        RoutingId route = received.getRoutingId().orElseThrow();
                        if (received.replyToken().isEmpty()
                            || !PerfUtil.measurementPartsValid(received.parts())) {
                            throw new IllegalStateException("invalid reqrep request metadata");
                        }
                        if (!byRoute.containsKey(route) && tryReply(received, stopRequested)) {
                            received.close();
                        } else {
                            pending.addLast(received);
                            byRoute.merge(route, 1, Integer::sum);
                            received = new Received();
                        }
                    }
                }
                if (!pending.isEmpty() && poller.readyHasEventAt(0, PollEventFlags.POLLOUT)) {
                    var reply = pending.getFirst();
                    if (tryReply(reply, stopRequested)) {
                        byRoute.computeIfPresent(reply.getRoutingId().orElseThrow(),
                            (route, count) -> count == 1 ? null : count - 1);
                        pending.removeFirst().close();
                    } else {
                        pending.addLast(pending.removeFirst());
                    }
                }
            }
        } finally {
            received.close();
            pending.forEach(Received::close);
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
            PerfUtil.Metrics metrics = new PerfUtil.Metrics(config);
            runClients(clients, config, routedClients, metrics, PerfMultiSocketReqRep::submit);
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

    static void runClients(List<Socket> clients, PerfUtil.Config config,
                           boolean routedClients, PerfUtil.Metrics metrics,
                           RequestSubmitter submitter) {
        HeavyContinuation heavy = HeavyContinuation.fromEnvironment(clients.size());
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicLong outstanding = new AtomicLong();
        AtomicLong pendingAdmissions = new AtomicLong();
        AtomicLong timeouts = new AtomicLong();
        AtomicIntegerArray backpressured = new AtomicIntegerArray(
            clients.size());
        RequestPayloadTemplates payloadTemplates =
            new RequestPayloadTemplates(config.size(), clients.size());
        long activeNs = config.durationSeconds() * NS_PER_SECOND;
        int latencySeconds = PerfUtil.intEnv("PERF_MULTI_LATENCY_DURATION_SECONDS",
            config.durationSeconds());
        Duration pacedTimeout = Duration.ofMillis(resolveRequestTimeoutMs());
        int clientCount = clients.size();
        long drainNs = Math.max(PerfMultiRoutedSendCoordinator.sendDrainTimeout().toNanos(),
            pacedTimeout.toNanos() * 4);
        SubmitDiagnostics diagnostics;
        try (payloadTemplates;
             PerfSocketPollSet completionPoller = PerfSocketPollSet.fromSockets(
                 clients, PollEventFlags.POLLCOMPLETION)) {
            long activeEnd = System.nanoTime() + activeNs;
            var completions = new CompletionMetrics(metrics, config.size(), activeEnd,
                latencySeconds * NS_PER_SECOND);
            BiConsumer<List<Message>, Throwable> completion =
                replyCompletion(completions, outstanding, timeouts, failure, true);
            BiConsumer<List<Message>, Throwable> heavyCompletion = heavy == null ? null
                : heavy.wrap(replyCompletion(completions, outstanding, timeouts, failure, false));
            diagnostics = DIAGNOSTICS
                ? new SubmitDiagnostics(clientCount, completion, heavyCompletion) : null;
            long activeAccepted = 0;
            for (int phase : new int[]{PHASE_ACTIVE, PHASE_LATENCY}) {
                payloadTemplates.startPhase();
                boolean paced = phase == PHASE_LATENCY;
                Duration timeout = paced ? pacedTimeout
                    : Duration.ofNanos(PerfMultiPacing.PHASE_DRAIN_LIMIT_NS);
                long epoch = System.nanoTime();
                var schedule = paced ? new PerfMultiPacing.Schedule(epoch, heavy == null
                    ? PerfMultiPacing.targetRate(metrics.eventCount(), config.durationSeconds())
                    : HeavyContinuation.OFFERED_REQUESTS_PER_SECOND) : null;
                long end = paced ? completions.startPaced(epoch) : activeEnd;
                var admissions = new Admissions(schedule, activeEnd);
                int next = 0;
                while (System.nanoTime() < end && failure.get() == null) {
                    boolean accepted = false;
                    for (int visit = 0; visit < clientCount; visit++) {
                        long now = System.nanoTime();
                        if (now >= end || (paced && now < schedule.dueAt(admissions.accepted.get()))) {
                            break;
                        }
                        int i = next;
                        next = (next + 1) % clientCount;
                        if (backpressured.get(i) != 0
                            || (i == 0 && heavy != null && heavy.busy.get())) {
                            continue;
                        }
                        payloadTemplates.prepare(i, (byte) phase, now);
                        BiConsumer<List<Message>, Throwable> callback = completion;
                        if (i == 0 && heavy != null) {
                            heavy.busy.set(true);
                            callback = heavyCompletion;
                        }
                        if (diagnostics != null) {
                            callback = diagnostics.beforeSubmit(i);
                        }
                        RequestSubmission submission = submitter.submit(clients.get(i), routedClients,
                            payloadTemplates.copyForSubmit(i), timeout, outstanding, callback);
                        SubmitResult result = submission.result();
                        if (result == SubmitResult.OK) {
                            payloadTemplates.accepted(i);
                            admissions.record();
                            accepted = true;
                            continue;
                        }
                        if (result != SubmitResult.BACKPRESSURED) {
                            throw new IllegalStateException("async request returned " + result);
                        }
                        backpressured.set(i, 1);
                        pendingAdmissions.incrementAndGet();
                        if (diagnostics != null) {
                            diagnostics.recordBackpressure();
                        }
                        submission.admitted().whenComplete((ignored, error) -> {
                            if (error == null) {
                                payloadTemplates.accepted(i);
                                admissions.record();
                            } else if (System.nanoTime() < end) {
                                failure.compareAndSet(null,
                                    PerfMultiAsyncSendLoop.completionCause(error));
                            }
                            backpressured.set(i, 0);
                            pendingAdmissions.decrementAndGet();
                        });
                    }
                    if (accepted) {
                        completionPoller.poll(0);
                    } else {
                        long now = System.nanoTime();
                        long due = paced ? schedule.dueAt(admissions.accepted.get()) : now;
                        completionPoller.poll(due > now
                            ? PerfMultiPacing.waitMillis(now, Math.min(due, end))
                            : PerfMultiPacing.pollWaitMillis(end, PerfMultiPacing.MAX_WAIT_MS));
                    }
                }
                long drainEnd = paced ? System.nanoTime() + drainNs
                    : activeEnd + PerfMultiPacing.PHASE_DRAIN_LIMIT_NS;
                awaitCompletions(completionPoller, outstanding, pendingAdmissions, failure, drainEnd);
                if (outstanding.get() != 0 || pendingAdmissions.get() != 0
                    || failure.get() != null) {
                    System.err.println("TIMEOUTS," + timeouts.get());
                    if (diagnostics != null) {
                        diagnostics.report(config, System.err);
                    }
                    throw new IllegalStateException("multi socket reqrep failed, phase=" + phase,
                        failure.get());
                }
                if (!paced) {
                    if (metrics.eventCount() == 0) {
                        throw new IllegalStateException("multi socket reqrep had no active replies");
                    }
                    drainFences(clients, routedClients, config.size(), submitter, payloadTemplates,
                        completionPoller, outstanding, pendingAdmissions, failure, drainEnd);
                    activeAccepted = admissions.accepted.get();
                } else {
                    PerfMultiPacing.printDiagnostics(config, activeAccepted, schedule.rate(),
                        admissions.accepted.get(), admissions.late.get(), metrics.eventCount(),
                        completions.pacedReceived.get(), latencySeconds);
                }
            }
        }
        if (heavy != null)
            heavy.report(config, metrics);
        // Diagnostic only: the aggregate never sees this line. A timed-out
        // request is dropped from the measurement, so the count states how
        // much of the submitted load never produced a reply.
        System.err.println("TIMEOUTS," + timeouts.get());
        if (diagnostics != null) {
            diagnostics.report(config, System.err);
        }
        // No wire stop token here: PERF_POLICY.md:481 keeps STOP a runner
        // orchestration command, and the C request/reply server terminates on
        // the runner stdin STOP alone.
    }

    private static void awaitCompletions(PerfSocketPollSet poller, AtomicLong outstanding,
                                         AtomicLong pendingAdmissions,
                                         AtomicReference<Throwable> failure, long deadline) {
        while ((outstanding.get() > 0 || pendingAdmissions.get() > 0) && failure.get() == null) {
            int wait = PerfMultiPacing.pollWaitMillis(deadline, PerfMultiPacing.MAX_WAIT_MS);
            if (wait == 0) {
                break;
            }
            poller.poll(wait);
        }
    }

    private static void drainFences(List<Socket> clients, boolean routedClients, int size,
                                    RequestSubmitter submitter, RequestPayloadTemplates payloads,
                                    PerfSocketPollSet poller, AtomicLong outstanding,
                                    AtomicLong pendingAdmissions,
                                    AtomicReference<Throwable> failure, long deadline) {
        BiConsumer<List<Message>, Throwable> completed = (parts, error) -> {
            try {
                if (error != null) {
                    failure.compareAndSet(null, PerfMultiAsyncSendLoop.completionCause(error));
                } else if (PerfUtil.headerPhase(PerfUtil.measurementPayload(parts), size)
                        != PHASE_DRAIN_FENCE) {
                    failure.compareAndSet(null, new IllegalStateException("invalid drain fence reply"));
                }
            } finally {
                if (parts != null) {
                    Message.closeAll(parts);
                }
                outstanding.decrementAndGet();
            }
        };
        for (int i = 0; i < clients.size() && failure.get() == null; i++) {
            int remainingMs = PerfMultiPacing.pollWaitMillis(deadline, Integer.MAX_VALUE);
            if (remainingMs == 0) {
                throw new IllegalStateException("reqrep drain fence timed out");
            }
            payloads.prepare(i, (byte) PHASE_DRAIN_FENCE, System.nanoTime());
            submitter.submit(clients.get(i), routedClients, payloads.copyForSubmit(i),
                Duration.ofMillis(remainingMs), outstanding, completed);
        }
        awaitCompletions(poller, outstanding, pendingAdmissions, failure, deadline);
        if (failure.get() != null) {
            throw new IllegalStateException("reqrep drain fence failed", failure.get());
        }
        if (outstanding.get() != 0 || System.nanoTime() >= deadline) {
            throw new IllegalStateException("reqrep drain fence timed out");
        }
    }

    private static BiConsumer<List<Message>, Throwable> replyCompletion(
            CompletionMetrics completions, AtomicLong outstanding, AtomicLong timeouts,
            AtomicReference<Throwable> failure, boolean sampleLatency) {
        return (parts, error) -> {
            try {
                long receivedAt = System.nanoTime();
                Message payload = error == null
                    ? PerfUtil.measurementPayload(parts) : null;
                if (payload != null) {
                    completions.recordCompletion(payload, receivedAt, sampleLatency);
                } else if (error != null) {
                    Throwable cause = PerfMultiAsyncSendLoop.completionCause(
                        error);
                    if (isExpectedRequestFailure(cause)) {
                        // Reported as TIMEOUTS at the end of the run. The
                        // aggregate never counts a timed-out request.
                        timeouts.incrementAndGet();
                    } else if (completions.inPhase(receivedAt)) {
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
    }

    private static final class HeavyContinuation {
        // At 800 requests/s, the 1.25 ms spacing lets the other socket
        // submit during the 2 ms continuation used by the comparison.
        private static final int OFFERED_REQUESTS_PER_SECOND = 800;
        private final long cpuNanos;
        private final ThreadMXBean clock = ManagementFactory.getThreadMXBean();
        // Keep one hot request in flight so the strand never accumulates a
        // backlog of CPU work that would outlive the measurement window.
        private final AtomicBoolean busy = new AtomicBoolean();

        private HeavyContinuation(int cpuMillis) {
            cpuNanos = TimeUnit.MILLISECONDS.toNanos(cpuMillis);
            if (!clock.isCurrentThreadCpuTimeSupported() || !clock.isThreadCpuTimeEnabled())
                throw new IllegalStateException("heavy continuation mode requires a thread CPU clock");
        }

        static HeavyContinuation fromEnvironment(int clients) {
            int cpuMillis = PerfUtil.intEnv("PERF_MULTI_REQREP_HEAVY_CONTINUATION_MS", 0);
            if (cpuMillis < 0 || (cpuMillis > 0 && clients < 2))
                throw new IllegalArgumentException("heavy continuation mode requires nonnegative CPU ms and at least two clients");
            return cpuMillis == 0 ? null : new HeavyContinuation(cpuMillis);
        }

        BiConsumer<List<Message>, Throwable> wrap(BiConsumer<List<Message>, Throwable> completion) {
            return (parts, error) -> {
                try {
                    if (error == null) {
                        long start = clock.getCurrentThreadCpuTime();
                        while (clock.getCurrentThreadCpuTime() - start < cpuNanos)
                            Thread.onSpinWait();
                    }
                    completion.accept(parts, error);
                } finally {
                    busy.set(false);
                }
            };
        }

        void report(PerfUtil.Config config, PerfUtil.Metrics metrics) {
            double[] percentiles = metrics.latencyPercentilesNanos(0.50, 0.99);
            System.out.printf(Locale.ROOT,
                "REQREP_OTHER_LATENCY,size=%d,cpu_ms=%d,offered_req_s=%d,samples=%d,p50_ms=%.6f,p99_ms=%.6f%n",
                config.size(), TimeUnit.NANOSECONDS.toMillis(cpuNanos),
                OFFERED_REQUESTS_PER_SECOND, metrics.latencySampleCount(), percentiles[0] / NS_PER_MS,
                percentiles[1] / NS_PER_MS);
        }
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

        boolean inPhase(long now) {
            long start = sampleStart;
            return now < (start == 0 ? activeEnd : start + latencyNs);
        }

        void recordCompletion(Message payload, long receivedAt) {
            recordCompletion(payload, receivedAt, true);
        }

        void recordCompletion(Message payload, long receivedAt, boolean sampleLatency) {
            var header = PerfUtil.decodeHeader(payload, size, receivedAt);
            if (header == null) {
                return;
            }
            int phase = header.phase();
            if (phase == PHASE_ACTIVE && receivedAt < activeEnd) {
                if (!PerfMultiPacing.hasSendTimestamp(header, receivedAt)) {
                    return;
                }
                metrics.recordEvent();
            } else if (phase == PHASE_LATENCY) {
                long sentAt = header.sentTsNanos();
                long start = sampleStart;
                long end = start + latencyNs;
                if (receivedAt >= start && receivedAt < end) {
                    pacedReceived.incrementAndGet();
                }
                if (sampleLatency && sentAt >= start && sentAt < end && receivedAt >= sentAt) {
                    metrics.recordLatencySampleNanos((receivedAt - sentAt) / 2L);
                }
            }
        }
    }

    private static final class Admissions {
        private final PerfMultiPacing.Schedule schedule;
        private final long activeEnd;

        Admissions(PerfMultiPacing.Schedule schedule, long activeEnd) {
            this.schedule = schedule;
            this.activeEnd = activeEnd;
        }

        private final AtomicLong accepted = new AtomicLong();
        private final AtomicLong late = new AtomicLong();

        void record() {
            long now = System.nanoTime();
            if (schedule == null && now >= activeEnd) {
                return;
            }
            long ordinal = accepted.getAndIncrement();
            if (schedule != null && PerfMultiPacing.isLate(now, schedule.dueAt(ordinal))) {
                late.incrementAndGet();
            }
        }
    }

    /**
     * Opt-in counters that expose the per-socket inflight depth and exact
     * BACKPRESSURED result count without changing the submit loop.
     */
    private static final class SubmitDiagnostics {
        private final BiConsumer<List<Message>, Throwable>[]
            consumers;
        private final AtomicLong[] inflight;
        private final long[] maxInflight;
        private long submits;
        private long backpressured;

        @SuppressWarnings("unchecked")
        private SubmitDiagnostics(int clientCount,
                                  BiConsumer<List<Message>, Throwable> completion,
                                  BiConsumer<List<Message>, Throwable> heavyCompletion) {
            consumers = new BiConsumer[clientCount];
            inflight = new AtomicLong[clientCount];
            maxInflight = new long[clientCount];
            for (int i = 0; i < clientCount; i++) {
                AtomicLong slot = new AtomicLong();
                inflight[i] = slot;
                var delegate = i == 0 && heavyCompletion != null ? heavyCompletion : completion;
                consumers[i] = (parts, error) -> {
                    try {
                        delegate.accept(parts, error);
                    } finally {
                        slot.decrementAndGet();
                    }
                };
            }
        }

        private BiConsumer<List<Message>, Throwable>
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

    @FunctionalInterface
    interface RequestSubmitter {
        RequestSubmission submit(Socket client, boolean routed, Message payload,
                                 Duration timeout, AtomicLong outstanding,
                                 BiConsumer<List<Message>, Throwable> completion);
    }

    static RequestSubmission submit(Socket client,
                                            boolean routedClients,
                                            Message payload,
                                            Duration timeout,
                                            AtomicLong outstanding,
                                            BiConsumer<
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
    static final class RequestPayloadTemplates implements AutoCloseable {
        private final Message[] templates;
        private final long[] nextSequence;

        RequestPayloadTemplates(int size, int clientCount) {
            templates = new Message[clientCount];
            nextSequence = new long[clientCount];
            for (int index = 0; index < clientCount; index++) {
                templates[index] = PerfUtil.payloadTemplate(size);
            }
        }

        void startPhase() {
            Arrays.fill(nextSequence, 1L);
        }

        void prepare(int index, byte phase, long sentNanoTime) {
            PerfUtil.writePayload(templates[index], templates[index].size(),
                phase, nextSequence[index], sentNanoTime);
        }

        void accepted(int index) {
            // Deferred admission advances before the callback releases this requester.
            nextSequence[index]++;
        }

        Message copyForSubmit(int index) {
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
        // PERF_MULTI_REQREP_TIMEOUT_MS configures paced requests only.
        String configured = System.getenv("PERF_MULTI_REQREP_TIMEOUT_MS");
        if (configured == null || configured.isBlank()) {
            return 200;
        }
        return Math.max(1, Integer.parseInt(configured));
    }
}
