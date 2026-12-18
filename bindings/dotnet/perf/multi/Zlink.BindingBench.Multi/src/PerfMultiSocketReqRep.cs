using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using Systems.Zlink;
using static PerfRunner;

internal static class PerfMultiSocketReqRep
{
    private static readonly RoutingId ServerRoutingId = RoutingId.From("SERVER"u8);
    private const uint RunId = 1;
    private static int s_debugClientSubmitLogs;
    private static int s_debugClientReplyLogs;
    private static readonly bool s_debugEnabled =
        !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("PERF_DEBUG"));

    internal static int RunDealerRouterServer(PerfOptions options)
    {
        return RunServer(options, routerRouter: false, "multi-dealer-router-reqrep");
    }

    internal static Task<int> RunDealerRouterClient(PerfOptions options)
    {
        return RunClientAsync(options, routerRouter: false);
    }

    internal static int RunRouterRouterServer(PerfOptions options)
    {
        return RunServer(options, routerRouter: true, "multi-router-router-reqrep");
    }

    internal static Task<int> RunRouterRouterClient(PerfOptions options)
    {
        return RunClientAsync(options, routerRouter: true);
    }

    private static int RunServer(PerfOptions options, bool routerRouter,
        string endpointName)
    {
        int size = Math.Max(1, options.Size);
        int rcvTimeoutMs = ResolveMultiRcvTimeoutMs(options);
        string endpoint = MultiEndpointFor(options.Transport, endpointName, options);

        using var ctx = Zlink.CreateContext();
        ApplyMultiServerContextOptions(ctx, options);
        using var server = ctx.CreateRouterSocket();
        ApplyMultiSocketOptions(server, options);
        ConfigureTlsServerIfNeeded(server, options.Transport);
        if (routerRouter)
            server.SetRoutingId(ServerRoutingId);

        server.Options.ReceiveTimeout = TimeSpan.FromMilliseconds(rcvTimeoutMs);
        // Match the C request/reply server: configure the message unit before
        // bind, then recalculate the socket policy before advertising READY.
        // The server receives as soon as clients connect and does not gate on
        // a connection-ready event count.
        server.Bind(endpoint);
        endpoint = server.Options.LastEndpoint;
        RecalculateAutoHwm(ctx);
        PrintAutoHwmSnapshot(server, "server", options.Transport, size);
        WriteStdoutLine($"READY,{endpoint}");
        using var control = new RunnerControlState(size);
        using var poller = Zlink.CreatePoller();
        var events = new PollEvent[1];
        var pending = new Queue<Received>();
        var routes = new Dictionary<RoutingId, int>();
        var received = Received.Create();
        PollEventFlags mask = PollEventFlags.PollIn;
        poller.Add(server, mask, 0);
        long drainDeadline = 0;
        try
        {
            while (!control.StopRequested || pending.Count > 0)
            {
                int waitMs = AuxiliaryPollMs;
                var desired = PollEventFlags.PollIn;
                if (pending.Count > 0)
                    desired |= PollEventFlags.PollOut;
                if (control.StopRequested)
                {
                    if (drainDeadline == 0)
                        drainDeadline = DeadlineTicksFromMilliseconds(ResolveReplierDrainTimeoutMs());
                    waitMs = RemainingPollTimeoutMs(drainDeadline);
                    if (waitMs == 0)
                        throw new TimeoutException("Request replies did not drain.");
                    desired = PollEventFlags.PollOut;
                }
                if (mask != desired)
                {
                    poller.Modify(server, desired);
                    mask = desired;
                }
                if (poller.Wait(events, TimeSpan.FromMilliseconds(waitMs)) == 0)
                    continue;
                if ((events[0].Revents & PollEventFlags.PollIn) != 0)
                {
                    while (!control.StopRequested && TryReceiveNoWait(server, received))
                    {
                        if (received.RoutingId is not RoutingId route || received.ReplyToken == null
                            || !PerfSocketIo.TryMeasurementPayload(received.Parts, out _))
                            throw new InvalidOperationException("Invalid request envelope.");
                        if (!routes.TryGetValue(route, out int queued)
                            && ReplyReceived(received, control))
                            continue;
                        routes[route] = queued + 1;
                        pending.Enqueue(received);
                        received = Received.Create();
                    }
                }
                if ((events[0].Revents & PollEventFlags.PollOut) != 0 && pending.Count > 0)
                {
                    Received reply = pending.Peek();
                    RoutingId route = reply.RoutingId!.Value;
                    bool sent = ReplyReceived(reply, control);
                    pending.Dequeue();
                    if (!sent)
                        pending.Enqueue(reply);
                    else
                    {
                        if (--routes[route] == 0)
                            routes.Remove(route);
                        reply.Dispose();
                    }
                }
            }
            return 0;
        }
        finally
        {
            received.Dispose();
            foreach (Received reply in pending)
                reply.Dispose();
        }
    }

    internal static async Task<int> RunClientAsync(PerfOptions options,
        bool routerRouter, Action<PerfPhase>? onAdmission = null,
        Action<PerfPhase, ZlinkRequestException.ErrorCode?>? onReply = null)
    {
        int size = Math.Max(1, options.Size);
        int durationSeconds = ResolveMultiDurationSeconds(options);
        int latencySeconds = ResolveMultiLatencyDurationSeconds(options);
        int readyTimeoutMs = ResolveMultiConnectReadyTimeoutMs(options);
        ulong monitorHwmBytes = ResolveMultiMonitorHwmBytes();
        int latencySampleCap = ResolveMultiLatencySampleCap(options);
        int clientCount = ResolveMultiClients(options);
        string endpoint = options.Endpoint;

        using var ctx = Zlink.CreateContext();
        using var pollManager = new PollManager();
        ApplyMultiClientContextOptions(ctx, options);
        var clients = new List<IZlinkSocket>(clientCount);
        var monitors = new List<MonitorSocket>(clientCount);
        var slots = new List<ClientSlot>(clientCount);
        try
        {
            for (int i = 0; i < clientCount; i++)
            {
                IZlinkSocket client;
                if (routerRouter)
                {
                    var router = ctx.CreateRouterSocket();
                    // Match the C request/reply harness: the client routing
                    // identity and the peer routing identity are configured
                    // before Connect so routed readiness has the same meaning.
                    router.SetRoutingId(RoutingId.From(
                        System.Text.Encoding.ASCII.GetBytes($"client_{i}")));
                    router.Options.SetConnectRoutingId(ServerRoutingId);
                    client = router;
                }
                else
                {
                    var dealer = ctx.CreateDealerSocket();
                    dealer.SetRoutingId(RoutingId.From(
                        System.Text.Encoding.ASCII.GetBytes($"CLIENT-{i}")));
                    client = dealer;
                }

                if (client is ISocket socket)
                {
                    ApplyMultiSocketOptions(socket, options);
                    ConfigureTlsClientIfNeeded(socket, options.Transport);
                    socket.Options.ReceiveTimeout =
                        TimeSpan.FromMilliseconds(ResolveMultiRcvTimeoutMs(options));
                }
                if (client is IConnectableSocket connectable)
                {
                    var monitor = connectable.MonitorOpen(
                        SocketEvent.ConnectionReady, monitorHwmBytes);
                    connectable.Connect(endpoint);
                    monitors.Add(monitor);
                }
                clients.Add(client);
            }

            var socketList = new List<ISocket>(clients.Count);
            foreach (var client in clients)
                socketList.Add((ISocket)client);
            List<ISocket> activeClients = WaitClientConnectReadyAll(
                pollManager, socketList, monitors, readyTimeoutMs);
            if (activeClients.Count != clients.Count)
            {
                Console.Error.WriteLine("multi_client_error:no_ready_connections");
                return 2;
            }
            DisposeAllQuietly(monitors);
            monitors.Clear();

            RecalculateAutoHwm(ctx);
            if (clients.Count > 0)
                PrintAutoHwmSnapshot((ISocket)clients[0], "endpoint",
                    options.Transport, size);

            for (int i = 0; i < clients.Count; i++)
            {
                var slot = new ClientSlot(clients[i], size);
                slots.Add(slot);
            }

            var active = await RunClientWindowAsync(slots, routerRouter,
                size, durationSeconds, latencySeconds, latencySampleCap,
                PerfPhase.Active, null, onAdmission, onReply).ConfigureAwait(false);
            if (active.completed <= 0 || active.accepted <= 0)
            {
                DebugLogLimited(ref s_debugClientReplyLogs,
                    $"socket_reqrep_client: active failed completed={active.completed} accepted={active.accepted}");
                return 2;
            }
            var schedule = new MultiPacedSchedule(
                MultiTargetRate(active.completed, durationSeconds));
            var paced = await RunClientWindowAsync(slots, routerRouter,
                size, durationSeconds, latencySeconds, latencySampleCap,
                PerfPhase.Latency, schedule, onAdmission, onReply).ConfigureAwait(false);
            PrintMultiBenchDiag(options.Pattern, size, active.accepted,
                durationSeconds, schedule, active.completed,
                paced.pacedReceived / (double)latencySeconds);

            var latency = ComputeMultiLatencyStats(paced.latencySamples,
                paced.latencyCount, paced.latencySum);
            double throughput = active.completed / (double)Math.Max(1, durationSeconds);
            PrintResult(options.Pattern, options.Transport, size, throughput,
                latency.mean, latency.p95, latency.p99, paced.latencyCount);
            // PERF_MULTI_TEST_POLICY.md:379,386-388 / PERF_POLICY.md:483-486 —
            // emit CLIENT_DONE, keep the request completion target sockets
            // open, and close them only after the runner has stopped the
            // server and sent STOP. C reference:
            // bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:792,:722-731.
            WriteStdoutLine($"CLIENT_DONE,{size}");
            if (!WaitForRunnerStopAfterDone())
                return 2;
            return 0;
        }
        finally
        {
            DisposeAllQuietly(monitors);
            foreach (var client in clients)
                (client as IDisposable)?.Dispose();
        }
    }

    private static Task<(long completed, long accepted, long pacedReceived,
        List<double> latencySamples, long latencyCount, double latencySum)>
        RunClientWindowAsync(List<ClientSlot> slots, bool routerRouter,
        int msgSize, int durationSeconds, int latencySeconds, int latencyCap,
        PerfPhase phase, MultiPacedSchedule? schedule, Action<PerfPhase>? onAdmission,
        Action<PerfPhase, ZlinkRequestException.ErrorCode?>? onReply)
    {
        var samples = new List<double>(Math.Max(0, latencyCap));
        object gate = new();
        Exception? completionError = null;
        int hasCompletionError = 0;
        long submittedRequests = 0;
        long retiredRequests = 0;
        long completed = 0;
        long accepted = 0;
        long pacedReceived = 0;
        long sampleSeen = 0;
        double sampleSum = 0.0;
        uint rng = LatencyReservoirSeed;
        long windowTicks = schedule == null ? durationSeconds * Stopwatch.Frequency
            : latencySeconds * Stopwatch.Frequency + Stopwatch.Frequency / 2;
        long metricDeadline = Stopwatch.GetTimestamp() + windowTicks;
        TimeSpan requestTimeout = schedule == null
            ? TimeSpan.FromSeconds(PhaseDrainLimitSeconds)
            : ResolveReqRepTimeout();
        using var completionPoller = Zlink.CreatePoller();
        var completionEvents = new PollEvent[Math.Max(1, slots.Count)];
        for (int i = 0; i < slots.Count; i++)
        {
            slots[i].NextSeq = 1;
            completionPoller.Add(slots[i].Socket,
                PollEventFlags.PollCompletion, (nuint)i);
        }
        bool HasCompletionError() => Volatile.Read(ref hasCompletionError) != 0;

        void RecordAdmission(ClientSlot slot)
        {
            slot.NextSeq++;
            if (phase == PerfPhase.DrainFence)
                return;
            onAdmission?.Invoke(phase);
            long nowTicks = Stopwatch.GetTimestamp();
            schedule?.Accepted(EpochNsFromTimestamp(nowTicks));
            if (nowTicks < metricDeadline)
                Interlocked.Increment(ref accepted);
        }

        void RecordCompletionError(Exception ex)
        {
            lock (gate)
            {
                completionError ??= ex;
                Volatile.Write(ref hasCompletionError, 1);
            }
        }

        RequestSubmission Submit(ClientSlot slot)
        {
            long sentTicks = Stopwatch.GetTimestamp();
            ulong seq = slot.NextSeq;
            StampMetricHeader(slot.Payload, RunId, phase,
                msgSize, seq, EpochNsFromTimestamp(sentTicks));
            using Message message = Message.From(slot.Payload);
            using Message? tail = PerfSocketIo.MeasurementPartCount == 2
                ? Message.Allocate(0) : null;
            RequestSubmission submission;
            if (routerRouter)
            {
                var request = ((IRouterSocket)slot.Socket)
                    .Request(ServerRoutingId).Message(message);
                if (tail != null)
                    request = request.Message(tail);
                submission = request.Timeout(requestTimeout).Async();
            }
            else
            {
                var request = ((IDealerSocket)slot.Socket).Request()
                    .Message(message);
                if (tail != null)
                    request = request.Message(tail);
                submission = request.Timeout(requestTimeout).Async();
            }
            if (s_debugEnabled)
                DebugLogLimited(ref s_debugClientSubmitLogs,
                    $"socket_reqrep_client: submitted seq={seq}");
            return submission;
        }

        async Task ObserveRequestAsync(ClientSlot slot,
            RequestSubmission submission)
        {
            // Retire the request after both stages have been observed.
            if (submission.Result == SubmitResult.Backpressured)
            {
                try
                {
                    await submission.Admitted.ConfigureAwait(false);
                    RecordAdmission(slot);
                }
                catch (Exception ex)
                {
                    RecordCompletionError(ex);
                }
                finally
                {
                    slot.CompleteAdmission();
                }
            }

            IReadOnlyList<Message>? parts = null;
            try
            {
                parts = await submission.Reply.ConfigureAwait(false);
                onReply?.Invoke(phase, null);
                if (s_debugEnabled)
                {
                    DebugLogLimited(ref s_debugClientReplyLogs,
                        $"socket_reqrep_client: completion parts={parts.Count}");
                }
                PerfMetricHeader header = default;
                bool matches = PerfSocketIo.TryMeasurementPayload(parts,
                        out Message replyPayload)
                    && PerfShared.TryDecodeMetricHeader(
                        replyPayload.AsReadOnlySpan(),
                        out header)
                    && header.RunId == RunId
                    && header.MsgSize == (uint)msgSize
                    && header.Phase == (uint)phase;
                if (phase == PerfPhase.DrainFence)
                {
                    if (!matches || replyPayload.AsReadOnlySpan().Length != slot.Payload.Length)
                        throw new InvalidOperationException("Invalid request/reply drain fence response.");
                    return;
                }
                if (matches)
                {
                    long completionTicks = Stopwatch.GetTimestamp();
                    ulong nowNs = EpochNsFromTimestamp(completionTicks);
                    if (schedule != null && MultiLatencySample(nowNs,
                            schedule.EpochNs, latencySeconds))
                        Interlocked.Increment(ref pacedReceived);
                    if (header.SentTsNs > 0 && nowNs >= header.SentTsNs
                        && (schedule == null
                            ? completionTicks < metricDeadline
                            : MultiLatencySample(header.SentTsNs,
                                schedule.EpochNs, latencySeconds)))
                    {
                        if (schedule != null)
                        {
                            lock (gate)
                            {
                                double sampleNs =
                                    (nowNs - header.SentTsNs) * 0.5;
                                ReservoirSampleMulti(samples, sampleNs,
                                    ref sampleSeen, ref sampleSum, latencyCap,
                                    ref rng);
                            }
                        }
                        Interlocked.Increment(ref completed);
                    }
                }
            }
            catch (ZlinkRequestException ex)
                when (phase != PerfPhase.DrainFence
                    && (ex.Result == ZlinkRequestException.ErrorCode.TimedOut
                    || (ex.Result == ZlinkRequestException.ErrorCode.Terminated
                        && Stopwatch.GetTimestamp() >= metricDeadline)))
            {
                onReply?.Invoke(phase, ex.Result);
                if (s_debugEnabled)
                    DebugLogLimited(ref s_debugClientReplyLogs,
                        $"socket_reqrep_client: completion excluded: {ex.Result}");
            }
            catch (Exception ex)
            {
                RecordCompletionError(ex);
            }
            finally
            {
                if (parts != null)
                    Zlink.MultipartClose(parts);
                Interlocked.Increment(ref retiredRequests);
            }
        }

        bool SubmitAndObserve(ClientSlot slot)
        {
            RequestSubmission submission = Submit(slot);
            if (submission.Result == SubmitResult.Ok)
                RecordAdmission(slot);
            else if (submission.Result == SubmitResult.Backpressured)
                slot.BeginAdmission();
            submittedRequests++;
            _ = ObserveRequestAsync(slot, submission);
            return submission.Result == SubmitResult.Ok;
        }

        // Submit once per socket per turn, then explicitly progress both
        // admission and reply completions. This preserves continuous load
        // without letting one socket starve the completion owner.
        var rotation = new MultiSenderRotation(slots.Count);
        long deadlineTicks = Stopwatch.GetTimestamp() + windowTicks;
        ulong deadlineNs = EpochNsFromTimestamp(deadlineTicks);
        while (Stopwatch.GetTimestamp() < deadlineTicks && !HasCompletionError())
        {
            bool submittedAny = false;
            int attempts = 0;
            for (; attempts < slots.Count; attempts++)
            {
                if (schedule != null)
                {
                    ulong nowNs = EpochNs();
                    if (nowNs >= deadlineNs || !schedule.Due(nowNs))
                        break;
                }
                ClientSlot slot = slots[rotation.Index];
                rotation.Advance();
                if (slot.AdmissionPending)
                    continue;
                try
                {
                    submittedAny |= SubmitAndObserve(slot);
                }
                catch (Exception ex)
                {
                    RecordCompletionError(ex);
                }
            }

            ulong pollNowNs = EpochNs();
            int waitMs = submittedAny ? 0
                : schedule?.PollWaitMilliseconds(pollNowNs, deadlineNs, attempts == slots.Count)
                    ?? MultiPacedSchedule.MillisecondsUntil(pollNowNs, deadlineNs);
            long waitStart = waitMs > 0 && schedule != null
                ? Stopwatch.GetTimestamp() : 0;
            _ = completionPoller.Wait(completionEvents,
                TimeSpan.FromMilliseconds(waitMs));
            if (waitStart != 0)
                schedule!.RecordPollWait(waitMs, waitStart);
        }

        bool active = phase == PerfPhase.Active;
        long drainDeadline = active
            ? deadlineTicks + PhaseDrainLimitSeconds * Stopwatch.Frequency
            : Stopwatch.GetTimestamp()
                + (long)(Math.Max(ResolveMultiSendDrainTimeoutMs(), requestTimeout.TotalMilliseconds * 4)
                    * Stopwatch.Frequency / 1000);

        void DrainRequests()
        {
            // The submitting thread owns the target count. Each observer
            // publishes retirement after releasing its reply and recording metrics.
            while (Volatile.Read(ref retiredRequests) != submittedRequests)
            {
                int waitMs = RemainingPollTimeoutMs(drainDeadline);
                if (waitMs == 0)
                    throw new TimeoutException("Multi request/reply operations did not drain.");
                _ = completionPoller.Wait(completionEvents, TimeSpan.FromMilliseconds(waitMs));
            }
            lock (gate)
            {
                if (completionError != null)
                    throw completionError;
            }
        }

        DrainRequests();
        if (active)
        {
            // The active observers have retired before switching the shared
            // submission and completion path to the fence phase.
            phase = PerfPhase.DrainFence;
            foreach (ClientSlot slot in slots)
            {
                int remainingMs = PerfMultiAdmissionSignal.RemainingTimeoutMilliseconds(drainDeadline);
                if (remainingMs == 0)
                    throw new TimeoutException("Multi request/reply drain fence timed out.");
                requestTimeout = TimeSpan.FromMilliseconds(remainingMs);
                _ = SubmitAndObserve(slot);
            }
            DrainRequests();
            if (Stopwatch.GetTimestamp() >= drainDeadline)
                throw new TimeoutException("Multi request/reply drain fence timed out.");
        }
        return Task.FromResult((Volatile.Read(ref completed),
            Volatile.Read(ref accepted), Volatile.Read(ref pacedReceived),
            samples, sampleSeen, sampleSum));
    }

    private static int RemainingPollTimeoutMs(long deadlineTicks)
    {
        long remainingTicks = deadlineTicks - Stopwatch.GetTimestamp();
        if (remainingTicks <= 0)
            return 0;
        double remainingMs = remainingTicks * 1000.0 / Stopwatch.Frequency;
        return Math.Min(50, Math.Max(1, (int)remainingMs));
    }

    /// <summary>
    ///     Blocks until the runner sends STOP/QUIT after CLIENT_DONE. Mirrors
    ///     bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:722-731.
    /// </summary>
    private static bool WaitForRunnerStopAfterDone()
    {
        string? line;
        while ((line = Console.In.ReadLine()) != null)
        {
            if (line == "STOP" || line == "QUIT")
                return true;
        }
        return false;
    }

    private static bool ReplyReceived(Received received, RunnerControlState control)
    {
        try
        {
            var reply = received.Reply().Message(received.FirstPart());
            if (received.Parts.Count == 2)
                reply.Message(received.Parts[1]);
            reply.Submit();
            return true;
        }
        catch (ZlinkSubmitException ex) when (ex.Result == ZlinkSubmitException.ErrorCode.Backpressured
            && IsWouldBlock(ex.NativeErrno))
        {
            return false;
        }
        catch (ZlinkSubmitException ex) when (control.StopRequested
            && ex.Result == ZlinkSubmitException.ErrorCode.NotConnected)
        {
            return true;
        }
    }

    private static bool TryReceiveNoWait(IRouterSocket receiver, Received result)
    {
        try
        {
            return receiver.Recv(result, RecvFlags.DontWait);
        }
        catch (ZlinkRecvException ex) when (PerfShared.IsInterrupted(ex.NativeErrno)
                                            || PerfShared.IsWouldBlock(ex.NativeErrno))
        {
            return false;
        }
        catch (ZlinkException ex) when (PerfShared.IsInterrupted(ex.NativeErrno)
                                        || PerfShared.IsWouldBlock(ex.NativeErrno))
        {
            return false;
        }
    }

    private static TimeSpan ResolveReqRepTimeout()
    {
        // PERF_MULTI_REQREP_TIMEOUT_MS configures paced requests only.
        int ms = PerfEnv.ReadPositive("PERF_MULTI_REQREP_TIMEOUT_MS", 200);
        return TimeSpan.FromMilliseconds(ms);
    }

    private sealed class ClientSlot
    {
        internal ClientSlot(IZlinkSocket socket, int size)
        {
            Socket = socket;
            Payload = new byte[Math.Max(size, PerfMetricHeaderSize)];
            Array.Fill(Payload, (byte)'c');
        }

        internal byte[] Payload { get; }
        internal IZlinkSocket Socket { get; }
        internal ulong NextSeq { get; set; } = 1;
        private int _admissionPending;

        internal bool AdmissionPending =>
            Volatile.Read(ref _admissionPending) != 0;

        internal void BeginAdmission()
        {
            if (Interlocked.Exchange(ref _admissionPending, 1) != 0)
                throw new InvalidOperationException(
                    "The socket already has a pending admission.");
        }

        internal void CompleteAdmission()
        {
            Volatile.Write(ref _admissionPending, 0);
        }

    }

    private static void DebugLogLimited(ref int counter, string message)
    {
        if (!s_debugEnabled)
            return;
        if (Interlocked.Increment(ref counter) <= 16)
            Console.Error.WriteLine(message);
    }
}
