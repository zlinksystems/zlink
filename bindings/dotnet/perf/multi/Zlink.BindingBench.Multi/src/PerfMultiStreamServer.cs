using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Systems.Zlink;
using static PerfRunner;

internal static class PerfMultiStreamServer
{
    private const string Pattern = "STREAM";
    // Keep the existing finite completion wait for runner STOP observation.
    private static readonly TimeSpan PollWait = TimeSpan.FromMilliseconds(50);

    internal static async Task<int> Run(PerfOptions options)
    {
        if (!IsCoreStreamServerTransport(options.Transport))
        {
            return PerfRunner.PrintUnsupported(Pattern, options.Transport,
                options.Size,
                "transport_not_supported");
        }

        int drainTimeoutMs = ResolveDrainTimeoutMs();
        int readyTimeoutMs = ResolveMultiConnectReadyTimeoutMs(options);
        int clientCount = ResolveMultiClients(options);
        ulong monitorHwmBytes = ResolveMultiMonitorHwmBytes();
        string endpoint = MultiEndpointFor(options.Transport, "multi-stream",
            options);

        using var ctx = Zlink.CreateContext();
        ApplyMultiServerContextOptions(ctx, options);
        using var server = ctx.CreateStreamSocket();
        ApplyMultiSocketOptions(server, options);
        server.Options.ReceiveMode = StreamReceiveMode.Packet;
        RecalculateAutoHwm(ctx);
        ConfigureTlsServerIfNeeded(server, options.Transport);
        using var monitor = server.MonitorOpen(SocketEvent.ConnectionReady,
            monitorHwmBytes);
        server.Options.TcpNoDelay = true;
        server.Bind(endpoint);
        endpoint = server.Options.LastEndpoint;

        var control = new ControlState();
        StartControlWatcher(control, options.Size);

        Task<bool> readyTask = Task.Run(() => WaitConnectReadyCount(
            monitor, clientCount, readyTimeoutMs, () =>
                Volatile.Read(ref control.StopRequested) != 0 ? -1
                : Volatile.Read(ref control.StartRequested)));
        WriteStdoutLine($"READY,{endpoint}");
        if (!await control.WaitForStartAsync(readyTimeoutMs)
                .ConfigureAwait(false))
        {
            if (Volatile.Read(ref control.StopRequested) == 0)
                Console.Error.WriteLine("multi_server_error:no_start");
            control.RequestStop();
            await readyTask.ConfigureAwait(false);
            return 1;
        }

        // Pair CLIENT_READY with the server's independent route readiness
        // before freezing the connected Auto-HWM state.
        if (!await readyTask.ConfigureAwait(false))
        {
            Console.Error.WriteLine("multi_server_error:connect_ready_timeout");
            control.RequestStop();
            return 1;
        }

        try
        {
            ctx.RecalculateAutoHwm();
            PrintAutoHwmSnapshot(server, "server-connected", options.Transport,
                options.Size);
            WriteStdoutLine($"SERVER_START_READY,{options.Size}");
        }
        catch (Exception ex)
        {
            DebugFailure("stream connected Auto-HWM recalc", ex);
            control.RequestStop();
            return 1;
        }

        using var drainCancellation = new CancellationTokenSource();
        Task dispatcher = DispatchAsync(server, clientCount, control,
            drainCancellation.Token);
        await Task.WhenAny(dispatcher, control.StopTask).ConfigureAwait(false);
        if (!dispatcher.IsCompleted)
            drainCancellation.CancelAfter(drainTimeoutMs);

        try
        {
            await dispatcher.ConfigureAwait(false);
        }
        catch (OperationCanceledException ex)
            when (ex.CancellationToken == drainCancellation.Token)
        {
            Console.Error.WriteLine(
                "multi_server_error:stream_echo:stream_stop_undelivered");
            return 1;
        }
        catch (Exception ex)
        {
            DebugFailure("dispatch stream packets", ex);
            control.RequestStop();
            return 1;
        }

        return 0;
    }

    private static int ResolveDrainTimeoutMs()
    {
        using var reader = new StreamReader(typeof(PerfMultiStreamServer).Assembly
            .GetManifestResourceStream("stream_drain_timeout_ms.txt")!);
        int limit = int.Parse(reader.ReadToEnd(), CultureInfo.InvariantCulture);
        return Math.Min(limit, PerfEnv.ReadNonNegative(
            "PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS", limit));
    }

    private static void StartControlWatcher(ControlState control, int size)
    {
        string controlFile = PerfEnv.ReadString("PERF_MULTI_CONTROL_FILE",
            string.Empty);
        string expectedStart = $"START,{size}";
        Thread watcher = new(() =>
        {
            if (!string.IsNullOrWhiteSpace(controlFile))
            {
                string previous = string.Empty;
                while (Volatile.Read(ref control.StopRequested) == 0)
                {
                    try
                    {
                        if (File.Exists(controlFile))
                        {
                            string contents = File.ReadAllText(controlFile);
                            if (!string.Equals(contents, previous,
                                    StringComparison.Ordinal))
                            {
                                previous = contents;
                                foreach (string line in contents.Split(
                                    new[] { '\r', '\n' },
                                    StringSplitOptions.RemoveEmptyEntries))
                                {
                                    if (!HandleControlLine(control, line,
                                            expectedStart))
                                        return;
                                }
                            }
                        }
                    }
                    catch (IOException)
                    {
                    }
                    catch (UnauthorizedAccessException)
                    {
                    }

                    Thread.Sleep(10);
                }
                return;
            }

            try
            {
                string? line;
                while ((line = Console.In.ReadLine()) != null)
                {
                    if (!HandleControlLine(control, line, expectedStart))
                        return;
                }
            }
            finally
            {
                control.RequestStop();
            }
        });
        watcher.IsBackground = true;
        watcher.Start();
    }

    private static bool HandleControlLine(ControlState control, string rawLine,
        string expectedStart)
    {
        string line = rawLine.Trim();
        if (string.Equals(line, expectedStart, StringComparison.Ordinal))
        {
            control.RequestStart();
            return true;
        }
        if (line.Equals("STOP", StringComparison.OrdinalIgnoreCase)
            || line.Equals("QUIT", StringComparison.OrdinalIgnoreCase))
        {
            control.RequestStop();
            return false;
        }
        return true;
    }

    private static Message BuildStreamPacket(Message header, Message payload)
    {
        ReadOnlySpan<byte> headerBytes = header.AsReadOnlySpan();
        ReadOnlySpan<byte> payloadBytes = payload.AsReadOnlySpan();
        if (headerBytes.Length > ushort.MaxValue
            || payloadBytes.Length > MaxStreamFrameBytes)
        {
            throw new InvalidOperationException("stream packet is too large");
        }

        Message packet = Message.Allocate(
            6 + headerBytes.Length + payloadBytes.Length);
        Span<byte> packetBytes = packet.AsSpan();
        packetBytes[0] = (byte)((headerBytes.Length >> 8) & 0xFF);
        packetBytes[1] = (byte)(headerBytes.Length & 0xFF);
        packetBytes[2] = (byte)((payloadBytes.Length >> 24) & 0xFF);
        packetBytes[3] = (byte)((payloadBytes.Length >> 16) & 0xFF);
        packetBytes[4] = (byte)((payloadBytes.Length >> 8) & 0xFF);
        packetBytes[5] = (byte)(payloadBytes.Length & 0xFF);
        headerBytes.CopyTo(packetBytes.Slice(6));
        payloadBytes.CopyTo(packetBytes.Slice(6 + headerBytes.Length));
        return packet;
    }

    private static async Task DispatchAsync(IStreamSocket server, int capacity,
        ControlState control, CancellationToken cancellationToken)
    {
        using var poller = Zlink.CreatePoller();
        const PollEventFlags inputEvents =
            PollEventFlags.PollIn | PollEventFlags.PollCompletion;
        poller.Add(server, inputEvents, 0);
        var events = new PollEvent[1];
        // IPoller exposes a synchronous wait. Schedule only the finite
        // readiness wait on the pool; the dispatcher resumes as a Task.
        Func<bool> waitForInput = () => poller.Wait(events, PollWait) != 0
            && (events[0].Revents & PollEventFlags.PollIn) != 0;
        using var received = StreamPacket.Create();
        var packets = new Queue<(RoutingId Route, Message Payload)>(capacity);
        bool inputReady = false;

        try
        {
            while (packets.Count != 0 || !control.IsStopping)
            {
                if (packets.Count == 0 && !inputReady)
                    inputReady = await Task.Run(waitForInput)
                        .ConfigureAwait(false);
                DrainInput();

                if (!packets.TryPeek(out var packet))
                    continue;

                try
                {
                    SendSubmission submission = server.Send(packet.Route)
                        .Message(packet.Payload).Async(cancellationToken);
                    if (submission.Result == SubmitResult.Backpressured)
                    {
                        // The binding drains WRITABLE and retries the retained send.
                        while (!submission.Admitted.IsCompleted && CanReceive())
                        {
                            inputReady = await Task.Run(waitForInput)
                                .ConfigureAwait(false);
                            DrainInput();
                        }
                        if (!submission.Admitted.IsCompleted)
                        {
                            poller.Modify(server, PollEventFlags.PollCompletion);
                            while (!submission.Admitted.IsCompleted)
                                await Task.Run(waitForInput).ConfigureAwait(false);
                            poller.Modify(server, inputEvents);
                        }
                    }
                    await submission.Admitted.ConfigureAwait(false);
                }
                catch (ZlinkSubmitException ex) when (IsStaleRoute(ex))
                {
                }

                packets.Dequeue().Payload.Dispose();
            }
        }
        finally
        {
            while (packets.TryDequeue(out var packet))
                packet.Payload.Dispose();
        }

        bool CanReceive() => packets.Count < capacity && !control.IsStopping;

        void DrainInput()
        {
            // Retain POLLIN across a full FIFO until admission frees a slot.
            while (inputReady && CanReceive())
            {
                inputReady = server.RecvPacket(received, RecvFlags.DontWait);
                if (!inputReady || control.IsStopping)
                    break;

                Message header = received.Header!;
                Message body = received.Body!;
                if (IsStopTokenPayload(body.AsReadOnlySpan()))
                {
                    control.RequestStop();
                    break;
                }
                packets.Enqueue((received.RoutingId!.Value,
                    BuildStreamPacket(header, body)));
            }
        }
    }

    // Read once per process: PERF_DEBUG is a launch-time knob and this guard is
    // reached from the packet path, so a per-call lookup would mix harness
    // instrumentation into the measurement.
    private static readonly bool DebugEnabled =
        Environment.GetEnvironmentVariable("PERF_DEBUG") != null;

    private static void DebugFailure(string operation, Exception error)
    {
        if (!DebugEnabled)
            return;
        if (error is ZlinkException zlinkError)
            Console.Error.WriteLine($"{Pattern} {operation} failed "
                + $"errno={zlinkError.NativeErrno}: {error}");
        else
            Console.Error.WriteLine($"{Pattern} {operation} failed: {error}");
    }

    private static bool IsStaleRoute(ZlinkSubmitException error)
    {
        return error.Result == ZlinkSubmitException.ErrorCode.NotConnected
            || error.Result == ZlinkSubmitException.ErrorCode.NotFound;
    }

    private sealed class ControlState
    {
        private readonly TaskCompletionSource _started = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _stopped = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        internal int StartRequested;
        internal int StopRequested;
        internal Task StopTask => _stopped.Task;
        internal bool IsStopping => Volatile.Read(ref StopRequested) != 0;

        internal void RequestStart()
        {
            if (Interlocked.Exchange(ref StartRequested, 1) == 0)
                _started.TrySetResult();
        }

        internal async Task<bool> WaitForStartAsync(int timeoutMs)
        {
            Task completed = await Task.WhenAny(_started.Task,
                Task.Delay(Math.Max(1, timeoutMs))).ConfigureAwait(false);
            return ReferenceEquals(completed, _started.Task)
                && Volatile.Read(ref StartRequested) != 0
                && Volatile.Read(ref StopRequested) == 0;
        }

        internal void RequestStop()
        {
            if (Interlocked.Exchange(ref StopRequested, 1) == 0)
            {
                _started.TrySetResult();
                _stopped.TrySetResult();
            }
        }
    }
}
