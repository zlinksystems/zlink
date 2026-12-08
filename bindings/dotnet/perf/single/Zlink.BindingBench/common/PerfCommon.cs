using System.Diagnostics;
using Systems.Zlink;

internal sealed class SingleBatch
{
    private const uint RunId = 1;
    private const uint ActivePhase = 1;
    private readonly PerfOptions _options;
    private readonly byte[] _payload;
    private readonly List<double> _samples;
    private readonly Random _random = new(1);
    private ulong _sequence;
    private uint _phase;
    private long _deadline;
    private long _received;
    private double _latencySum;

    internal SingleBatch(PerfOptions options, int defaultCount)
    {
        _options = options;
        Count = PerfEnv.ReadPositive("PERF_SINGLE_BATCH", defaultCount);
        _payload = new byte[options.Size];
        Array.Fill(_payload, (byte)'a');
        _samples = new List<double>(options.LatencySampleCap);
    }

    internal SingleBatch(PerfOptions options)
        : this(options, Math.Clamp(4 * 1024 * 1024 / options.Size, 1, 1024))
    {
    }

    internal int Count { get; }

    internal ReadOnlySpan<byte> StampPayload()
    {
        StampMetricHeader(_payload, RunId, _phase, _options.Size, ++_sequence,
            EpochNs());
        return _payload;
    }

    internal void Record(IReadOnlyList<Message> parts, long receivedAt)
    {
        if (_phase != ActivePhase || receivedAt >= _deadline
            || !PerfSocketIo.TryMeasurementPayload(parts, out Message payload)
            || payload.Size != _options.Size
            || !TryDecodeMetricHeader(payload.AsReadOnlySpan(), out var header)
            || header.RunId != RunId || header.Phase != ActivePhase
            || header.MsgSize != (uint)_options.Size)
            return;

        ulong receivedNs = EpochNsFromTimestamp(receivedAt);
        if (header.SentTsNs > receivedNs)
            return;

        double latency = receivedNs - header.SentTsNs;
        _received++;
        _latencySum += latency;

        if (_samples.Count < _options.LatencySampleCap)
        {
            _samples.Add(latency);
        }
        else if (_samples.Count > 0)
        {
            long index = _random.NextInt64(_received);
            if (index < _samples.Count)
                _samples[(int)index] = latency;
        }
    }

    internal int Run(ISocket sender, ISocket receiver, Action runBatch)
    {
        var senderHwm = (sender.Options.SendHighWaterMark, sender.Options.ReceiveHighWaterMark);
        var receiverHwm = (receiver.Options.SendHighWaterMark, receiver.Options.ReceiveHighWaterMark);
        Console.Error.WriteLine(
            $"SOCKET_OPTIONS,{_options.Pattern},{_options.Transport},{_options.Size},{Count},"
            + $"{senderHwm.Item1},{senderHwm.Item2},{receiverHwm.Item1},{receiverHwm.Item2}");
        if (!SingleSockets.AllowManualSocketOverrides
            && (senderHwm != (0UL, 0UL) || receiverHwm != (0UL, 0UL)))
            throw new InvalidOperationException(
                $"Single perf requires HWM readback (0, 0) on both sockets. "
                + $"Sender: {senderHwm}; receiver: {receiverHwm}.");

        long warmupDeadline = DeadlineTicksFromMilliseconds(1000);
        while (Stopwatch.GetTimestamp() < warmupDeadline)
            runBatch();

        _phase = ActivePhase;
        _deadline = DeadlineTicksFromSeconds(_options.DurationSeconds);
        while (Stopwatch.GetTimestamp() < _deadline)
            runBatch();

        if (_received == 0)
            throw new InvalidOperationException("Active window received no valid messages.");

        double mean = _latencySum / _received;
        var (_, p95, p99) = ComputeLatencyStats(_samples);
        PrintResult(_options.Pattern, _options.Transport, _options.Size,
            _received / (double)_options.DurationSeconds, mean,
            _samples.Count == 0 ? mean : p95, _samples.Count == 0 ? mean : p99,
            bandwidthMultiplier: 1.0, fixedFormat: false);
        return 0;
    }

    internal int RunOneWay(ISocket sender, ISocket receiver, SendBatchPart send,
        Func<RecvFlags, bool> receive, Func<IReadOnlyList<Message>> parts)
    {
        return Run(sender, receiver, () =>
        {
            for (int i = 0; i < Count; i++)
                RequireSent(send(StampPayload()));

            for (int i = 0; i < Count; i++)
            {
                ReceiveBatchPart(receive, i);
                long receivedAt = Stopwatch.GetTimestamp();
                Record(parts(), receivedAt);
            }
        });
    }

    internal delegate int SendBatchPart(ReadOnlySpan<byte> payload);

    internal static void RequireSent(int result)
    {
        if (result <= 0)
            throw new InvalidOperationException("Socket submit returned BACKPRESSURED.");
    }

    internal static void ReceiveBatchPart(Func<RecvFlags, bool> receive, int index)
    {
        // Drain what is already available. TCP can still be delivering the
        // batch after local admission, so wait for the next record at a gap.
        if (index != 0 && receive(RecvFlags.DontWait))
            return;
        if (!receive(RecvFlags.None))
            throw new TimeoutException("Timed out receiving a batch message.");
    }
}

internal static class SingleSockets
{
    internal static bool AllowManualSocketOverrides =>
        Environment.GetEnvironmentVariable("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES") == "1";

    internal static IContext CreateContext(PerfOptions options)
    {
        var context = Zlink.CreateContext();
        try
        {
            context.Options.IoThreads = options.IoThreads;
            if (options.MaxSockets > 0)
                context.Options.MaxSockets = options.MaxSockets;
            // Changing auto-HWM can start Core's runtime.
            context.Options.AutoHwmEnabled = false;
            return context;
        }
        catch
        {
            context.Dispose();
            throw;
        }
    }

    internal static void Connect(PerfOptions options, ISocket binder,
        IConnectableSocket connector)
    {
        bool manual = AllowManualSocketOverrides;
        int sendBuffer = manual ? PerfEnv.ReadByteSize("PERF_SINGLE_SNDBUF", -1) : -1;
        int receiveBuffer = manual ? PerfEnv.ReadByteSize("PERF_SINGLE_RCVBUF", -1) : -1;
        int receiveTimeout = options.Pattern == "PUBSUB"
            ? PerfEnv.ReadNonNegative("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", options.RcvTimeoutMs)
            : options.RcvTimeoutMs;

        ConfigureSocket(binder.Options);
        ConfigureSocket(connector.Options);
        ConfigureTlsServerIfNeeded(binder, options.Transport);
        ConfigureTlsClientIfNeeded(connector, options.Transport);

        using var boundMonitor = binder.MonitorOpen(SocketEvent.ConnectionReady);
        using var connectedMonitor = connector.MonitorOpen(SocketEvent.ConnectionReady);
        binder.Bind(EndpointFor(options.Transport, options.Pattern.ToLowerInvariant()));
        connector.Connect(binder.Options.LastEndpoint);
        WaitReady(boundMonitor, options.ConnectReadyTimeoutMs);
        WaitReady(connectedMonitor, options.ConnectReadyTimeoutMs);

        void ConfigureSocket(CommonSocketOptions socket)
        {
            socket.SendHighWaterMark = manual ? options.SingleSndHwm : 0;
            socket.ReceiveHighWaterMark = manual ? options.SingleRcvHwm : 0;
            socket.Linger = TimeSpan.Zero;
            socket.SendTimeout = TimeSpan.FromMilliseconds(options.SndTimeoutMs);
            socket.ReceiveTimeout = TimeSpan.FromMilliseconds(receiveTimeout);
            if (sendBuffer >= 0)
                socket.SendBufferSize = sendBuffer;
            if (receiveBuffer >= 0)
                socket.ReceiveBufferSize = receiveBuffer;
        }
    }

    private static void WaitReady(ISocketMonitor monitor, int timeoutMs)
    {
        using var poller = Zlink.CreatePoller();
        poller.Add(monitor, PollEventFlags.PollIn, 0);

        var events = new PollEvent[1];
        long deadline = DeadlineTicksFromMilliseconds(timeoutMs);
        long now;
        while ((now = Stopwatch.GetTimestamp()) < deadline)
        {
            if (poller.Wait(events, Stopwatch.GetElapsedTime(now, deadline)) == 0)
                continue;
            while (monitor.Recv(RecvFlags.DontWait) is { } evt)
            {
                if (evt.Event == MonitorEventType.ConnectionReady)
                    return;
            }
        }
        throw new TimeoutException("Socket monitor did not report CONNECTION_READY.");
    }
}
