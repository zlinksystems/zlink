using System.Diagnostics;
using Systems.Zlink;

internal sealed class SingleBatch
{
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
    private const int SingleWarmupMs = 1000;
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
    private const int SingleBatchByteBudget = 4 * 1024 * 1024;
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
    internal const int SingleBatchMax = 1024;

    private const uint RunId = 1;
    private const uint ActivePhase = 1;
    private readonly PerfOptions _options;
    private readonly byte[] _payload;
    private readonly List<double> _samples;
    private uint _rng = LatencyReservoirSeed;
    private ulong _sequence;
    private uint _phase;
    private ulong _startNs;
    private long _deadline;
    private long _finishDeadline;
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
        : this(options, Math.Clamp(SingleBatchByteBudget / options.Size, 1, SingleBatchMax))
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
            || !PerfSocketIo.TryMeasurementPayload(parts, out Message payload))
            return;

        var body = payload.AsReadOnlySpan();
        if (body.Length != _options.Size
            || !TryDecodeMetricHeader(body, out var header)
            || header.RunId != RunId || header.Phase != ActivePhase
            || header.MsgSize != (uint)_options.Size)
            return;

        ulong receivedNs = EpochNsFromTimestamp(receivedAt);
        if (header.SentTsNs == 0 || header.SentTsNs < _startNs || header.SentTsNs > receivedNs)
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
            ulong index = NextLatencyReservoirSlot(ref _rng, (ulong)_received);
            if (index < (ulong)_samples.Count)
                _samples[(int)index] = latency;
        }
    }

    internal int Run(ISocket sender, ISocket receiver, Action runBatch)
    {
        var senderHwm = (sender.Options.SendHighWaterMark, sender.Options.ReceiveHighWaterMark);
        var receiverHwm = (receiver.Options.SendHighWaterMark, receiver.Options.ReceiveHighWaterMark);
        Console.Error.WriteLine($"SOCKET_OPTIONS,sender,{senderHwm.Item1},{senderHwm.Item2},{Count}");
        Console.Error.WriteLine($"SOCKET_OPTIONS,receiver,{receiverHwm.Item1},{receiverHwm.Item2},{Count}");
        if (!SingleSockets.AllowManualSocketOverrides
            && (senderHwm != (0UL, 0UL) || receiverHwm != (0UL, 0UL)))
            throw new InvalidOperationException(
                $"Single perf requires HWM readback (0, 0) on both sockets. "
                + $"Sender: {senderHwm}; receiver: {receiverHwm}.");

        long warmupDeadline = DeadlineTicksFromMilliseconds(SingleWarmupMs);
        while (Stopwatch.GetTimestamp() < warmupDeadline)
            runBatch();

        _phase = ActivePhase;
        long start = Stopwatch.GetTimestamp();
        _startNs = EpochNsFromTimestamp(start);
        _deadline = start + _options.DurationSeconds * Stopwatch.Frequency;
        _finishDeadline = _deadline + (long)_options.RcvTimeoutMs * Stopwatch.Frequency / 1000;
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
        ReceivePart receive)
    {
        using var receivePoller = Zlink.CreatePoller();
        receivePoller.Add(receiver, PollEventFlags.PollIn, 0);
        var events = new PollEvent[1];
        return Run(sender, receiver, () =>
        {
            for (int i = 0; i < Count; i++)
                RequireSent(send(StampPayload()));

            for (int i = 0; i < Count; i++)
            {
                var parts = ReceiveBatchPart(receive, receivePoller, events, first: i == 0);
                Record(parts, Stopwatch.GetTimestamp());
            }
        });
    }

    internal static readonly RoutingId SenderId = RoutingId.From("SENDER"u8);
    internal static readonly RoutingId ReceiverId = RoutingId.From("RECEIVER"u8);

    internal static IReadOnlyList<Message> CheckEnvelope(Received received,
        RoutingId? peer = null, bool request = false)
    {
        if (!Nullable.Equals(received.RoutingId, peer) || (received.ReplyToken != null) != request)
            throw new InvalidOperationException("Unexpected peer or reply token.");
        return received.Parts;
    }

    internal delegate int SendBatchPart(ReadOnlySpan<byte> payload);
    internal delegate IReadOnlyList<Message>? ReceivePart(RecvFlags flags);

    internal static void RequireSent(int result)
    {
        if (result <= 0)
            throw new InvalidOperationException("Socket submit returned BACKPRESSURED.");
    }

    internal IReadOnlyList<Message> ReceiveBatchPart(ReceivePart receive, IPoller poller,
        PollEvent[] events, bool first)
    {
        if (first && IsBeforeActiveDeadline)
            return ReceiveBlocking(receive);

        // Drain before checking the finish budget, even when the poll timed out.
        while (true)
        {
            if (receive(RecvFlags.DontWait) is { } parts)
                return parts;

            TimeSpan timeout = BatchWaitTimeout();
            if (timeout == Timeout.InfiniteTimeSpan)
                return ReceiveBlocking(receive);
            if (timeout == TimeSpan.Zero)
                throw new TimeoutException("Timed out finishing the receive batch.");

            poller.Wait(events, timeout);
        }
    }

    private static IReadOnlyList<Message> ReceiveBlocking(ReceivePart receive) =>
        receive(RecvFlags.None)
            ?? throw new InvalidOperationException("Blocking batch receive returned no data.");

    internal bool IsBeforeActiveDeadline =>
        _phase != ActivePhase || Stopwatch.GetTimestamp() < _deadline;

    internal TimeSpan BatchWaitTimeout()
    {
        if (_phase != ActivePhase)
            return Timeout.InfiniteTimeSpan;

        // A wait begun during active is unbounded. The runner handles case stalls.
        long now = Stopwatch.GetTimestamp();
        if (now < _deadline)
            return Timeout.InfiniteTimeSpan;
        if (now >= _finishDeadline)
            return TimeSpan.Zero;
        return TimeSpan.FromMilliseconds(Math.Floor(
            Stopwatch.GetElapsedTime(now, _finishDeadline).TotalMilliseconds));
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
            socket.ReceiveTimeout = null;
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
