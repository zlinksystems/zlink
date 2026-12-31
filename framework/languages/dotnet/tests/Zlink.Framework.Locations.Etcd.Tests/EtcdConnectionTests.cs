extern alias etcdprovider;

using System.Buffers.Binary;
using System.Diagnostics;
using System.Diagnostics.Tracing;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using EtcdConnection = etcdprovider::Zlink.Framework.Locations.Etcd.EtcdConnection;
using EtcdConnector = etcdprovider::Zlink.Framework.Locations.Etcd.EtcdConnector;
using EtcdHttp2Stream = etcdprovider::Zlink.Framework.Locations.Etcd.EtcdHttp2Stream;

namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class EtcdConnectionTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(1024)]
    public async Task Frame_boundaries(int chunk)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(listener.LocalEndpoint);
        using var peer = await listener.AcceptSocketAsync();
        var closed = 0;
        using var connection = new EtcdConnection(
            socket,
            CancellationToken.None,
            _ => Interlocked.Increment(ref closed)
        );
        using var wire = new ControlledStream();
        using var transport = new EtcdHttp2Stream(wire, connection);
        static byte[] Frame(byte type, byte flags, byte[] payload, int id = 0)
        {
            var header = new byte[9];
            BinaryPrimitives.WriteInt32BigEndian(header, payload.Length << 8);
            BinaryPrimitives.WriteInt32BigEndian(header.AsSpan(5), id);
            header[3] = type;
            header[4] = flags;
            return [.. header, .. payload];
        }
        var preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray();
        var settings = Frame(4, 0, []);
        var ping = Frame(6, 0, "12345678"u8.ToArray());
        var ack = Frame(6, 1, "12345678"u8.ToArray());
        byte[] streams =
        [
            .. Frame(1, 4, [1], 1),
            .. Frame(1, 4, [2], 3),
            .. Frame(1, 4, [3], 5),
            .. Frame(1, 0, [4], 7),
            .. Frame(9, 4, [5], 7),
            .. Frame(1, 4, [6], 9),
            .. Frame(3, 0, new byte[4], 9),
        ];
        byte[] request = [.. preface, .. settings, .. ping, .. ack, .. ping, .. streams];
        wire.Pause = true;
        var first = transport.WriteAsync(request.AsMemory(0, 24));
        wire.Pause = false;
        var length = Math.Min(chunk, request.Length - 24);
        var second = transport.WriteAsync(request.AsMemory(24, length));
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);
        wire.Resume.SetResult();
        await first;
        await second;
        for (int i = 24 + chunk; i < request.Length; i += chunk)
            await transport.WriteAsync(request.AsMemory(i, Math.Min(chunk, request.Length - i)));
        byte[] expected = [.. preface, .. settings, .. ack, .. streams];
        Assert.Equal(expected, wire.ToArray());
        wire.SetLength(0);
        byte[] response =
        [
            .. settings,
            .. ping,
            .. ack,
            .. Frame(0, 1, [1, 2], 1),
            .. Frame(1, 1, [1], 3),
            .. Frame(9, 4, [2], 3),
            .. Frame(3, 0, new byte[4], 5),
            .. Frame(7, 0, [0, 0, 0, 5, 0, 0, 0, 0]),
        ];
        wire.Write(response);
        wire.Position = 0;
        var actual = new byte[response.Length];
        for (int i = 0; i < actual.Length; i += chunk)
            await transport.ReadExactlyAsync(
                actual.AsMemory(i, Math.Min(chunk, actual.Length - i))
            );
        Assert.Equal(response, actual);
        await Task.Delay(TimeSpan.FromMilliseconds(10200));
        Assert.Equal(response, wire.ToArray());
        Assert.Equal(0, closed);
        transport.Dispose();
        connection.Dispose();
        Assert.Equal(1, closed);
    }

    private sealed class ControlledStream : MemoryStream
    {
        internal readonly TaskCompletionSource Resume = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal bool Pause;

        public override async ValueTask WriteAsync(
            ReadOnlyMemory<byte> buffer,
            CancellationToken cancellationToken = default
        )
        {
            if (Pause)
                await Resume.Task.WaitAsync(cancellationToken);
            await base.WriteAsync(buffer, cancellationToken);
        }
    }

    private sealed class ManualClock : TimeProvider
    {
        private readonly object gate = new();
        private readonly List<TimerEntry> timers = [];
        private long timestamp;
        private long advanceAfterNextRead;
        private TaskCompletionSource? changed;
        internal TimeSpan Delay { get; private set; }
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            lock (gate)
            {
                var current = timestamp;
                if (advanceAfterNextRead != 0)
                {
                    timestamp += advanceAfterNextRead;
                    advanceAfterNextRead = 0;
                }
                return current;
            }
        }

        internal void AdvanceAfterNextTimestampRead(int milliseconds)
        {
            lock (gate)
                advanceAfterNextRead = TimeSpan.FromMilliseconds(milliseconds).Ticks;
        }

        public override ITimer CreateTimer(
            TimerCallback action,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var entry = new TimerEntry(this, action, state);
            lock (gate)
            {
                timers.Add(entry);
                entry.ChangeCore(timestamp, dueTime, period);
            }
            return entry;
        }

        internal async Task WaitForTimerDueInAsync(TimeSpan delay, CancellationToken token)
        {
            while (true)
            {
                Task wait;
                lock (gate)
                {
                    var target = timestamp + delay.Ticks;
                    if (timers.Any(timer => timer.IsDueAt(target)))
                        return;
                    changed ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                    wait = changed.Task;
                }
                await wait.WaitAsync(token);
            }
        }

        internal void Advance(int milliseconds)
        {
            List<(TimerCallback Callback, object? State)> due = [];
            lock (gate)
            {
                timestamp += TimeSpan.FromMilliseconds(milliseconds).Ticks;
                foreach (var timer in timers)
                    if (timer.TryTakeDue(timestamp, out var item))
                        due.Add(item);
            }
            foreach (var item in due)
                item.Callback(item.State);
        }

        private void SignalChanged()
        {
            changed?.TrySetResult();
            changed = null;
        }

        private sealed class TimerEntry(ManualClock owner, TimerCallback callback, object? state)
            : ITimer
        {
            private long? dueAt;
            private TimeSpan period;
            private bool disposed;

            internal bool IsDueAt(long target) => !disposed && dueAt == target;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner.gate)
                {
                    if (disposed)
                        return false;
                    ChangeCore(owner.timestamp, dueTime, period);
                    return true;
                }
            }

            internal void ChangeCore(long now, TimeSpan dueTime, TimeSpan timerPeriod)
            {
                period = timerPeriod;
                if (dueTime == Timeout.InfiniteTimeSpan)
                {
                    dueAt = null;
                    return;
                }
                owner.Delay = dueTime;
                dueAt = now + dueTime.Ticks;
                owner.SignalChanged();
            }

            internal bool TryTakeDue(long now, out (TimerCallback Callback, object? State) item)
            {
                if (disposed || dueAt is not { } target || target > now)
                {
                    item = default;
                    return false;
                }
                dueAt =
                    period > TimeSpan.Zero && period != Timeout.InfiniteTimeSpan
                        ? now + period.Ticks
                        : null;
                item = (callback, state);
                return true;
            }

            public void Dispose()
            {
                lock (owner.gate)
                {
                    if (disposed)
                        return;
                    disposed = true;
                    dueAt = null;
                    owner.timers.Remove(this);
                }
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Ping_deadline_starts_when_the_timer_runs(bool acknowledge)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(listener.LocalEndpoint);
        using var peer = await listener.AcceptSocketAsync();
        var clock = new ManualClock();
        using var connection = new EtcdConnection(socket, CancellationToken.None, _ => { }, clock);
        using var wire = new ControlledStream();
        using var transport = new EtcdHttp2Stream(wire, connection);
        connection.Received();
        connection.Ready(transport);
        connection.SetStreamActive(1, true);
        Assert.Equal(TimeSpan.FromSeconds(10), clock.Delay);
        clock.Advance(14000);
        Assert.Equal(17, wire.Length);
        Assert.Equal(TimeSpan.FromSeconds(3), clock.Delay);
        clock.Advance(2999);
        Assert.False(connection.Closed);
        if (acknowledge)
        {
            connection.Received();
            Assert.True(connection.TryAcknowledge());
        }
        clock.Advance(1);
        Assert.Equal(!acknowledge, connection.Closed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Unused_connections_wait_for_demand(bool pooled)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        using var attempts = new Attempts(endpoint);
        var clock = new ManualClock();
        using var connector = new EtcdConnector(clock);
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = limit.Token;
        using var wire = new ControlledStream();
        EtcdHttp2Stream? transport = null;
        using var client = new HttpClient(
            new SocketsHttpHandler
            {
                ConnectCallback = async (context, cancellation) =>
                {
                    var connection = (EtcdConnection)await connector.Connect(context, cancellation);
                    if (pooled)
                    {
                        transport = new EtcdHttp2Stream(wire, connection);
                        connection.Ready(transport);
                    }
                    return connection;
                },
                UseProxy = false,
            }
        );
        var url = $"http://{endpoint}";
        var request = client.GetAsync(url, token);
        using var peer = await listener.AcceptSocketAsync(token);
        Assert.True(await peer.ReceiveAsync(new byte[512], SocketFlags.None, token) > 0);
        if (pooled)
        {
            await peer.SendAsync(
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"u8.ToArray(),
                SocketFlags.None,
                token
            );
            using var response = await request;
            client.Dispose();
            transport?.Dispose();
        }
        else
        {
            await peer.SendAsync("invalid\r\n\r\n"u8.ToArray(), SocketFlags.None, token);
            await Assert.ThrowsAnyAsync<HttpRequestException>(() => request);
            await clock.WaitForTimerDueInAsync(EtcdConnector.Interval, token);
            clock.Advance(1000);
            using var spare = await listener.AcceptSocketAsync(token);
            await clock.WaitForTimerDueInAsync(TimeSpan.FromSeconds(13), token);
            clock.Advance(13000);
            Assert.Equal(0, await spare.ReceiveAsync(new byte[1], SocketFlags.None, token));
        }
        await Task.Delay(1500, token);
        Assert.Equal(pooled ? 1 : 2, attempts.Count);
        using var next = new HttpClient(
            new SocketsHttpHandler { ConnectCallback = connector.Connect, UseProxy = false }
        );
        var read = next.GetAsync(url, token);
        using var accepted = await listener.AcceptSocketAsync(token);
        Assert.True(await accepted.ReceiveAsync(new byte[512], SocketFlags.None, token) > 0);
        await accepted.SendAsync(
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"u8.ToArray(),
            SocketFlags.None,
            token
        );
        using var result = await read;
        result.EnsureSuccessStatusCode();
    }

    [Fact]
    public Task Connection_deadline() =>
        Task.WhenAll(
            CheckDeadline(4),
            CheckDeadline(0),
            CheckDeadline(1),
            CheckDeadline(null),
            CheckDeadline(4, 8),
            CheckDeadline(4, 3)
        );

    private static async Task CheckDeadline(int? flags, byte? response = null)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(listener.LocalEndpoint);
        using var peer = await listener.AcceptSocketAsync();
        using var connection = new EtcdConnection(socket, CancellationToken.None, _ => { });
        using var wire = new ControlledStream();
        using var transport = new EtcdHttp2Stream(wire, connection);
        wire.Write(new byte[] { 0, 0, 0, 4, 0, 0, 0, 0, 0 });
        wire.Position = 0;
        var clock = Stopwatch.StartNew();
        await transport.ReadExactlyAsync(new byte[9]);
        wire.Pause = flags is null;
        var preface = transport.WriteAsync(new byte[24]);
        var ack = transport.WriteAsync(new byte[] { 0, 0, 0, 4, 1, 0, 0, 0, 0 });
        if (flags is null)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(13.5));
                Assert.False(connection.Closed);
                Assert.False(ack.IsCompleted);
            }
            finally
            {
                wire.Resume.SetResult();
                await preface;
                await ack;
            }
            return;
        }
        await preface;
        await ack;
        wire.Pause = flags == 4;
        var write = transport.WriteAsync(
            new byte[] { 0, 0, (byte)(flags == 1 ? 1 : 0), 1, (byte)flags, 0, 0, 0, 1 }
        );
        try
        {
            if (response is byte type)
            {
                await Task.Delay(TimeSpan.FromSeconds(10.5));
                Assert.False(write.IsCompleted);
                wire.Position = 0;
                wire.Write(new byte[] { 0, 0, 4, type, 0, 0, 0, 0, 1, 0, 0, 0, 1 });
                wire.Position = 0;
                await transport.ReadExactlyAsync(new byte[13]);
                await Task.Delay(TimeSpan.FromSeconds(3));
                Assert.False(connection.Closed);
                Assert.False(write.IsCompleted);
                wire.Resume.SetResult();
                await write;
                Assert.DoesNotContain(
                    "EtcdPing",
                    System.Text.Encoding.ASCII.GetString(wire.ToArray())
                );
                return;
            }
            using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(14));
            Assert.Equal(0, await peer.ReceiveAsync(new byte[1], SocketFlags.None, limit.Token));
            Assert.InRange(clock.Elapsed.TotalSeconds, 12.9, 14);
            Assert.Equal(wire.Pause, !write.IsCompleted);
            Assert.DoesNotContain("EtcdPing", System.Text.Encoding.ASCII.GetString(wire.ToArray()));
        }
        finally
        {
            wire.Resume.TrySetResult();
            await write;
        }
    }

    [Fact]
    public async Task Secure_connection_lifetime()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(4));
        await using var store = new ZLinkEtcdLocationStore(options =>
        {
            options.Namespace = "test";
            options.Endpoints.Add($"https://{listener.LocalEndpoint}");
        });
        var read = store.ReadAsync(new ZLinkStoreKey("room")).AsTask();
        using var first = await listener.AcceptTcpClientAsync(limit.Token);
        await first.GetStream().WriteAsync(new byte[8], limit.Token);
        var clock = Stopwatch.StartNew();
        await Assert.ThrowsAnyAsync<IOException>(() => read);
        using var next = await listener.AcceptTcpClientAsync(limit.Token);
        Assert.InRange(clock.Elapsed.TotalSeconds, 0.8, 2);
    }

    [Fact]
    public async Task Overlapping_attempts_keep_their_own_end()
    {
        using var source = new ConnectEvents();
        var first = new IPEndPoint(IPAddress.Loopback, 1);
        var second = new IPEndPoint(IPAddress.Loopback, 2);
        using var firstAttempts = new Attempts(first, source: ConnectEvents.SourceName);
        using var secondAttempts = new Attempts(second, source: ConnectEvents.SourceName);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task Connect(IPEndPoint endpoint, Task end, SocketError error)
        {
            source.ConnectStart(endpoint.Serialize().ToString());
            await end;
            source.ConnectFailed((int)error, "");
            source.ConnectStop();
        }

        var pending = Connect(first, release.Task, SocketError.TimedOut);
        await Connect(second, Task.Delay(1), SocketError.ConnectionRefused);

        var ended = Assert.Single(secondAttempts.Snapshot(out _));
        Assert.Equal(SocketError.ConnectionRefused, ended.Error);
        Assert.NotNull(ended.Stop);
        Assert.Null(Assert.Single(firstAttempts.Snapshot(out _)).Stop);

        release.SetResult();
        await pending;
        ended = Assert.Single(firstAttempts.Snapshot(out _));
        Assert.Equal(SocketError.TimedOut, ended.Error);
        Assert.NotNull(ended.Stop);
    }

    [EventSource(Name = SourceName)]
    private sealed class ConnectEvents : EventSource
    {
        internal const string SourceName = "Zlink.Tests.ConnectEvents";

        [Event(1, Level = EventLevel.Informational)]
        public void ConnectStart(string address) => WriteEvent(1, address);

        [Event(2, Level = EventLevel.Informational)]
        public void ConnectStop() => WriteEvent(2);

        [Event(3, Level = EventLevel.Informational)]
        public void ConnectFailed(int error, string message) => WriteEvent(3, error, message);
    }

    internal sealed class Attempts(
        IPEndPoint endpoint,
        Stopwatch? clock = null,
        string source = "System.Net.Sockets"
    ) : EventListener
    {
        // Without this keyword of the TPL event source every ActivityId is empty, and the end of
        // a connection from another test would be paired with an attempt of this one.
        private const EventKeywords TasksFlowActivityIds = (EventKeywords)0x80;
        private readonly string address = endpoint.Serialize().ToString();
        private readonly string mapped = new IPEndPoint(endpoint.Address.MapToIPv6(), endpoint.Port)
            .Serialize()
            .ToString();
        private readonly Stopwatch timer = clock ?? Stopwatch.StartNew();
        private readonly Dictionary<Guid, int> active = new();
        private readonly List<Attempt> attempts = new();
        private TaskCompletionSource? idle;

        internal readonly record struct Attempt(
            TimeSpan Start,
            TimeSpan? Stop = null,
            SocketError? Error = null,
            string Address = ""
        );

        private readonly List<string> unmatchedStarts = [];

        internal Attempt[] Snapshot(out TimeSpan observedAt)
        {
            lock (attempts)
            {
                observedAt = timer.Elapsed;
                return attempts.ToArray();
            }
        }

        internal Task WaitForIdleAsync()
        {
            lock (attempts)
            {
                if (active.Count == 0)
                    return Task.CompletedTask;
                idle ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                return idle.Task;
            }
        }

        internal async Task WaitForIdleAsync(
            TimeSpan timeout,
            TimeSpan? available,
            TimeSpan? accepted
        )
        {
            try
            {
                await WaitForIdleAsync().WaitAsync(timeout);
            }
            catch (TimeoutException error)
            {
                throw new TimeoutException(Diagnostics(available, accepted), error);
            }
        }

        protected override void OnEventSourceCreated(EventSource created)
        {
            if (created.Name == "System.Threading.Tasks.TplEventSource")
                EnableEvents(created, EventLevel.Informational, TasksFlowActivityIds);
            else if (created.Name == source)
                EnableEvents(created, EventLevel.Informational);
        }

        protected override void OnEventWritten(EventWrittenEventArgs e)
        {
            if (e.EventName == "ConnectStart")
            {
                var target = e.Payload?[0] as string ?? "<missing address>";
                lock (attempts)
                {
                    if (target != address && target != mapped)
                    {
                        unmatchedStarts.Add(target);
                        return;
                    }
                    var index = attempts.Count;
                    attempts.Add(new(timer.Elapsed, Address: target));
                    if (e.ActivityId == Guid.Empty)
                        unmatchedStarts.Add($"{target} (no ActivityId)");
                    else if (!active.TryAdd(e.ActivityId, index))
                        unmatchedStarts.Add($"{target} (duplicate ActivityId)");
                }
            }
            else if (e.EventName is "ConnectFailed" or "ConnectStop")
            {
                lock (attempts)
                {
                    if (!active.TryGetValue(e.ActivityId, out var index))
                        return;
                    var attempt = attempts[index];
                    if (e.EventName == "ConnectFailed")
                    {
                        var error = (SocketError)Convert.ToInt32(e.Payload![0]);
                        attempts[index] = attempt with { Stop = timer.Elapsed, Error = error };
                        active.Remove(e.ActivityId);
                        if (active.Count == 0)
                        {
                            idle?.TrySetResult();
                            idle = null;
                        }
                        return;
                    }
                    attempts[index] = attempt with { Stop = timer.Elapsed };
                    active.Remove(e.ActivityId);
                    if (active.Count == 0)
                    {
                        idle?.TrySetResult();
                        idle = null;
                    }
                }
            }
        }

        internal string Diagnostics(TimeSpan? available, TimeSpan? accepted) =>
            Diagnostics(Snapshot(out _), available, accepted);

        private string Diagnostics(Attempt[] snapshot, TimeSpan? available, TimeSpan? accepted)
        {
            string[] unmatched;
            lock (attempts)
                unmatched = unmatchedStarts.ToArray();
            var lines = new List<string>
            {
                $"available={Format(available)} accepted={Format(accepted)} "
                    + $"unmatchedConnectStarts={unmatched.Length} "
                    + $"addresses=[{string.Join(", ", unmatched)}]",
            };
            for (int i = 0; i < snapshot.Length; i++)
            {
                var attempt = snapshot[i];
                var stop = attempt.Stop?.TotalSeconds.ToString("F3") ?? "missing";
                var duration = attempt.Stop is { } ended
                    ? (ended - attempt.Start).TotalSeconds.ToString("F3")
                    : "missing";
                lines.Add(
                    $"attempt[{i}] address={attempt.Address} "
                        + $"start={attempt.Start.TotalSeconds:F3}s stop={stop}s "
                        + $"duration={duration}s error={attempt.Error?.ToString() ?? "none"}"
                );
            }
            return string.Join(Environment.NewLine, lines);
        }

        private static string Format(TimeSpan? time) =>
            time is { } value ? $"{value.TotalSeconds:F3}s" : "unknown";

        internal int Count
        {
            get
            {
                lock (attempts)
                    return attempts.Count;
            }
        }

        internal void AssertSchedule(
            int minimumFailures,
            TimeSpan available,
            TimeSpan accepted,
            bool assertPerAttemptUpperBound = true
        )
        {
            var snapshot = Snapshot(out _);
            var details = Diagnostics(snapshot, available, accepted);
            var acceptedIndex = Array.FindLastIndex(
                snapshot,
                attempt =>
                    attempt.Start <= accepted && (attempt.Stop is null || attempt.Stop >= available)
            );
            var failures = snapshot
                .Take(acceptedIndex < 0 ? snapshot.Length : acceptedIndex)
                .Where(attempt => attempt.Start <= accepted)
                .ToArray();
            Assert.True(failures.Length >= minimumFailures, details);
            Assert.All(failures, attempt => Assert.True(attempt.Stop is not null, details));
            Assert.True(failures[0].Start.TotalSeconds is >= 0 and <= 2, details);
            Assert.True((accepted - available).TotalSeconds is >= 0 and <= 2, details);
            Assert.All(
                failures,
                attempt =>
                    Assert.True(
                        attempt.Stop is { } stop && stop <= accepted && attempt.Start < accepted,
                        details
                    )
            );
            for (int i = 1; i < failures.Length; i++)
                AssertRetry(
                    failures[i - 1],
                    failures[i],
                    details,
                    requireMinimumStartInterval: true,
                    assertUpperBound: assertPerAttemptUpperBound
                );
            var acceptedAttempt =
                acceptedIndex < 0 ? new Attempt(accepted, accepted) : snapshot[acceptedIndex];
            AssertRetry(
                failures[^1],
                acceptedAttempt,
                details,
                requireMinimumStartInterval: true,
                assertUpperBound: assertPerAttemptUpperBound
            );
        }

        internal static void AssertRetry(
            Attempt previous,
            Attempt next,
            string details = "",
            bool requireMinimumStartInterval = false,
            bool assertUpperBound = true
        )
        {
            var stop = Assert.IsType<TimeSpan>(previous.Stop);
            var duration = (stop - previous.Start).TotalSeconds;
            var gap = (next.Start - stop).TotalSeconds;
            var startGap = (next.Start - previous.Start).TotalSeconds;
            Assert.True(duration >= 0 && duration <= 4, details);
            Assert.True(gap >= 0, details);
            if (assertUpperBound)
                Assert.True(gap <= 1.2, details);
            if (requireMinimumStartInterval)
                Assert.True(startGap >= 0.8, details);
        }
    }

    internal sealed class ClosedPort : IDisposable
    {
        private const int StartPort = 20000;
        private const int PortCount = 10000;
        private static readonly object Gate = new();
        private static readonly HashSet<int> Claimed = [];
        private static int NextOffset = Random.Shared.Next(PortCount);

        internal IPEndPoint Endpoint { get; }

        private ClosedPort(IPEndPoint endpoint) => Endpoint = endpoint;

        internal static ClosedPort Reserve()
        {
            for (int tried = 0; tried < PortCount; tried++)
            {
                int port;
                lock (Gate)
                {
                    port = StartPort + (NextOffset++ % PortCount);
                    if (!Claimed.Add(port))
                        continue;
                }
                try
                {
                    // Bind and immediately close a port below OS ephemeral ranges (20000-29999)
                    // so loopback connects receive refusal rather than macOS silent SYN drop,
                    // without risking ephemeral-port collision or self-connect.
                    using var probe = new Socket(
                        AddressFamily.InterNetwork,
                        SocketType.Stream,
                        ProtocolType.Tcp
                    );
                    probe.Bind(new IPEndPoint(IPAddress.Loopback, port));
                    return new ClosedPort(new IPEndPoint(IPAddress.Loopback, port));
                }
                catch (SocketException)
                {
                    lock (Gate)
                        Claimed.Remove(port);
                }
            }
            throw new InvalidOperationException("No free loopback port available in 20000-29999.");
        }

        internal TcpListener Listen()
        {
            var listener = new TcpListener(Endpoint);
            listener.Start();
            return listener;
        }

        public void Dispose()
        {
            lock (Gate)
                Claimed.Remove(Endpoint.Port);
        }
    }

    [Fact]
    public async Task Refused_endpoint_retries_every_second_without_backoff()
    {
        const int retries = 5;
        using var closed = ClosedPort.Reserve();
        var endpoint = closed.Endpoint;
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = limit.Token;
        var clock = new ManualClock();
        using var attempts = new Attempts(endpoint);
        using var connector = new EtcdConnector(clock);
        using var client = new HttpClient(
            new SocketsHttpHandler { ConnectCallback = connector.Connect, UseProxy = false }
        );

        await Assert.ThrowsAsync<HttpRequestException>(() =>
            client.GetAsync($"http://{endpoint}", token)
        );
        await attempts.WaitForIdleAsync(TimeSpan.FromSeconds(4), null, null);
        Assert.Equal(1, attempts.Count);

        for (int retry = 1; retry <= retries; retry++)
        {
            await clock.WaitForTimerDueInAsync(EtcdConnector.Interval, token);
            clock.Advance(999);
            Assert.Equal(retry, attempts.Count);
            clock.Advance(1);
            while (attempts.Count <= retry)
                await Task.Delay(1, token);
            await attempts.WaitForIdleAsync(TimeSpan.FromSeconds(4), null, null);
            Assert.Equal(retry + 1, attempts.Count);
        }

        await clock.WaitForTimerDueInAsync(EtcdConnector.Interval, token);
        using var listener = closed.Listen();
        clock.Advance(999);
        Assert.Equal(retries + 1, attempts.Count);
        clock.Advance(1);
        using var peer = await listener.AcceptSocketAsync(token);
        Assert.NotNull(peer);
    }

    [Fact]
    public async Task Late_refusal_counts_dial_duration_toward_one_second_interval()
    {
        using var closed = ClosedPort.Reserve();
        var endpoint = closed.Endpoint;
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = limit.Token;
        var clock = new ManualClock();
        using var attempts = new Attempts(endpoint);
        using var connector = new EtcdConnector(clock);
        using var client = new HttpClient(
            new SocketsHttpHandler { ConnectCallback = connector.Connect, UseProxy = false }
        );

        // Advance the fake clock by 400ms immediately after Dial records the attempt start.
        clock.AdvanceAfterNextTimestampRead(400);
        await Assert.ThrowsAsync<HttpRequestException>(() =>
            client.GetAsync($"http://{endpoint}", token)
        );
        await attempts.WaitForIdleAsync(TimeSpan.FromSeconds(4), null, null);
        Assert.Equal(1, attempts.Count);

        await clock.WaitForTimerDueInAsync(TimeSpan.FromMilliseconds(600), token);
        clock.Advance(599);
        Assert.Equal(1, attempts.Count);
        clock.Advance(1);
        while (attempts.Count < 2)
            await Task.Delay(1, token);
        await attempts.WaitForIdleAsync(TimeSpan.FromSeconds(4), null, null);
        Assert.Equal(2, attempts.Count);
    }

    [Fact]
    public async Task Endpoint_schedule()
    {
        using var closed = ClosedPort.Reserve();
        var endpoint = closed.Endpoint;
        var clock = Stopwatch.StartNew();
        using var attempts = new Attempts(endpoint, clock);
        using var connector = new EtcdConnector();
        async Task Request()
        {
            using var client = new HttpClient(
                new SocketsHttpHandler { ConnectCallback = connector.Connect, UseProxy = false }
            );
            await Assert.ThrowsAsync<HttpRequestException>(() =>
                client.GetAsync($"http://{endpoint}")
            );
        }
        await Request();
        for (int i = 0; i < 3; i++)
            await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Request()));
        await attempts.WaitForIdleAsync(TimeSpan.FromSeconds(4), null, null);
        using var listener = closed.Listen();
        var available = clock.Elapsed;
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        using var peer = await listener.AcceptSocketAsync(limit.Token);
        var accepted = clock.Elapsed;
        await attempts.WaitForIdleAsync(TimeSpan.FromSeconds(5), available, accepted);
        attempts.AssertSchedule(minimumFailures: 4, available, accepted);
    }

    [SkippableFact]
    public async Task Concurrent_connection_schedule()
    {
        Skip.IfNot(OperatingSystem.IsLinux(), "Requires Linux listen backlog semantics.");
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Server.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var endpoint = (IPEndPoint)listener.Server.LocalEndPoint!;
        using var attempts = new Attempts(endpoint);
        using var connector = new EtcdConnector();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(6));
        var token = limit.Token;
        using var client = new HttpClient(
            new SocketsHttpHandler
            {
                ConnectCallback = connector.Connect,
                UseProxy = false,
                MaxConnectionsPerServer = 2,
            }
        );
        var url = $"http://{endpoint}";
        await Assert.ThrowsAsync<HttpRequestException>(() => client.GetAsync(url, token));
        listener.Server.Listen(0);
        var first = client.GetAsync(url, token);
        var second = client.GetAsync(url, token);
        while (attempts.Count < 3 || Connecting(endpoint.Port).Length == 0)
            await Task.Delay(10, token);
        Assert.Single(Connecting(endpoint.Port));
        using var peer = await listener.Server.AcceptAsync(token);
        Assert.True(await peer.ReceiveAsync(new byte[512], SocketFlags.None, token) > 0);
        await peer.SendAsync(
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n"u8.ToArray(),
            SocketFlags.None,
            token
        );
        peer.Dispose();
        await Assert.ThrowsAnyAsync<HttpRequestException>(() =>
            Task.WhenAny(first, second).Unwrap()
        );
        listener.Stop();
        await Assert.ThrowsAsync<HttpRequestException>(() => Task.WhenAll(first, second));
        while (attempts.Count < 4)
            await Task.Delay(10, token);
        var snapshot = attempts.Snapshot(out _);
        Attempts.AssertRetry(snapshot[0], snapshot[1]);
        Assert.InRange((snapshot[2].Start - snapshot[1].Start).TotalSeconds, 0, 0.5);
        Assert.InRange((snapshot[3].Start - snapshot[2].Start).TotalSeconds, 0.8, 1.2);
    }

    [SkippableFact]
    public async Task Endpoint_interval()
    {
        Skip.IfNot(OperatingSystem.IsLinux(), "Requires Linux listen backlog semantics.");
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start(0);
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        using var filler = new TcpClient();
        await filler.ConnectAsync(endpoint);
        using var attempts = new Attempts(endpoint);
        using var connector = new EtcdConnector();
        using var client = new HttpClient(
            new SocketsHttpHandler { ConnectCallback = connector.Connect, UseProxy = false }
        );
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        var request = client.GetAsync($"http://{endpoint}", limit.Token);
        while (Connecting(endpoint.Port).Length == 0)
            await Task.Delay(10, limit.Token);
        listener.Stop();
        await Assert.ThrowsAsync<HttpRequestException>(() => request);
        while (attempts.Count < 2)
            await Task.Delay(10, limit.Token);
        var snapshot = attempts.Snapshot(out _);
        Attempts.AssertRetry(snapshot[0], snapshot[1]);
    }

    [SkippableFact]
    public async Task Pending_connection_lifetime()
    {
        Skip.IfNot(OperatingSystem.IsLinux(), "Requires Linux listen backlog semantics.");
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start(0);
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        using var filler = new TcpClient();
        await filler.ConnectAsync(endpoint);
        await using var store = new ZLinkEtcdLocationStore(options =>
        {
            options.Namespace = "test";
            options.Endpoints.Add($"http://{endpoint}");
        });
        using var cancel = new CancellationTokenSource();
        var read = store.ReadAsync(new ZLinkStoreKey("room"), cancel.Token).AsTask();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        while (Connecting(endpoint.Port).Length == 0)
            await Task.Delay(10, limit.Token);
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<IOException>(() => read);
        while (Connecting(endpoint.Port).Length != 0)
            await Task.Delay(10, limit.Token);
        await Task.Delay(TimeSpan.FromMilliseconds(1200));
        Assert.Empty(Connecting(endpoint.Port));
    }

    internal static int[] Connecting(int port) =>
        IPGlobalProperties
            .GetIPGlobalProperties()
            .GetActiveTcpConnections()
            .Where(c => c.RemoteEndPoint.Port == port && c.State == TcpState.SynSent)
            .Select(c => c.LocalEndPoint.Port)
            .ToArray();
}
