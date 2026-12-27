using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Xunit.Abstractions;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class EtcdConnectionRecoveryTests(ITestOutputHelper output)
{
    private static readonly ZLinkStoreKey Key = new("room");

    private static ZLinkEtcdLocationStore Open(string ns, IPEndPoint endpoint) =>
        new(options =>
        {
            options.Namespace = ns;
            options.Endpoints.Add($"http://{endpoint}");
        });

    private async Task Run(Func<string, string, Task> verify)
    {
        if (!string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("ZLINK_ETCD_ENDPOINTS")))
        {
            await EtcdTestNamespace.RunAsync((ns, addresses, _) => Check(ns, addresses[0]));
            return;
        }
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        await Check("test", server.Endpoint);

        async Task Check(string ns, string endpoint)
        {
            await using (var proxy = new EtcdProxy(endpoint))
            await using (var store = Open(ns, proxy.Address))
            {
                var timer = Stopwatch.StartNew();
                Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(Key));
                var elapsed = timer.Elapsed;
                output.WriteLine($"baseline={elapsed.TotalMilliseconds:F1}ms");
                Assert.True(elapsed <= TimeSpan.FromMilliseconds(500));
            }
            await verify(ns, endpoint);
        }
    }

    private sealed class Reads : IAsyncDisposable
    {
        internal record Completion(
            ZLinkStoreReadResult Value,
            string Key,
            TimeSpan Submitted,
            TimeSpan Completed
        );

        internal readonly TaskCompletionSource<Completion> Result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly CancellationTokenSource stop = new();
        private readonly Task run;

        internal Reads(
            ZLinkEtcdLocationStore store,
            Stopwatch clock,
            int interval = 1000,
            bool written = false
        ) => run = Start(store, clock, interval, written);

        private async Task Start(
            ZLinkEtcdLocationStore store,
            Stopwatch clock,
            int interval,
            bool written
        )
        {
            async Task Read()
            {
                try
                {
                    var key = written ? Key : new ZLinkStoreKey(Guid.NewGuid().ToString("N"));
                    var submitted = clock.Elapsed;
                    var value = await store.ReadAsync(key, stop.Token);
                    Result.TrySetResult(new(value, key.Value, submitted, clock.Elapsed));
                }
                catch (IOException) { }
                catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
            }
            var pending = new List<Task>();
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(interval));
            try
            {
                do
                {
                    pending.Add(Read());
                } while (!Result.Task.IsCompleted && await timer.WaitForNextTickAsync(stop.Token));
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
            await Task.WhenAll(pending);
        }

        public async ValueTask DisposeAsync()
        {
            await stop.CancelAsync();
            await run;
            stop.Dispose();
        }
    }

    private async Task<ZLinkStoreReadResult> Success(
        EtcdProxy proxy,
        Reads reads,
        TimeSpan start,
        int seconds
    )
    {
        var limit = TimeSpan.FromSeconds(seconds);
        var read = await reads.Result.Task.WaitAsync(limit - (proxy.Clock.Elapsed - start));
        var elapsed = read.Completed - start;
        output.WriteLine(
            $"read={elapsed.TotalSeconds:F3}s connections={proxy.Count} pings={proxy.Pings}"
        );
        var session = proxy.Reads[read.Key];
        var submitted = read.Submitted;
        var setup = session.Ready - session.Accepted;
        Assert.InRange(session.Ready, session.Accepted, read.Completed);
        var processing = read.Completed - (submitted > session.Ready ? submitted : session.Ready);
        var duration = setup + processing;
        output.WriteLine(
            $"accept={(session.Accepted - start).TotalSeconds:F3}s setup={setup.TotalMilliseconds:F1}ms "
                + $"submitted={(submitted - start).TotalSeconds:F3}s read={processing.TotalMilliseconds:F1}ms "
                + $"recovery={duration.TotalMilliseconds:F1}ms"
        );
        Assert.InRange(duration.TotalMilliseconds, 0, 500);
        Assert.True(elapsed <= limit);
        return read.Value;
    }

    private async Task<TimeSpan> FirstClose(EtcdProxy proxy, TimeSpan start)
    {
        var closed = await proxy.Closed.Task.WaitAsync(TimeSpan.FromSeconds(14));
        output.WriteLine($"close={(closed - start).TotalSeconds:F3}s");
        Assert.InRange((closed - start).TotalSeconds, 12.9, 13.2);
        return closed;
    }

    [Fact]
    public Task Endpoint_recovery() =>
        Run(
            async (ns, endpoint) =>
            {
                using var reservation = new Socket(
                    AddressFamily.InterNetwork,
                    SocketType.Stream,
                    ProtocolType.Tcp
                );
                reservation.Bind(new IPEndPoint(IPAddress.Loopback, 0));
                var address = (IPEndPoint)reservation.LocalEndPoint!;
                await using var store = Open(ns, address);
                using var probe = new TcpClient();
                var refused = await Assert.ThrowsAsync<SocketException>(() =>
                    probe.ConnectAsync(address.Address, address.Port)
                );
                Assert.Equal(SocketError.ConnectionRefused, refused.SocketErrorCode);
                using var attempts = new EtcdConnectionTests.Attempts(address);
                var clock = Stopwatch.StartNew();
                await using var reads = new Reads(store, clock, 100);
                await Task.Delay(TimeSpan.FromSeconds(60));
                Assert.False(reads.Result.Task.IsCompleted);
                reservation.Dispose();
                var start = clock.Elapsed;
                await using var proxy = new EtcdProxy(endpoint, port: address.Port, clock: clock);
                await Success(proxy, reads, start, 2);
                var intervals = attempts.Intervals();
                Assert.True(intervals.Length >= 50);
                output.WriteLine(
                    $"intervals={intervals.Length} min={intervals.Min():F3}s max={intervals.Max():F3}s"
                );
                Assert.All(intervals, seconds => Assert.InRange(seconds, 0.8, 1.2));
                Assert.True(await proxy.Accepted.Task - start <= TimeSpan.FromSeconds(1.2));
            }
        );

    [Fact]
    public Task Concurrent_operations() =>
        Run(
            async (ns, endpoint) =>
            {
                await using var proxy = new EtcdProxy(endpoint);
                await using var store = Open(ns, proxy.Address);
                await store.ReadAsync(Key);
                proxy.Hold = true;
                await using var reads = new Reads(store, proxy.Clock);
                var start = proxy.LastDelivery;
                await Success(proxy, reads, start, 16);
                await FirstClose(proxy, start);
                Assert.True(proxy.Count >= 2);
                Assert.Equal(1, proxy.Pings);
            }
        );

    [Fact]
    public Task Sequential_operations() =>
        Run(
            async (ns, endpoint) =>
            {
                await using var proxy = new EtcdProxy(endpoint);
                await using var store = Open(ns, proxy.Address);
                await store.ReadAsync(Key);
                proxy.Hold = true;
                var start = proxy.LastDelivery;
                using var done = new CancellationTokenSource();
                async Task Sequence()
                {
                    while (!done.IsCancellationRequested)
                    {
                        try
                        {
                            await store.ReadAsync(Key, done.Token);
                        }
                        catch (IOException) { }
                        catch (OperationCanceledException) when (done.IsCancellationRequested) { }
                    }
                }
                var sequence = Sequence();
                try
                {
                    var closed = await FirstClose(proxy, start);
                    var ping = await proxy.Ping.Task.WaitAsync(TimeSpan.FromSeconds(1));
                    output.WriteLine($"ping={(ping - start).TotalSeconds:F3}s");
                    Assert.InRange((closed - ping).TotalSeconds, 2.9, 3.2);
                    Assert.Equal(1, proxy.Pings);
                }
                finally
                {
                    await done.CancelAsync();
                    await sequence;
                }
            }
        );

    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    public Task Connection_setup(int prefix) =>
        Run(
            async (ns, endpoint) =>
            {
                await using var proxy = new EtcdProxy(endpoint, prefix);
                await using var store = Open(ns, proxy.Address);
                await using var reads = new Reads(store, proxy.Clock);
                var start = await proxy.Accepted.Task.WaitAsync(TimeSpan.FromSeconds(2));
                await Success(proxy, reads, start, 16);
                Assert.True(proxy.Count >= 2);
                await FirstClose(proxy, start);
                if (prefix > 0)
                    Assert.InRange((proxy.LastDelivery - start).TotalSeconds, 12.4, 13);
                Assert.Equal(0, proxy.Pings);
            }
        );

    [SkippableFact]
    public async Task Endpoint_availability()
    {
        Skip.IfNot(OperatingSystem.IsLinux(), "Requires Linux listen backlog semantics.");
        await Run(
            async (ns, endpoint) =>
            {
                await using var proxy = new EtcdProxy(endpoint, pause: true);
                await using var store = Open(ns, proxy.Address);
                await store.ReadAsync(Key);
                using var filler = new TcpClient();
                await filler.ConnectAsync(proxy.Address);
                proxy.Hold = true;
                var until = proxy.Clock.Elapsed + TimeSpan.FromSeconds(60);
                await using var reads = new Reads(store, proxy.Clock);
                var closed = await FirstClose(proxy, proxy.LastDelivery);
                var durations = new List<double>();
                var gaps = new List<double>();
                TimeSpan? pending = null;
                while (proxy.Clock.Elapsed < until)
                {
                    var ports = EtcdConnectionTests.Connecting(proxy.Address.Port);
                    var now = proxy.Clock.Elapsed;
                    if (ports.Length != 0)
                    {
                        Assert.Single(ports);
                        if (pending is null)
                        {
                            gaps.Add((now - closed).TotalSeconds);
                            pending = now;
                        }
                        Assert.True((now - pending.Value).TotalSeconds <= 3.2);
                    }
                    else if (pending is TimeSpan begin)
                    {
                        durations.Add((now - begin).TotalSeconds);
                        closed = now;
                        pending = null;
                    }
                    await Task.Delay(25);
                }
                var start = proxy.Clock.Elapsed;
                await proxy.ReleaseAsync();
                await Success(proxy, reads, start, 6);
                Assert.True(durations.Count >= 10);
                output.WriteLine(
                    $"attempts={durations.Count} duration={durations.Min():F3}..{durations.Max():F3}s gap={gaps.Min():F3}..{gaps.Max():F3}s"
                );
                Assert.All(durations, seconds => Assert.InRange(seconds, 2.8, 3.2));
                Assert.All(gaps, seconds => Assert.InRange(seconds, 0.8, 1.2));
            }
        );
    }

    [Fact]
    public Task Write_count() =>
        Run(
            async (ns, endpoint) =>
            {
                await using var proxy = new EtcdProxy(endpoint);
                await using var store = Open(ns, proxy.Address);
                await store.ReadAsync(Key);
                await Assert.ThrowsAnyAsync<IOException>(() =>
                    store
                        .WriteAsync(
                            new(
                                [new ZLinkStoreCondition.Missing(Key)],
                                [new ZLinkStoreMutation.Put(Key, proxy.Value.ToByteArray(), null)]
                            )
                        )
                        .AsTask()
                );
                await using var reads = new Reads(store, proxy.Clock, written: true);
                var result = Assert.IsType<ZLinkStoreReadResult.Found>(
                    await Success(proxy, reads, proxy.LastDelivery, 16)
                );
                Assert.Equal(proxy.Value.ToByteArray(), result.Value.Bytes.ToArray());
                Assert.True(proxy.Count >= 2);
                var closed = await FirstClose(proxy, proxy.LastDelivery);
                var requested = await proxy.NextRead.Task.WaitAsync(TimeSpan.FromSeconds(1));
                output.WriteLine(
                    $"writes={proxy.Writes} request={(requested - proxy.LastDelivery).TotalSeconds:F3}s"
                );
                Assert.True(closed < requested);
                Assert.Equal(1, proxy.Writes);
            }
        );

    [Fact]
    public Task Peer_acknowledgement() =>
        Run(
            async (ns, endpoint) =>
            {
                await using var proxy = new EtcdProxy(endpoint);
                await using var store = Open(ns, proxy.Address);
                await store.ReadAsync(Key);
                await Task.Delay(TimeSpan.FromMilliseconds(10200));
                Assert.Equal(0, proxy.Pings);
                var start = proxy.Clock.Elapsed;
                await store.ReadAsync(Key);
                var sent = await proxy.Ping.Task.WaitAsync(TimeSpan.FromMilliseconds(500));
                Assert.True(sent - start < TimeSpan.FromMilliseconds(500));
                await Task.Delay(TimeSpan.FromMilliseconds(3200));
                await store.ReadAsync(Key);
                Assert.Equal(1, proxy.Count);
                Assert.Equal(1, proxy.Pings);
            }
        );

    [Fact]
    public Task Connection_lifetime() =>
        Run(
            async (ns, endpoint) =>
            {
                await using var proxy = new EtcdProxy(endpoint);
                await using (var store = Open(ns, proxy.Address))
                {
                    await store.ReadAsync(Key);
                    proxy.Hold = true;
                    await Task.Delay(TimeSpan.FromMilliseconds(10200));
                    Assert.Equal(0, proxy.Pings);
                    using var cancel = new CancellationTokenSource();
                    var read = store.ReadAsync(Key, cancel.Token).AsTask();
                    var sent = await proxy.Ping.Task.WaitAsync(TimeSpan.FromMilliseconds(500));
                    await cancel.CancelAsync();
                    await Assert.ThrowsAnyAsync<IOException>(() => read);
                    var closed = await proxy.Closed.Task.WaitAsync(TimeSpan.FromSeconds(4));
                    output.WriteLine($"probe={(closed - sent).TotalSeconds:F3}s");
                    Assert.InRange((closed - sent).TotalSeconds, 2.9, 3.5);
                    await proxy.NextAccepted.Task.WaitAsync(TimeSpan.FromMilliseconds(1500));
                }
                await proxy.NextClosed.Task.WaitAsync(TimeSpan.FromSeconds(1));
            }
        );
}
