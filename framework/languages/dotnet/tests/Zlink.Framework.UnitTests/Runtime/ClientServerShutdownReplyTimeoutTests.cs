using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class ClientServerShutdownReplyTimeoutTests
{
    private const string ChannelNameText = "work";
    private static readonly ZLinkChannelName ChannelKey = ZLinkChannelName.FromBoundary(
        ChannelNameText,
        nameof(ChannelNameText)
    );
    private static readonly TimeSpan Deadline = TimeSpan.FromMilliseconds(200);

    private sealed record PingRequest(int Sequence);

    private sealed record PingReply(int Sequence, string? Padding = null);

    private sealed class PingProbe
    {
        public int TargetCount { get; init; } = 1;
        public string? ReplyPadding { get; set; }
        public int EnteredCount;
        public TaskCompletionSource AllEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class PingHandler(PingProbe probe) : IZLinkRequestHandler<PingRequest, PingReply>
    {
        public async ValueTask<PingReply> HandleAsync(
            PingRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            if (Interlocked.Increment(ref probe.EnteredCount) == probe.TargetCount)
                probe.AllEntered.TrySetResult();
            await probe.Release.Task.ConfigureAwait(false);
            return new PingReply(request.Sequence, probe.ReplyPadding);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Late_deadline_callback_submits_no_reply_after_the_deadline(bool connected)
    {
        var clock = new ControllableTimeProvider();
        await using var held = await HeldRequests.StartAsync(6, clock);
        if (!connected)
            await held.DisconnectClientAsync();
        // The executor reads the same clock, but its deadline callback never runs.
        var stuckTimers = new StuckTimerTimeProvider(clock);
        using var executor = CreateExecutor(held.Runtime, stuckTimers);

        var shutdown = executor
            .ExecuteAsync(ZLinkFrameworkLifecycleIntent.Shutdown, Deadline, CancellationToken.None)
            .AsTask();
        Assert.NotEqual(0, stuckTimers.CreatedTimers);
        clock.AdvanceMonotonic(Deadline);
        held.Probe.Release.TrySetResult();
        await shutdown.WaitAsync(TimeSpan.FromSeconds(30));

        // A submit to the gone client fails and is reported; one to the live client is received.
        Assert.Equal(0, held.FailedSubmits);
        Assert.Equal(0, await held.CountDeliveredRepliesAsync());
    }

    [Fact]
    public async Task Reply_submitted_just_before_the_deadline_does_not_wait_for_room()
    {
        var clock = new ControllableTimeProvider();
        await using var held = await HeldRequests.StartAsync(1, clock);
        await held.DisconnectClientAsync();
        using var executor = CreateExecutor(held.Runtime, clock);

        executor.RequestShutdown(Deadline);
        clock.AdvanceMonotonic(Deadline - TimeSpan.FromMilliseconds(10));
        held.Probe.Release.TrySetResult();
        await held.WaitForAcceptedWorkAsync();

        // A reply without room goes to the queue of its connection instead.
        Assert.Equal(TimeSpan.Zero, held.Router.Options.SendTimeout);
        Assert.Equal(0, held.FailedSubmits);
    }

    [Fact]
    public async Task Rejection_of_an_oversized_reply_is_not_submitted_after_the_deadline()
    {
        await using var held = await HeldRequests.StartAsync(
            1,
            TimeProvider.System,
            clientMaximumMessageBytes: 64 * 1024
        );
        held.Probe.ReplyPadding = new string('x', 256 * 1024);
        // Only the reply gate reads this clock. The deadline passes between the check of the
        // reply, which is too large for the client, and the check of the rejection replacing it.
        var clock = new ControllableTimeProvider();
        held.ReplyGate.LimitDeadline(Deadline, clock);
        clock.AdvanceMonotonicAfterNextTimestampRead(Deadline);

        held.Probe.Release.TrySetResult();
        await held.WaitForAcceptedWorkAsync();

        Assert.Equal(TimeSpan.Zero, held.ReplyGate.Remaining);
        Assert.NotEqual(ZLinkFrameworkErrorKind.Rejected, await held.FirstFailureKindAsync());
    }

    [Fact]
    public async Task Stop_submits_no_reply_after_the_deadline_it_was_given()
    {
        var clock = new ControllableTimeProvider();
        await using var held = await HeldRequests.StartAsync(1, clock);
        // An open operation keeps the stop before its teardown. It is entered on another flow,
        // because a stop may not start inside an operation.
        var operation = await Task.Run(() =>
            held.Runtime.TryEnterInboundOperation(countAsRequest: true).Lease
        );
        Task stop;
        try
        {
            stop = held
                .Runtime.StopAsync(
                    clock.GetUtcNow(),
                    clock.GetElapsedTime(0, clock.GetTimestamp()),
                    CancellationToken.None
                )
                .AsTask();
            await WaitUntilAsync(
                () => held.Runtime.DrainAdmission.IsSealedForShutdown,
                TimeSpan.FromSeconds(10)
            );
            held.Probe.Release.TrySetResult();
            await held.WaitForAcceptedWorkAsync();
        }
        finally
        {
            operation.Dispose();
        }
        await stop.WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(0, await held.CountDeliveredRepliesAsync());
    }

    [Fact]
    public async Task Force_stop_submits_no_reply_even_before_the_reply_gate_closes()
    {
        await using var held = await HeldRequests.StartAsync(1, TimeProvider.System);
        var state = await held.Runtime.EnsureStartedStateAsync(CancellationToken.None);
        var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var resume = new ManualResetEventSlim();
        // The forced stop cancels this token after it sealed admission and before its teardown,
        // so the callback holds the stop while the reply gate is still open.
        using var registration = state.BoundSessionStopTokenSource.Token.Register(() =>
        {
            stopping.TrySetResult();
            resume.Wait();
        });
        var stop = Task.Run(() => held.Runtime.ForceStopAsync(CancellationToken.None).AsTask());
        try
        {
            await stopping.Task.WaitAsync(TimeSpan.FromSeconds(30));
            held.Probe.Release.TrySetResult();
            await held.WaitForAcceptedWorkAsync();

            Assert.True(held.ReplyGate.TryInvoke(static () => { }));
            Assert.Equal(0, await held.CountDeliveredRepliesAsync());
            Assert.Equal(TimeSpan.Zero, held.ReplyGate.Remaining);
        }
        finally
        {
            resume.Set();
            await stop.WaitAsync(TimeSpan.FromSeconds(30));
        }
    }

    [Fact]
    public async Task ClientServer_drain_with_positive_send_timeout_delivers_live_client_reply()
    {
        var probe = new PingProbe { TargetCount = 1 };
        await using var server = CreateServer(probe);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var state = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await state.ClientServerServerBundles[ChannelKey].ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;

        await using var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        var transport = clientRuntime.GetClientServerClientRuntime(ChannelNameText);
        await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(10));

        var activation = new MetadataTestSpotActivation(clientRuntime.Flow);
        var spot = new ZLinkSpotOutboundEndpoint(activation, outbound: null!, clientRuntime);
        activation.OutboundEndpoint = spot;
        var request = spot.RequestToChannel(ChannelNameText, new PingRequest(42))
            .Async<PingReply>();

        await probe.AllEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // The drain starts with a reply deadline that is still ahead.
        serverRuntime.SealApplicationAdmissionsForDrain(
            CancellationToken.None,
            TimeProvider.System.GetElapsedTime(0, TimeProvider.System.GetTimestamp())
                + TimeSpan.FromSeconds(5)
        );

        probe.Release.TrySetResult();
        var reply = await request;
        Assert.Equal(42, reply.Sequence);

        await clientRuntime.StopAsync(CancellationToken.None);
        await serverRuntime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task ClientServer_shutdown_after_client_disconnect_completes_within_deadline()
    {
        const int requestCount = 12;
        var probe = new PingProbe { TargetCount = requestCount };
        await using var server = CreateServer(probe);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var state = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await state.ClientServerServerBundles[ChannelKey].ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;

        var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        var transport = clientRuntime.GetClientServerClientRuntime(ChannelNameText);
        await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(10));

        var activation = new MetadataTestSpotActivation(clientRuntime.Flow);
        var spot = new ZLinkSpotOutboundEndpoint(activation, outbound: null!, clientRuntime);
        activation.OutboundEndpoint = spot;
        var pending = Enumerable
            .Range(0, requestCount)
            .Select(i =>
                spot.RequestToChannel(ChannelNameText, new PingRequest(i)).Async<PingReply>()
            )
            .ToArray();

        await probe.AllEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        // Source-first disconnect: force-stop client so it closes immediately while server holds replies
        await clientRuntime.ForceStopAsync(CancellationToken.None);
        await client.DisposeAsync();
        foreach (var call in pending)
        {
            try
            {
                await call;
            }
            catch { }
        }

        // Shutdown server with a short 200ms drain deadline
        using var executor = CreateExecutor(serverRuntime, TimeProvider.System);

        var sw = Stopwatch.StartNew();
        executor.RequestShutdown(Deadline);
        probe.Release.TrySetResult();
        await executor
            .ExecuteAsync(ZLinkFrameworkLifecycleIntent.Shutdown, Deadline, CancellationToken.None)
            .AsTask()
            .WaitAsync(TimeSpan.FromMilliseconds(2200));
        sw.Stop();

        Assert.True(
            sw.Elapsed < TimeSpan.FromMilliseconds(2200),
            $"Expected shutdown within 2200ms, got {sw.Elapsed.TotalMilliseconds:F0}ms."
        );
    }

    private static ZLinkFrameworkDrainExecutor CreateExecutor(
        ZLinkFrameworkRuntime runtime,
        TimeProvider timeProvider
    ) =>
        new(
            new AuditRuntimeFailureReporter(),
            ZLinkDrainExecutionOperations.Create(runtime, null, null),
            new ZLinkLocationOptions(),
            timeProvider: timeProvider
        );

    /// <summary>A server whose handlers hold every request of one client until released.</summary>
    private sealed class HeldRequests : IAsyncDisposable
    {
        private readonly ServiceProvider _server;
        private readonly ServiceProvider _client;
        private readonly ZLinkChannelRuntimeBundle _bundle;
        private readonly Task<PingReply>[] _pending;
        private int _failedSubmits;

        private HeldRequests(
            ServiceProvider server,
            ServiceProvider client,
            PingProbe probe,
            ZLinkChannelRuntimeBundle bundle,
            Task<PingReply>[] pending
        )
        {
            _server = server;
            _client = client;
            Probe = probe;
            _bundle = bundle;
            _pending = pending;
            Runtime.ErrorSink.UnhandledCallbackException += failure =>
            {
                if (failure is ZlinkSubmitException)
                    Interlocked.Increment(ref _failedSubmits);
            };
        }

        internal PingProbe Probe { get; }

        internal ZLinkFrameworkRuntime Runtime =>
            _server.GetRequiredService<ZLinkFrameworkRuntime>();

        internal IRouterSocket Router => (IRouterSocket)_bundle.Socket;

        internal int FailedSubmits => Volatile.Read(ref _failedSubmits);

        internal ZLinkChannelReplyGate ReplyGate => _bundle.ReplyGate;

        internal static async Task<HeldRequests> StartAsync(
            int count,
            TimeProvider clock,
            long? clientMaximumMessageBytes = null
        )
        {
            var probe = new PingProbe { TargetCount = count };
            var server = CreateServer(probe);
            server.GetRequiredService<ZLinkFrameworkRegistration>().TimeProvider = clock;
            var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
            await runtime.StartAsync(CancellationToken.None);
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            var bundle = state.ClientServerServerBundles[ChannelKey];

            var client = CreateClient(bundle.ClientServerServer!.AdvertisedEndpoint);
            if (clientMaximumMessageBytes is { } maximum)
                client
                    .GetRequiredService<ZLinkFrameworkRegistration>()
                    .Channels[ChannelNameText]
                    .Client!.SocketConfig.MaxMessageSize = maximum;
            var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
            await clientRuntime.StartAsync(CancellationToken.None);
            var pending = Enumerable
                .Range(0, count)
                .Select(index =>
                    client
                        .GetRequiredService<IZLinkRouteClient>()
                        .RequestToChannel(ChannelNameText, new PingRequest(index))
                        .Timeout(TimeSpan.FromSeconds(30))
                        .Async<PingReply>()
                        .AsTask()
                )
                .ToArray();
            await probe.AllEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            return new HeldRequests(server, client, probe, bundle, pending);
        }

        internal async Task DisconnectClientAsync()
        {
            await _client
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .ForceStopAsync(CancellationToken.None);
            foreach (var call in _pending)
                await Record.ExceptionAsync(() => call);
        }

        internal async Task WaitForAcceptedWorkAsync()
        {
            await _bundle.ClientServerServer!.MarkDrainingAsync();
            await _bundle
                .ClientServerServer.WaitForAcceptedWorkAsync()
                .WaitAsync(TimeSpan.FromSeconds(30));
        }

        internal async Task<int> CountDeliveredRepliesAsync()
        {
            await SettleClientAsync();
            return _pending.Count(static call => call.IsCompletedSuccessfully);
        }

        internal async Task<ZLinkFrameworkErrorKind> FirstFailureKindAsync()
        {
            await SettleClientAsync();
            return Assert
                .IsType<ZLinkFrameworkException>(await Record.ExceptionAsync(() => _pending[0]))
                .Kind;
        }

        // A reply that was submitted gets the time to arrive before the client goes away.
        private async Task SettleClientAsync()
        {
            await Task.WhenAny(Task.WhenAll(_pending), Task.Delay(TimeSpan.FromMilliseconds(500)));
            await DisconnectClientAsync();
        }

        public async ValueTask DisposeAsync()
        {
            Probe.Release.TrySetResult();
            await _client.DisposeAsync();
            await _server.DisposeAsync();
        }
    }

    /// <summary>Follows a clock but never runs a timer callback.</summary>
    private sealed class StuckTimerTimeProvider(TimeProvider clock) : TimeProvider
    {
        private int _createdTimers;

        internal int CreatedTimers => Volatile.Read(ref _createdTimers);

        public override long TimestampFrequency => clock.TimestampFrequency;

        public override DateTimeOffset GetUtcNow() => clock.GetUtcNow();

        public override long GetTimestamp() => clock.GetTimestamp();

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            Interlocked.Increment(ref _createdTimers);
            return new StuckTimer();
        }

        private sealed class StuckTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose() { }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private static ServiceProvider CreateServer(PingProbe probe)
    {
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddZLinkFramework(options =>
        {
            options
                .AddClientServerChannel(ChannelNameText)
                .Server()
                .Listen(0)
                .AddRequestHandler<PingHandler, PingRequest, PingReply>();
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider CreateClient(string endpoint)
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.AddClientServerChannel(ChannelNameText).Client().Connect(endpoint);
        });
        return services.BuildServiceProvider();
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = Stopwatch.StartNew();
        while (!predicate())
        {
            if (deadline.Elapsed >= timeout)
                throw new TimeoutException($"Condition was not met within {timeout}.");
            await Task.Delay(20).ConfigureAwait(false);
        }
    }

    private sealed class MetadataTestSpotActivation(ZLinkMessageFlowTracer flow)
        : IZLinkCurrentSpotActivation
    {
        public void EnsureOperationAllowed() { }

        public string ChannelName => "entry";

        public string SpotId => "entry";

        public ZLinkUserSpotExecutionMode ExecutionMode => default;

        public TimeSpan DefaultRequestTimeout => TimeSpan.FromSeconds(10);

        public TimeProvider TimeProvider => TimeProvider.System;

        public ZLinkCodecRegistryBuilder Codecs { get; } = new();

        public ZLinkMessageFlowTracer Flow => flow;

        public IZLinkRuntimeFailureReporter ErrorSink => null!;

        public IZLinkSpotOutbound Outbound => null!;

        public ZLinkSpotOutboundEndpoint OutboundEndpoint { get; set; } = null!;
    }
}
