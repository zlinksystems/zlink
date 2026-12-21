using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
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

    private sealed record PingRequest(int Sequence);

    private sealed record PingReply(int Sequence);

    private sealed class PingProbe
    {
        public int TargetCount { get; init; } = 1;
        public int EnteredCount;
        public TaskCompletionSource AllEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class PingHandler(PingProbe probe)
        : IZLinkRequestHandler<PingRequest, PingReply>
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
            return new PingReply(request.Sequence);
        }
    }

    [Fact]
    public void LowerClientServerReplySendTimeout_lowers_null_negative_and_larger_without_raising_smaller()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();

        // null (infinite) -> lowered to remaining
        router.Options.SendTimeout = null;
        ZLinkChannelRuntimeManager.LowerClientServerReplySendTimeout(
            router,
            TimeSpan.FromMilliseconds(250)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(250), router.Options.SendTimeout);

        // larger -> lowered to remaining
        router.Options.SendTimeout = TimeSpan.FromMilliseconds(1000);
        ZLinkChannelRuntimeManager.LowerClientServerReplySendTimeout(
            router,
            TimeSpan.FromMilliseconds(200)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(200), router.Options.SendTimeout);

        // smaller -> NOT raised
        router.Options.SendTimeout = TimeSpan.FromMilliseconds(50);
        ZLinkChannelRuntimeManager.LowerClientServerReplySendTimeout(
            router,
            TimeSpan.FromMilliseconds(300)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(50), router.Options.SendTimeout);

        // null (infinite / Core -1ms) again -> lowered to remaining
        router.Options.SendTimeout = null;
        ZLinkChannelRuntimeManager.LowerClientServerReplySendTimeout(
            router,
            TimeSpan.FromMilliseconds(150)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(150), router.Options.SendTimeout);

        // remaining <= 0 -> TimeSpan.Zero
        ZLinkChannelRuntimeManager.LowerClientServerReplySendTimeout(router, TimeSpan.Zero);
        Assert.Equal(TimeSpan.Zero, router.Options.SendTimeout);

        router.Options.SendTimeout = TimeSpan.FromMilliseconds(400);
        ZLinkChannelRuntimeManager.LowerClientServerReplySendTimeout(
            router,
            TimeSpan.FromMilliseconds(-50)
        );
        Assert.Equal(TimeSpan.Zero, router.Options.SendTimeout);
    }

    [Fact]
    public async Task Drain_force_stop_and_deadline_set_router_send_timeout_to_zero()
    {
        var probe = new PingProbe { TargetCount = 1 };
        probe.Release.SetResult();
        await using var server = CreateServer(probe);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        var router = (IRouterSocket)state.ClientServerServerBundles[ChannelKey].Socket;

        // Default SNDTIMEO is 1000ms (Core default)
        Assert.Equal(TimeSpan.FromMilliseconds(1000), router.Options.SendTimeout);

        // Drain start lowers SendTimeout to min(current, remaining)
        runtime.SealApplicationAdmissionsForDrain(
            CancellationToken.None,
            TimeSpan.FromMilliseconds(350)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(350), router.Options.SendTimeout);

        // Higher remaining does not raise it
        runtime.SealApplicationAdmissionsForDrain(
            CancellationToken.None,
            TimeSpan.FromMilliseconds(800)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(350), router.Options.SendTimeout);

        // DisableClientServerReplyWait (used on force-stop / deadline / queue-closed) sets TimeSpan.Zero
        runtime.DisableClientServerReplyWait();
        Assert.Equal(TimeSpan.Zero, router.Options.SendTimeout);

        // Reset to positive and verify ForceStopAsync completes cleanly without throwing
        router.Options.SendTimeout = TimeSpan.FromMilliseconds(500);
        await runtime.ForceStopAsync(CancellationToken.None);
        // Safe on already-disposed router (queue-closed / concurrent teardown)
        ZLinkChannelRuntimeManager.DisableClientServerReplyWait(router);
    }

    [Fact]
    public async Task Shutdown_deadline_expiration_invokes_disable_client_server_reply_wait()
    {
        var probe = new PingProbe { TargetCount = 1 };
        probe.Release.SetResult();
        await using var server = CreateServer(probe);
        var runtime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        var router = (IRouterSocket)state.ClientServerServerBundles[ChannelKey].Socket;

        var time = new ControllableTimeProvider();
        var disabled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var operations = ZLinkDrainExecutionOperations.Create(runtime, null, null) with
        {
            DisableClientServerReplyWait = () =>
            {
                runtime.DisableClientServerReplyWait();
                disabled.TrySetResult();
            },
        };
        using var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions(),
            timeProvider: time
        );

        executor.RequestShutdown(TimeSpan.FromMilliseconds(200));
        var afterSeal = router.Options.SendTimeout;
        Assert.NotNull(afterSeal);
        Assert.InRange(afterSeal!.Value, TimeSpan.Zero, TimeSpan.FromMilliseconds(200));

        // Advance past deadline -> callback disables reply wait (SendTimeout = 0)
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(250));
        await disabled.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(TimeSpan.Zero, router.Options.SendTimeout);

        await runtime.StopAsync(CancellationToken.None);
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
        var router = (IRouterSocket)state.ClientServerServerBundles[ChannelKey].Socket;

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

        // Lower SendTimeout via drain start with a positive deadline
        serverRuntime.SealApplicationAdmissionsForDrain(
            CancellationToken.None,
            TimeSpan.FromSeconds(5)
        );
        Assert.Equal(TimeSpan.FromSeconds(1), router.Options.SendTimeout);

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
        var router = (IRouterSocket)state.ClientServerServerBundles[ChannelKey].Socket;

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
        var deadline = TimeSpan.FromMilliseconds(200);
        TimeSpan? timeoutOnDisable = null;
        var operations = ZLinkDrainExecutionOperations.Create(serverRuntime, null, null) with
        {
            DisableClientServerReplyWait = () =>
            {
                serverRuntime.DisableClientServerReplyWait();
                try
                {
                    timeoutOnDisable = router.Options.SendTimeout;
                }
                catch (ObjectDisposedException) { }
            },
        };
        using var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions(),
            timeProvider: TimeProvider.System
        );

        var sw = Stopwatch.StartNew();
        executor.RequestShutdown(deadline);
        var timeoutAfterSeal = router.Options.SendTimeout;
        probe.Release.TrySetResult();
        await executor
            .ExecuteAsync(
                ZLinkFrameworkLifecycleIntent.Shutdown,
                deadline,
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromMilliseconds(2200));
        sw.Stop();

        Assert.NotNull(timeoutAfterSeal);
        Assert.InRange(timeoutAfterSeal!.Value, TimeSpan.Zero, deadline);
        if (timeoutOnDisable is not null)
            Assert.Equal(TimeSpan.Zero, timeoutOnDisable);
        Assert.True(
            sw.Elapsed < TimeSpan.FromMilliseconds(2200),
            $"Expected shutdown within 2200ms, got {sw.Elapsed.TotalMilliseconds:F0}ms."
        );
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
