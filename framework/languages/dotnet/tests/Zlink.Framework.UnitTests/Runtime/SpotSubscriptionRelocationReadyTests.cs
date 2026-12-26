using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Spot model §5.1: Spot subscription handlers preserve the RelocationReady turn scope across
/// await continuations, defer relocation until the handler exits, and reject invalid contexts with
/// InvalidOperation.
/// </summary>
public sealed class SpotSubscriptionRelocationReadyTests
{
    private const string MeshName = "sub-relocation-ready";
    private const string Topic = "step";
    private const string OtherSignaledTopic = "step-other";
    private const string SignaledSpotType = "sub-signaled-spot";
    private const string OtherSignaledSpotType = "sub-other-signaled-spot";
    private const string FrameworkManagedSpotType = "sub-managed-spot";
    private const string PerActorSpotType = "sub-per-actor-spot";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task Subscription_handler_defers_relocation_after_await_and_releases_on_exit()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var probe = new SubReadyProbe();

        await using var source = await SubReadyHost.StartAsync("source", rawStore, roots, probe);
        var spotRef = await source.CreateSpotAsync(SignaledSpotType);
        await WaitForSpotReadyAsync(source, spotRef.SpotId);
        var activation = source
            .Runtime.GetMeshNodeRuntime(MeshName)
            .Spots.Single(spot => spot.SpotId == spotRef.SpotId);

        probe.HoldBeforeDefer();
        probe.HoldAfterDefer();

        using var deadline = new CancellationTokenSource(Wait);
        Task<ZLinkSpotRelocationSeal?>? pendingSeal = null;
        try
        {
            await source.PublishAsync(new SubStepEvent("after-await"));
            await probe.Entered.Task.WaitAsync(Wait);

            // WaitForRelocationReadyTurnAsync installs the pending request before returning.
            pendingSeal = activation.WaitForRelocationReadyTurnAsync(deadline.Token);
            Assert.False(pendingSeal.IsCompleted);

            probe.ReleaseBeforeDefer.TrySetResult();
            await probe.ChecksCompleted.Task.WaitAsync(Wait);

            Assert.Null(probe.DeferError);
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, probe.OutboundAfterDeferError);
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, probe.SecondDeferError);

            await Task.Delay(100);
            Assert.False(pendingSeal.IsCompleted);

            // Exiting the subscription handler completes the turn scope and seals the Spot.
            probe.ReleaseAfterDefer.TrySetResult();
            await probe.Exited.Task.WaitAsync(Wait);

            var seal = await pendingSeal.WaitAsync(Wait);
            Assert.NotNull(seal);
            Assert.False(activation.IsRelocationReady);
            await activation.CompleteRelocationReadyBeforeAbortAsync(seal, deadline.Token);
            Assert.Equal(
                ZLinkSpotRelocationReadyOutcome.Continued,
                await probe.CompletedOutcome.Task.WaitAsync(Wait)
            );
            Assert.True(await activation.AbortRelocationAsync(seal));
            Assert.True(activation.IsRelocationReady);
        }
        finally
        {
            probe.ReleaseAll();
            activation.CancelRelocationReadyWait();
        }
    }

    [Fact]
    public async Task Subscription_handler_defer_before_await_holds_relocation_until_exit()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var probe = new SubReadyProbe { DeferBeforeAwait = true };

        await using var source = await SubReadyHost.StartAsync("source", rawStore, roots, probe);
        var spotRef = await source.CreateSpotAsync(SignaledSpotType);
        await WaitForSpotReadyAsync(source, spotRef.SpotId);
        var activation = source
            .Runtime.GetMeshNodeRuntime(MeshName)
            .Spots.Single(spot => spot.SpotId == spotRef.SpotId);

        probe.HoldAfterDefer();

        using var deadline = new CancellationTokenSource(Wait);
        try
        {
            await source.PublishAsync(new SubStepEvent("before-await"));
            await probe.ChecksCompleted.Task.WaitAsync(Wait);

            var pendingSeal = activation.WaitForRelocationReadyTurnAsync(deadline.Token);
            await Task.Delay(100);
            Assert.False(pendingSeal.IsCompleted);

            Assert.Null(probe.DeferError);
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, probe.OutboundAfterDeferError);
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, probe.SecondDeferError);

            probe.ReleaseAfterDefer.TrySetResult();
            await probe.Exited.Task.WaitAsync(Wait);

            var seal = await pendingSeal.WaitAsync(Wait);
            Assert.NotNull(seal);
            Assert.False(activation.IsRelocationReady);
            await activation.CompleteRelocationReadyBeforeAbortAsync(seal, deadline.Token);
            Assert.Equal(
                ZLinkSpotRelocationReadyOutcome.Continued,
                await probe.CompletedOutcome.Task.WaitAsync(Wait)
            );
            Assert.True(await activation.AbortRelocationAsync(seal));
            Assert.True(activation.IsRelocationReady);
        }
        finally
        {
            probe.ReleaseAll();
            activation.CancelRelocationReadyWait();
        }
    }

    [Fact]
    public async Task RelocationReady_defer_outside_handler_and_on_invalid_modes_returns_invalid_operation()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var probe = new SubReadyProbe();

        await using var host = await SubReadyHost.StartAsync("single", rawStore, roots, probe);

        var signaledSpotRef = await host.CreateSpotAsync(SignaledSpotType);
        var managedSpotRef = await host.CreateSpotAsync(FrameworkManagedSpotType);
        var perActorSpotRef = await host.CreateSpotAsync(PerActorSpotType);
        await WaitForSpotReadyAsync(host, signaledSpotRef.SpotId);
        await WaitForSpotReadyAsync(host, managedSpotRef.SpotId);
        await WaitForSpotReadyAsync(host, perActorSpotRef.SpotId);

        await host.PublishAsync(new SubStepEvent("check-modes"));
        await probe.Exited.Task.WaitAsync(Wait);
        await probe.ManagedDeferError.Task.WaitAsync(Wait);
        await probe.PerActorDeferError.Task.WaitAsync(Wait);

        // Inside FrameworkManaged and PerActor subscription handlers, Defer fails.
        Assert.Equal(
            ZLinkFrameworkErrorKind.InvalidOperation,
            await probe.ManagedDeferError.Task.WaitAsync(Wait)
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.InvalidOperation,
            await probe.PerActorDeferError.Task.WaitAsync(Wait)
        );

        // Calling Defer outside any handler turn fails with InvalidOperation.
        var outsideError = Assert.Throws<ZLinkFrameworkException>(() =>
            probe.SignaledSpot!.Context.RelocationReady().Defer()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, outsideError.Kind);
    }

    [Fact]
    public async Task Subscription_handler_defer_targeting_other_application_signaled_spot_returns_invalid_operation()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var probe = new SubReadyProbe();

        await using var host = await SubReadyHost.StartAsync(
            "two-signaled",
            rawStore,
            roots,
            probe
        );

        var spotARef = await host.CreateSpotAsync(SignaledSpotType);
        var spotBRef = await host.CreateSpotAsync(OtherSignaledSpotType);
        Assert.NotEqual(spotARef.SpotId, spotBRef.SpotId);
        await WaitForSpotReadyAsync(host, spotARef.SpotId);
        await WaitForSpotReadyAsync(host, spotBRef.SpotId);

        // First verify Spot B accepts Defer inside its own subscription handler turn.
        await host.PublishToTopicAsync(OtherSignaledTopic, new SubStepEvent("own-turn"));
        await probe.OtherSignaledExited.Task.WaitAsync(Wait);
        Assert.Null(probe.OtherSignaledOwnDeferError);
        Assert.Equal(
            ZLinkSpotRelocationReadyOutcome.Continued,
            await probe.OtherSignaledCompletedOutcome.Task.WaitAsync(Wait)
        );
        Assert.Equal(1, probe.OtherSignaledCompletedCount);

        // Then verify Spot A cannot target Spot B from Spot A's subscription handler turn.
        probe.TryDeferOtherSignaledSpot = true;
        await host.PublishToTopicAsync(Topic, new SubStepEvent("cross-spot"));
        await probe.Exited.Task.WaitAsync(Wait);

        Assert.Equal(spotARef.SpotId, probe.SignaledSpot!.Context.SpotId);
        Assert.Equal(spotBRef.SpotId, probe.OtherSignaledSpot!.Context.SpotId);
        Assert.Equal(
            ZLinkFrameworkErrorKind.InvalidOperation,
            probe.OtherSignaledCrossTurnDeferError
        );
        Assert.Equal(1, probe.OtherSignaledCompletedCount);
        Assert.Equal(0, probe.SignaledCompletedCount);
    }

    private static async Task WaitForSpotReadyAsync(SubReadyHost host, string spotId)
    {
        var locationStore = host.Services.GetRequiredService<ZLinkLocationRuntime>().Store;
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        using var deadline = new CancellationTokenSource(Wait);
        while (!deadline.IsCancellationRequested)
        {
            if (
                await locationStore.ReadAuthorityAsync(key, deadline.Token)
                is ZLinkAuthorityReadResult.Found
            )
                return;
            await Task.Delay(5, deadline.Token);
        }
        Assert.Fail($"Spot '{spotId}' did not become ready.");
    }

    private sealed class SubReadyHost : IAsyncDisposable
    {
        private readonly IHost _app;

        private SubReadyHost(IHost app)
        {
            _app = app;
            Services = app.Services;
            Runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            Spots = app.Services.GetRequiredService<IZLinkSpotManager>();
            SpotPublisher = app.Services.GetRequiredService<IZLinkSpotPublisherClient>();
        }

        internal IServiceProvider Services { get; }
        internal ZLinkFrameworkRuntime Runtime { get; }
        internal IZLinkSpotManager Spots { get; }
        internal IZLinkSpotPublisherClient SpotPublisher { get; }

        internal static async Task<SubReadyHost> StartAsync(
            string nodeName,
            IZLinkLocationStore rawStore,
            IZLinkRelocationStore relocationStore,
            SubReadyProbe probe
        )
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(probe);
            builder.Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.ApplicationVersion = 1;
                options.DefaultRequestTimeout = TimeSpan.FromSeconds(15);
                options.AddLocationStore(rawStore);
                options.AddRelocationStore(relocationStore);
                options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
                var mesh = options
                    .AddRouteMesh(MeshName)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix($"sub-ready-{nodeName}")
                    .SetSpotLimit(100);
                mesh.Channel(MeshName).Server();
                mesh.Objects()
                    .Server()
                    .AddSpotFactory<SignaledSubSpot>(
                        SignaledSpotType,
                        static factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                .RelocationCoordinationMode(
                                    ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                                )
                                .RecreateOnRelocation()
                    )
                    .AddSpotFactory<OtherSignaledSubSpot>(
                        OtherSignaledSpotType,
                        static factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                .RelocationCoordinationMode(
                                    ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                                )
                                .RecreateOnRelocation()
                    )
                    .AddSpotFactory<ManagedSubSpot>(
                        FrameworkManagedSpotType,
                        static factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                .RelocationCoordinationMode(
                                    ZLinkSpotRelocationCoordinationMode.FrameworkManaged
                                )
                                .RecreateOnRelocation()
                    )
                    .AddSpotFactory<PerActorSubSpot>(
                        PerActorSpotType,
                        static factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.PerActor)
                                .RecreateOnRelocation()
                    );
            });
            var app = builder.Build();
            await app.StartAsync();
            return new SubReadyHost(app);
        }

        internal async Task<SpotRef> CreateSpotAsync(string spotType) =>
            (await Spots.Create(spotType).InMesh(MeshName).Timeout(Wait).Async()).Spot;

        internal Task PublishAsync(SubStepEvent message) => PublishToTopicAsync(Topic, message);

        internal Task PublishToTopicAsync(string topic, SubStepEvent message) =>
            SpotPublisher.Publish(MeshName, topic, message).Async().AsTask().WaitAsync(Wait);

        public async ValueTask DisposeAsync()
        {
            using var deadline = new CancellationTokenSource(Wait);
            try
            {
                await _app.StopAsync(deadline.Token);
            }
            finally
            {
                if (_app is IAsyncDisposable disposable)
                    await disposable.DisposeAsync();
                else
                    _app.Dispose();
            }
        }
    }

    private sealed record SubStepEvent(string Value);

    private sealed class SubReadyProbe
    {
        private int _holdBeforeDefer;
        private int _holdAfterDefer;
        private int _signaledCompletedCount;
        private int _otherSignaledCompletedCount;

        internal bool DeferBeforeAwait { get; init; }
        internal bool TryDeferOtherSignaledSpot { get; set; }
        internal SignaledSubSpot? SignaledSpot { get; set; }
        internal OtherSignaledSubSpot? OtherSignaledSpot { get; set; }

        internal TaskCompletionSource Entered { get; } = Signal();
        internal TaskCompletionSource ChecksCompleted { get; } = Signal();
        internal TaskCompletionSource Exited { get; } = Signal();
        internal TaskCompletionSource OtherSignaledExited { get; } = Signal();
        internal TaskCompletionSource ReleaseBeforeDefer { get; } = Signal();
        internal TaskCompletionSource ReleaseAfterDefer { get; } = Signal();
        internal TaskCompletionSource<ZLinkSpotRelocationReadyOutcome> CompletedOutcome { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<ZLinkSpotRelocationReadyOutcome> OtherSignaledCompletedOutcome { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<ZLinkFrameworkErrorKind> ManagedDeferError { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<ZLinkFrameworkErrorKind> PerActorDeferError { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int SignaledCompletedCount => Volatile.Read(ref _signaledCompletedCount);
        internal int OtherSignaledCompletedCount => Volatile.Read(ref _otherSignaledCompletedCount);
        internal ZLinkFrameworkErrorKind? DeferError { get; set; }
        internal ZLinkFrameworkErrorKind? OutboundAfterDeferError { get; set; }
        internal ZLinkFrameworkErrorKind? SecondDeferError { get; set; }
        internal ZLinkFrameworkErrorKind? OtherSignaledOwnDeferError { get; set; }
        internal ZLinkFrameworkErrorKind? OtherSignaledCrossTurnDeferError { get; set; }

        internal void RecordSignaledCompleted(ZLinkSpotRelocationReadyOutcome outcome)
        {
            Interlocked.Increment(ref _signaledCompletedCount);
            CompletedOutcome.TrySetResult(outcome);
        }

        internal void RecordOtherSignaledCompleted(ZLinkSpotRelocationReadyOutcome outcome)
        {
            Interlocked.Increment(ref _otherSignaledCompletedCount);
            OtherSignaledCompletedOutcome.TrySetResult(outcome);
        }

        internal bool ShouldHoldBeforeDefer => Volatile.Read(ref _holdBeforeDefer) != 0;
        internal bool ShouldHoldAfterDefer => Volatile.Read(ref _holdAfterDefer) != 0;

        internal void HoldBeforeDefer() => Volatile.Write(ref _holdBeforeDefer, 1);

        internal void HoldAfterDefer() => Volatile.Write(ref _holdAfterDefer, 1);

        internal void ReleaseAll()
        {
            ReleaseBeforeDefer.TrySetResult();
            ReleaseAfterDefer.TrySetResult();
        }

        private static TaskCompletionSource Signal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SignaledSubSpot : IZLinkSpot
    {
        private readonly SubReadyProbe _probe;

        public SignaledSubSpot(IZLinkSpotContext context, SubReadyProbe probe)
        {
            Context = context;
            _probe = probe;
            probe.SignaledSpot ??= this;
        }

        public IZLinkSpotContext Context { get; }

        public void Configure() =>
            Context.Handlers.AddSubscribe<SignaledSubHandler>(MeshName, Topic);

        public ValueTask OnRelocationReadyCompletedAsync(
            ZLinkSpotRelocationReadyCompletion completion,
            CancellationToken cancellationToken
        )
        {
            _probe.RecordSignaledCompleted(completion.Outcome);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SignaledSubHandler(SubReadyProbe probe)
        : IZLinkSpotSubscriptionHandler<SignaledSubSpot, SubStepEvent>
    {
        public async ValueTask HandleAsync(
            SignaledSubSpot spot,
            SubStepEvent message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Entered.TrySetResult();

            if (probe.TryDeferOtherSignaledSpot && probe.OtherSignaledSpot is { } other)
            {
                try
                {
                    other.Context.RelocationReady().Defer();
                }
                catch (ZLinkFrameworkException error)
                {
                    probe.OtherSignaledCrossTurnDeferError = error.Kind;
                }
                probe.Exited.TrySetResult();
                return;
            }

            if (probe.DeferBeforeAwait)
            {
                try
                {
                    spot.Context.RelocationReady().Defer();
                }
                catch (ZLinkFrameworkException error)
                {
                    probe.DeferError = error.Kind;
                }
            }

            if (probe.ShouldHoldBeforeDefer)
                await probe.ReleaseBeforeDefer.Task.WaitAsync(cancellationToken);

            await Task.Yield();

            if (!probe.DeferBeforeAwait)
            {
                try
                {
                    spot.Context.RelocationReady().Defer();
                }
                catch (ZLinkFrameworkException error)
                {
                    probe.DeferError = error.Kind;
                }
            }

            try
            {
                _ = spot.Context.Outbound;
            }
            catch (ZLinkFrameworkException error)
            {
                probe.OutboundAfterDeferError = error.Kind;
            }

            try
            {
                spot.Context.RelocationReady().Defer();
            }
            catch (ZLinkFrameworkException error)
            {
                probe.SecondDeferError = error.Kind;
            }

            probe.ChecksCompleted.TrySetResult();

            if (probe.ShouldHoldAfterDefer)
                await probe.ReleaseAfterDefer.Task.WaitAsync(cancellationToken);

            probe.Exited.TrySetResult();
        }
    }

    private sealed class OtherSignaledSubSpot : IZLinkSpot
    {
        private readonly SubReadyProbe _probe;

        public OtherSignaledSubSpot(IZLinkSpotContext context, SubReadyProbe probe)
        {
            Context = context;
            _probe = probe;
            probe.OtherSignaledSpot ??= this;
        }

        public IZLinkSpotContext Context { get; }

        public void Configure() =>
            Context.Handlers.AddSubscribe<OtherSignaledSubHandler>(MeshName, OtherSignaledTopic);

        public ValueTask OnRelocationReadyCompletedAsync(
            ZLinkSpotRelocationReadyCompletion completion,
            CancellationToken cancellationToken
        )
        {
            _probe.RecordOtherSignaledCompleted(completion.Outcome);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class OtherSignaledSubHandler(SubReadyProbe probe)
        : IZLinkSpotSubscriptionHandler<OtherSignaledSubSpot, SubStepEvent>
    {
        public ValueTask HandleAsync(
            OtherSignaledSubSpot spot,
            SubStepEvent message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            try
            {
                spot.Context.RelocationReady().Defer();
            }
            catch (ZLinkFrameworkException error)
            {
                probe.OtherSignaledOwnDeferError = error.Kind;
            }
            probe.OtherSignaledExited.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ManagedSubSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddSubscribe<ManagedSubHandler>(MeshName, Topic);
    }

    private sealed class ManagedSubHandler(SubReadyProbe probe)
        : IZLinkSpotSubscriptionHandler<ManagedSubSpot, SubStepEvent>
    {
        public ValueTask HandleAsync(
            ManagedSubSpot spot,
            SubStepEvent message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            try
            {
                spot.Context.RelocationReady().Defer();
            }
            catch (ZLinkFrameworkException error)
            {
                probe.ManagedDeferError.TrySetResult(error.Kind);
            }
            return ValueTask.CompletedTask;
        }
    }

    private sealed class PerActorSubSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddSubscribe<PerActorSubHandler>(MeshName, Topic);
    }

    private sealed class PerActorSubHandler(SubReadyProbe probe)
        : IZLinkSpotSubscriptionHandler<PerActorSubSpot, SubStepEvent>
    {
        public ValueTask HandleAsync(
            PerActorSubSpot spot,
            SubStepEvent message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            try
            {
                spot.Context.RelocationReady().Defer();
            }
            catch (ZLinkFrameworkException error)
            {
                probe.PerActorDeferError.TrySetResult(error.Kind);
            }
            return ValueTask.CompletedTask;
        }
    }
}
