using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §5.1: when an Actor is discarded before a deferred Join completion callback
/// starts, the callback is omitted without recording an application failure and the deferred Join
/// barrier is still released. When completion runs before discard, or during normal shutdown or
/// normal destroy, the callback runs once.
/// </summary>
public sealed class DiscardedActorJoinCompletionTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(20);

    public enum JoinOutcome
    {
        Accepted,
        Rejected,
        Failed,
        Canceled,
    }

    [Theory]
    [InlineData(JoinOutcome.Accepted)]
    [InlineData(JoinOutcome.Rejected)]
    [InlineData(JoinOutcome.Failed)]
    [InlineData(JoinOutcome.Canceled)]
    public async Task Discard_before_join_completion_omits_callback_and_releases_barrier(
        JoinOutcome outcome
    )
    {
        // Keep the target Spot on a separate host for Rejected, Failed, and Canceled so losing
        // the Actor host's owner lease does not race with canceling the target Spot's
        // OnActorJoinAsync turn before it produces its outcome.
        await using var host = await DiscardedJoinHost.StartAsync(
            remoteSpot: outcome
                is JoinOutcome.Rejected
                    or JoinOutcome.Failed
                    or JoinOutcome.Canceled
        );
        await host.CreateSpotAsync();

        var joinReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoin = new TaskCompletionSource<JoinOutcome>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        if (outcome == JoinOutcome.Accepted)
        {
            // Hold inside OnJoinedActorAsync after the Actor membership authority commit and
            // yielded turn resume have finished so JoinActorAsync returns Accepted right before
            // OnJoinCompletedAsync.
            host.Probe.OnJoinedActor = async () =>
            {
                joinReady.TrySetResult();
                await releaseJoin.Task.WaitAsync(Wait);
            };
        }
        else
        {
            host.Probe.OnActorJoin = async ct =>
            {
                joinReady.TrySetResult();
                var decided = await releaseJoin.Task.WaitAsync(Wait);
                return decided switch
                {
                    JoinOutcome.Rejected => ZLinkSpotActorJoinResult.Reject(),
                    JoinOutcome.Failed => throw new InvalidOperationException(
                        "Controlled Join failure."
                    ),
                    JoinOutcome.Canceled => throw new OperationCanceledException(
                        "Controlled Join cancellation."
                    ),
                    _ => throw new ArgumentOutOfRangeException(nameof(decided), decided, null),
                };
            };
        }

        try
        {
            await host.DeferJoinAsync();
            await joinReady.Task.WaitAsync(Wait);

            // Lose the owner lease while the Join is paused; discard fences the Actor immediately
            // while invalidation waits for the deferred Join barrier turn to end.
            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false);
            Assert.True(host.IsActorDiscarded);

            releaseJoin.TrySetResult(outcome);
            await host.DrainDiscardedLocalExecutionsAsync();
            Assert.False(host.HasLocalActor);

            MessageFlowDeliveryTests.WaitForDelivery();
            Assert.Empty(host.Probe.Completions);
            Assert.Empty(host.Probe.UnhandledCallbackExceptions);
            switch (outcome)
            {
                case JoinOutcome.Failed:
                    Assert.IsType<InvalidOperationException>(
                        await host.Probe.NextRemoteSpotUnhandledExceptionAsync(Wait)
                    );
                    Assert.Single(host.Probe.RemoteSpotUnhandledCallbackExceptions);
                    break;
                case JoinOutcome.Canceled:
                    Assert.IsType<OperationCanceledException>(
                        await host.Probe.NextRemoteSpotUnhandledExceptionAsync(Wait)
                    );
                    Assert.Single(host.Probe.RemoteSpotUnhandledCallbackExceptions);
                    break;
                default:
                    Assert.Empty(host.Probe.RemoteSpotUnhandledCallbackExceptions);
                    break;
            }
            Assert.Empty(host.Probe.JoinErrorFlowEvents);
        }
        finally
        {
            releaseJoin.TrySetResult(JoinOutcome.Rejected);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Discard_after_store_commit_before_turn_resume_omits_callback_and_releases_barrier(
        bool spotQueueCompletedBeforeResume
    )
    {
        await using var host = await DiscardedJoinHost.StartAsync();
        await host.CreateSpotAsync();

        var commitApplied = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCommit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var onJoinedActorCalls = 0;
        host.Probe.OnJoinedActor = () =>
        {
            Interlocked.Increment(ref onJoinedActorCalls);
            return Task.CompletedTask;
        };
        host.Store.HoldAfterNextActorAuthorityCommit(
            () => commitApplied.TrySetResult(),
            () => releaseCommit.Task.WaitAsync(Wait)
        );

        try
        {
            await host.DeferJoinAsync();
            await commitApplied.Task.WaitAsync(Wait);

            // Discard while the Spot's yielded Store-commit turn is suspended. When
            // spotQueueCompletedBeforeResume is true, RequestStop forces the Spot's serial queue
            // to complete before resuming so GetResumeAdmission observes both closed and
            // OwnershipLost states; when false, finalization and turn resume run without forcing
            // queue completion first.
            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false);
            if (spotQueueCompletedBeforeResume)
                host.RequestTargetSpotSerialStop();
            Assert.True(host.IsActorDiscarded);

            releaseCommit.TrySetResult();
            await host.DrainDiscardedLocalExecutionsAsync();
            Assert.False(host.HasLocalActor);

            MessageFlowDeliveryTests.WaitForDelivery();
            Assert.Empty(host.Probe.Completions);
            Assert.Equal(0, Volatile.Read(ref onJoinedActorCalls));
            Assert.Empty(host.Probe.UnhandledCallbackExceptions);
            Assert.Empty(host.Probe.JoinErrorFlowEvents);
        }
        finally
        {
            releaseCommit.TrySetResult();
        }
    }

    [Theory]
    [InlineData(JoinOutcome.Accepted)]
    [InlineData(JoinOutcome.Rejected)]
    [InlineData(JoinOutcome.Failed)]
    [InlineData(JoinOutcome.Canceled)]
    public async Task Join_completion_before_discard_invokes_callback_once(JoinOutcome outcome)
    {
        await using var host = await DiscardedJoinHost.StartAsync();
        await host.CreateSpotAsync();

        var joinEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoin = new TaskCompletionSource<JoinOutcome>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Probe.OnActorJoin = async ct =>
        {
            joinEntered.TrySetResult();
            var decided = await releaseJoin.Task.WaitAsync(Wait);
            return decided switch
            {
                JoinOutcome.Accepted => ZLinkSpotActorJoinResult.Accept(),
                JoinOutcome.Rejected => ZLinkSpotActorJoinResult.Reject(),
                JoinOutcome.Failed => throw new InvalidOperationException(
                    "Controlled Join failure."
                ),
                JoinOutcome.Canceled => throw new OperationCanceledException(
                    "Controlled Join cancellation."
                ),
                _ => throw new ArgumentOutOfRangeException(nameof(decided), decided, null),
            };
        };

        try
        {
            await host.DeferJoinAsync();
            await joinEntered.Task.WaitAsync(Wait);

            releaseJoin.TrySetResult(outcome);
            var completion = await host.Probe.NextCompletionAsync(Wait);
            switch (outcome)
            {
                case JoinOutcome.Accepted:
                    Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion);
                    break;
                case JoinOutcome.Rejected:
                    Assert.IsType<ZLinkActorJoinCompletion.Rejected>(completion);
                    break;
                case JoinOutcome.Failed:
                {
                    var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion);
                    Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, failed.Kind);
                    break;
                }
                case JoinOutcome.Canceled:
                {
                    var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion);
                    Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failed.Kind);
                    break;
                }
            }

            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: true);
            Assert.False(host.HasLocalActor);
            Assert.Single(host.Probe.Completions);
            switch (outcome)
            {
                case JoinOutcome.Failed:
                    Assert.IsType<InvalidOperationException>(
                        Assert.Single(host.Probe.UnhandledCallbackExceptions)
                    );
                    break;
                case JoinOutcome.Canceled:
                    Assert.IsType<OperationCanceledException>(
                        Assert.Single(host.Probe.UnhandledCallbackExceptions)
                    );
                    break;
                default:
                    Assert.Empty(host.Probe.UnhandledCallbackExceptions);
                    break;
            }
        }
        finally
        {
            releaseJoin.TrySetResult(JoinOutcome.Rejected);
        }
    }

    [Fact]
    public async Task Normal_host_stop_still_delivers_join_completion()
    {
        await using var host = await DiscardedJoinHost.StartAsync();
        await host.CreateSpotAsync();

        var joinEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoin = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Probe.OnActorJoin = async ct =>
        {
            joinEntered.TrySetResult();
            await releaseJoin.Task.WaitAsync(Wait);
            return ZLinkSpotActorJoinResult.Reject();
        };

        try
        {
            await host.DeferJoinAsync();
            await joinEntered.Task.WaitAsync(Wait);

            var stoppingStarted = host.WhenStoppingRequested();
            var stopTask = host.StopHostAsync();
            await stoppingStarted.WaitAsync(Wait);
            releaseJoin.TrySetResult();
            var completion = await host.Probe.NextCompletionAsync(Wait);
            Assert.IsType<ZLinkActorJoinCompletion.Rejected>(completion);
            await stopTask.WaitAsync(Wait);
        }
        finally
        {
            releaseJoin.TrySetResult();
        }
    }

    [Fact]
    public async Task Normal_destroy_after_join_still_delivers_join_completion()
    {
        await using var host = await DiscardedJoinHost.StartAsync();
        await host.CreateSpotAsync();

        var joinEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoin = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Probe.OnActorJoin = async ct =>
        {
            joinEntered.TrySetResult();
            await releaseJoin.Task.WaitAsync(Wait);
            return ZLinkSpotActorJoinResult.Reject();
        };

        try
        {
            await host.DeferJoinAsync();
            await joinEntered.Task.WaitAsync(Wait);

            var destroyTask = host.DestroyActorAsync();
            releaseJoin.TrySetResult();
            var completion = await host.Probe.NextCompletionAsync(Wait);
            Assert.IsType<ZLinkActorJoinCompletion.Rejected>(completion);
            await destroyTask;
        }
        finally
        {
            releaseJoin.TrySetResult();
        }
    }

    private sealed class DiscardedJoinHost : IAsyncDisposable
    {
        private const string Mesh = "discarded-join";
        private const string ActorId = "actor-1";
        private const string SpotId = "room-1";
        private readonly IHost _app;
        private readonly IHost? _spotApp;
        private readonly ControllableTimeProvider _time;
        private readonly ZLinkLocationOptions _options;
        private readonly ZLinkLocationRuntime _locations;
        private readonly ActivityListener _flowListener;
        private ActorRef _actorRef;
        private ZLinkSpotActivation? _targetSpot;
        private Task? _stopTask;

        private DiscardedJoinHost(
            IHost app,
            IHost? spotApp,
            ControllableTimeProvider time,
            ZLinkLocationOptions options,
            JoinCommitGateStore store,
            ActivityListener flowListener
        )
        {
            _app = app;
            _spotApp = spotApp;
            _time = time;
            _options = options;
            Store = store;
            _locations = app.Services.GetRequiredService<ZLinkLocationRuntime>();
            _flowListener = flowListener;
            Probe = app.Services.GetRequiredService<DiscardedJoinProbe>();
            app
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .ErrorSink.UnhandledCallbackException += error =>
                Probe.UnhandledCallbackExceptions.Enqueue(error);
            if (spotApp is not null)
            {
                spotApp
                    .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                    .ErrorSink.UnhandledCallbackException += error =>
                    Probe.RecordRemoteSpotUnhandledException(error);
            }
        }

        internal DiscardedJoinProbe Probe { get; }

        internal JoinCommitGateStore Store { get; }

        internal bool HasLocalActor =>
            _app.Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .TryGetActorState(ActorId, out var state) && state.Actor is not null;

        internal bool IsActorDiscarded =>
            !_app
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .TryGetActorState(ActorId, out var state)
            || state.ExecutionStatus == ZLinkObjectExecutionStatus.OwnershipLost
            || state.Actor is null;

        internal static async Task<DiscardedJoinHost> StartAsync(bool remoteSpot = false)
        {
            var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
            var store = new JoinCommitGateStore(
                new ZLinkInMemoryProviderLocationStore(time),
                $"authority\0actor\0{ActorId}"
            );
            var probe = new DiscardedJoinProbe();
            var listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                    ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    if (
                        activity.GetTagItem("zlink.actor_id") as string == ActorId
                        && activity.GetTagItem("zlink.packet_name") as string
                            is "JoinSpot"
                                or "OnJoinCompleted"
                        && activity.GetTagItem("zlink.error_reason") is not null
                    )
                        probe.JoinErrorFlowEvents.Enqueue(
                            $"{activity.GetTagItem("zlink.packet_name")}:{activity.GetTagItem("zlink.error_reason")}"
                        );
                },
            };
            ActivitySource.AddActivityListener(listener);

            ZLinkLocationOptions options = null!;
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(probe);
            builder.Services.AddZLinkFramework(o =>
            {
                o.DisableImplicitHandlerAutoRegistration();
                o.AddLocationStore(store);
                o.UseTestTimeProvider(time);
                o.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
                options = o.ConfigureLocations();
                options.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(1);
                options.OwnerIsolationTimeout = TimeSpan.FromSeconds(48);
                var objects = o.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0").Objects().Server();
                objects.AddEntrySpot<DiscardedJoinEntrySpot>();
                objects.AddActorFactory<DiscardedJoinActor, DiscardedJoinActorFactory>(
                    "actor",
                    factory => factory.RecreateOnRelocation()
                );
                if (!remoteSpot)
                    objects.AddSpotFactory<DiscardedJoinSpot>(
                        "room",
                        factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                .DisableRelocation()
                    );
            });
            var app = builder.Build();
            await app.StartAsync();
            // Create the Actor before starting any remote Spot host so placement is always on app.
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await app
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(ActorId, "actor")
                    .InMesh(Mesh)
                    .Async()
            );

            IHost? spotApp = null;
            if (remoteSpot)
            {
                var spotBuilder = Host.CreateApplicationBuilder();
                spotBuilder.Services.AddSingleton(probe);
                spotBuilder.Services.AddZLinkFramework(o =>
                {
                    o.DisableImplicitHandlerAutoRegistration();
                    o.AddLocationStore(store);
                    o.UseTestTimeProvider(time);
                    o.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
                    var spotOptions = o.ConfigureLocations();
                    spotOptions.OwnerLeaseTtl = TimeSpan.FromMinutes(10);
                    spotOptions.OwnerLeaseRenewInterval = TimeSpan.FromMinutes(3);
                    spotOptions.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(1);
                    spotOptions.OwnerIsolationTimeout = TimeSpan.FromMinutes(20);
                    var objects = o.AddRouteMesh(Mesh)
                        .Listen("tcp://127.0.0.1:0")
                        .Objects()
                        .Server();
                    objects.AddEntrySpot<DiscardedJoinEntrySpot>();
                    objects.AddActorFactory<DiscardedJoinActor, DiscardedJoinActorFactory>(
                        "actor",
                        factory => factory.RecreateOnRelocation()
                    );
                    objects.AddSpotFactory<DiscardedJoinSpot>(
                        "room",
                        factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                .DisableRelocation()
                    );
                });
                spotApp = spotBuilder.Build();
                await spotApp.StartAsync();
            }

            var host = new DiscardedJoinHost(app, spotApp, time, options, store, listener);
            host._actorRef = created.Actor;
            Assert.True(host.HasLocalActor);
            return host;
        }

        internal async Task CreateSpotAsync()
        {
            var targetApp = _spotApp ?? _app;
            var created = await targetApp
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(SpotId, "room")
                .InMesh(Mesh)
                .Async();
            Assert.Equal(ZLinkSpotCreateState.Created, created.State);
            _targetSpot = targetApp
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetSpotNodeRuntime(Mesh)
                .Spots.Single(spot => spot.SpotId == SpotId);
        }

        internal async Task DeferJoinAsync() =>
            await _app
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(ActorId, new DeferJoinRequest(SpotId))
                .Async<DeferJoinReply>();

        internal Task DestroyActorAsync() =>
            _app
                .Services.GetRequiredService<IZLinkActorManager>()
                .DestroyAsync(_actorRef)
                .AsTask()
                .WaitAsync(Wait);

        internal Task WhenStoppingRequested()
        {
            var token = _app
                .Services.GetRequiredService<IHostApplicationLifetime>()
                .ApplicationStopping;
            if (token.IsCancellationRequested)
                return Task.CompletedTask;
            var signal = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            token.Register(static state => ((TaskCompletionSource)state!).TrySetResult(), signal);
            return signal.Task;
        }

        internal Task StopHostAsync()
        {
            _stopTask ??= StopHostCoreAsync();
            return _stopTask;
        }

        private async Task StopHostCoreAsync()
        {
            using var deadline = new CancellationTokenSource(Wait);
            await _app.StopAsync(deadline.Token);
        }

        internal async Task LoseLeaseAndReclaimAsync(bool drainLocalExecutions)
        {
            var lost = _locations.OwnerToken;
            var renewed = NextRenewalAsync();
            _time.Advance(
                _options.OwnerLeaseTtl
                    + _options.OwnerLeaseFencingMargin
                    + _options.OwnerLeaseRenewInterval
            );
            await renewed;
            Assert.NotEqual(lost, _locations.OwnerToken);
            if (drainLocalExecutions)
                await DrainDiscardedLocalExecutionsAsync();
        }

        internal void RequestTargetSpotSerialStop()
        {
            var spot = _targetSpot ?? throw new InvalidOperationException("Spot was not created.");
            spot._serial.RequestStop();
        }

        internal Task DrainDiscardedLocalExecutionsAsync() =>
            _locations
                .DrainDiscardedLocalExecutionsAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(Wait);

        private Task NextRenewalAsync()
        {
            var renewed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            void OnRenewed(ZLinkOwnerLeaseRenewal _)
            {
                _locations.OwnerLeaseRenewed -= OnRenewed;
                renewed.TrySetResult();
            }
            _locations.OwnerLeaseRenewed += OnRenewed;
            return renewed.Task.WaitAsync(Wait);
        }

        public async ValueTask DisposeAsync()
        {
            _flowListener.Dispose();
            try
            {
                await _time
                    .RunWithRealTimeAdvanceAsync(async () =>
                    {
                        if (_stopTask is not null)
                            await _stopTask.ConfigureAwait(false);
                        else
                        {
                            using var deadline = new CancellationTokenSource(
                                TimeSpan.FromSeconds(10)
                            );
                            await _app.StopAsync(deadline.Token).ConfigureAwait(false);
                        }
                    })
                    .ConfigureAwait(false);
            }
            finally
            {
                _app.Dispose();
                if (_spotApp is not null)
                {
                    try
                    {
                        using var spotDeadline = new CancellationTokenSource(
                            TimeSpan.FromSeconds(10)
                        );
                        await _spotApp.StopAsync(spotDeadline.Token).ConfigureAwait(false);
                    }
                    finally
                    {
                        _spotApp.Dispose();
                    }
                }
            }
        }
    }

    private sealed class JoinCommitGateStore(IZLinkLocationStore inner, string actorAuthorityKey)
        : IZLinkLocationStore
    {
        private sealed record CommitGate(Action OnApplied, Func<Task> WaitRelease);

        private CommitGate? _gate;

        internal void HoldAfterNextActorAuthorityCommit(Action onApplied, Func<Task> waitRelease) =>
            Volatile.Write(ref _gate, new CommitGate(onApplied, waitRelease));

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.WriteAsync(request, cancellationToken);
            if (
                result is ZLinkStoreWriteResult.Applied
                && request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value == actorAuthorityKey)
                && Interlocked.Exchange(ref _gate, null) is { } gate
            )
            {
                gate.OnApplied();
                await gate.WaitRelease();
            }
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    public sealed record DeferJoinRequest(string SpotId);

    public sealed record DeferJoinReply;

    public sealed class DiscardedJoinProbe
    {
        private readonly SemaphoreSlim _completed = new(0);
        private readonly SemaphoreSlim _remoteSpotUnhandled = new(0);
        internal Func<CancellationToken, Task<ZLinkSpotActorJoinResult>>? OnActorJoin;
        internal Func<Task>? OnJoinedActor;
        internal ConcurrentQueue<ZLinkActorJoinCompletion> Completions { get; } = new();
        internal ConcurrentQueue<Exception> UnhandledCallbackExceptions { get; } = new();
        internal ConcurrentQueue<Exception> RemoteSpotUnhandledCallbackExceptions { get; } = new();
        internal ConcurrentQueue<string> JoinErrorFlowEvents { get; } = new();

        internal void RecordCompletion(ZLinkActorJoinCompletion completion)
        {
            Completions.Enqueue(completion);
            _completed.Release();
        }

        internal void RecordRemoteSpotUnhandledException(Exception error)
        {
            RemoteSpotUnhandledCallbackExceptions.Enqueue(error);
            _remoteSpotUnhandled.Release();
        }

        internal async Task<Exception> NextRemoteSpotUnhandledExceptionAsync(TimeSpan timeout)
        {
            Assert.True(
                await _remoteSpotUnhandled.WaitAsync(timeout),
                "Expected remote Spot unhandled callback exception before timeout."
            );
            Assert.True(RemoteSpotUnhandledCallbackExceptions.TryPeek(out var error));
            return error!;
        }

        internal async Task<ZLinkActorJoinCompletion> NextCompletionAsync(TimeSpan timeout)
        {
            Assert.True(
                await _completed.WaitAsync(timeout),
                "Expected OnJoinCompletedAsync to run before timeout."
            );
            Assert.True(Completions.TryPeek(out var completion));
            return completion!;
        }
    }

    public sealed class DiscardedJoinActor(IZLinkActorContext context, DiscardedJoinProbe probe)
        : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken ct
        )
        {
            probe.RecordCompletion(completion);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class DiscardedJoinActorFactory(DiscardedJoinProbe probe)
        : IZLinkActorFactory<DiscardedJoinActor>
    {
        public ValueTask<DiscardedJoinActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        ) => ValueTask.FromResult(new DiscardedJoinActor(context, probe));
    }

    public sealed class DiscardedJoinEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<DiscardedJoinActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            DiscardedJoinActor actor,
            ZLinkMessage createRequest,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public void Configure() =>
            Context.Handlers.AddActorPacket<DeferJoinRequestHandler, DiscardedJoinActor>();

        public ValueTask OnJoinedActorAsync(DiscardedJoinActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(DiscardedJoinActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class DeferJoinRequestHandler
        : IZLinkEntrySpotActorRequestHandler<
            DiscardedJoinEntrySpot,
            DiscardedJoinActor,
            DeferJoinRequest,
            DeferJoinReply
        >
    {
        public ValueTask<DeferJoinReply> HandleAsync(
            DiscardedJoinEntrySpot spot,
            DiscardedJoinActor actor,
            IZLinkMessageContext context,
            DeferJoinRequest request,
            CancellationToken ct
        )
        {
            // Keep the Join deadline well past the owner lease expiry advance so each outcome
            // exercises its own completion path rather than collapsing into DeadlineExceeded.
            actor.Context.JoinSpot(request.SpotId).Timeout(TimeSpan.FromMinutes(5)).Defer();
            return ValueTask.FromResult(new DeferJoinReply());
        }
    }

    public sealed class DiscardedJoinSpot(IZLinkSpotContext context, DiscardedJoinProbe probe)
        : IZLinkSpot<DiscardedJoinActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage createRequest,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

        public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => probe.OnActorJoin is { } hook ? await hook(ct) : ZLinkSpotActorJoinResult.Accept();

        public async ValueTask OnJoinedActorAsync(DiscardedJoinActor actor, CancellationToken ct)
        {
            if (probe.OnJoinedActor is { } hook)
                await hook();
        }

        public ValueTask OnLeaveActorAsync(DiscardedJoinActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }
}
