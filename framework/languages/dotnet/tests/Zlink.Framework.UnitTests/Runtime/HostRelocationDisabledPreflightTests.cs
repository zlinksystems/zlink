using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class HostRelocationDisabledPreflightTests
{
    private const string MeshName = "disabled-preflight";
    private const string RelocatableActorType = "relocatable-actor";
    private const string PostBlockActorType = "post-block-actor";
    private const string DisabledActorType = "disabled-actor";
    private const string DisabledUserSpotType = "disabled-user-spot";
    private const string DisabledInstanceSpotType = "disabled-instance-spot";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);

    public enum DisabledObjectKind
    {
        Actor,
        UserSpot,
        InstanceSpot,
    }

    [Theory]
    [InlineData(DisabledObjectKind.Actor)]
    [InlineData(DisabledObjectKind.UserSpot)]
    [InlineData(DisabledObjectKind.InstanceSpot)]
    public async Task Existing_disabled_object_blocks_relocation_without_entering_relocating(
        DisabledObjectKind kind
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();

        await using var source = await DisabledPreflightHost.StartAsync(
            "source",
            rawStore,
            roots,
            registerDisabledFactories: true,
            registerPostBlockFactory: true
        );
        // Create on source before starting target so placement is guaranteed local.
        _ = await source.CreateDisabledObjectAsync(kind);
        await using var target = await DisabledPreflightHost.StartAsync(
            "target",
            rawStore,
            roots,
            registerDisabledFactories: false,
            registerPostBlockFactory: false
        );
        await WaitForPeersAsync(source, target);

        await using var observer = await source.StartStateObserverAsync(Wait);

        var result = await source.RelocateAsync().WaitAsync(Wait);
        await observer.WaitForResultAsync(result, Wait);

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationDisabled, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, source.State);
        Assert.Equal(ZLinkDrainOwner.None, source.Runtime.DrainAdmission.DrainOwner);
        Assert.False(source.Runtime.DrainAdmission.IsDraining);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observer.States);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observer.LifecycleTransitions);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, observer.States[^1]);
        AssertDescriptorWritesServingOnly(source);

        await AssertSourceOwnedCreationSucceedsAsync(source);
    }

    [Theory]
    [InlineData(DisabledObjectKind.Actor)]
    [InlineData(DisabledObjectKind.UserSpot)]
    [InlineData(DisabledObjectKind.InstanceSpot)]
    public async Task Disabled_object_created_between_open_and_closed_preflight_blocks_relocation(
        DisabledObjectKind kind
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();

        await using var source = await DisabledPreflightHost.StartAsync(
            "source",
            rawStore,
            roots,
            registerDisabledFactories: true,
            registerPostBlockFactory: true
        );
        // Keep one relocatable actor on source so open preflight clears Spot checks
        // and enters the actor target scan before admission closes.
        _ = await source.CreateRelocatableActorAsync();
        await using var target = await DisabledPreflightHost.StartAsync(
            "target",
            rawStore,
            roots,
            registerDisabledFactories: false,
            registerPostBlockFactory: false
        );
        await WaitForPeersAsync(source, target);

        var scanEntered = Signal();
        var releaseScan = Signal();

        await using var observer = await source.StartStateObserverAsync(Wait);
        source.Store.ArmPreflightScanHold(scanEntered, releaseScan);
        var relocateTask = source.RelocateAsync();
        try
        {
            await scanEntered.Task.WaitAsync(Wait);
            Assert.False(relocateTask.IsCompleted);
            Assert.Equal(ZLinkDrainOwner.None, source.Runtime.DrainAdmission.DrainOwner);
            Assert.False(source.Runtime.DrainAdmission.IsDraining);

            _ = await source.CreateDisabledObjectAsync(kind);
            Assert.False(relocateTask.IsCompleted);

            // Hold one accepted admission lease so the closed relocation stage pauses
            // after closing admission and before re-evaluating preflight blockers.
            using (source.Runtime.DrainAdmission.EnterSpotAdmission())
            {
                releaseScan.TrySetResult();
                await WaitUntilAsync(
                    () =>
                        source.Runtime.DrainAdmission.IsDraining
                        && source.Runtime.DrainAdmission.DrainOwner == ZLinkDrainOwner.Relocation
                        && !relocateTask.IsCompleted,
                    Wait,
                    "Expected relocation to enter the closed admission stage."
                );
            }
        }
        finally
        {
            releaseScan.TrySetResult();
        }

        var result = await relocateTask.WaitAsync(Wait);
        await observer.WaitForResultAsync(result, Wait);

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationDisabled, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, source.State);
        Assert.Equal(ZLinkDrainOwner.None, source.Runtime.DrainAdmission.DrainOwner);
        Assert.False(source.Runtime.DrainAdmission.IsDraining);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observer.States);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observer.LifecycleTransitions);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, observer.States[^1]);
        AssertDescriptorWritesServingOnly(source);

        await AssertSourceOwnedCreationSucceedsAsync(source);
    }

    private static void AssertDescriptorWritesServingOnly(DisabledPreflightHost source)
    {
        var appliedStates = source.Store.AppliedDescriptorStatesFor(source.DescriptorKey);
        Assert.NotEmpty(appliedStates);
        Assert.Contains(ZLinkFrameworkRuntimeState.Serving, appliedStates);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, appliedStates);
    }

    private static async Task AssertSourceOwnedCreationSucceedsAsync(DisabledPreflightHost source)
    {
        var created = await source.CreatePostBlockSourceActorAsync();
        Assert.Equal(source.NodeRid, created.NodeRid);

        var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(created.ActorId);
        var locationStore = source
            .Runtime.Services.GetRequiredService<ZLinkLocationRuntime>()
            .Store;
        var read = await locationStore.ReadAuthorityAsync(authorityKey).AsTask().WaitAsync(Wait);
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(read);
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var authority
            )
        );
        Assert.Equal(ZLinkActorAuthorityState.Ready, authority.State);
        Assert.Equal(source.NodeRid, authority.NodeRid);
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        TimeSpan timeout,
        string failureMessage
    )
    {
        using var deadline = new CancellationTokenSource(timeout);
        while (!condition())
        {
            if (deadline.IsCancellationRequested)
                Assert.Fail(failureMessage);
            await Task.Delay(5, deadline.Token);
        }
    }

    private static async Task WaitForPeersAsync(
        DisabledPreflightHost first,
        DisabledPreflightHost second
    )
    {
        using var deadline = new CancellationTokenSource(Wait);
        while (
            first.Runtime.GetMeshNodeRuntime(MeshName).Node.Status().ActivePeerCount != 1
            || second.Runtime.GetMeshNodeRuntime(MeshName).Node.Status().ActivePeerCount != 1
        )
            await Task.Delay(10, deadline.Token);
    }

    private sealed class StateObserver : IAsyncDisposable
    {
        private readonly CancellationTokenSource _stop;
        private readonly IAsyncEnumerator<
            ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>
        > _enumerator;
        private readonly ZLinkFrameworkHostLifecycleState _lifecycle;
        private readonly Task _pump;
        private readonly ConcurrentQueue<ZLinkFrameworkRuntimeState> _states = new();
        private readonly ConcurrentQueue<ZLinkFrameworkRuntimeState> _lifecycleTransitions = new();
        private readonly ulong _initialSequence;
        private readonly object _waitLock = new();
        private ZLinkFrameworkRelocationResult? _expectedResult;
        private bool _observedMatchingResult;
        private readonly TaskCompletionSource _resultObserved = Signal();

        private StateObserver(
            CancellationTokenSource stop,
            IAsyncEnumerator<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>> enumerator,
            ZLinkFrameworkHostLifecycleState lifecycle,
            ZLinkFrameworkRuntimeStatus initialStatus
        )
        {
            _stop = stop;
            _enumerator = enumerator;
            _lifecycle = lifecycle;
            _initialSequence = initialStatus.Sequence;
            _states.Enqueue(initialStatus.State);
            _lifecycle.Changed += OnLifecycleChanged;
            _pump = Task.Run(PumpAsync);
        }

        internal IReadOnlyList<ZLinkFrameworkRuntimeState> States => _states.ToArray();

        internal IReadOnlyList<ZLinkFrameworkRuntimeState> LifecycleTransitions =>
            _lifecycleTransitions.ToArray();

        internal static async Task<StateObserver> StartAsync(
            IZLinkFrameworkRuntime framework,
            ZLinkFrameworkHostLifecycleState lifecycle,
            TimeSpan timeout
        )
        {
            var stop = new CancellationTokenSource();
            var enumerator = framework.ObserveAsync(stop.Token).GetAsyncEnumerator(stop.Token);
            try
            {
                // Awaiting the first item ensures ObserveAsync registered its subscription
                // and delivered the initial state before relocation begins.
                var hasInitial = await enumerator.MoveNextAsync().AsTask().WaitAsync(timeout);
                Assert.True(hasInitial, "ObserveAsync ended before emitting initial status.");
                return new StateObserver(stop, enumerator, lifecycle, enumerator.Current.Status);
            }
            catch
            {
                stop.Cancel();
                await enumerator.DisposeAsync();
                stop.Dispose();
                throw;
            }
        }

        internal async Task WaitForResultAsync(
            ZLinkFrameworkRelocationResult expectedResult,
            TimeSpan timeout
        )
        {
            lock (_waitLock)
            {
                _expectedResult = expectedResult;
                if (_observedMatchingResult)
                    _resultObserved.TrySetResult();
            }
            var completed = await Task.WhenAny(_resultObserved.Task, _pump).WaitAsync(timeout);
            if (ReferenceEquals(completed, _pump))
            {
                await _pump;
                Assert.True(
                    _resultObserved.Task.IsCompletedSuccessfully,
                    "ObserveAsync ended before emitting the relocation result."
                );
            }
            await _resultObserved.Task.WaitAsync(timeout);
        }

        private void OnLifecycleChanged(ZLinkFrameworkRuntimeState state) =>
            _lifecycleTransitions.Enqueue(state);

        private async Task PumpAsync()
        {
            try
            {
                while (await _enumerator.MoveNextAsync().ConfigureAwait(false))
                {
                    var status = _enumerator.Current.Status;
                    _states.Enqueue(status.State);
                    if (
                        status.Sequence > _initialSequence
                        && status.RelocationResult is { } observedResult
                    )
                    {
                        lock (_waitLock)
                        {
                            if (_expectedResult is null || observedResult == _expectedResult.Value)
                            {
                                _observedMatchingResult = true;
                                if (
                                    _expectedResult is not null
                                    && observedResult == _expectedResult.Value
                                )
                                    _resultObserved.TrySetResult();
                            }
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        }

        public async ValueTask DisposeAsync()
        {
            _lifecycle.Changed -= OnLifecycleChanged;
            _stop.Cancel();
            try
            {
                await _pump.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                try
                {
                    await _enumerator.DisposeAsync();
                }
                finally
                {
                    _stop.Dispose();
                }
            }
        }
    }

    private sealed class DisabledPreflightHost : IAsyncDisposable
    {
        private readonly IHost _app;

        private DisabledPreflightHost(IHost app, ObservingStore store)
        {
            _app = app;
            Store = store;
            Runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            Framework = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            HostLifecycle = app.Services.GetRequiredService<ZLinkFrameworkHostLifecycleState>();
            Actors = app.Services.GetRequiredService<IZLinkActorManager>();
            Spots = app.Services.GetRequiredService<IZLinkSpotManager>();
            SpotClient = app.Services.GetRequiredService<IZLinkSpotClient>();
            NodeRid = Runtime.GetMeshNodeRuntime(MeshName).Node.RoutingId;
            DescriptorKey = ZLinkProviderLocationRepository.MeshKey(MeshName, NodeRid);
        }

        internal ObservingStore Store { get; }
        internal ZLinkFrameworkRuntime Runtime { get; }
        internal IZLinkFrameworkRuntime Framework { get; }
        internal ZLinkFrameworkHostLifecycleState HostLifecycle { get; }
        internal IZLinkActorManager Actors { get; }
        internal IZLinkSpotManager Spots { get; }
        internal IZLinkSpotClient SpotClient { get; }
        internal RoutingId NodeRid { get; }
        internal ZLinkStoreKey DescriptorKey { get; }
        internal ZLinkFrameworkRuntimeState State => Framework.Status.State;

        internal Task<StateObserver> StartStateObserverAsync(TimeSpan timeout) =>
            StateObserver.StartAsync(Framework, HostLifecycle, timeout);

        internal static async Task<DisabledPreflightHost> StartAsync(
            string nodeName,
            IZLinkLocationStore rawStore,
            IZLinkRelocationStore relocationStore,
            bool registerDisabledFactories,
            bool registerPostBlockFactory
        )
        {
            var store = new ObservingStore(rawStore);
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.ApplicationVersion = 1;
                options.DefaultRequestTimeout = TimeSpan.FromSeconds(15);
                options.AddLocationStore(store);
                options.AddRelocationStore(relocationStore);
                options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
                var mesh = options
                    .AddRouteMesh(MeshName)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix($"disabled-preflight-{nodeName}")
                    .SetActorLimit(100)
                    .SetSpotLimit(100);
                var server = mesh.Objects()
                    .Server()
                    .AddEntrySpot<PreflightEntrySpot>()
                    .AddActorFactory<RelocatableActor, RelocatableActorFactory>(
                        RelocatableActorType,
                        static factory => factory.RecreateOnRelocation()
                    );
                if (registerPostBlockFactory)
                {
                    server.AddActorFactory<PostBlockActor, PostBlockActorFactory>(
                        PostBlockActorType,
                        static factory => factory.RecreateOnRelocation()
                    );
                }
                if (registerDisabledFactories)
                {
                    server
                        .AddActorFactory<DisabledActor, DisabledActorFactory>(
                            DisabledActorType,
                            static factory => factory.DisableRelocation()
                        )
                        .AddSpotFactory<DisabledUserSpot>(
                            DisabledUserSpotType,
                            static factory =>
                                factory
                                    .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                    .DisableRelocation()
                        )
                        .AddInstanceSpotFactory<DisabledInstanceSpot>(
                            DisabledInstanceSpotType,
                            static factory => factory.DisableRelocation()
                        );
                }
            });
            ReplaceMaintenanceRuntimeWithPreflightScanScope(builder.Services, store);
            var app = builder.Build();
            await app.StartAsync();
            return new DisabledPreflightHost(app, store);
        }

        private static void ReplaceMaintenanceRuntimeWithPreflightScanScope(
            IServiceCollection services,
            ObservingStore store
        )
        {
            var descriptor = services.Single(static service =>
                service.ServiceType == typeof(ZLinkFrameworkMaintenanceRuntime)
            );
            services.Remove(descriptor);
            services.AddSingleton<ZLinkFrameworkMaintenanceRuntime>(provider =>
            {
                var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
                return new ZLinkFrameworkMaintenanceRuntime(
                    runtime.ErrorSink,
                    provider.GetRequiredService<ZLinkDrainCoordinator>(),
                    provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>(),
                    async (mode, targetVersion, cancellationToken) =>
                    {
                        using (store.EnterPreflightScanHoldScope())
                            return await runtime
                                .PreflightRetireAsync(mode, targetVersion, cancellationToken)
                                .ConfigureAwait(false);
                    },
                    runtime.PublishRetiringAsync,
                    (kind, name) => runtime.GetListenerStatus(kind, name),
                    runtime.Registration.ApplicationVersion,
                    acceptingWorkSnapshot: () => runtime.IsAcceptingApplicationWork,
                    capacitySnapshot: () => runtime.GetHostCapacityStatus(),
                    resetCapacityMetrics: () => runtime.ResetCapacityMetrics(),
                    logger: provider.GetService<ILogger<ZLinkFrameworkMaintenanceRuntime>>(),
                    safeToShutdownSnapshot: () => runtime.SafeToShutdown,
                    subscribeSafeToShutdownChanged: handler =>
                        runtime.SafeToShutdownChanged += handler,
                    flowCaptureEnabled: () => runtime.Flow.CaptureEnabled,
                    telemetrySubmission: provider.GetRequiredService<ZLinkTelemetrySubmission>()
                );
            });
        }

        internal async Task<ActorRef> CreateRelocatableActorAsync() =>
            Assert
                .IsType<ZLinkActorCreateResult.Created>(
                    await Actors
                        .GetOrCreate($"relocatable-{Guid.NewGuid():N}", RelocatableActorType)
                        .InMesh(MeshName)
                        .Timeout(Wait)
                        .Async()
                )
                .Actor;

        internal async Task<ActorRef> CreatePostBlockSourceActorAsync() =>
            Assert
                .IsType<ZLinkActorCreateResult.Created>(
                    await Actors
                        .GetOrCreate($"post-block-{Guid.NewGuid():N}", PostBlockActorType)
                        .InMesh(MeshName)
                        .Timeout(Wait)
                        .Async()
                )
                .Actor;

        internal async Task<string> CreateDisabledObjectAsync(DisabledObjectKind kind)
        {
            switch (kind)
            {
                case DisabledObjectKind.Actor:
                {
                    var actorId = $"disabled-actor-{Guid.NewGuid():N}";
                    var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                        await Actors
                            .GetOrCreate(actorId, DisabledActorType)
                            .InMesh(MeshName)
                            .Timeout(Wait)
                            .Async()
                    );
                    Assert.Equal(NodeRid, created.Actor.NodeRid);
                    return actorId;
                }
                case DisabledObjectKind.UserSpot:
                {
                    var spot = await Spots
                        .Create(DisabledUserSpotType)
                        .InMesh(MeshName)
                        .Timeout(Wait)
                        .Async();
                    Assert.Equal(NodeRid, spot.Spot.NodeRid);
                    return spot.Spot.SpotId;
                }
                case DisabledObjectKind.InstanceSpot:
                {
                    var spotId = $"disabled-instance-{Guid.NewGuid():N}";
                    _ = await SpotClient
                        .RequestToSpot(spotId, new DisabledPreflightPing("init"))
                        .InstanceSpot(DisabledInstanceSpotType)
                        .InMesh(MeshName)
                        .Timeout(Wait)
                        .Async<DisabledPreflightPong>();
                    Assert.Contains(
                        Runtime.GetMeshNodeRuntime(MeshName).Spots,
                        activation => activation.SpotId == spotId
                    );
                    return spotId;
                }
                default:
                    throw new ArgumentOutOfRangeException(nameof(kind), kind, null);
            }
        }

        internal Task<ZLinkFrameworkRelocationResult> RelocateAsync() =>
            Framework
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(20),
                    }
                )
                .AsTask();

        public async ValueTask DisposeAsync()
        {
            Store.Reset();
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

    private sealed class ObservingStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private readonly AsyncLocal<bool> _holdScanContext = new();
        private readonly ConcurrentQueue<(
            ZLinkStoreKey Key,
            ZLinkFrameworkRuntimeState State
        )> _appliedDescriptorWrites = new();
        private TaskCompletionSource? _scanEntered;
        private TaskCompletionSource? _releaseScan;

        internal IReadOnlyList<ZLinkFrameworkRuntimeState> AppliedDescriptorStatesFor(
            ZLinkStoreKey key
        ) =>
            _appliedDescriptorWrites
                .Where(entry => entry.Key == key)
                .Select(entry => entry.State)
                .ToArray();

        internal void ArmPreflightScanHold(
            TaskCompletionSource scanEntered,
            TaskCompletionSource releaseScan
        )
        {
            _scanEntered = scanEntered;
            _releaseScan = releaseScan;
        }

        internal IDisposable EnterPreflightScanHoldScope()
        {
            var previous = _holdScanContext.Value;
            _holdScanContext.Value = true;
            return new ActionScope(() => _holdScanContext.Value = previous);
        }

        internal void Reset()
        {
            _releaseScan?.TrySetResult();
            _scanEntered = null;
            _releaseScan = null;
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var descriptorPrefix = ZLinkProviderLocationRepository.MeshPrefix(MeshName);
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Applied)
            {
                foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
                {
                    if (put.Key.Value.StartsWith(descriptorPrefix, StringComparison.Ordinal))
                        _appliedDescriptorWrites.Enqueue(
                            (put.Key, ParseDescriptorState(put.Bytes))
                        );
                }
            }
            return result;
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                _holdScanContext.Value
                && _releaseScan is not null
                && Interlocked.Exchange(ref _releaseScan, null) is { } release
            )
            {
                _scanEntered?.TrySetResult();
                await release.Task.WaitAsync(cancellationToken);
            }
            return await inner.ScanAsync(request, cancellationToken);
        }

        private static ZLinkFrameworkRuntimeState ParseDescriptorState(ReadOnlyMemory<byte> bytes)
        {
            using var document = JsonDocument.Parse(bytes);
            var target = document.RootElement;
            if (target.ValueKind != JsonValueKind.Object)
                throw new InvalidDataException(
                    "Location Store descriptor payload must be a JSON object."
                );
            if (
                TryGetPropertyIgnoreCase(target, "descriptor", out var descriptor)
                && descriptor.ValueKind == JsonValueKind.Object
            )
                target = descriptor;
            if (!TryGetPropertyIgnoreCase(target, "state", out var stateElement))
                throw new InvalidDataException(
                    "Location Store descriptor payload is missing a state field."
                );

            var state = stateElement.ValueKind switch
            {
                JsonValueKind.Number when stateElement.TryGetInt32(out var value) =>
                    (ZLinkFrameworkRuntimeState)value,
                JsonValueKind.String
                    when Enum.TryParse<ZLinkFrameworkRuntimeState>(
                        stateElement.GetString(),
                        ignoreCase: true,
                        out var parsed
                    ) => parsed,
                _ => throw new InvalidDataException(
                    $"Location Store descriptor state has an invalid value: {stateElement}."
                ),
            };
            if (!Enum.IsDefined(state))
                throw new InvalidDataException(
                    $"Location Store descriptor state is undefined: {stateElement}."
                );
            return state;
        }

        private static bool TryGetPropertyIgnoreCase(
            JsonElement element,
            string name,
            out JsonElement value
        )
        {
            foreach (var property in element.EnumerateObject())
            {
                if (string.Equals(property.Name, name, StringComparison.OrdinalIgnoreCase))
                {
                    value = property.Value;
                    return true;
                }
            }
            value = default;
            return false;
        }

        private sealed class ActionScope(Action onDispose) : IDisposable
        {
            private Action? _onDispose = onDispose;

            public void Dispose() => Interlocked.Exchange(ref _onDispose, null)?.Invoke();
        }
    }

    private sealed record DisabledPreflightPing(string Value);

    private sealed record DisabledPreflightPong(string Value);

    private sealed class RelocatableActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class RelocatableActorFactory : IZLinkActorFactory<RelocatableActor>
    {
        public ValueTask<RelocatableActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new RelocatableActor(context));

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => await CreateAsync(context, cancellationToken);
    }

    private sealed class PostBlockActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class PostBlockActorFactory : IZLinkActorFactory<PostBlockActor>
    {
        public ValueTask<PostBlockActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new PostBlockActor(context));

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => await CreateAsync(context, cancellationToken);
    }

    private sealed class DisabledActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class DisabledActorFactory : IZLinkActorFactory<DisabledActor>
    {
        public ValueTask<DisabledActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new DisabledActor(context));

        async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => await CreateAsync(context, cancellationToken);
    }

    private sealed class PreflightEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<IZLinkActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(
            IZLinkActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            IZLinkActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class DisabledUserSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
    }

    private sealed class DisabledInstanceSpot(IZLinkInstanceSpotContext context)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<DisabledInstancePingHandler>();
    }

    private sealed class DisabledInstancePingHandler
        : IZLinkSpotRequestHandler<
            DisabledInstanceSpot,
            DisabledPreflightPing,
            DisabledPreflightPong
        >
    {
        public ValueTask<DisabledPreflightPong> HandleAsync(
            DisabledInstanceSpot spot,
            IZLinkMessageContext context,
            DisabledPreflightPing request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new DisabledPreflightPong(request.Value));
    }
}
