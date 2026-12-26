using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class HostRelocationDisabledPreflightTests
{
    private const string MeshName = "disabled-preflight";
    private const string RelocatableActorType = "relocatable-actor";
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
            registerDisabledFactories: true
        );
        // Create on source before starting target so placement is guaranteed local.
        _ = await source.CreateDisabledObjectAsync(kind);
        await using var target = await DisabledPreflightHost.StartAsync(
            "target",
            rawStore,
            roots,
            registerDisabledFactories: false
        );
        await WaitForPeersAsync(source, target);

        using var observer = source.StartStateObserver();

        var result = await source.RelocateAsync().WaitAsync(Wait);

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationDisabled, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, source.State);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observer.States);
        Assert.True(source.Store.DescriptorWritesFor(source.DescriptorKey) > 0);
        Assert.False(source.Store.PublishedRelocatingFor(source.DescriptorKey));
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
            registerDisabledFactories: true
        );
        // Keep one relocatable actor on source so open preflight clears Spot checks
        // and enters the actor target scan before admission closes.
        _ = await source.CreateRelocatableActorAsync();
        await using var target = await DisabledPreflightHost.StartAsync(
            "target",
            rawStore,
            roots,
            registerDisabledFactories: false
        );
        await WaitForPeersAsync(source, target);

        var scanEntered = Signal();
        var releaseScan = Signal();

        using var observer = source.StartStateObserver();
        var preflight = source.Store.RunWithScanHold(
            scanEntered,
            releaseScan,
            () =>
                source
                    .Runtime.PreflightRetireAsync(
                        ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        source.Runtime.Registration.ApplicationVersion,
                        CancellationToken.None
                    )
                    .AsTask()
        );
        try
        {
            await scanEntered.Task.WaitAsync(Wait);
            Assert.False(preflight.IsCompleted);

            using (source.Store.BypassScanHold())
                _ = await source.CreateDisabledObjectAsync(kind);

            Assert.False(preflight.IsCompleted);
        }
        finally
        {
            releaseScan.TrySetResult();
        }

        var reason = await preflight.WaitAsync(Wait);

        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationDisabled, reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, source.State);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observer.States);
        Assert.True(source.Store.DescriptorWritesFor(source.DescriptorKey) > 0);
        Assert.False(source.Store.PublishedRelocatingFor(source.DescriptorKey));

        // Admission reopens after Blocked so subsequent object creation succeeds.
        _ = await source.CreateRelocatableActorAsync();
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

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

    private sealed class StateObserver : IDisposable
    {
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _pump;
        private readonly ConcurrentQueue<ZLinkFrameworkRuntimeState> _states = new();

        internal StateObserver(IZLinkFrameworkRuntime framework)
        {
            _states.Enqueue(framework.Status.State);
            _pump = Task.Run(async () =>
            {
                try
                {
                    await foreach (var observed in framework.ObserveAsync(_stop.Token))
                        _states.Enqueue(observed.Status.State);
                }
                catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
            });
        }

        internal IReadOnlyList<ZLinkFrameworkRuntimeState> States => _states.ToArray();

        public void Dispose()
        {
            _stop.Cancel();
            try
            {
                _pump.Wait(TimeSpan.FromSeconds(5));
            }
            catch (AggregateException) { }
            _stop.Dispose();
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
            Actors = app.Services.GetRequiredService<IZLinkActorManager>();
            Spots = app.Services.GetRequiredService<IZLinkSpotManager>();
            SpotClient = app.Services.GetRequiredService<IZLinkSpotClient>();
            NodeRid = Runtime.GetMeshNodeRuntime(MeshName).Node.RoutingId;
            DescriptorKey = ZLinkProviderLocationRepository.MeshKey(MeshName, NodeRid);
        }

        internal ObservingStore Store { get; }
        internal ZLinkFrameworkRuntime Runtime { get; }
        internal IZLinkFrameworkRuntime Framework { get; }
        internal IZLinkActorManager Actors { get; }
        internal IZLinkSpotManager Spots { get; }
        internal IZLinkSpotClient SpotClient { get; }
        internal RoutingId NodeRid { get; }
        internal ZLinkStoreKey DescriptorKey { get; }
        internal ZLinkFrameworkRuntimeState State => Framework.Status.State;

        internal StateObserver StartStateObserver() => new(Framework);

        internal static async Task<DisabledPreflightHost> StartAsync(
            string nodeName,
            IZLinkLocationStore rawStore,
            IZLinkRelocationStore relocationStore,
            bool registerDisabledFactories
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
            var app = builder.Build();
            await app.StartAsync();
            return new DisabledPreflightHost(app, store);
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

        internal async Task<string> CreateDisabledObjectAsync(DisabledObjectKind kind)
        {
            switch (kind)
            {
                case DisabledObjectKind.Actor:
                {
                    var actorId = $"disabled-actor-{Guid.NewGuid():N}";
                    _ = Assert.IsType<ZLinkActorCreateResult.Created>(
                        await Actors
                            .GetOrCreate(actorId, DisabledActorType)
                            .InMesh(MeshName)
                            .Timeout(Wait)
                            .Async()
                    );
                    return actorId;
                }
                case DisabledObjectKind.UserSpot:
                {
                    var spot = await Spots
                        .Create(DisabledUserSpotType)
                        .InMesh(MeshName)
                        .Timeout(Wait)
                        .Async();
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
        private readonly AsyncLocal<bool> _bypassScanHold = new();
        private readonly ConcurrentQueue<(ZLinkStoreKey Key, bool Relocating)> _descriptorWrites =
            new();
        private TaskCompletionSource? _scanEntered;
        private TaskCompletionSource? _releaseScan;

        internal int DescriptorWritesFor(ZLinkStoreKey key) =>
            _descriptorWrites.Count(entry => entry.Key == key);

        internal bool PublishedRelocatingFor(ZLinkStoreKey key) =>
            _descriptorWrites.Any(entry => entry.Key == key && entry.Relocating);

        internal Task<T> RunWithScanHold<T>(
            TaskCompletionSource scanEntered,
            TaskCompletionSource releaseScan,
            Func<Task<T>> start
        )
        {
            _scanEntered = scanEntered;
            _releaseScan = releaseScan;
            _holdScanContext.Value = true;
            try
            {
                return start();
            }
            finally
            {
                _holdScanContext.Value = false;
            }
        }

        internal IDisposable BypassScanHold()
        {
            var previous = _bypassScanHold.Value;
            _bypassScanHold.Value = true;
            return new RestoreScope(_bypassScanHold, previous);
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

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var descriptorPrefix = ZLinkProviderLocationRepository.MeshPrefix(MeshName);
            foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
            {
                if (put.Key.Value.StartsWith(descriptorPrefix, StringComparison.Ordinal))
                    _descriptorWrites.Enqueue((put.Key, WritesRelocatingState(put.Bytes)));
            }
            return inner.WriteAsync(request, cancellationToken);
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                _holdScanContext.Value
                && !_bypassScanHold.Value
                && _releaseScan is not null
                && Interlocked.Exchange(ref _releaseScan, null) is { } release
            )
            {
                _scanEntered?.TrySetResult();
                await release.Task.WaitAsync(cancellationToken);
            }
            return await inner.ScanAsync(request, cancellationToken);
        }

        private static bool WritesRelocatingState(ReadOnlyMemory<byte> bytes)
        {
            try
            {
                using var document = JsonDocument.Parse(bytes);
                var target = document.RootElement;
                if (
                    TryGetPropertyIgnoreCase(target, "descriptor", out var descriptor)
                    && descriptor.ValueKind == JsonValueKind.Object
                )
                    target = descriptor;
                if (!TryGetPropertyIgnoreCase(target, "state", out var stateElement))
                    return false;
                return stateElement.ValueKind switch
                {
                    JsonValueKind.Number => stateElement.TryGetInt32(out var value)
                        && value == (int)ZLinkFrameworkRuntimeState.Relocating,
                    JsonValueKind.String => string.Equals(
                        stateElement.GetString(),
                        nameof(ZLinkFrameworkRuntimeState.Relocating),
                        StringComparison.OrdinalIgnoreCase
                    ),
                    _ => false,
                };
            }
            catch (JsonException)
            {
                return false;
            }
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

        private sealed class RestoreScope(AsyncLocal<bool> target, bool previous) : IDisposable
        {
            public void Dispose() => target.Value = previous;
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
