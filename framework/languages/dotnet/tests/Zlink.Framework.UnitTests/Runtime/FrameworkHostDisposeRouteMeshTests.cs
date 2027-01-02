using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class FrameworkHostDisposeRouteMeshTests
{
    private const string MeshName = "host-dispose-mesh";
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task Host_dispose_without_stop_async_shuts_down_route_mesh_and_entry_spot()
    {
        await AssertHostDisposeWithoutStopAsync(asynchronous: false);
    }

    [Fact]
    public async Task Host_dispose_async_without_stop_async_shuts_down_route_mesh_and_entry_spot()
    {
        await AssertHostDisposeWithoutStopAsync(asynchronous: true);
    }

    [Fact]
    public async Task Host_dispose_without_stop_async_completes_force_stop_and_cleans_up_entry_spot()
    {
        var store = new FailingOwnerLeaseDeleteStore(new ZLinkInMemoryProviderLocationStore());
        var tracker = new EntrySpotCleanupTracker();
        var host = BuildServerHost(store, tracker);
        await host.StartAsync();

        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var publicRuntime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var locationRuntime = host.Services.GetRequiredService<ZLinkLocationRuntime>();
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        var spotNode = state.SpotNodes.Values.Single();
        var meshNode = GetManagedMeshNode(spotNode.Node);
        var ownerToken = await locationRuntime.GetOwnerTokenAsync();
        store.FailOwnerLeaseDelete(ownerToken.OwnerId);

        // Dispose on a fresh thread so this test isolates ForceStopAsync under a disposed IServiceProvider.
        await Task.Run(() => host.Dispose()).WaitAsync(Timeout);

        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, publicRuntime.Status.State);
        Assert.Equal(MeshNodeState.Stopped, meshNode.Status().State);
        Assert.True(tracker.Disposed);
        Assert.True(store.DeleteFailed);
    }

    [Fact]
    public async Task Route_mesh_receive_loop_stops_application_receive_without_error_when_job_queue_disposes_with_unread_message()
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var tracker = new EntrySpotCleanupTracker();
        var owner = BuildServerHost(backing, tracker);
        await owner.StartAsync();

        var ownerRuntime = owner.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var ownerEndpoint = owner
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.RouteMesh, MeshName)
            .Endpoint;

        var gateway = BuildClientHost(backing, ownerEndpoint);
        await gateway.StartAsync();
        try
        {
            await WaitForReadyPeerAsync(gateway);

            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            var ownerManager = owner.Services.GetRequiredService<IZLinkActorManager>();
            await ownerManager
                .GetOrCreate(actorId, "actor")
                .InMesh(MeshName)
                .Request(new Ping())
                .Timeout(Timeout)
                .Async();

            var ownerState = await ownerRuntime.GetStartedStateForRoutingAsync(
                CancellationToken.None
            );
            var ownerMeshNode = GetManagedMeshNode(ownerState.SpotNodes.Values.Single().Node);
            using var monitor = ownerMeshNode.OpenMonitor(MeshMonitorEventMask.All);

            Assert.False(IsWaitingToReceive(ownerMeshNode));

            // Simulate shutdown disposing ApplicationJobQueue before SpotNodes.DisposeAsync(),
            // then send a message so unread data raises PollIn on the raw socket.
            ownerState.ApplicationJobQueue.Dispose();

            var gatewayActors = gateway.Services.GetRequiredService<IZLinkActorClient>();
            var pendingRequest = gatewayActors
                .RequestToActor(actorId, new Ping())
                .Timeout(TimeSpan.FromMilliseconds(300))
                .Async<Ack>();

            await WaitUntilAsync(() => IsWaitingToReceive(ownerMeshNode), Timeout);

            var events = DrainMonitorEvents(monitor);
            Assert.DoesNotContain(events, evt => evt.Kind == MeshMonitorEventKind.ProtocolError);
            Assert.DoesNotContain(events, evt => evt.MeshState == MeshNodeState.Error);
            Assert.NotEqual(MeshNodeState.Error, ownerMeshNode.Status().State);

            try
            {
                await pendingRequest;
            }
            catch
            {
                // Expected to fail or time out while the server is no longer reading application messages.
            }
        }
        finally
        {
            await gateway.StopAsync();
            gateway.Dispose();
            await owner.StopAsync();
            owner.Dispose();
        }
    }

    [Fact]
    public async Task Host_dispose_on_request_completion_continuation_completes()
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var tracker = new EntrySpotCleanupTracker();
        var owner = BuildServerHost(backing, tracker);
        await owner.StartAsync();
        try
        {
            var ownerEndpoint = owner
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.RouteMesh, MeshName)
                .Endpoint;

            var gateway = BuildClientHost(backing, ownerEndpoint);
            await gateway.StartAsync();
            await WaitForReadyPeerAsync(gateway);

            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            var ownerManager = owner.Services.GetRequiredService<IZLinkActorManager>();
            var gatewayActors = gateway.Services.GetRequiredService<IZLinkActorClient>();

            await ownerManager
                .GetOrCreate(actorId, "actor")
                .InMesh(MeshName)
                .Request(new Ping())
                .Timeout(Timeout)
                .Async();

            await Task.Run(async () =>
                {
                    var ack = await gatewayActors
                        .RequestToActor(actorId, new Ping())
                        .Timeout(Timeout)
                        .Async<Ack>();
                    Assert.NotNull(ack);
                    gateway.Dispose();
                })
                .WaitAsync(Timeout);
        }
        finally
        {
            await Task.Run(() => owner.Dispose()).WaitAsync(Timeout);
        }
    }

    [Fact]
    public async Task Host_dispose_on_send_completion_continuation_completes()
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var tracker = new EntrySpotCleanupTracker();
        var owner = BuildServerHost(backing, tracker);
        await owner.StartAsync();
        try
        {
            var ownerEndpoint = owner
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.RouteMesh, MeshName)
                .Endpoint;

            var gateway = BuildClientHost(backing, ownerEndpoint);
            await gateway.StartAsync();
            await WaitForReadyPeerAsync(gateway);

            var gatewayRuntime = gateway.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var gatewayState = await gatewayRuntime.GetStartedStateForRoutingAsync(
                CancellationToken.None
            );
            var gatewayMeshNode = GetManagedMeshNode(gatewayState.SpotNodes.Values.Single().Node);
            var pending = gatewayMeshNode.Completions.RegisterSend(new MeshOperationId(9001, 1));
            var admission = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            pending.Observe(admission.Task);
            _ = Task.Run(() => admission.SetResult());

            await Task.Run(async () =>
                {
                    await pending.Completion;
                    gateway.Dispose();
                })
                .WaitAsync(Timeout);
        }
        finally
        {
            await Task.Run(() => owner.Dispose()).WaitAsync(Timeout);
        }
    }

    [Fact]
    public async Task Host_dispose_on_request_completion_with_later_async_disposable_singleton_completes()
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var tracker = new EntrySpotCleanupTracker();
        var owner = BuildServerHost(backing, tracker);
        await owner.StartAsync();
        try
        {
            var ownerEndpoint = owner
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.RouteMesh, MeshName)
                .Endpoint;

            var gateway = BuildClientHost(
                backing,
                ownerEndpoint,
                services => services.AddSingleton<YieldingAsyncDisposable>()
            );
            await gateway.StartAsync();
            _ = gateway.Services.GetRequiredService<YieldingAsyncDisposable>();
            await WaitForReadyPeerAsync(gateway);

            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            var ownerManager = owner.Services.GetRequiredService<IZLinkActorManager>();
            var gatewayActors = gateway.Services.GetRequiredService<IZLinkActorClient>();

            await ownerManager
                .GetOrCreate(actorId, "actor")
                .InMesh(MeshName)
                .Request(new Ping())
                .Timeout(Timeout)
                .Async();

            await Task.Run(async () =>
                {
                    var ack = await gatewayActors
                        .RequestToActor(actorId, new Ping())
                        .Timeout(Timeout)
                        .Async<Ack>();
                    Assert.NotNull(ack);
                    gateway.Dispose();
                })
                .WaitAsync(Timeout);
        }
        finally
        {
            await Task.Run(() => owner.Dispose()).WaitAsync(Timeout);
        }
    }

    private static async Task AssertHostDisposeWithoutStopAsync(bool asynchronous)
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var tracker = new EntrySpotCleanupTracker();
        var owner = BuildServerHost(backing, tracker);
        await owner.StartAsync();

        var runtime = owner.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var publicRuntime = owner.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var context = Assert.IsAssignableFrom<IZLinkBackendRuntimeContext>(runtime.Context);
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        var spotNode = state.SpotNodes.Values.Single();
        var meshNode = GetManagedMeshNode(spotNode.Node);

        var actorId = "actor-" + Guid.NewGuid().ToString("N");
        var ownerManager = owner.Services.GetRequiredService<IZLinkActorManager>();
        await ownerManager
            .GetOrCreate(actorId, "actor")
            .InMesh(MeshName)
            .Request(new Ping())
            .Timeout(Timeout)
            .Async();

        // Run disposal on a fresh ThreadPool thread to isolate the disposed-IServiceProvider path.
        if (asynchronous)
            await Task.Run(() => ((IAsyncDisposable)owner).DisposeAsync().AsTask())
                .WaitAsync(Timeout);
        else
            await Task.Run(() => owner.Dispose()).WaitAsync(Timeout);

        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, publicRuntime.Status.State);
        Assert.Equal(MeshNodeState.Stopped, meshNode.Status().State);
        Assert.True(tracker.Disposed);
        Assert.Throws<ObjectDisposedException>(() => context.GetCoreHwmBudgetSnapshot());
    }

    private static IHost BuildServerHost(IZLinkLocationStore store, EntrySpotCleanupTracker tracker)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(tracker);
        builder.Services.AddScoped<EntrySpotScopedResource>();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            var mesh = options.AddRouteMesh(MeshName).Listen("tcp://127.0.0.1:0");
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<EntrySpot>();
            objects.AddActorFactory<TestActor, TestActorFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
        });
        return builder.Build();
    }

    private static IHost BuildClientHost(
        IZLinkLocationStore store,
        string ownerEndpoint,
        Action<IServiceCollection>? configureServices = null
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            var mesh = options.AddRouteMesh(MeshName).Listen("tcp://127.0.0.1:0");
            mesh.Objects().Client();
            mesh.PeerConnections.Connect(ownerEndpoint);
        });
        configureServices?.Invoke(builder.Services);
        return builder.Build();
    }

    private static async Task WaitForReadyPeerAsync(IHost gateway)
    {
        using var ready = new CancellationTokenSource(Timeout);
        await foreach (
            var observed in gateway
                .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(MeshName, ready.Token)
        )
            if (observed.Status.ReadyPeerCount >= 1)
                break;
    }

    private static ZLinkManagedMeshNode GetManagedMeshNode(IZLinkBackendSpotNode node)
    {
        var wrapper = Assert.IsType<ZLinkBackendSpotNodeWrapper>(node);
        var field = typeof(ZLinkBackendSpotNodeWrapper).GetField(
            "_node",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic
        );
        Assert.NotNull(field);
        return Assert.IsType<ZLinkManagedMeshNode>(field.GetValue(wrapper));
    }

    private static bool IsWaitingToReceive(ZLinkManagedMeshNode meshNode)
    {
        var field = typeof(ZLinkManagedMeshNode).GetField(
            "_waitsToReceive",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic
        );
        Assert.NotNull(field);
        return Assert.IsType<bool>(field.GetValue(meshNode));
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
                throw new TimeoutException("Condition was not satisfied before the timeout.");
            await Task.Delay(10);
        }
    }

    private static List<MeshMonitorEvent> DrainMonitorEvents(IMeshNodeMonitor monitor)
    {
        var events = new List<MeshMonitorEvent>();
        while (monitor.Recv(RecvFlags.DontWait) is { } evt)
            events.Add(evt);
        return events;
    }

    public sealed record Ping;

    public sealed record Ack;

    public sealed record Notice;

    public sealed class EntrySpotCleanupTracker
    {
        public bool Disposed { get; private set; }

        public void MarkDisposed() => Disposed = true;
    }

    public sealed class EntrySpotScopedResource(EntrySpotCleanupTracker tracker) : IDisposable
    {
        public void Dispose() => tracker.MarkDisposed();
    }

    public sealed class TestActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class TestActorFactory : IZLinkActorFactory<TestActor>
    {
        public ValueTask<TestActor> CreateAsync(IZLinkActorContext context, CancellationToken ct) =>
            ValueTask.FromResult(new TestActor(context));
    }

    public sealed class EntrySpot(IZLinkEntrySpotContext context, EntrySpotScopedResource resource)
        : IZLinkEntrySpot<TestActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;
        public EntrySpotScopedResource Resource { get; } = resource;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<PingHandler, TestActor>();
            Context.Handlers.AddActorPacket<NoticeHandler, TestActor>();
        }

        public ValueTask OnJoinedActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class PingHandler
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, TestActor, Ping, Ack>
    {
        public ValueTask<Ack> HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            Ping request,
            CancellationToken ct
        ) => ValueTask.FromResult(new Ack());
    }

    public sealed class NoticeHandler
        : IZLinkEntrySpotActorSendHandler<EntrySpot, TestActor, Notice>
    {
        public ValueTask HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            Notice message,
            CancellationToken ct
        ) => ValueTask.CompletedTask;
    }

    private sealed class YieldingAsyncDisposable : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Task.Yield();
            await Task.Delay(20);
        }
    }

    private sealed class FailingOwnerLeaseDeleteStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private ZLinkStoreKey _ownerLeaseKey;
        private int _failDelete;

        public bool DeleteFailed { get; private set; }

        public void FailOwnerLeaseDelete(string ownerId)
        {
            _ownerLeaseKey = ZLinkProviderLocationRepository.OwnerKey(ownerId);
            Volatile.Write(ref _failDelete, 1);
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
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Delete>()
                    .Any(mutation => mutation.Key == _ownerLeaseKey)
                && Interlocked.Exchange(ref _failDelete, 0) == 1
            )
            {
                DeleteFailed = true;
                throw new InvalidOperationException("Simulated owner lease delete failure.");
            }

            return inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
