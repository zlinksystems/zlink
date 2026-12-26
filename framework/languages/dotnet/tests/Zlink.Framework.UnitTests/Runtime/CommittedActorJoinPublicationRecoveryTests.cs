using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class CommittedActorJoinPublicationRecoveryTests
{
    private const string MeshName = "join-pub-recovery";
    private const string ActorType = "recovery-player";
    private const string SpotType = "recovery-room";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    private static ZLinkStoreKey ActorMetaKey(string actorId) =>
        ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );

    private static string? RelocationPhase(ReadOnlyMemory<byte> bytes)
    {
        try
        {
            using var doc = JsonDocument.Parse(bytes);
            if (
                doc.RootElement.TryGetProperty("aggregate", out var aggregate)
                && aggregate.ValueKind == JsonValueKind.Object
                && aggregate.TryGetProperty("relocation", out var relocation)
                && relocation.ValueKind == JsonValueKind.Object
                && relocation.TryGetProperty("phase", out var phase)
                && phase.ValueKind == JsonValueKind.String
            )
                return phase.GetString();
            return null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static bool HasVersionCondition(ZLinkStoreWriteRequest request, ZLinkStoreKey key) =>
        request.Conditions.Any(c => c is ZLinkStoreCondition.Version v && v.Key == key);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Cross_node_join_completes_after_single_post_commit_store_failure(
        bool failReadAfterCommit
    )
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryProviderLocationStore();
        var relocations = new SynchronizedRelocationStore();
        var injected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var state = new RecoveryState { OnJoinCompleted = (_, c) => completion.TrySetResult(c) };
        var targetStore = new PostCommitFaultStore(
            shared,
            actorRow,
            failReadAfterCommit,
            static () => new IOException("Transient location store failure."),
            injected
        );

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            relocations,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            relocations,
            state,
            hostsRoom: true
        );
        await WaitForPeersAsync(source, target);

        var room = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);

        await injected.Task.WaitAsync(Wait);
        var received = await completion.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(received);

        var probe = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(7))
            .Timeout(Wait)
            .Async<int>();
        Assert.Equal(7, probe);

        await WaitUntilAsync(
            async () =>
            {
                var read = await shared.ReadAsync(actorRow);
                return read is ZLinkStoreReadResult.Found found
                    && RelocationPhase(found.Value.Bytes) is null;
            },
            "Actor relocation phase did not normalize after post-commit recovery."
        );
    }

    [Fact]
    public void Transient_read_failure_classification_stops_on_permanent_and_canceled_errors()
    {
        using var active = new CancellationTokenSource();
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new IOException("Temporary read failure."),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new TimeoutException("Read timed out."),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Store unavailable."
                ),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DeadlineExceeded, "Deadline."),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new InvalidOperationException("Provider unavailable."),
                active.Token
            )
        );

        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DataLost, "Corrupt row."),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "Permanent invalid state."
                ),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "Runtime stopping."
                ),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkRelocationDataLostException("Missing authority."),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ArgumentException("Invalid key."),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new OperationCanceledException(cancelled.Token),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new IOException("Temporary read failure."),
                cancelled.Token
            )
        );
    }

    private static async Task WaitForPeersAsync(RecoveryHost a, RecoveryHost b)
    {
        var deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 10;
        while (
            a.Runtime.GetMeshNodeRuntime(MeshName)
                .Node.ObservePeerRoute(b.LocalNodeRid)
                .ReadyGeneration == 0
            || b.Runtime.GetMeshNodeRuntime(MeshName)
                .Node.ObservePeerRoute(a.LocalNodeRid)
                .ReadyGeneration == 0
        )
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException($"Peers {a.Name} <-> {b.Name} did not become ready.");
            await Task.Delay(10);
        }
    }

    private static async Task WaitUntilAsync(Func<ValueTask<bool>> predicate, string message)
    {
        var deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 10;
        while (!await predicate())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException(message);
            await Task.Delay(10);
        }
    }

    private sealed class RecoveryState
    {
        public Action<string, ZLinkActorJoinCompletion>? OnJoinCompleted { get; init; }
    }

    private sealed record HostNode(string Name);

    private sealed record MoveActor(string RoomId, TimeSpan Timeout);

    private sealed record ProbeActor(int Value);

    private sealed class RecoveryPlayer(
        IZLinkActorContext context,
        RecoveryState state,
        HostNode node
    ) : IZLinkActor
    {
        public string ActorId { get; } = context.ActorId;
        public IZLinkActorContext Context { get; } = context;
        public string Payload { get; set; } = "";

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken cancellationToken
        )
        {
            state.OnJoinCompleted?.Invoke(node.Name, completion);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RecoveryPlayerFactory(RecoveryState state, HostNode node)
        : IZLinkActorFactory<RecoveryPlayer>
    {
        public ValueTask<RecoveryPlayer> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new RecoveryPlayer(context, state, node));
    }

    private sealed class RecoveryPlayerAdapter : IZLinkActorRelocationAdapter<RecoveryPlayer>
    {
        public ValueTask<byte[]> CaptureAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.FromResult(Encoding.UTF8.GetBytes(actor.Payload));

        public ValueTask RestoreAsync(
            RecoveryPlayer actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken ct
        )
        {
            actor.Payload = Encoding.UTF8.GetString(payload.Span);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RecoveryEntry(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<RecoveryPlayer>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() { }

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            RecoveryPlayer actor,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask OnJoinedActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class MoveActorHandler
        : IZLinkEntrySpotActorRequestHandler<RecoveryEntry, RecoveryPlayer, MoveActor, string>
    {
        public ValueTask<string> HandleAsync(
            RecoveryEntry entry,
            RecoveryPlayer actor,
            IZLinkMessageContext context,
            MoveActor request,
            CancellationToken ct
        )
        {
            actor.Context.JoinSpot(request.RoomId, request).Timeout(request.Timeout).Defer();
            return ValueTask.FromResult("scheduled");
        }
    }

    private sealed class ProbeActorHandler
        : IZLinkSpotActorRequestHandler<RecoveryRoom, RecoveryPlayer, ProbeActor, int>
    {
        public ValueTask<int> HandleAsync(
            RecoveryRoom room,
            RecoveryPlayer actor,
            IZLinkMessageContext context,
            ProbeActor request,
            CancellationToken ct
        ) => ValueTask.FromResult(request.Value);
    }

    private sealed class RecoveryRoom(IZLinkSpotContext context) : IZLinkSpot<RecoveryPlayer>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() { }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept(request));

        public ValueTask OnJoinedActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class RecoveryRoomAdapter : IZLinkSpotRelocationAdapter<RecoveryRoom>
    {
        public ValueTask<byte[]> CaptureAsync(RecoveryRoom spot, CancellationToken ct) =>
            ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            RecoveryRoom spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken ct
        ) => ValueTask.CompletedTask;
    }

    private sealed class PostCommitFaultStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey actorRow,
        bool failReadAfterCommit,
        Func<Exception> createFailure,
        TaskCompletionSource injected
    ) : IZLinkLocationStore
    {
        private int _targetCommitted;
        private int _faultFired;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken ct = default
        )
        {
            if (
                failReadAfterCommit
                && key == actorRow
                && Volatile.Read(ref _targetCommitted) == 1
                && Interlocked.CompareExchange(ref _faultFired, 1, 0) == 0
            )
            {
                injected.TrySetResult();
                return ValueTask.FromException<ZLinkStoreReadResult>(createFailure());
            }
            return inner.ReadAsync(key, ct);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken ct = default
        )
        {
            foreach (var mutation in request.Mutations)
            {
                if (mutation is ZLinkStoreMutation.Put put && put.Key == actorRow)
                {
                    var phase = RelocationPhase(put.Bytes);
                    var versioned = HasVersionCondition(request, actorRow);
                    if (
                        !failReadAfterCommit
                        && phase is null
                        && versioned
                        && Volatile.Read(ref _targetCommitted) == 1
                        && Interlocked.CompareExchange(ref _faultFired, 1, 0) == 0
                    )
                    {
                        injected.TrySetResult();
                        throw createFailure();
                    }
                    if (
                        (failReadAfterCommit ? phase == "committed" : phase is not null)
                        && versioned
                    )
                    {
                        var result = await inner.WriteAsync(request, ct);
                        if (result is ZLinkStoreWriteResult.Applied)
                            Volatile.Write(ref _targetCommitted, 1);
                        return result;
                    }
                }
            }
            return await inner.WriteAsync(request, ct);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken ct = default
        ) => inner.ScanAsync(request, ct);
    }

    private sealed class RecoveryHost : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly IHostedService _hosted;
        public string Name { get; }
        public IServiceProvider Services => _provider;
        public ZLinkFrameworkRuntime Runtime { get; }
        public RoutingId LocalNodeRid => Runtime.GetMeshNodeRuntime(MeshName).Node.RoutingId;

        private RecoveryHost(string name, ServiceProvider provider, IHostedService hosted)
        {
            Name = name;
            _provider = provider;
            _hosted = hosted;
            Runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        }

        public static async Task<RecoveryHost> StartAsync(
            string name,
            IZLinkLocationStore locationStore,
            IZLinkRelocationStore relocationStore,
            RecoveryState state,
            bool hostsRoom
        )
        {
            var services = new ServiceCollection();
            services.AddSingleton(state);
            services.AddSingleton(new HostNode(name));
            services.AddTransient<MoveActorHandler>();
            services.AddTransient<ProbeActorHandler>();
            services.AddZLinkFramework(options =>
            {
                options.AddLocationStore(locationStore);
                options.AddRelocationStore(relocationStore);
                options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(20);
                var mesh = options
                    .AddRouteMesh(MeshName)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix($"jp-{name}")
                    .SetActorLimit(100)
                    .SetSpotLimit(100);
                var objects = mesh.Objects()
                    .Server()
                    .AddEntrySpot<RecoveryEntry>()
                    .AddActorFactory<RecoveryPlayer, RecoveryPlayerFactory>(
                        ActorType,
                        f => f.PreserveStateWith<RecoveryPlayerAdapter>()
                    );
                if (hostsRoom)
                    objects.AddSpotFactory<RecoveryRoom>(
                        SpotType,
                        f => f.PreserveStateWith<RecoveryRoomAdapter>()
                    );
            });
            var provider = services.BuildServiceProvider();
            var hosted = provider
                .GetServices<IHostedService>()
                .Single(static s => s is ZLinkFrameworkHostedService);
            await hosted.StartAsync(CancellationToken.None);
            return new RecoveryHost(name, provider, hosted);
        }

        public async ValueTask DisposeAsync()
        {
            await _hosted.StopAsync(CancellationToken.None);
            await _provider.DisposeAsync();
        }
    }
}
