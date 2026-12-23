using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §6.1: the record of an object whose owner ended is released whatever the
/// relocation policy of its type is, because no policy leaves a state to bring back.
/// </summary>
public sealed class EndedOwnerRecreationTests
{
    [Theory]
    [InlineData("spot", "perActor")]
    [InlineData("spot", "preserve")]
    [InlineData("actor", "recreate")]
    [InlineData("actor", "preserve")]
    [InlineData("instance", "recreate")]
    [InlineData("instance", "preserve")]
    public async Task An_object_of_a_killed_host_is_created_again(string kind, string policy)
    {
        await using var world = new EndedOwnerWorld(policy);
        var killed = await world.StartAsync();
        await killed.CreateAsync(kind);
        var left = await world.ReadAsync(kind);
        await killed.KillAsync();

        var next = await world.StartAsync();
        await world.AdvanceAsync(next.Options.OwnerLeaseTtl);
        await next.AssertUnavailableAsync(kind);
        Assert.Equal(left.StoreVersion, (await world.ReadAsync(kind)).StoreVersion);
        Assert.Equal(1, world.Created(kind));
        await world.AdvanceAsync(next.Options.OwnerLeaseFencingMargin * 3);

        await next.CreateAsync(kind);

        var created = await world.ReadAsync(kind);
        Assert.True(created.ObjectGeneration > left.ObjectGeneration);
        Assert.NotEqual(left.OwnerId, created.OwnerId);
        Assert.Equal(2, world.Created(kind));
        Assert.Equal(1, await world.ActiveSpaceAsync());
    }

    [Fact]
    public async Task A_PerActor_spot_is_released_with_the_member_that_ended_with_it()
    {
        await using var world = new EndedOwnerWorld("perActor");
        var killed = await world.StartAsync();
        await killed.CreateAsync("spot");
        await killed.CreateAsync("actor");
        await killed.JoinAsync();
        var spot = await world.ReadAsync("spot");
        var actor = await world.ReadAsync("actor");
        await killed.KillAsync();

        var next = await world.StartAsync();
        await world.AdvanceAsync(next.Options.OwnerLeaseTtl);
        await next.AssertUnavailableAsync("spot");
        await world.AdvanceAsync(next.Options.OwnerLeaseFencingMargin * 3);
        await next.CreateAsync("spot");

        // The member left the Store with its Spot, before anything asked for the Actor again.
        Assert.Null(await world.FindAsync("actor"));
        Assert.Equal(1, await world.ActiveSpaceAsync());
        await next.CreateAsync("actor");
        Assert.True((await world.ReadAsync("spot")).ObjectGeneration > spot.ObjectGeneration);
        Assert.True((await world.ReadAsync("actor")).ObjectGeneration > actor.ObjectGeneration);
    }

    /// <summary>A session node asks for the object, and only the play nodes know its type.</summary>
    [Theory]
    [InlineData("spot", "perActor")]
    [InlineData("actor", "recreate")]
    public async Task A_node_without_the_type_can_ask_for_the_object_again(
        string kind,
        string policy
    )
    {
        await using var world = new EndedOwnerWorld(policy);
        var session = await world.StartAsync(clientOnly: true);
        var killed = await world.StartAsync();
        await session.WaitForPeerAsync(killed);
        await session.CreateAsync(kind);
        var left = await world.ReadAsync(kind);
        await killed.KillAsync();

        var next = await world.StartAsync();
        await session.WaitForPeerAsync(next);
        await world.AdvanceAsync(next.Options.OwnerLeaseTtl);
        await session.AssertUnavailableAsync(kind);
        await world.AdvanceAsync(next.Options.OwnerLeaseFencingMargin * 3);

        await session.CreateAsync(kind);

        var created = await world.ReadAsync(kind);
        Assert.True(created.ObjectGeneration > left.ObjectGeneration);
        Assert.Equal(2, world.Created(kind));
    }

    [Theory]
    [InlineData("spot", "perActor")]
    [InlineData("actor", "recreate")]
    public async Task The_record_is_released_even_when_no_node_can_take_the_object(
        string kind,
        string policy
    )
    {
        await using var world = new EndedOwnerWorld(policy);
        var session = await world.StartAsync(clientOnly: true);
        var killed = await world.StartAsync();
        await session.WaitForPeerAsync(killed);
        await session.CreateAsync(kind);
        Assert.Equal(1, await world.ActiveSpaceAsync());
        await killed.KillAsync();
        await world.AdvanceAsync(session.Options.OwnerLeaseTtl);
        await session.AssertUnavailableAsync(kind);
        Assert.NotNull(await world.FindAsync(kind));
        await world.AdvanceAsync(session.Options.OwnerLeaseFencingMargin * 3);

        await session.AssertUnavailableAsync(kind);

        Assert.Null(await world.FindAsync(kind));
        Assert.Equal(0, await world.ActiveSpaceAsync());
        Assert.Equal(1, world.Created(kind));
    }

    /// <summary>§6.1: the type is compared before anything is released.</summary>
    [Fact]
    public async Task An_intent_for_another_type_leaves_the_record_as_it_is()
    {
        await using var world = new EndedOwnerWorld("recreate");
        var killed = await world.StartAsync();
        await killed.CreateAsync("instance");
        var left = await world.ReadAsync("instance");
        await AssertTypeMismatchAsync(killed);
        await killed.KillAsync();
        var next = await world.StartAsync();
        await world.AdvanceAsync(next.Options.OwnerLeaseTtl);
        await next.AssertUnavailableAsync("instance");
        await world.AdvanceAsync(next.Options.OwnerLeaseFencingMargin * 3);

        await AssertTypeMismatchAsync(next);
        // Only an ID without a record looks for a node that serves the type.
        Assert.Equal(
            ZLinkFrameworkErrorKind.NotFound,
            await next.IntentFailureAsync("another-id", TypeOfNoNode)
        );
        Assert.Equal(left.StoreVersion, (await world.ReadAsync("instance")).StoreVersion);
        Assert.Equal(0, world.Created("other-instance"));
        Assert.Equal(1, world.Created("instance"));

        // Without a type, the record says which one it is.
        await next.IntentAsync(EndedOwnerHost.Id, null);
        Assert.True((await world.ReadAsync("instance")).ObjectGeneration > left.ObjectGeneration);
        Assert.Equal(2, world.Created("instance"));
        Assert.Equal(0, world.Created("other-instance"));
    }

    /// <summary>
    /// The ID exists, so it is not NotFound; the node that takes the Spot is the one that releases
    /// its record.
    /// </summary>
    [Fact]
    public async Task An_intent_without_a_node_for_the_type_leaves_the_record_as_it_is()
    {
        await using var world = new EndedOwnerWorld("recreate");
        var session = await world.StartAsync(clientOnly: true);
        var killed = await world.StartAsync();
        await killed.CreateAsync("instance");
        var left = await world.ReadAsync("instance");
        await killed.KillAsync();
        await world.AdvanceAsync(
            session.Options.OwnerLeaseTtl + session.Options.OwnerLeaseFencingMargin * 3
        );

        await session.AssertUnavailableAsync("instance");

        Assert.Equal(left.StoreVersion, (await world.ReadAsync("instance")).StoreVersion);
        Assert.Equal(
            ZLinkFrameworkErrorKind.NotFound,
            await session.IntentFailureAsync("another-id", EndedOwnerHost.DeskType)
        );
    }

    /// <summary>§4.2: the kind of the record is compared as well, also after its owner ended.</summary>
    [Fact]
    public async Task An_intent_for_the_id_of_a_User_Spot_is_a_type_mismatch()
    {
        await using var world = new EndedOwnerWorld("perActor");
        var killed = await world.StartAsync();
        await killed.CreateAsync("spot");
        var left = await world.ReadAsync("spot");
        await AssertTypeMismatchAsync(killed);
        await killed.KillAsync();
        var next = await world.StartAsync();
        await world.AdvanceAsync(
            next.Options.OwnerLeaseTtl + next.Options.OwnerLeaseFencingMargin * 3
        );

        await AssertTypeMismatchAsync(next);

        Assert.Equal(left.StoreVersion, (await world.ReadAsync("spot")).StoreVersion);
        Assert.Equal(1, world.Created("spot"));
    }

    private const string TypeOfNoNode = "a-type-of-no-node";

    private static async Task AssertTypeMismatchAsync(EndedOwnerHost host)
    {
        foreach (var type in new[] { EndedOwnerHost.OtherDeskType, TypeOfNoNode })
            Assert.Equal(
                ZLinkFrameworkErrorKind.TypeMismatch,
                await host.IntentFailureAsync(EndedOwnerHost.Id, type)
            );
    }

    /// <summary>
    /// The ended Spot still takes up the only place of the node that has to release it.
    /// </summary>
    [Fact]
    public async Task A_full_node_that_comes_back_creates_its_ended_spot_again()
    {
        await using var world = new EndedOwnerWorld("recreate");
        var killed = await world.StartAsync(fixedRid: "full-node", spotLimit: 1);
        await world.AdvanceUntilServingAsync(killed);
        await killed.CreateAsync("instance");
        var left = await world.ReadAsync("instance");
        await killed.KillAsync();
        world.Clock.Advance(killed.Options.OwnerLeaseTtl);
        var next = await world.StartAsync(fixedRid: "full-node", spotLimit: 1);
        await world.AdvanceUntilServingAsync(next);

        await next.AssertUnavailableAsync("instance");
        await world.AdvanceAsync(next.Options.OwnerLeaseFencingMargin * 3);
        // The place comes back for this ID only.
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            await next.IntentFailureAsync("another-id", EndedOwnerHost.DeskType)
        );
        await next.CreateAsync("instance");

        Assert.True((await world.ReadAsync("instance")).ObjectGeneration > left.ObjectGeneration);
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            await next.IntentFailureAsync("another-id", EndedOwnerHost.DeskType)
        );
        Assert.Equal(1, await world.ActiveSpaceAsync());
        Assert.Equal(2, world.Created("instance"));
    }

    /// <summary>§6.1: an ordinary message does not start a release.</summary>
    [Fact]
    public async Task An_ordinary_message_leaves_the_record_as_it_is()
    {
        await using var world = new EndedOwnerWorld("perActor");
        var killed = await world.StartAsync();
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, await killed.SendOrdinaryMessageAsync());
        await killed.CreateAsync("spot");
        var left = await world.ReadAsync("spot");
        await killed.KillAsync();

        var next = await world.StartAsync();
        await world.AdvanceAsync(
            next.Options.OwnerLeaseTtl + next.Options.OwnerLeaseFencingMargin * 3
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, await next.SendOrdinaryMessageAsync());
        Assert.Equal(left.StoreVersion, (await world.ReadAsync("spot")).StoreVersion);
        Assert.Equal(1, world.Created("spot"));
    }
}

/// <summary>The Store, the clock and the counters that outlive a host.</summary>
internal sealed class EndedOwnerWorld : IAsyncDisposable
{
    private readonly ZLinkInMemoryProviderLocationStore _storage;
    private readonly ZLinkProviderLocationRepository _authorities;
    private readonly List<EndedOwnerHost> _hosts = [];
    private readonly Dictionary<string, int> _created = [];

    internal EndedOwnerWorld(string policy)
    {
        Policy = policy;
        // The deadline of a Join is taken from this clock and compared with the real one.
        Clock.AdvanceWallClockOnly(DateTimeOffset.UtcNow - Clock.GetUtcNow());
        _storage = new ZLinkInMemoryProviderLocationStore(Clock);
        _authorities = new ZLinkProviderLocationRepository(_storage, Clock);
    }

    internal string Policy { get; }

    internal ManualTimeProvider Clock { get; } = new();

    internal TaskCompletionSource<ZLinkActorJoinCompletion> Joined { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal async Task<EndedOwnerHost> StartAsync(
        bool clientOnly = false,
        string? fixedRid = null,
        int spotLimit = 100
    )
    {
        var host = await EndedOwnerHost.StartAsync(
            this,
            new FirstMessageStore(_storage),
            clientOnly,
            fixedRid,
            spotLimit
        );
        _hosts.Add(host);
        return host;
    }

    internal void RecordCreated(string kind)
    {
        lock (_created)
            _created[kind] = _created.GetValueOrDefault(kind) + 1;
    }

    internal int Created(string kind)
    {
        lock (_created)
            return _created.GetValueOrDefault(kind);
    }

    internal async Task<ZLinkAuthoritySnapshot?> FindAsync(string kind) =>
        await _authorities.ReadAuthorityAsync(
            kind == "actor"
                ? ZLinkAuthorityKeyCodec.EncodeActor(EndedOwnerHost.Id)
                : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(EndedOwnerHost.Id)
        )
            is ZLinkAuthorityReadResult.Found found
            ? found.Snapshot
            : null;

    internal async Task<ZLinkAuthoritySnapshot> ReadAsync(string kind) =>
        Assert.IsType<ZLinkAuthoritySnapshot>(await FindAsync(kind));

    /// <summary>Objects that take up space on any node, also on one that is gone.</summary>
    internal async Task<int> ActiveSpaceAsync()
    {
        var total = 0;
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            var page = Assert
                .IsType<ZLinkStoreScanResult.Page>(
                    await _storage.ScanAsync(
                        new ZLinkStoreScanRequest("zlink:v12:capacity\0", cursor, 100)
                    )
                )
                .Value;
            total += page
                .Items.Where(static item =>
                    item.Key.Value.EndsWith("\0actors\0active", StringComparison.Ordinal)
                    || item.Key.Value.EndsWith("\0spots\0active", StringComparison.Ordinal)
                )
                .Sum(static item => int.Parse(item.Value.Bytes.Span));
            cursor = page.NextCursor;
        } while (cursor is not null);
        return total;
    }

    /// <summary>A node with a fixed RID first waits for the lease of an earlier run.</summary>
    internal async Task AdvanceUntilServingAsync(EndedOwnerHost host)
    {
        using var hang = new CancellationTokenSource(TestTimeouts.Hang);
        while (host.State != ZLinkFrameworkRuntimeState.Serving)
        {
            hang.Token.ThrowIfCancellationRequested();
            await AdvanceAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(TimeSpan.FromMilliseconds(50), hang.Token);
        }
    }

    /// <summary>Moves the clock in steps that the lease renewals of the live hosts can follow.</summary>
    internal async Task AdvanceAsync(TimeSpan duration)
    {
        var step = TimeSpan.FromSeconds(5);
        for (var moved = TimeSpan.Zero; moved < duration; moved += step)
        {
            Clock.Advance(step);
            foreach (var host in _hosts.Where(static host => !host.Killed))
                await FirstMessageWorld.WaitUntilAsync(async () =>
                    await host.Locations.Store.ReadOwnerLeaseAsync(host.Locations.OwnerId)
                        is ZLinkOwnerLeaseReadResult.Found lease
                    && lease.LeaseExpiresAt - Clock.GetUtcNow()
                        >= host.Options.OwnerLeaseTtl - step / 2
                );
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var host in Enumerable.Reverse(_hosts))
            await host.DisposeAsync();
    }
}

internal sealed class EndedOwnerHost(ServiceProvider provider, FirstMessageStore store)
    : IAsyncDisposable
{
    internal const string Id = "ended";
    private const string MeshName = "ended-owner";
    private const string RoomType = "room";
    private const string PlayerType = "player";
    internal const string DeskType = "desk";
    internal const string OtherDeskType = "other-desk";
    internal static readonly TimeSpan Timeout = TimeSpan.FromMinutes(5);

    internal bool Killed { get; private set; }

    internal ZLinkLocationRuntime Locations => provider.GetRequiredService<ZLinkLocationRuntime>();

    internal ZLinkLocationOptions Options => provider.GetRequiredService<ZLinkLocationOptions>();

    internal ZLinkFrameworkRuntimeState State =>
        provider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State;

    private IHostedService Hosted =>
        provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);

    internal static async Task<EndedOwnerHost> StartAsync(
        EndedOwnerWorld world,
        FirstMessageStore store,
        bool clientOnly,
        string? fixedRid,
        int spotLimit
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton(world);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.UseTestTimeProvider(world.Clock);
            options.AddLocationStore(store);
            options.AddRelocationStore(new InMemoryRelocationStore());
            var locations = options.ConfigureLocations();
            // Timers run in real time; leases and waits follow the clock of the test.
            locations.PollingInterval = TimeSpan.FromMilliseconds(20);
            locations.OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(20);
            var node = options.AddRouteMesh(MeshName).Listen("tcp://127.0.0.1:0");
            node = fixedRid is null
                ? node.SetRoutingIdPrefix("ended-owner")
                : node.SetRoutingId(RoutingId.From(fixedRid));
            var mesh = node.SetSpotLimit(spotLimit).Objects();
            if (clientOnly)
                mesh.Client();
            else
                Register(mesh.Server(), world.Policy);
        });
        var host = new EndedOwnerHost(services.BuildServiceProvider(), store);
        await host.Hosted.StartAsync(CancellationToken.None).WaitAsync(TestTimeouts.Hang);
        return host;
    }

    private static void Register(IZLinkMeshObjectServerBuilder server, string policy) =>
        server
            .AddEntrySpot<EndedOwnerLobby>()
            .AddActorFactory<EndedOwnerActor, EndedOwnerActorFactory>(
                PlayerType,
                factory =>
                {
                    if (policy == "preserve")
                        factory.PreserveStateWith<EndedOwnerActorAdapter>();
                    else
                        factory.RecreateOnRelocation();
                }
            )
            .AddSpotFactory<EndedOwnerRoom>(
                RoomType,
                factory =>
                {
                    if (policy == "preserve")
                        factory
                            .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                            .PreserveStateWith<EndedOwnerSpotAdapter<EndedOwnerRoom>>();
                    else
                        factory
                            .ExecutionMode(ZLinkUserSpotExecutionMode.PerActor)
                            .RecreateOnRelocation();
                }
            )
            .AddInstanceSpotFactory<EndedOwnerDesk>(
                DeskType,
                factory =>
                {
                    if (policy == "preserve")
                        factory.PreserveStateWith<EndedOwnerSpotAdapter<EndedOwnerDesk>>();
                    else
                        factory.RecreateOnRelocation();
                }
            )
            .AddInstanceSpotFactory<EndedOwnerOtherDesk>(
                OtherDeskType,
                static factory => factory.RecreateOnRelocation()
            );

    /// <summary>GetOrCreate, or the message with an Instance intent for an Instance Spot.</summary>
    internal async Task CreateAsync(string kind)
    {
        Task created = kind switch
        {
            "actor" => provider
                .GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(Id, PlayerType)
                .InMesh(MeshName)
                .Timeout(Timeout)
                .Async()
                .AsTask(),
            "spot" => provider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(Id, RoomType)
                .InMesh(MeshName)
                .Timeout(Timeout)
                .Async()
                .AsTask(),
            _ => IntentAsync(Id, DeskType),
        };
        await created.WaitAsync(TestTimeouts.Hang);
    }

    internal async Task IntentAsync(string spotId, string? type)
    {
        var request = provider
            .GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(spotId, new EndedOwnerAsk());
        request = type is null ? request.InstanceSpot() : request.InstanceSpot(type);
        await request
            .InMesh(MeshName)
            .Timeout(Timeout)
            .Async<EndedOwnerAnswer>()
            .AsTask()
            .WaitAsync(TestTimeouts.Hang);
    }

    internal async Task<ZLinkFrameworkErrorKind> IntentFailureAsync(string spotId, string type) =>
        (await Assert.ThrowsAsync<ZLinkFrameworkException>(() => IntentAsync(spotId, type))).Kind;

    internal async Task AssertUnavailableAsync(string kind) =>
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            (await Assert.ThrowsAsync<ZLinkFrameworkException>(() => CreateAsync(kind))).Kind
        );

    internal async Task JoinAsync()
    {
        await provider
            .GetRequiredService<IZLinkActorClient>()
            .RequestToActor(Id, new EndedOwnerAsk())
            .Async<EndedOwnerAnswer>()
            .AsTask()
            .WaitAsync(TestTimeouts.Hang);
        var completion = await provider
            .GetRequiredService<EndedOwnerWorld>()
            .Joined.Task.WaitAsync(TestTimeouts.Hang);
        Assert.True(completion is ZLinkActorJoinCompletion.Accepted, completion.ToString());
    }

    internal async Task<ZLinkFrameworkErrorKind> SendOrdinaryMessageAsync() =>
        (
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await provider
                    .GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot(Id, new EndedOwnerAsk())
                    .Timeout(Timeout)
                    .Async<EndedOwnerAnswer>()
                    .AsTask()
                    .WaitAsync(TestTimeouts.Hang)
            )
        ).Kind;

    internal async Task WaitForPeerAsync(EndedOwnerHost peer)
    {
        var rid = peer.NodeRid;
        using var hang = new CancellationTokenSource(TestTimeouts.Hang);
        await foreach (
            var observed in provider
                .GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(MeshName, hang.Token)
        )
            if (
                observed.Status.Peers.Any(status =>
                    status.NodeRid == rid && status.State == ZLinkPeerState.Ready
                )
            )
                return;
    }

    private RoutingId NodeRid =>
        provider
            .GetRequiredService<ZLinkFrameworkRuntime>()
            .GetSpotNodeRuntime(MeshName)
            .Node.RoutingId;

    /// <summary>The records stay as they are and the sockets close, as after a process kill.</summary>
    internal async Task KillAsync()
    {
        Killed = true;
        store.Kill();
        try
        {
            await provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .ForceStopAsync(CancellationToken.None);
        }
        catch (Exception)
        {
            // Cleanup cannot reach the Store of a killed process.
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (!Killed)
            await Hosted.StopAsync(CancellationToken.None).WaitAsync(TestTimeouts.Hang);
        try
        {
            await provider.DisposeAsync().AsTask().WaitAsync(TestTimeouts.Hang);
        }
        catch (Exception) when (Killed) { }
    }
}

public sealed record EndedOwnerAsk;

public sealed record EndedOwnerAnswer;

internal sealed class EndedOwnerRoom : IZLinkSpot<EndedOwnerActor>
{
    public EndedOwnerRoom(IZLinkSpotContext context, EndedOwnerWorld world)
    {
        Context = context;
        world.RecordCreated("spot");
    }

    public IZLinkSpotContext Context { get; }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(EndedOwnerActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(EndedOwnerActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

internal sealed class EndedOwnerLobby(IZLinkEntrySpotContext context)
    : IZLinkEntrySpot<EndedOwnerActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure() =>
        Context.Handlers.AddActorPacket<EndedOwnerJoinHandler, EndedOwnerActor>();

    public ValueTask OnJoinedActorAsync(EndedOwnerActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(EndedOwnerActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

internal sealed class EndedOwnerJoinHandler
    : IZLinkEntrySpotActorRequestHandler<
        EndedOwnerLobby,
        EndedOwnerActor,
        EndedOwnerAsk,
        EndedOwnerAnswer
    >
{
    public ValueTask<EndedOwnerAnswer> HandleAsync(
        EndedOwnerLobby spot,
        EndedOwnerActor actor,
        IZLinkMessageContext context,
        EndedOwnerAsk request,
        CancellationToken cancellationToken
    )
    {
        actor.Context.JoinSpot(EndedOwnerHost.Id).Timeout(EndedOwnerHost.Timeout).Defer();
        return ValueTask.FromResult(new EndedOwnerAnswer());
    }
}

internal sealed class EndedOwnerActor(IZLinkActorContext context, EndedOwnerWorld world)
    : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;

    public ValueTask OnJoinCompletedAsync(
        ZLinkActorJoinCompletion completion,
        CancellationToken cancellationToken
    )
    {
        world.Joined.TrySetResult(completion);
        return ValueTask.CompletedTask;
    }
}

internal sealed class EndedOwnerActorFactory(EndedOwnerWorld world)
    : IZLinkActorFactory<EndedOwnerActor>
{
    public ValueTask<EndedOwnerActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken cancellationToken = default
    )
    {
        world.RecordCreated("actor");
        return ValueTask.FromResult(new EndedOwnerActor(context, world));
    }

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken cancellationToken
    ) => await CreateAsync(context, cancellationToken);
}

internal sealed class EndedOwnerDesk : IZLinkInstanceSpot
{
    public EndedOwnerDesk(IZLinkInstanceSpotContext context, EndedOwnerWorld world)
    {
        Context = context;
        world.RecordCreated("instance");
    }

    public IZLinkInstanceSpotContext Context { get; }

    public void Configure() => Context.Handlers.AddPacket<EndedOwnerDeskHandler>();
}

internal sealed class EndedOwnerDeskHandler
    : IZLinkSpotRequestHandler<EndedOwnerDesk, EndedOwnerAsk, EndedOwnerAnswer>
{
    public ValueTask<EndedOwnerAnswer> HandleAsync(
        EndedOwnerDesk spot,
        IZLinkMessageContext context,
        EndedOwnerAsk request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(new EndedOwnerAnswer());
}

internal sealed class EndedOwnerOtherDesk : IZLinkInstanceSpot
{
    public EndedOwnerOtherDesk(IZLinkInstanceSpotContext context, EndedOwnerWorld world)
    {
        Context = context;
        world.RecordCreated("other-instance");
    }

    public IZLinkInstanceSpotContext Context { get; }
}

internal sealed class EndedOwnerActorAdapter : IZLinkActorRelocationAdapter<EndedOwnerActor>
{
    public ValueTask<byte[]> CaptureAsync(EndedOwnerActor actor, CancellationToken ct) =>
        ValueTask.FromResult(new byte[] { 1 });

    public ValueTask RestoreAsync(
        EndedOwnerActor actor,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct
    ) => ValueTask.CompletedTask;
}

internal sealed class EndedOwnerSpotAdapter<TSpot> : IZLinkSpotRelocationAdapter<TSpot>
    where TSpot : class
{
    public ValueTask<byte[]> CaptureAsync(TSpot spot, CancellationToken ct) =>
        ValueTask.FromResult(new byte[] { 1 });

    public ValueTask RestoreAsync(TSpot spot, ReadOnlyMemory<byte> payload, CancellationToken ct) =>
        ValueTask.CompletedTask;
}
