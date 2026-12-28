using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests.RelocatedActorLocalPush;

/// <summary>
/// Session-Actor binding §8: a Join moves the Actor to the node that holds its Session. The Actor
/// then pushes to the client through that node itself (#677).
/// </summary>
public sealed class RelocatedActorLocalPushTests
{
    private const string Mesh = "local-push";
    private const string ActorNode = "actor-node";
    private const string SessionNode = "session-node";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    [Fact]
    public async Task Same_node_deferred_join_keeps_the_bound_reply_between_pushes()
    {
        var probe = new PushProbe();
        var stores = new ZLinkInMemoryProviderLocationStore();
        using var host = BuildHost(ActorNode, probe, stores, peer: null, includeRoom: true);
        await host.StartAsync();
        try
        {
            var room = (
                await host
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate($"same-node-room:{Guid.NewGuid():N}", "room")
                    .InMesh(Mesh)
                    .Async()
            ).Spot;
            var actor = await CreateActorAsync(host);
            Assert.Equal(actor.NodeRid, room.NodeRid);

            await using var client = await LoginAsync(host, actor.ActorId);
            var bound = Assert.IsAssignableFrom<IZlinkStreamActor>(client.Actor(actor.ActorId));
            var events = new ConcurrentQueue<string>();
            var afterJoin = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var subscription = bound.On<Notice>(
                (message, _) =>
                {
                    events.Enqueue(message.Payload.Text);
                    if (message.Payload.Text == "join completed")
                        afterJoin.TrySetResult();
                    return ValueTask.CompletedTask;
                }
            );

            var request = bound.Request(new OrderedMoveTo(room.SpotId)).Async<Done>().AsTask();
            try
            {
                await probe.Draining.Task.WaitAsync(Limit);
                await request.WaitAsync(Limit);
                events.Enqueue("reply");
                Assert.False(probe.JoinStarted.Task.IsCompleted);
            }
            finally
            {
                probe.ReleaseJoin.TrySetResult();
            }
            await afterJoin.Task.WaitAsync(Limit);

            Assert.Equal(new[] { "before join", "reply", "join completed" }, events.ToArray());
            Assert.Equal(
                new JoinEnd(nameof(ZLinkActorJoinCompletion.Accepted), ActorNode, null),
                await probe.JoinEndAsync(actor.ActorId).WaitAsync(Limit)
            );
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Actor_pushes_to_its_client_after_moving_to_the_node_of_the_session()
    {
        var probe = new PushProbe();
        var stores = new ZLinkInMemoryProviderLocationStore();
        var actorHost = BuildHost(ActorNode, probe, stores, peer: null);
        IHost? sessionHost = null;
        var failures = new ZLinkFailureCollector();
        await failures.CaptureAsync(async () =>
        {
            await actorHost.StartAsync();
            // No other node runs yet, so both Actors are created here.
            var warmUpActor = await CreateActorAsync(actorHost);
            var actor = await CreateActorAsync(actorHost);
            sessionHost = BuildHost(SessionNode, probe, stores, peer: actorHost);
            await sessionHost.StartAsync();
            await WaitForPeerAsync(sessionHost);
            // Only this node has the room type.
            var room = (
                await sessionHost
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate($"push-room:{Guid.NewGuid():N}", "room")
                    .InMesh(Mesh)
                    .Async()
            ).Spot;
            Assert.NotEqual(actor.NodeRid, room.NodeRid);

            // The first move also compiles the code it runs, and that time counts toward the
            // Session relocation deadline. Another Actor makes it, and its result does not matter.
            await using (var warmUp = await LoginAsync(sessionHost, warmUpActor.ActorId))
            {
                await MoveAsync(warmUp, warmUpActor.ActorId, room.SpotId);
                await probe.JoinEndAsync(warmUpActor.ActorId).WaitAsync(Limit);
            }

            await using var client = await LoginAsync(sessionHost, actor.ActorId);
            var bound = Assert.IsAssignableFrom<IZlinkStreamActor>(client.Actor(actor.ActorId));
            var pushes = Channel.CreateUnbounded<string>();
            using var subscription = bound.On<Notice>(
                (message, _) =>
                {
                    pushes.Writer.TryWrite(message.Payload.Text);
                    return ValueTask.CompletedTask;
                }
            );
            await MoveAsync(client, actor.ActorId, room.SpotId);

            Assert.Equal(
                new JoinEnd(nameof(ZLinkActorJoinCompletion.Accepted), SessionNode, null),
                await probe.JoinEndAsync(actor.ActorId).WaitAsync(Limit)
            );
            Assert.Equal("join completed", await NextPushAsync());

            await sessionHost
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actor.ActorId, new PushNow("later"))
                .Async<Done>()
                .AsTask()
                .WaitAsync(Limit);
            Assert.Equal("later", await NextPushAsync());

            var place = await bound
                .Request(new WhereAreYou())
                .Async<Place>()
                .AsTask()
                .WaitAsync(Limit);
            Assert.Equal(new Place(SessionNode, room.SpotId), place);

            Task<string> NextPushAsync() => pushes.Reader.ReadAsync().AsTask().WaitAsync(Limit);
        });
        foreach (var host in new[] { sessionHost, actorHost })
        {
            if (host is null)
                continue;
            await failures.CaptureAsync(() => new ValueTask(host.StopAsync()));
            failures.Capture(host.Dispose);
        }
        failures.ThrowIfAny();
    }

    private static IHost BuildHost(
        string name,
        PushProbe probe,
        ZLinkInMemoryProviderLocationStore stores,
        IHost? peer,
        bool includeRoom = false
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddSingleton(new PushNode(name));
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.AddLocationStore(stores);
            var mesh = o.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<PushEntry>();
            objects.AddActorFactory<PushActor, PushActorFactory>(
                "actor",
                f => f.RecreateOnRelocation()
            );
            if (includeRoom)
                objects.AddSpotFactory<PushRoom>("room", f => f.DisableRelocation());
            if (peer is not null)
            {
                mesh.PeerConnections.Connect(
                    peer.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                        .GetListenerStatus(ZLinkListenerKind.RouteMesh, Mesh)
                        .Endpoint
                );
                objects.AddSpotFactory<PushRoom>("room", f => f.DisableRelocation());
            }
            else if (!includeRoom)
                return;
            o.AddStreamNode("clients")
                .Bind("ws://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<PushSession>();
        });
        return builder.Build();
    }

    private static async Task<ActorRef> CreateActorAsync(IHost host) =>
        Assert
            .IsType<ZLinkActorCreateResult.Created>(
                await host
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate($"push-actor:{Guid.NewGuid():N}", "actor")
                    .InMesh(Mesh)
                    .Async()
            )
            .Actor;

    private static async Task WaitForPeerAsync(IHost host)
    {
        using var deadline = new CancellationTokenSource(Limit);
        await foreach (
            var update in host
                .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(Mesh, deadline.Token)
        )
            if (update.Status.ReadyPeerCount >= 1)
                return;
    }

    private static async Task<IZlinkStreamConnector> LoginAsync(IHost host, string actorId)
    {
        var endpoint = host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
            .Endpoint;
        var client = ZlinkStreamConnectorFactory.Create(
            new()
            {
                Endpoint = new(endpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                ConnectTimeout = Limit,
            }
        );
        try
        {
            await client.Connect.Async().AsTask().WaitAsync(Limit);
            await client.Request(new Login(actorId)).Async<Done>().AsTask().WaitAsync(Limit);
            return client;
        }
        catch
        {
            await client.DisposeAsync();
            throw;
        }
    }

    private static Task MoveAsync(IZlinkStreamConnector client, string actorId, string room) =>
        Assert
            .IsAssignableFrom<IZlinkStreamActor>(client.Actor(actorId))
            .Request(new MoveTo(room))
            .Async<Done>()
            .AsTask()
            .WaitAsync(Limit);
}

public sealed record Login(string ActorId);

public sealed record MoveTo(string Room);

public sealed record OrderedMoveTo(string Room);

public sealed record PushNow(string Text);

public sealed record Notice(string Text);

public sealed record WhereAreYou;

public sealed record Place(string Node, string? SpotId);

public sealed record Done;

public sealed record PushNode(string Name);

/// <summary>How a Join ended, on which node, and why the push in its callback failed.</summary>
public sealed record JoinEnd(string Completion, string Node, string? PushFailure);

public sealed class PushProbe
{
    public TaskCompletionSource Draining { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource ReleaseJoin { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource JoinStarted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly ConcurrentDictionary<string, TaskCompletionSource<JoinEnd>> _ends = new();

    public Task<JoinEnd> JoinEndAsync(string actorId) => End(actorId).Task;

    public void SetJoinEnd(string actorId, JoinEnd end) => End(actorId).TrySetResult(end);

    private TaskCompletionSource<JoinEnd> End(string actorId) =>
        _ends.GetOrAdd(
            actorId,
            static _ => new(TaskCreationOptions.RunContinuationsAsynchronously)
        );
}

public sealed class PushActor(IZLinkActorContext context, PushProbe probe, PushNode node)
    : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;

    public async ValueTask OnJoinCompletedAsync(
        ZLinkActorJoinCompletion completion,
        CancellationToken ct
    )
    {
        string? failure = null;
        try
        {
            probe.JoinStarted.TrySetResult();
            await Context.BoundSession.Send(new Notice("join completed")).Async();
        }
        catch (Exception error)
        {
            failure = error.Message;
        }
        probe.SetJoinEnd(Context.ActorId, new(completion.GetType().Name, node.Name, failure));
    }
}

public sealed class PushActorFactory(PushProbe probe, PushNode node) : IZLinkActorFactory<PushActor>
{
    public ValueTask<PushActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct = default
    ) => ValueTask.FromResult(new PushActor(context, probe, node));
}

public sealed class PushSession(IZLinkSessionContext context, IZLinkActorManager actors)
    : IZLinkSession
{
    public IZLinkSessionContext Context { get; } = context;

    public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage message,
        CancellationToken ct
    )
    {
        if (dispatch.PacketName != nameof(Login))
        {
            await Context.Actors.Bound.Single().RelayAsync(message);
            return;
        }
        var actor = await actors.FindAsync(message.Decode<Login>().ActorId, ct);
        await Context.Actors.BindAsync(Assert.NotNull(actor), ct);
        await Context.Client.Reply(new Done()).Async();
    }
}

public sealed class PushEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<PushActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<MoveToHandler, PushActor>();
        Context.Handlers.AddActorPacket<OrderedMoveToHandler, PushActor>();
    }

    public ValueTask OnJoinedActorAsync(PushActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(PushActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(PushActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class MoveToHandler
    : IZLinkEntrySpotActorRequestHandler<PushEntry, PushActor, MoveTo, Done>
{
    public ValueTask<Done> HandleAsync(
        PushEntry spot,
        PushActor actor,
        IZLinkMessageContext context,
        MoveTo request,
        CancellationToken ct
    )
    {
        actor.Context.JoinSpot(request.Room).Defer();
        return ValueTask.FromResult(new Done());
    }
}

public sealed class OrderedMoveToHandler(PushProbe probe)
    : IZLinkEntrySpotActorRequestHandler<PushEntry, PushActor, OrderedMoveTo, Done>
{
    public async ValueTask<Done> HandleAsync(
        PushEntry spot,
        PushActor actor,
        IZLinkMessageContext context,
        OrderedMoveTo request,
        CancellationToken ct
    )
    {
        await actor.Context.BoundSession.Send(new Notice("before join")).Async();
        actor.Context.JoinSpot(request.Room).Defer();
        Assert.True(
            ZLinkBoundSessionDispatchScope.TryDefer(
                actor.Context.ActorId,
                async token =>
                {
                    probe.Draining.TrySetResult();
                    await probe.ReleaseJoin.Task.WaitAsync(token);
                }
            )
        );
        return new Done();
    }
}

public sealed class PushRoom(IZLinkSpotContext context, PushNode node) : IZLinkSpot<PushActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public string NodeName { get; } = node.Name;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<PushNowHandler, PushActor>();
        Context.Handlers.AddActorPacket<WhereAreYouHandler, PushActor>();
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(PushActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(PushActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class PushNowHandler
    : IZLinkSpotActorRequestHandler<PushRoom, PushActor, PushNow, Done>
{
    public async ValueTask<Done> HandleAsync(
        PushRoom spot,
        PushActor actor,
        IZLinkMessageContext context,
        PushNow request,
        CancellationToken ct
    )
    {
        await actor.Context.BoundSession.Send(new Notice(request.Text)).Async();
        return new Done();
    }
}

public sealed class WhereAreYouHandler
    : IZLinkSpotActorRequestHandler<PushRoom, PushActor, WhereAreYou, Place>
{
    public ValueTask<Place> HandleAsync(
        PushRoom spot,
        PushActor actor,
        IZLinkMessageContext context,
        WhereAreYou request,
        CancellationToken ct
    ) => ValueTask.FromResult(new Place(spot.NodeName, actor.Context.SpotId));
}
