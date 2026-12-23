// SPDX-License-Identifier: Elastic-2.0

using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

// Two real hosts. Every message of an Actor keeps its acceptance order across ingresses, senders
// and a cross-node Join (Actor model "FIFO").
public sealed class ActorQueueRemoteOrderTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);
    private const string MeshName = "actor-queue-order";
    private const string ActorType = "ordered-actor";
    private const string RoomType = "ordered-room";
    private const int Pushes = 20;

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, true)]
    public async Task StreamRequestRunsAfterEveryEarlierPush(
        ZLinkUserSpotExecutionMode mode,
        bool pushedByTheActorsOwnHost
    )
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var probe = new Probe();
        await using var source = await StartAsync(store, roots, probe, room: null);
        var actorId = $"ordered-{Guid.NewGuid():N}";
        _ = await source
            .GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, ActorType)
            .InMesh(MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        await using var target = await StartAsync(store, roots, probe, mode);
        try
        {
            var room = await target
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate($"room-{Guid.NewGuid():N}", RoomType)
                .InMesh(MeshName)
                .Request(ZLinkMessage.Empty)
                .Async();
            probe.ReleaseJoin.TrySetResult();
            await source
                .GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new ActorHandoffDrainTests.Join(room.Spot.SpotId))
                .Async<ActorHandoffDrainTests.Ack>();
            await probe.Joined.Task.WaitAsync(Wait);
            var pushes = (
                pushedByTheActorsOwnHost ? target : source
            ).GetRequiredService<IZLinkActorClient>();

            await using var client = await ConnectAsync(target);
            await client.Request(new Bind(actorId)).Async<Done>();

            var mailbox = target
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetOrCreateActorState(actorId)
                ._dispatchMailbox;
            await pushes.SendToActor(actorId, new Push(0)).Async();
            await probe.Entered.Task.WaitAsync(Wait);
            for (var value = 1; value <= Pushes; value++)
                await pushes.SendToActor(actorId, new Push(value)).Async();
            // A push is accepted when it reaches the Actor queue, behind the running one.
            await EventuallyAsync(() => mailbox._queue.ApplicationPendingCount, Pushes + 1);

            var request = client.Request(new Ask()).Async<Done>().AsTask();
            await EventuallyAsync(() => mailbox.PendingRequestCount, 1);
            probe.Release.TrySetResult();

            await request.WaitAsync(Wait);
            await EventuallyAsync(() => probe.Order.Count, Pushes + 2);
            Assert.Equal([.. Enumerable.Range(0, Pushes + 1), -1], probe.Order);
        }
        finally
        {
            probe.Release.TrySetResult();
        }
    }

    // Actor Join: the work that waits behind the handler that defers the Join moves with the Actor.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task PushesQueuedBehindACrossNodeJoinAllRunOnceInOrder(
        ZLinkUserSpotExecutionMode mode
    )
    {
        const int later = 5;
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var probe = new Probe();
        await using var source = await StartAsync(store, roots, probe, room: null);
        var actorId = $"ordered-{Guid.NewGuid():N}";
        _ = await source
            .GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, ActorType)
            .InMesh(MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        await using var target = await StartAsync(store, roots, probe, mode);
        try
        {
            var room = await target
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate($"room-{Guid.NewGuid():N}", RoomType)
                .InMesh(MeshName)
                .Request(ZLinkMessage.Empty)
                .Async();
            var client = source.GetRequiredService<IZLinkActorClient>();
            var join = client
                .RequestToActor(actorId, new ActorHandoffDrainTests.Join(room.Spot.SpotId))
                .Async<ActorHandoffDrainTests.Ack>()
                .AsTask();
            await probe.JoinEntered.Task.WaitAsync(Wait);
            var framework = source.GetRequiredService<IZLinkFrameworkRuntime>();
            ulong Queued() => framework.Status.Capacity.ApplicationJobQueue.QueuedApplicationJobs;
            var queued = Queued();
            var mailbox = source
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetOrCreateActorState(actorId)
                ._dispatchMailbox;
            for (var value = 1; value <= Pushes; value++)
                await client.SendToActor(actorId, new Push(value)).Async();
            // Every push waits in the Actor queue, behind the handler that defers the Join.
            await EventuallyAsync(() => mailbox._queue.ApplicationPendingCount, Pushes + 1);
            await EventuallyAsync(Queued, queued + Pushes);

            probe.ReleaseJoin.TrySetResult();
            await join.WaitAsync(Wait);
            for (var value = Pushes + 1; value <= Pushes + later; value++)
                await client.SendToActor(actorId, new Push(value)).Async();

            await EventuallyAsync(() => probe.Order.Count, Pushes + later);
            Assert.Equal(Enumerable.Range(1, Pushes + later), probe.Order);
            await EventuallyAsync(Queued, 0UL);
        }
        finally
        {
            probe.ReleaseJoin.TrySetResult();
        }
    }

    // What arrives after Defer waits behind the Join. A STREAM request moves in its place and is
    // answered once, by the handler on the target.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ArrivalsBehindADeferredCrossNodeJoinRunOnceInOrder(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var probe = new Probe { DefersFirst = true };
        await using var source = await StartAsync(store, roots, probe, room: null);
        var actorId = $"ordered-{Guid.NewGuid():N}";
        _ = await source
            .GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, ActorType)
            .InMesh(MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        await using var target = await StartAsync(store, roots, probe, mode);
        try
        {
            var room = await target
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate($"room-{Guid.NewGuid():N}", RoomType)
                .InMesh(MeshName)
                .Request(ZLinkMessage.Empty)
                .Async();
            await using var stream = await ConnectAsync(target);
            await stream.Request(new Bind(actorId)).Async<Done>();
            var client = source.GetRequiredService<IZLinkActorClient>();
            var join = client
                .RequestToActor(actorId, new ActorHandoffDrainTests.Join(room.Spot.SpotId))
                .Async<ActorHandoffDrainTests.Ack>()
                .AsTask();
            await probe.JoinEntered.Task.WaitAsync(Wait);
            var mailbox = source
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetOrCreateActorState(actorId)
                ._dispatchMailbox;

            await client.SendToActor(actorId, new Push(1)).Async();
            await EventuallyAsync(() => mailbox._queue.ApplicationPendingCount, 2);
            var ask = stream.Request(new Ask()).Async<Done>().AsTask();
            await EventuallyAsync(() => mailbox._queue.ApplicationPendingCount, 3);
            await client.SendToActor(actorId, new Push(2)).Async();
            await EventuallyAsync(() => mailbox._queue.ApplicationPendingCount, 4);
            probe.ReleaseJoin.TrySetResult();

            await join.WaitAsync(Wait);
            await ask.WaitAsync(Wait);
            await EventuallyAsync(() => probe.Order.Count, 3);
            Assert.Equal([1, -1, 2], probe.Order);
        }
        finally
        {
            probe.ReleaseJoin.TrySetResult();
        }
    }

    private static async Task<IZlinkStreamConnector> ConnectAsync(StartedNode node)
    {
        var client = ZlinkStreamConnectorFactory.Create(
            new()
            {
                Endpoint = new Uri(
                    node.GetRequiredService<IZLinkFrameworkRuntime>()
                        .GetListenerStatus(ZLinkListenerKind.Stream, "ordered-clients")
                        .Endpoint
                ),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );
        await client.Connect.Async();
        return client;
    }

    private static async Task EventuallyAsync<T>(Func<T> read, T expected)
    {
        var deadline = Environment.TickCount64 + (long)Wait.TotalMilliseconds;
        while (!Equals(read(), expected) && Environment.TickCount64 < deadline)
            await Task.Delay(5);
        Assert.Equal(expected, read());
    }

    private static async Task<StartedNode> StartAsync(
        IZLinkLocationStore store,
        IZLinkRelocationStore roots,
        Probe probe,
        ZLinkUserSpotExecutionMode? room
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddSingleton<ActorHandoffDrainTests.Probe>();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options.AddRelocationStore(roots);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            var objects = options
                .AddRouteMesh(MeshName)
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server()
                .AddEntrySpot<Entry>()
                .AddActorFactory<ActorHandoffDrainTests.Actor, ActorHandoffDrainTests.Factory>(
                    ActorType,
                    factory => factory.PreserveStateWith<ActorHandoffDrainTests.Adapter>()
                );
            if (room is not { } mode)
                return;
            objects.AddSpotFactory<Room>(
                RoomType,
                factory =>
                {
                    // A PerActor User Spot must be recreated on relocation.
                    if (mode == ZLinkUserSpotExecutionMode.PerActor)
                        factory.ExecutionMode(mode).RecreateOnRelocation();
                    else
                        factory.ExecutionMode(mode).DisableRelocation();
                }
            );
            options
                .AddStreamNode("ordered-clients")
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<Session>();
        });
        var host = builder.Build();
        await host.StartAsync();
        return new StartedNode(host);
    }

    private sealed class StartedNode(IHost host) : IAsyncDisposable
    {
        internal T GetRequiredService<T>()
            where T : notnull => host.Services.GetRequiredService<T>();

        public async ValueTask DisposeAsync()
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    internal sealed class Probe
    {
        /// <summary>The Join handler defers its Join before it reports its entry.</summary>
        internal bool DefersFirst { get; init; }
        internal TaskCompletionSource JoinEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseJoin { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Joined { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ConcurrentQueue<int> Order { get; } = new();
    }

    internal sealed record Bind(string ActorId);

    internal sealed record Push(int Value);

    internal sealed record Ask;

    internal sealed record Done;

    internal sealed class Session(IZLinkSessionContext context, IZLinkActorManager actors)
        : IZLinkSession
    {
        public IZLinkSessionContext Context => context;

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
            if (dispatch.PacketName != nameof(Bind))
            {
                await Context.Actors.Bound.Single().RelayAsync(message);
                return;
            }
            var found = await actors
                .GetOrCreate(message.Decode<Bind>().ActorId, ActorType)
                .InMesh(MeshName)
                .Async(ct);
            await Context.Actors.BindAsync(
                Assert.IsType<ZLinkActorCreateResult.Existing>(found).Actor,
                ct
            );
            await Context.Client.Reply(new Done()).Async();
        }
    }

    internal sealed class Entry(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<ActorHandoffDrainTests.Actor>
    {
        public IZLinkEntrySpotContext Context => context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<JoinHandler, ActorHandoffDrainTests.Actor>();
            Context.Handlers.AddActorPacket<EntryPushHandler, ActorHandoffDrainTests.Actor>();
        }

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            ActorHandoffDrainTests.Actor actor,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask OnJoinedActorAsync(
            ActorHandoffDrainTests.Actor actor,
            CancellationToken ct
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            ActorHandoffDrainTests.Actor actor,
            CancellationToken ct
        ) => ValueTask.CompletedTask;
    }

    internal sealed class JoinHandler(Probe probe)
        : IZLinkEntrySpotActorRequestHandler<
            Entry,
            ActorHandoffDrainTests.Actor,
            ActorHandoffDrainTests.Join,
            ActorHandoffDrainTests.Ack
        >
    {
        public async ValueTask<ActorHandoffDrainTests.Ack> HandleAsync(
            Entry entry,
            ActorHandoffDrainTests.Actor actor,
            IZLinkMessageContext context,
            ActorHandoffDrainTests.Join request,
            CancellationToken ct
        )
        {
            var join = actor.Context.JoinSpot(request.SpotId, request);
            if (probe.DefersFirst)
                join.Defer();
            probe.JoinEntered.TrySetResult();
            await probe.ReleaseJoin.Task.WaitAsync(ct);
            if (!probe.DefersFirst)
                join.Defer();
            return new ActorHandoffDrainTests.Ack();
        }
    }

    internal sealed class EntryPushHandler(Probe probe)
        : IZLinkEntrySpotActorSendHandler<Entry, ActorHandoffDrainTests.Actor, Push>
    {
        public ValueTask HandleAsync(
            Entry entry,
            ActorHandoffDrainTests.Actor actor,
            IZLinkMessageContext context,
            Push message,
            CancellationToken ct
        )
        {
            probe.Order.Enqueue(message.Value);
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class Room(IZLinkSpotContext context, Probe probe)
        : IZLinkSpot<ActorHandoffDrainTests.Actor>
    {
        public IZLinkSpotContext Context => context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<PushHandler, ActorHandoffDrainTests.Actor>();
            Context.Handlers.AddActorPacket<AskHandler, ActorHandoffDrainTests.Actor>();
        }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(
            ActorHandoffDrainTests.Actor actor,
            CancellationToken ct
        )
        {
            probe.Joined.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(
            ActorHandoffDrainTests.Actor actor,
            CancellationToken ct
        ) => ValueTask.CompletedTask;
    }

    internal sealed class PushHandler(Probe probe)
        : IZLinkSpotActorSendHandler<Room, ActorHandoffDrainTests.Actor, Push>
    {
        public async ValueTask HandleAsync(
            Room room,
            ActorHandoffDrainTests.Actor actor,
            IZLinkMessageContext context,
            Push message,
            CancellationToken ct
        )
        {
            probe.Order.Enqueue(message.Value);
            if (message.Value != 0)
                return;
            probe.Entered.TrySetResult();
            await probe.Release.Task.WaitAsync(ct);
        }
    }

    internal sealed class AskHandler(Probe probe)
        : IZLinkSpotActorRequestHandler<Room, ActorHandoffDrainTests.Actor, Ask, Done>
    {
        public ValueTask<Done> HandleAsync(
            Room room,
            ActorHandoffDrainTests.Actor actor,
            IZLinkMessageContext context,
            Ask request,
            CancellationToken ct
        )
        {
            probe.Order.Enqueue(-1);
            return ValueTask.FromResult(new Done());
        }
    }
}
