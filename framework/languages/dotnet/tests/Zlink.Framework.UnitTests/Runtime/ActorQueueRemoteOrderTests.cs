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

// The pushes cross the mesh to an Actor that a cross-node Join moved into a User Spot. They and
// the STREAM request of its bound session share one acceptance order (Actor model "FIFO").
public sealed class ActorQueueRemoteOrderTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);
    private const string MeshName = "actor-queue-order";
    private const string ActorType = "ordered-actor";
    private const string RoomType = "ordered-room";
    private const int Pushes = 20;

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task StreamRequestRunsAfterEveryEarlierPushFromAnotherNode(
        ZLinkUserSpotExecutionMode mode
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
            var pushes = source.GetRequiredService<IZLinkActorClient>();
            await pushes
                .RequestToActor(actorId, new ActorHandoffDrainTests.Join(room.Spot.SpotId))
                .Async<ActorHandoffDrainTests.Ack>();
            await probe.Joined.Task.WaitAsync(Wait);

            await using var client = ZlinkStreamConnectorFactory.Create(
                new()
                {
                    Endpoint = new Uri(
                        target
                            .GetRequiredService<IZLinkFrameworkRuntime>()
                            .GetListenerStatus(ZLinkListenerKind.Stream, "ordered-clients")
                            .Endpoint
                    ),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                    Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                }
            );
            await client.Connect.Async();
            await client.Request(new Bind(actorId)).Async<Done>();

            var framework = target.GetRequiredService<IZLinkFrameworkRuntime>();
            await pushes.SendToActor(actorId, new Push(0)).Async();
            await probe.Entered.Task.WaitAsync(Wait);
            ulong Queued() => framework.Status.Capacity.ApplicationJobQueue.QueuedApplicationJobs;
            var queued = Queued();
            for (var value = 1; value <= Pushes; value++)
                await pushes.SendToActor(actorId, new Push(value)).Async();
            await EventuallyAsync(Queued, queued + Pushes);

            var request = client.Request(new Ask()).Async<Done>().AsTask();
            var mailbox = target
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetOrCreateActorState(actorId)
                ._dispatchMailbox;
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
                .AddEntrySpot<ActorHandoffDrainTests.Entry>()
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
