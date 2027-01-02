using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.UnitTests.SingleProcessContract;

public sealed class SingleProcessContractTests
{
    private static readonly TimeSpan StepTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Single_process_host_supports_connect_join_room_api_call_leave_and_shutdown()
    {
        var probe = new SingleProcessProbe();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options.AddLocationStore(new ZLinkInMemoryLocationStore());

            var objects = options
                .AddRouteMesh("game")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<LobbySpot>();
            objects.AddActorFactory<PlayerActor, PlayerActorFactory>(
                "player",
                factory => factory.DisableRelocation()
            );
            objects.AddSpotFactory<RoomSpot>(
                "room",
                factory =>
                    factory.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide).DisableRelocation()
            );

            options
                .AddClientServerChannel("api")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .AddRequestHandler<ProfileApiHandler, ProfileApiRequest, ProfileApiReply>();
            options.AddClientServerChannel("api").Client();

            options
                .AddStreamNode("players")
                .Bind("ws://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<PlayerSession>();
        });

        using var host = builder.Build();
        await host.StartAsync();

        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var clientServerRuntime = host.Services.GetRequiredService<IZLinkClientServerRuntime>();
        await WaitForClientServerReadyAsync(clientServerRuntime, "api", StepTimeout);

        var streamEndpoint = runtime
            .GetListenerStatus(ZLinkListenerKind.Stream, "players")
            .Endpoint;

        await using (
            var client = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = new Uri(streamEndpoint),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                    Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
                }
            )
        )
        {
            var joinedNotice = new TaskCompletionSource<RoomJoinedNotice>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var leftNotice = new TaskCompletionSource<RoomLeftNotice>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var joinedSub = client.On<RoomJoinedNotice>(
                (message, _) =>
                {
                    joinedNotice.TrySetResult(message.Payload);
                    return ValueTask.CompletedTask;
                }
            );
            using var leftSub = client.On<RoomLeftNotice>(
                (message, _) =>
                {
                    leftNotice.TrySetResult(message.Payload);
                    return ValueTask.CompletedTask;
                }
            );

            // 1. Connect
            await client.Connect.Async();
            var connectReply = await client
                .Request(new ConnectRequest("player-1"))
                .Timeout(StepTimeout)
                .Async<ConnectReply>();
            Assert.Equal("player-1", connectReply.PlayerId);

            // 2. Join room
            var joinAccepted = await client
                .Request(new JoinRoomRequest("room-1"))
                .Timeout(StepTimeout)
                .Async<JoinRoomAccepted>();
            Assert.Equal("room-1", joinAccepted.RoomId);

            var joined = await joinedNotice.Task.WaitAsync(StepTimeout);
            Assert.Equal("room-1", joined.RoomId);
            Assert.Equal(1, joined.MemberCount);

            // 3. API call (in-process ClientServer client -> local ClientServer server)
            var profile = await client
                .Request(new FetchProfileRequest("player-1"))
                .Timeout(StepTimeout)
                .Async<FetchProfileReply>();
            Assert.Equal("player-1", profile.PlayerId);
            Assert.Equal("room-1", profile.RoomId);
            Assert.Equal("hello:player-1@room-1", profile.Greeting);

            // 4. Leave room
            var leaveAccepted = await client
                .Request(new LeaveRoomRequest("room-1"))
                .Timeout(StepTimeout)
                .Async<LeaveRoomAccepted>();
            Assert.Equal("room-1", leaveAccepted.RoomId);

            var left = await leftNotice.Task.WaitAsync(StepTimeout);
            Assert.Equal("room-1", left.RoomId);
            Assert.Equal(0, await probe.RoomLeftMemberCount.Task.WaitAsync(StepTimeout));
        }

        await probe.ActorDisconnected.Task.WaitAsync(StepTimeout);
        await probe.SessionDisconnected.Task.WaitAsync(StepTimeout);

        // 5. Shutdown
        var termination = await runtime.ShutdownAsync(StepTimeout);
        Assert.Equal(
            new ZLinkFrameworkTerminationResult(
                ZLinkFrameworkTerminationOutcome.Stopped,
                ZLinkFrameworkTerminationReason.None
            ),
            termination
        );
    }

    private static async Task WaitForClientServerReadyAsync(
        IZLinkClientServerRuntime runtime,
        string channelName,
        TimeSpan timeout
    )
    {
        if (runtime.GetStatus(channelName).IsReady)
            return;

        using var cts = new CancellationTokenSource(timeout);
        await foreach (var observed in runtime.ObserveAsync(channelName, cts.Token))
        {
            if (observed.Status.IsReady)
                return;
        }

        throw new TimeoutException($"ClientServer channel '{channelName}' did not become ready.");
    }

    public sealed class SingleProcessProbe
    {
        public TaskCompletionSource<int> RoomLeftMemberCount { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ActorDisconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource SessionDisconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed record ConnectRequest(string PlayerId);

    public sealed record ConnectReply(string PlayerId);

    public sealed record JoinRoomRequest(string RoomId);

    public sealed record JoinRoomAccepted(string RoomId);

    public sealed record RoomJoinedNotice(string RoomId, int MemberCount);

    public sealed record FetchProfileRequest(string PlayerId);

    public sealed record FetchProfileReply(string PlayerId, string RoomId, string Greeting);

    public sealed record ProfileApiRequest(string PlayerId, string RoomId);

    public sealed record ProfileApiReply(string PlayerId, string RoomId, string Greeting);

    public sealed record LeaveRoomRequest(string RoomId);

    public sealed record LeaveRoomAccepted(string RoomId);

    public sealed record RoomLeftNotice(string RoomId);

    public sealed class ProfileApiHandler : IZLinkRequestHandler<ProfileApiRequest, ProfileApiReply>
    {
        public ValueTask<ProfileApiReply> HandleAsync(
            ProfileApiRequest request,
            IZLinkMessageContext context,
            CancellationToken ct
        ) =>
            ValueTask.FromResult(
                new ProfileApiReply(
                    request.PlayerId,
                    request.RoomId,
                    $"hello:{request.PlayerId}@{request.RoomId}"
                )
            );
    }

    public sealed class PlayerActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;

        public string? ActiveRoomId { get; set; }

        public ValueTask OnActivatedAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public ValueTask OnDeactivatingAsync(CancellationToken ct) => ValueTask.CompletedTask;
    }

    public sealed class PlayerActorFactory : IZLinkActorFactory<PlayerActor>
    {
        public ValueTask<PlayerActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct
        ) => ValueTask.FromResult(new PlayerActor(context));
    }

    public sealed class PlayerSession(
        IZLinkSessionContext context,
        IZLinkActorManager actors,
        SingleProcessProbe probe
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public void Configure(IZLinkSessionHandlerRegistry handlers) { }

        public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage message,
            CancellationToken ct
        )
        {
            if (dispatch.PacketName == nameof(ConnectRequest))
            {
                var req = message.Decode<ConnectRequest>();
                var created = await actors
                    .GetOrCreate(req.PlayerId, "player")
                    .InMesh("game")
                    .Async(ct);
                var actorRef = created switch
                {
                    ZLinkActorCreateResult.Created c => c.Actor,
                    ZLinkActorCreateResult.Existing e => e.Actor,
                    _ => throw new InvalidOperationException("PlayerActor creation failed"),
                };
                await Context.Actors.BindAsync(actorRef, ct);
                await Context.Client.Reply(new ConnectReply(req.PlayerId)).Async();
                return;
            }

            await Context.Actors.Bound.Single().RelayAsync(message);
        }

        public ValueTask OnDisconnectedAsync(CancellationToken ct)
        {
            probe.SessionDisconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class LobbySpot(IZLinkEntrySpotContext context, SingleProcessProbe probe)
        : IZLinkEntrySpot<PlayerActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<JoinRoomHandler, PlayerActor>();
        }

        public async ValueTask OnJoinedActorAsync(PlayerActor actor, CancellationToken ct)
        {
            if (actor.ActiveRoomId is { } roomId)
            {
                actor.ActiveRoomId = null;
                await actor.Context.BoundSession.Send(new RoomLeftNotice(roomId)).Async();
            }
        }

        public ValueTask OnDisconnectActorAsync(PlayerActor actor, CancellationToken ct)
        {
            probe.ActorDisconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(PlayerActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class JoinRoomHandler(IZLinkSpotManager spots)
        : IZLinkEntrySpotActorRequestHandler<
            LobbySpot,
            PlayerActor,
            JoinRoomRequest,
            JoinRoomAccepted
        >
    {
        public async ValueTask<JoinRoomAccepted> HandleAsync(
            LobbySpot spot,
            PlayerActor actor,
            IZLinkMessageContext context,
            JoinRoomRequest request,
            CancellationToken ct
        )
        {
            await spots.GetOrCreate(request.RoomId, "room").InMesh("game").Async(ct);
            actor.Context.JoinSpot(request.RoomId).Defer();
            return new JoinRoomAccepted(request.RoomId);
        }
    }

    public sealed class RoomSpot(IZLinkSpotContext context, SingleProcessProbe probe)
        : IZLinkSpot<PlayerActor>
    {
        private readonly HashSet<string> _members = new(StringComparer.Ordinal);

        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<FetchProfileHandler, PlayerActor>();
            Context.Handlers.AddActorPacket<LeaveRoomHandler, PlayerActor>();
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public async ValueTask OnJoinedActorAsync(PlayerActor actor, CancellationToken ct)
        {
            _members.Add(actor.Context.ActorId);
            actor.ActiveRoomId = Context.SpotId;
            await actor
                .Context.BoundSession.Send(new RoomJoinedNotice(Context.SpotId, _members.Count))
                .Async();
        }

        public ValueTask OnDisconnectActorAsync(PlayerActor actor, CancellationToken ct)
        {
            _members.Remove(actor.Context.ActorId);
            probe.ActorDisconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(PlayerActor actor, CancellationToken ct)
        {
            _members.Remove(actor.Context.ActorId);
            probe.RoomLeftMemberCount.TrySetResult(_members.Count);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class FetchProfileHandler(IZLinkRouteClient routeClient)
        : IZLinkSpotActorRequestHandler<
            RoomSpot,
            PlayerActor,
            FetchProfileRequest,
            FetchProfileReply
        >
    {
        public async ValueTask<FetchProfileReply> HandleAsync(
            RoomSpot spot,
            PlayerActor actor,
            IZLinkMessageContext context,
            FetchProfileRequest request,
            CancellationToken ct
        )
        {
            var reply = await routeClient
                .RequestToChannel(
                    "api",
                    new ProfileApiRequest(request.PlayerId, spot.Context.SpotId)
                )
                .Timeout(StepTimeout)
                .Async<ProfileApiReply>(ct);
            return new FetchProfileReply(reply.PlayerId, reply.RoomId, reply.Greeting);
        }
    }

    public sealed class LeaveRoomHandler
        : IZLinkSpotActorRequestHandler<RoomSpot, PlayerActor, LeaveRoomRequest, LeaveRoomAccepted>
    {
        public ValueTask<LeaveRoomAccepted> HandleAsync(
            RoomSpot spot,
            PlayerActor actor,
            IZLinkMessageContext context,
            LeaveRoomRequest request,
            CancellationToken ct
        )
        {
            actor.Context.JoinEntrySpot().Defer();
            return ValueTask.FromResult(new LeaveRoomAccepted(request.RoomId));
        }
    }
}
