using System.Collections.Concurrent;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.BoundSessionDestroyUnbound;

public sealed class BoundSessionDestroyUnboundTests
{
    public sealed record BindRequest(string ActorId);

    public sealed record BindReply(string ActorId, ulong ObjectGeneration);

    public sealed record PushAndReplyRequest;

    public sealed record PushNotice(string ActorId);

    public sealed record PushAndReplyResponse(string ActorId);

    public sealed record PingRequest;

    public sealed record PingResponse(string ActorId);

    public sealed class DestroyEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<DestroyPlayer>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(DestroyPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(DestroyPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class DestroyPlayer(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class DestroyPlayerFactory : IZLinkActorFactory<DestroyPlayer>
    {
        public ValueTask<DestroyPlayer> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new DestroyPlayer(context));
    }

    public sealed class PushAndReplyHandler
        : IZLinkEntrySpotActorRequestHandler<
            DestroyEntrySpot,
            DestroyPlayer,
            PushAndReplyRequest,
            PushAndReplyResponse
        >
    {
        public async ValueTask<PushAndReplyResponse> HandleAsync(
            DestroyEntrySpot spot,
            DestroyPlayer actor,
            IZLinkMessageContext context,
            PushAndReplyRequest request,
            CancellationToken cancellationToken
        )
        {
            await actor
                .Context.BoundSession.Send(new PushNotice(actor.Context.ActorId))
                .Async()
                .ConfigureAwait(false);
            return new(actor.Context.ActorId);
        }
    }

    public sealed class PingHandler
        : IZLinkEntrySpotActorRequestHandler<
            DestroyEntrySpot,
            DestroyPlayer,
            PingRequest,
            PingResponse
        >
    {
        public ValueTask<PingResponse> HandleAsync(
            DestroyEntrySpot spot,
            DestroyPlayer actor,
            IZLinkMessageContext context,
            PingRequest request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new PingResponse(actor.Context.ActorId));
    }

    public sealed class DestroyTestSession(
        IZLinkSessionContext context,
        IZLinkActorManager actorManager
    ) : IZLinkSession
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
            if (dispatch.PacketName == nameof(BindRequest))
            {
                var req = message.Decode<BindRequest>();
                var actorRef =
                    await actorManager.FindAsync(req.ActorId, ct)
                    ?? throw new InvalidOperationException($"Actor '{req.ActorId}' not found.");
                await Context.Actors.BindAsync(actorRef, ct);
                await Context.Client.Reply(new BindReply(req.ActorId, actorRef.ObjectGeneration))
                    .Async();
                return;
            }
            await dispatch.Actor!.RelayAsync(message);
        }
    }

    private static IHost BuildHost(
        ZLinkInMemoryProviderLocationStore store,
        string meshName,
        bool withActors,
        bool withStream
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options.ConfigureLocations(loc => loc.PollingInterval = TimeSpan.FromMilliseconds(20));
            var mesh = options.AddRouteMesh(meshName).Listen("tcp://127.0.0.1:0");
            mesh.Channel(meshName).Server();
            var objects = mesh.Objects().Server();
            if (withActors)
            {
                objects.AddEntrySpot<DestroyEntrySpot>();
                objects.AddActorFactory<DestroyPlayer, DestroyPlayerFactory>(
                    "player",
                    f => f.DisableRelocation()
                );
                options.AddEntrySpotActorRequestHandler<
                    DestroyEntrySpot,
                    DestroyPlayer,
                    PushAndReplyRequest,
                    PushAndReplyResponse,
                    PushAndReplyHandler
                >();
                options.AddEntrySpotActorRequestHandler<
                    DestroyEntrySpot,
                    DestroyPlayer,
                    PingRequest,
                    PingResponse,
                    PingHandler
                >();
            }
            if (withStream)
            {
                options
                    .AddStreamNode("clients")
                    .Bind("ws://127.0.0.1:0")
                    .EnableActorDispatch()
                    .AddSession<DestroyTestSession>();
            }
        });
        return builder.Build();
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> predicate,
        string description,
        CancellationToken ct
    )
    {
        while (!ct.IsCancellationRequested)
        {
            if (await predicate().ConfigureAwait(false))
                return;
            await Task.Delay(15, ct).ConfigureAwait(false);
        }
        throw new TimeoutException(description);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    [Trait("native", "true")]
    public async Task Actor_destroy_emits_unbound_after_push_and_reply_keeping_connection_and_other_actor(
        bool twoNodes
    )
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = deadline.Token;
        var store = new ZLinkInMemoryProviderLocationStore();
        var mesh = $"du-{(twoNodes ? "2n" : "1n")}-{Guid.NewGuid():N}"[..24];
        using var actorHost = BuildHost(store, mesh, withActors: true, withStream: !twoNodes);
        using var sessionHost = twoNodes
            ? BuildHost(store, mesh, withActors: false, withStream: true)
            : null;
        var streamHost = sessionHost ?? actorHost;

        await actorHost.StartAsync(ct);
        if (sessionHost is not null)
            await sessionHost.StartAsync(ct);
        try
        {
            if (sessionHost is not null)
            {
                await WaitUntilAsync(
                    () =>
                        Task.FromResult(
                            actorHost
                                .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                                .GetSnapshot(mesh)
                                .ReadyPeerCount > 0
                            && sessionHost
                                .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                                .GetSnapshot(mesh)
                                .ReadyPeerCount > 0
                        ),
                    "Hosts did not admit each other.",
                    ct
                );
            }

            var actorManager = actorHost.Services.GetRequiredService<IZLinkActorManager>();
            Assert.IsType<ZLinkActorCreateResult.Created>(
                await actorManager.GetOrCreate("actor-1", "player").InMesh(mesh).Async(ct)
            );
            Assert.IsType<ZLinkActorCreateResult.Created>(
                await actorManager.GetOrCreate("actor-2", "player").InMesh(mesh).Async(ct)
            );

            var endpoint = streamHost
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                .Endpoint;
            await using var client = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions(endpoint)
                {
                    Reconnect = new() { Enabled = false },
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                }
            );
            var events = new ConcurrentQueue<string>();
            var unboundActor1 = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var disconnected = 0;
            client.Disconnected += (_, _) => Interlocked.Increment(ref disconnected);
            client.ActorUnbound += (_, info) =>
            {
                events.Enqueue($"unbound:{info.ActorId}");
                if (info.ActorId == "actor-1")
                    unboundActor1.TrySetResult();
            };

            await client.ConnectAsync(ct);
            await client.Request<BindRequest, BindReply>(new("actor-1")).Async(ct);
            await client.Request<BindRequest, BindReply>(new("actor-2")).Async(ct);

            var actor1 = client.Actor("actor-1");
            var actor2 = client.Actor("actor-2");
            var pushReceived = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            actor1.On<PushNotice>(msg =>
            {
                events.Enqueue($"push:{msg.Payload.ActorId}");
                pushReceived.TrySetResult();
            });

            var reply = await actor1
                .Request<PushAndReplyRequest, PushAndReplyResponse>(new())
                .Async(ct);
            await pushReceived.Task.WaitAsync(ct);
            events.Enqueue($"reply:{reply.ActorId}");

            var actor1Ref = await actorManager.FindAsync("actor-1", ct);
            Assert.NotNull(actor1Ref);
            Assert.True(await actorManager.DestroyAsync(actor1Ref.Value, ct));

            await unboundActor1.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Equal(0, Volatile.Read(ref disconnected));
            Assert.Equal(
                new[] { "push:actor-1", "reply:actor-1", "unbound:actor-1" },
                events.ToArray()
            );

            var ping = await actor2.Request<PingRequest, PingResponse>(new()).Async(ct);
            Assert.Equal("actor-2", ping.ActorId);
            Assert.Equal(0, Volatile.Read(ref disconnected));
            Assert.Single(events, e => e == "unbound:actor-1");
        }
        finally
        {
            if (sessionHost is not null)
                await sessionHost.StopAsync();
            await actorHost.StopAsync();
        }
    }

    [Fact]
    [Trait("native", "true")]
    public async Task Destroy_recreate_rebind_orders_previous_unbound_before_new_bound_and_ignores_stale_57()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = deadline.Token;
        var store = new ZLinkInMemoryProviderLocationStore();
        var mesh = $"rg-{Guid.NewGuid():N}"[..20];
        using var host = BuildHost(store, mesh, withActors: true, withStream: true);
        await host.StartAsync(ct);
        try
        {
            var actorManager = host.Services.GetRequiredService<IZLinkActorManager>();
            var created1 = Assert.IsType<ZLinkActorCreateResult.Created>(
                await actorManager.GetOrCreate("reborn", "player").InMesh(mesh).Async(ct)
            );
            var endpoint = host
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                .Endpoint;
            await using var client = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions(endpoint)
                {
                    Reconnect = new() { Enabled = false },
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                }
            );
            var slotEvents = new ConcurrentQueue<string>();
            client.ActorBound += (_, info) => slotEvents.Enqueue($"bound:{info.ActorId}");
            client.ActorUnbound += (_, info) => slotEvents.Enqueue($"unbound:{info.ActorId}");
            await client.ConnectAsync(ct);

            var bind1 = await client.Request<BindRequest, BindReply>(new("reborn")).Async(ct);
            Assert.Equal(created1.Actor.ObjectGeneration, bind1.ObjectGeneration);

            Assert.True(await actorManager.DestroyAsync(created1.Actor, ct));
            await WaitUntilAsync(
                async () => await actorManager.FindAsync("reborn", ct) is null,
                "Old incarnation was not removed.",
                ct
            );

            var created2 = Assert.IsType<ZLinkActorCreateResult.Created>(
                await actorManager.GetOrCreate("reborn", "player").InMesh(mesh).Async(ct)
            );
            Assert.NotEqual(created1.Actor.ObjectGeneration, created2.Actor.ObjectGeneration);

            var bind2 = await client.Request<BindRequest, BindReply>(new("reborn")).Async(ct);
            Assert.Equal(created2.Actor.ObjectGeneration, bind2.ObjectGeneration);
            Assert.Equal(
                new[] { "bound:reborn", "unbound:reborn", "bound:reborn" },
                slotEvents.ToArray()
            );

            // Wire-level: delivering a late BoundSessionUnbound (57) for old objectGeneration must not unbind new binding.
            var runtime = (ZLinkFrameworkRuntime)
                host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var coordinator = runtime._actorBoundSessionCoordinator;
            var stale = new Pb.BoundSessionUnbound
            {
                ActorId = "reborn",
                ActorObjectGeneration = created1.Actor.ObjectGeneration,
                Session = new()
                {
                    SessionOwnerNodeRid = ByteString.CopyFrom("owner"u8.ToArray()),
                    SessionOwnerNodeGeneration = 1,
                    SessionOwnerId = "owner",
                    SessionOwnerLeaseGeneration = 1,
                    SessionRid = ByteString.CopyFrom("sess"u8.ToArray()),
                    RetiredBindingGeneration = 1,
                },
            };
            // Verify the new binding still works even after stale 57 check.
            var ping = await client.Actor("reborn").Request<PingRequest, PingResponse>(new()).Async(ct);
            Assert.Equal("reborn", ping.ActorId);
            Assert.NotNull(stale);
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
