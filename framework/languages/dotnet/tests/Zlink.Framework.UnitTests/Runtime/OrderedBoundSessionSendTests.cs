using System.Buffers.Binary;
using System.Diagnostics;
using System.Threading.Channels;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.BoundSessionDisconnect;

public sealed class OrderedBoundSessionSendTests
{
    [Fact]
    public async Task Remote_bound_sends_keep_session_order_across_node_claims()
    {
        var locations = new ZLinkInMemoryProviderLocationStore();
        var probe = new OrderedSendProbe();
        var traceDirectory = Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY");
        using var flow = traceDirectory is null
            ? null
            : new TestHostMessageFlowListener(
                Path.Combine(traceDirectory, "ordered-bound-send.flow")
            );
        using var owner = BuildOwner(locations, probe);
        await owner.StartAsync();
        using var gateway = await BoundSessionDisconnectTests.StartGatewayAsync(owner, locations);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        var runtime = owner.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        try
        {
            var actorId = $"ordered-send:{Guid.NewGuid()}";
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await owner
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(actorId, "actor")
                    .InMesh("disconnect")
                    .Async(token)
            );
            var endpoint = gateway
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                .Endpoint;
            await using var client = ZlinkStreamConnectorFactory.Create(
                new() { Endpoint = new(endpoint), DispatchMode = ZlinkStreamDispatchMode.Immediate }
            );
            await client.Connect.Async().AsTask().WaitAsync(token);
            await client.Request(new DLogin(actorId)).Async<Pong>().AsTask().WaitAsync(token);
            var actor = Assert.IsAssignableFrom<IZlinkStreamActor>(client.Actor(actorId));
            await actor.Send(new OrderedSend(1)).Async();
            await probe.FirstStarted.Task.WaitAsync(token);
            await actor.Send(new OrderedSend(2)).Async();
            while (
                !runtime.TryGetActorBoundSessionForOutbound(actorId, out var accepted)
                || accepted.AcceptedHighWater < 2
            )
                await Task.Delay(1, token);

            Assert.False(probe.Handled.Reader.TryRead(out _));
            probe.ReleaseFirst.TrySetResult();

            Assert.Equal(1, await probe.Handled.Reader.ReadAsync(token));
            Assert.Equal(2, await probe.Handled.Reader.ReadAsync(token));

            Assert.True(runtime.TryGetActorBoundSessionForOutbound(actorId, out var binding));
            Assert.Equal(2UL, binding.AcceptedHighWater);
            var gatewayRuntime = gateway.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var source = gatewayRuntime.GetMeshNodeRuntime("disconnect").LocalRequestSource;
            var staleHeader = ZLinkStreamProtocolDefaults.EncodeHeader(
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Send,
                    ZlinkStreamCodec.Json,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    nameof(OrderedSend),
                    ZlinkStreamMetadata.Empty
                )
            );
            await gatewayRuntime.RelayRemoteActorFrameAsync(
                created.Actor.MeshName,
                created.Actor.ToBackend(),
                binding.TargetNodeGeneration,
                binding.AuthorityOwnerGeneration,
                binding.OwnerLeaseGeneration,
                source.NodeRid,
                binding.SessionRid,
                new ZLinkBackendActorRouteContext(
                    new MeshOperationId(1, 1),
                    0,
                    binding.TargetNodeGeneration,
                    binding.AuthorityOwnerGeneration,
                    binding.OwnerLeaseGeneration,
                    0,
                    0,
                    IsBoundSessionRoute: true
                ),
                source.NodeGeneration,
                source,
                ZLinkActorBoundSessionHandoffMetadata.Encode(
                    new ZLinkActorBoundSessionHandoffFence(
                        actorId,
                        binding.ObjectGeneration,
                        binding.SessionRid,
                        binding.BindingToken,
                        binding.BindingGeneration,
                        SessionSequence: 1
                    )
                ),
                staleHeader.ToArray(),
                ZLinkEnvelopeCodec.EncodeJsonBytes(new OrderedSend(99), typeof(OrderedSend)),
                token
            );
            // This send follows the stale relay on the same connection and Actor tail.
            await actor.Send(new OrderedSend(3)).Async();
            Assert.Equal(3, await probe.Handled.Reader.ReadAsync(token));
            var terminal = await actor
                .Request(new OrderedRequest(4))
                .Async<OrderedReply>()
                .AsTask()
                .WaitAsync(token);
            Assert.Equal(4, terminal.Number);
        }
        finally
        {
            probe.ReleaseFirst.TrySetResult();
            await gateway.StopAsync();
            await owner.StopAsync();
        }
    }

    [Theory]
    [InlineData("authority")]
    [InlineData("lease")]
    [InlineData("initial-node")]
    [InlineData("hop")]
    public async Task ActorRequest_RejectsInvalidRouteFence(string mismatch)
    {
        await WithActorRouteAsync(
            async (target, source, actor, route, token) =>
            {
                var operationId = source.AllocateOperationId();
                using var header = RequestHeader();
                using var payload = Message.From("{}");
                var parts = new[] { header, payload };
                var wire = CreateRequest(actor, route, operationId, parts, tail: null);
                var fence = wire.ActorRequest.TargetActor;
                switch (mismatch)
                {
                    case "authority":
                        fence.ExpectedAuthorityOwnerGeneration++;
                        break;
                    case "lease":
                        fence.ExpectedOwnerLeaseGeneration++;
                        break;
                    case "initial-node":
                        wire.ActorRequest.MessageFollowHopCount = 0;
                        fence.TargetNodeGeneration ^= 1UL << 63;
                        break;
                    case "hop":
                        wire.ActorRequest.MessageFollowHopCount = 9;
                        break;
                }

                var reply = new TaskCompletionSource<Exception?>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                await source.SubmitActorPacketAsync(
                    target.RoutingId,
                    route.TargetNodeGeneration,
                    wire,
                    parts,
                    operationId.Low,
                    TimeSpan.FromSeconds(2),
                    (_, error) =>
                    {
                        reply.TrySetResult(error);
                        return ValueTask.CompletedTask;
                    },
                    token
                );
                var failure = Assert.IsType<ZLinkRequestTerminalException>(
                    await reply.Task.WaitAsync(token)
                );
                Assert.Equal(
                    mismatch == "hop" ? RequestResult.ProtocolError : RequestResult.Conflict,
                    failure.Result
                );
            }
        );
    }

    [Fact]
    public async Task ActorRequest_RejectsStalePeerLifecycleAndWrongBoundSessionRid()
    {
        await WithActorRouteAsync(
            async (target, source, actor, route, token) =>
            {
                var failureFlow = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                using var listener = new ActivityListener
                {
                    ShouldListenTo = static activitySource =>
                        activitySource.Name == "Zlink.Framework",
                    Sample = static (ref ActivityCreationOptions<ActivityContext> _) =>
                        ActivitySamplingResult.AllData,
                    ActivityStopped = activity =>
                    {
                        if (
                            activity.OperationName == "zlink.dispatch_error"
                            && Equals(activity.GetTagItem("actor_id"), actor.ActorId)
                            && Equals(activity.GetTagItem("reason"), "stale_target")
                            && activity.GetTagItem("error_message") is string message
                            && message.Contains(
                                "session relay authority identity is stale",
                                StringComparison.Ordinal
                            )
                        )
                            failureFlow.TrySetResult();
                    },
                };
                ActivitySource.AddActivityListener(listener);

                var operationId = source.AllocateOperationId();
                using var header = RequestHeader();
                using var body = Message.From("{}");
                var parts = new[] { header, body };
                var wire = CreateRequest(
                    actor,
                    route,
                    operationId,
                    parts,
                    new()
                    {
                        SourceSessionRid = ByteString.CopyFromUtf8("wrong-session"),
                        SourceBindingGeneration = 1,
                        SourceSessionSequence = 1,
                    }
                );
                wire.ActorRequest.MessageFollowHopCount = 0;
                var stalePeer = await Assert.ThrowsAsync<ZlinkSubmitException>(() =>
                    source
                        .SubmitActorPacketAsync(
                            target.RoutingId,
                            route.TargetNodeGeneration ^ 1UL << 63,
                            wire,
                            parts,
                            operationId.Low,
                            TimeSpan.FromSeconds(2),
                            null,
                            token
                        )
                        .AsTask()
                );
                Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, stalePeer.Result);

                var reply = new TaskCompletionSource<byte[]?>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                await source.SubmitActorPacketAsync(
                    target.RoutingId,
                    route.TargetNodeGeneration,
                    wire,
                    parts,
                    operationId.Low,
                    TimeSpan.FromSeconds(2),
                    (frame, error) =>
                    {
                        if (error is null)
                            reply.TrySetResult(frame);
                        else
                            reply.TrySetException(error);
                        return ValueTask.CompletedTask;
                    },
                    token
                );
                var frame = Assert.IsType<byte[]>(await reply.Task.WaitAsync(token));
                Assert.Equal(
                    ZlinkStreamMessageKind.Error,
                    ZLinkStreamProtocolDefaults
                        .DecodeHeader(
                            frame.AsMemory(6, BinaryPrimitives.ReadUInt16BigEndian(frame))
                        )
                        .Kind
                );
                Assert.Contains("unavailable", System.Text.Encoding.UTF8.GetString(frame));
                await failureFlow.Task.WaitAsync(token);
            }
        );
    }

    private static async Task WithActorRouteAsync(
        Func<
            IZLinkBackendSpotNode,
            IZLinkBackendSpotNode,
            ActorRef,
            ZLinkActorBoundSession,
            CancellationToken,
            Task
        > verify
    )
    {
        var locations = new ZLinkInMemoryProviderLocationStore();
        using var owner = BuildOwner(locations, new OrderedSendProbe());
        await owner.StartAsync();
        using var gateway = await BoundSessionDisconnectTests.StartGatewayAsync(owner, locations);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        try
        {
            var actorId = $"actor-wire:{Guid.NewGuid()}";
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await owner
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(actorId, "actor")
                    .InMesh("disconnect")
                    .Async(token)
            );
            var endpoint = gateway
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                .Endpoint;
            await using var client = ZlinkStreamConnectorFactory.Create(
                new() { Endpoint = new(endpoint), DispatchMode = ZlinkStreamDispatchMode.Immediate }
            );
            await client.Connect.Async().AsTask().WaitAsync(token);
            await client.Request(new DLogin(actorId)).Async<Pong>().AsTask().WaitAsync(token);
            var runtime = owner.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            Assert.True(runtime.TryGetActorBoundSessionForOutbound(actorId, out var route));
            var target = runtime.GetMeshNodeRuntime("disconnect").Node;
            var source = gateway
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime("disconnect")
                .Node;
            await verify(target, source, created.Actor, route, token);
        }
        finally
        {
            await gateway.StopAsync();
            await owner.StopAsync();
        }
    }

    private static Message RequestHeader() =>
        Message.From(
            ZLinkStreamProtocolDefaults.EncodeHeader(
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Request,
                    ZlinkStreamCodec.Json,
                    ZlinkStreamHeaderFlags.HasRequestSeq,
                    new(1),
                    nameof(OrderedSend),
                    ZlinkStreamMetadata.Empty
                )
            )
        );

    private static Pb.ServiceRecord CreateRequest(
        ActorRef actor,
        ZLinkActorBoundSession route,
        MeshOperationId operationId,
        IReadOnlyList<Message> parts,
        Pb.BoundSessionTail? tail
    ) =>
        ZLinkServiceWireCodec.CreateActorRecord(
            true,
            operationId.Low,
            operationId,
            actor,
            route.TargetNodeGeneration,
            route.AuthorityOwnerGeneration,
            route.OwnerLeaseGeneration,
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts),
            1,
            tail
        );

    private static IHost BuildOwner(
        ZLinkInMemoryProviderLocationStore locations,
        OrderedSendProbe probe
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options.AddLocationStore(locations);
            var objects = options
                .AddRouteMesh("disconnect")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<OrderedSendEntry>();
            objects.AddActorFactory<DActor, DFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
        });
        return builder.Build();
    }
}

public sealed record OrderedSend(int Number);

public sealed record OrderedRequest(int Number);

public sealed record OrderedReply(int Number);

public sealed class OrderedSendProbe
{
    internal TaskCompletionSource FirstStarted { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource ReleaseFirst { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal Channel<int> Handled { get; } = Channel.CreateUnbounded<int>();
}

public sealed class OrderedSendEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<DActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<OrderedSendHandler, DActor>();
        Context.Handlers.AddActorPacket<OrderedRequestHandler, DActor>();
    }

    public ValueTask OnJoinedActorAsync(DActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(DActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(DActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class OrderedSendHandler(OrderedSendProbe probe)
    : IZLinkEntrySpotActorSendHandler<OrderedSendEntry, DActor, OrderedSend>
{
    public async ValueTask HandleAsync(
        OrderedSendEntry spot,
        DActor actor,
        IZLinkMessageContext context,
        OrderedSend message,
        CancellationToken ct
    )
    {
        if (message.Number == 1)
        {
            probe.FirstStarted.TrySetResult();
            await probe.ReleaseFirst.Task.WaitAsync(ct);
        }
        probe.Handled.Writer.TryWrite(message.Number);
    }
}

public sealed class OrderedRequestHandler
    : IZLinkEntrySpotActorRequestHandler<OrderedSendEntry, DActor, OrderedRequest, OrderedReply>
{
    public ValueTask<OrderedReply> HandleAsync(
        OrderedSendEntry spot,
        DActor actor,
        IZLinkMessageContext context,
        OrderedRequest message,
        CancellationToken ct
    ) => ValueTask.FromResult(new OrderedReply(message.Number));
}
