using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class HostRelocationSealStageTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SessionActorBinding_5_local_owner_after_relocation(bool userSpotMember)
    {
        using var flowListener = Environment.GetEnvironmentVariable("ZLINK_DIAG_DIR")
            is { } diagnosticsDirectory
            ? new TestHostMessageFlowListener(
                Path.Combine(diagnosticsDirectory, "local-session-owner.flow")
            )
            : null;
        var trace = new RelocationBehaviorTrace
        {
            ConfigureEntry = context =>
                context.Handlers.AddActorPacket<SessionOrderedReplyHandler, BehaviorActor>(
                    nameof(BoundSessionOrderedWork)
                ),
            ConfigureTarget = context =>
                context.Handlers.AddActorPacket<TargetSessionOrderedReplyHandler, BehaviorActor>(
                    nameof(BoundSessionOrderedWork)
                ),
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var handler = new SealStageHandler();
        var store = new ZLinkInMemoryProviderLocationStore();
        var actorId = $"local-session-owner-{Guid.NewGuid():N}";
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: true,
            relocateSpots: true
        );
        if (userSpotMember)
            _ = await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("zone-local-session", RelocationBehaviorHost.SpotType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Async();
        _ = await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        if (userSpotMember)
        {
            _ = await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin("zone-local-session"))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<BehaviorAck>();
            await trace.WaitAsync("publicJoinCompleted");
        }
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            relocateSpots: true,
            streamHandler: handler
        );
        source.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
            ZLinkDiagnosticsLevel.Normal
        );
        target.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
            ZLinkDiagnosticsLevel.Normal
        );
        using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await Task.WhenAll(
            WaitForReadyPeersAsync(source.Services, 1, ready.Token),
            WaitForReadyPeersAsync(target.Services, 1, ready.Token)
        );
        var receiveOrder = new ConcurrentQueue<ZlinkStreamMessageKind>();
        await using var connector = CreateBoundMemberConnector(target.Services, receiveOrder);
        await connector.Connect.Async();
        var bindPayload = ZLinkStreamPacketPayloadCodec.Encode(
            new SealStageBind(actorId),
            typeof(SealStageBind),
            target.Runtime.Registration.Codecs
        );
        await connector.Send(bindPayload).PacketName(nameof(SealStageBind)).Async();
        await handler.Bound.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var moving = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(15),
                }
            )
            .AsTask();
        var moved = await moving.WaitAsync(TimeSpan.FromSeconds(20));
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, moved.Outcome);
        Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
        Assert.True(targetState.TryGetBoundSession(out var binding));
        Assert.Equal(target.LocalNodeRid, binding.SessionNodeRid);
        Assert.True(
            await target
                .Runtime.WaitForSessionActorRouteAvailableAsync(
                    actorId,
                    binding.BindingToken,
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        );

        var received = new ConcurrentQueue<string>();
        var pushReceived = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var subscription = connector.On(
            nameof(BehaviorAck),
            (notice, _) =>
            {
                var payload = ZLinkFrameworkJsonPayloadCodec.Deserialize<BehaviorAck>(
                    notice.Payload.Payload.Span
                );
                received.Enqueue(payload!.Marker);
                if (payload.Marker == "push")
                    pushReceived.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        var request = StartRequest();
        var first = await Task.WhenAny(pushReceived.Task, request);
        if (first == request)
            await request;
        Assert.Same(pushReceived.Task, first);
        await pushReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var terminal = await request.WaitAsync(TimeSpan.FromSeconds(5));
        var reply = ZLinkFrameworkJsonPayloadCodec.Deserialize<BehaviorAck>(terminal.Payload.Span);
        Assert.Equal("reply", reply!.Marker);
        Assert.Equal(new[] { "push" }, received.ToArray());
        Assert.Equal(
            new[] { ZlinkStreamMessageKind.Send, ZlinkStreamMessageKind.Response },
            receiveOrder.ToArray()
        );
        Assert.Equal(new[] { "direct" }, trace.DeliveredMarkers);
        Task<ZlinkStreamEncodedPayload> StartRequest()
        {
            var payload = ZLinkStreamPacketPayloadCodec.Encode(
                new BoundSessionOrderedWork("direct"),
                typeof(BoundSessionOrderedWork),
                target.Runtime.Registration.Codecs
            );
            return connector
                .Request(payload)
                .PacketName(nameof(BoundSessionOrderedWork))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
                .AsTask();
        }
    }

    [Fact]
    public async Task SessionActorBinding_5_local_owner_holds_request_until_target_admission_opens()
    {
        var holdTargetInitialization = false;
        var targetInitStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTargetInit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var trace = new RelocationBehaviorTrace
        {
            ConfigureEntry = context =>
                context.Handlers.AddActorPacket<SessionOrderedReplyHandler, BehaviorActor>(
                    nameof(BoundSessionOrderedWork)
                ),
            ConfigureTarget = context =>
                context.Handlers.AddActorPacket<TargetSessionOrderedReplyHandler, BehaviorActor>(
                    nameof(BoundSessionOrderedWork)
                ),
            InitializeTarget = async (_, cancellationToken) =>
            {
                if (!Volatile.Read(ref holdTargetInitialization))
                    return;
                targetInitStarted.TrySetResult();
                await releaseTargetInit.Task.WaitAsync(cancellationToken);
            },
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var handler = new SealStageHandler();
        var spotId = "zone-local-session-held";
        var store = new ZLinkInMemoryProviderLocationStore();
        var actorId = $"local-session-owner-held-{Guid.NewGuid():N}";
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: true,
            relocateSpots: true
        );
        _ = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        _ = await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async<BehaviorAck>();
        await trace.WaitAsync("publicJoinCompleted");

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            relocateSpots: true,
            streamHandler: handler
        );
        using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await Task.WhenAll(
            WaitForReadyPeersAsync(source.Services, 1, ready.Token),
            WaitForReadyPeersAsync(target.Services, 1, ready.Token)
        );
        var receiveOrder = new ConcurrentQueue<ZlinkStreamMessageKind>();
        await using var connector = CreateBoundMemberConnector(target.Services, receiveOrder);
        await connector.Connect.Async();
        var bindPayload = ZLinkStreamPacketPayloadCodec.Encode(
            new SealStageBind(actorId),
            typeof(SealStageBind),
            target.Runtime.Registration.Codecs
        );
        await connector.Send(bindPayload).PacketName(nameof(SealStageBind)).Async();
        await handler.Bound.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Volatile.Write(ref holdTargetInitialization, true);
        var moving = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(15),
                }
            )
            .AsTask();
        try
        {
            await targetInitStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
            Assert.True(targetState.TryGetBoundSession(out var binding));
            Assert.Equal(target.LocalNodeRid, binding.SessionNodeRid);
            Assert.True(
                await target
                    .Runtime.WaitForSessionActorRouteAvailableAsync(
                        actorId,
                        binding.BindingToken,
                        CancellationToken.None
                    )
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5))
            );

            var received = new ConcurrentQueue<string>();
            var pushReceived = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var subscription = connector.On(
                nameof(BehaviorAck),
                (notice, _) =>
                {
                    var payload = ZLinkFrameworkJsonPayloadCodec.Deserialize<BehaviorAck>(
                        notice.Payload.Payload.Span
                    );
                    received.Enqueue(payload!.Marker);
                    if (payload.Marker == "push")
                        pushReceived.TrySetResult();
                    return ValueTask.CompletedTask;
                }
            );
            var payload = ZLinkStreamPacketPayloadCodec.Encode(
                new BoundSessionOrderedWork("direct"),
                typeof(BoundSessionOrderedWork),
                target.Runtime.Registration.Codecs
            );
            var request = connector
                .Request(payload)
                .PacketName(nameof(BoundSessionOrderedWork))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
                .AsTask();

            var settledEarly = await Task.WhenAny(request, Task.Delay(200));
            if (settledEarly == request)
                await request;
            Assert.NotSame(request, settledEarly);

            releaseTargetInit.TrySetResult();
            var moved = await moving.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, moved.Outcome);

            var first = await Task.WhenAny(pushReceived.Task, request);
            if (first == request)
                await request;
            Assert.Same(pushReceived.Task, first);
            await pushReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var terminal = await request.WaitAsync(TimeSpan.FromSeconds(5));
            var reply = ZLinkFrameworkJsonPayloadCodec.Deserialize<BehaviorAck>(
                terminal.Payload.Span
            );
            Assert.Equal("reply", reply!.Marker);
            Assert.Equal(new[] { "push" }, received.ToArray());
            Assert.Equal(
                new[] { ZlinkStreamMessageKind.Send, ZlinkStreamMessageKind.Response },
                receiveOrder.ToArray()
            );
            Assert.Equal(new[] { "direct" }, trace.DeliveredMarkers);
        }
        finally
        {
            releaseTargetInit.TrySetResult();
            await ((Task)moving).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }
}

internal sealed record BoundSessionOrderedWork(string Marker);

internal sealed class SessionOrderedReplyHandler(RelocationBehaviorTrace trace, BehaviorNode node)
    : IZLinkEntrySpotActorRequestHandler<
        BehaviorEntrySpot,
        BehaviorActor,
        BoundSessionOrderedWork,
        BehaviorAck
    >
{
    public async ValueTask<BehaviorAck> HandleAsync(
        BehaviorEntrySpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        BoundSessionOrderedWork request,
        CancellationToken cancellationToken
    )
    {
        trace.RecordDelivery(request.Marker, node.Name);
        await actor.Context.BoundSession.Send(new BehaviorAck("push")).Async();
        return new BehaviorAck("reply");
    }
}

internal sealed class TargetSessionOrderedReplyHandler(
    RelocationBehaviorTrace trace,
    BehaviorNode node
)
    : IZLinkSpotActorRequestHandler<
        BehaviorTargetSpot,
        BehaviorActor,
        BoundSessionOrderedWork,
        BehaviorAck
    >
{
    public async ValueTask<BehaviorAck> HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        BoundSessionOrderedWork request,
        CancellationToken cancellationToken
    )
    {
        trace.RecordDelivery(request.Marker, node.Name);
        await actor.Context.BoundSession.Send(new BehaviorAck("push")).Async();
        return new BehaviorAck("reply");
    }
}
