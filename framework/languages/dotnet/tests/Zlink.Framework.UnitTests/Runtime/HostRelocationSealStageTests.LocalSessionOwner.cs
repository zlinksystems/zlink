using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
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
        // Host relocation confirms authority before the target necessarily publishes its binding.
        await WaitUntilAsync(() => targetState.TryGetBoundSession(out _));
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

    [Fact]
    public async Task SessionActorBinding_5_local_owner_preserves_fifo_order_across_held_and_post_open_requests()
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
        var spotId = "zone-local-session-fifo";
        var store = new ZLinkInMemoryProviderLocationStore();
        var actorId = $"local-session-owner-fifo-{Guid.NewGuid():N}";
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

            Task<ZlinkStreamEncodedPayload> SendMarker(string marker)
            {
                var payload = ZLinkStreamPacketPayloadCodec.Encode(
                    new BoundSessionOrderedWork(marker),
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

            var firstRequest = SendMarker("prefix");
            var secondRequest = SendMarker("temporary");
            var early = await Task.WhenAny(firstRequest, secondRequest, Task.Delay(200));
            if (early == firstRequest)
                await firstRequest;
            if (early == secondRequest)
                await secondRequest;
            Assert.NotSame(firstRequest, early);
            Assert.NotSame(secondRequest, early);

            releaseTargetInit.TrySetResult();
            var moved = await moving.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, moved.Outcome);

            var thirdRequest = SendMarker("direct");
            var replies = await Task.WhenAll(firstRequest, secondRequest, thirdRequest)
                .WaitAsync(TimeSpan.FromSeconds(10));
            foreach (var replyFrame in replies)
            {
                var reply = ZLinkFrameworkJsonPayloadCodec.Deserialize<BehaviorAck>(
                    replyFrame.Payload.Span
                );
                Assert.Equal("reply", reply!.Marker);
            }

            Assert.Equal(new[] { "prefix", "temporary", "direct" }, trace.DeliveredMarkers);
            Assert.False(targetState.Handoff.BlocksLocalDispatch);
            Assert.False(targetState.Handoff.MayBlockLocalDispatch);
        }
        finally
        {
            releaseTargetInit.TrySetResult();
            await ((Task)moving).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    [Fact]
    public async Task SessionActorBinding_5_local_owner_executes_when_target_opens_between_refusal_and_capture()
    {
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
        var spotId = "zone-local-session-open-race";
        var store = new ZLinkInMemoryProviderLocationStore();
        var actorId = $"local-session-owner-open-race-{Guid.NewGuid():N}";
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

        var moved = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(15),
                }
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(20));
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, moved.Outcome);
        Assert.True(target.Runtime.TryGetActorState(actorId, out var targetState));
        Assert.True(targetState.TryGetBoundSession(out var binding));
        await targetState
            .Handoff.WaitForTargetReplayCompletionAsync(CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(targetState.Handoff.BlocksLocalDispatch);

        // Simulate a local bound-session frame entering the pipeline right after
        // target admission opened between refusal and capture: it must execute
        // immediately via directReply without leaving any frame buffered.
        var sessionNode = target.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName);
        var actorRef = targetState.NativeActorRef!.Value;
        var replyReceived = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var encoded = ZLinkStreamPacketPayloadCodec.Encode(
            new BoundSessionOrderedWork("direct"),
            typeof(BoundSessionOrderedWork),
            target.Runtime.Registration.Codecs
        );
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            encoded.Codec,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(901),
            nameof(BoundSessionOrderedWork),
            ZlinkStreamMetadata.Empty,
            ZlinkStreamCorrelation.Next()
        );
        var routeContext = new ZLinkBackendActorRouteContext(
            OperationId: sessionNode.Node.AllocateOperationId(),
            MessageFollowHopCount: 0,
            TargetNodeGeneration: sessionNode.LocalRequestSource.NodeGeneration,
            AuthorityOwnerGeneration: 0,
            OwnerLeaseGeneration: 0,
            ReplyRequestId: 901,
            ReplyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            ReplyCapability: null,
            IsBoundSessionRoute: true,
            BoundSession: null
        );
        var frame = new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Local,
            actorRef,
            actorRef,
            sessionNode.LocalRequestSource.NodeRid,
            binding.SessionRid,
            901,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            routeContext,
            header,
            Message.From(encoded.Payload.ToArray()),
            sessionNode.LocalRequestSource.NodeGeneration,
            sessionNode.LocalRequestSource,
            messages =>
            {
                replyReceived.TrySetResult(messages[0].ToArray());
                return SubmitResult.Ok;
            }
        )
        {
            AcceptedState = targetState,
        };
        var pipeline = new ZLinkActorInboundPipeline(
            target.Runtime,
            new ZLinkEntrySpotActorInboundEndpoint(target.Runtime),
            RelocationBehaviorHost.MeshName
        );
        await pipeline
            .DispatchAsync(new ZLinkSpotActorFrameBatch([frame]), CancellationToken.None)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        var rawReply = await replyReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotEmpty(rawReply);
        var (replyKind, replyAck) = DecodeReplyFrame(rawReply);
        Assert.Equal(ZlinkStreamMessageKind.Response, replyKind);
        Assert.Equal("reply", replyAck!.Marker);
        Assert.Equal(new[] { "direct" }, trace.DeliveredMarkers);
        Assert.False(targetState.Handoff.BlocksLocalDispatch);
        Assert.False(targetState.Handoff.MayBlockLocalDispatch);
    }

    private static (ZlinkStreamMessageKind Kind, BehaviorAck? Ack) DecodeReplyFrame(byte[] rawReply)
    {
        Assert.True(
            ZLinkStreamFrameCodec.TryDecode(rawReply, out var headerBytes, out var bodyBytes)
        );
        var header = ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes.ToArray());
        return (header.Kind, ZLinkFrameworkJsonPayloadCodec.Deserialize<BehaviorAck>(bodyBytes));
    }

    [Fact]
    public async Task SessionActorBinding_5_local_owner_aborted_relocation_matches_remote_failure()
    {
        var remoteOutcome = await RunAbortedRelocationSessionRequestAsync(sessionOnSource: false);
        var localOutcome = await RunAbortedRelocationSessionRequestAsync(sessionOnSource: true);
        Assert.Equal(remoteOutcome, localOutcome);
        Assert.Equal("ok:reply", localOutcome);
    }

    private static async Task<string> RunAbortedRelocationSessionRequestAsync(bool sessionOnSource)
    {
        var abortTargetConfigure = false;
        var targetConfigureStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTargetConfigure = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var trace = new RelocationBehaviorTrace
        {
            ExpectedDeliveryNode = "source",
            ConfigureEntry = context =>
                context.Handlers.AddActorPacket<SessionOrderedReplyHandler, BehaviorActor>(
                    nameof(BoundSessionOrderedWork)
                ),
            ConfigureTarget = context =>
            {
                context.Handlers.AddActorPacket<TargetSessionOrderedReplyHandler, BehaviorActor>(
                    nameof(BoundSessionOrderedWork)
                );
                if (!Volatile.Read(ref abortTargetConfigure))
                    return;
                targetConfigureStarted.TrySetResult();
                releaseTargetConfigure.Task.GetAwaiter().GetResult();
                throw new InvalidOperationException("simulated target configure abort");
            },
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var handler = new SealStageHandler();
        var spotId = $"zone-local-session-abort-{(sessionOnSource ? "local" : "remote")}";
        var store = new ZLinkInMemoryProviderLocationStore();
        var actorId = $"local-session-owner-abort-{Guid.NewGuid():N}";
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: true,
            relocateSpots: true,
            streamHandler: sessionOnSource ? handler : null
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
            streamHandler: sessionOnSource ? null : handler
        );
        using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await Task.WhenAll(
            WaitForReadyPeersAsync(source.Services, 1, ready.Token),
            WaitForReadyPeersAsync(target.Services, 1, ready.Token)
        );
        var sessionHost = sessionOnSource ? source : target;
        var receiveOrder = new ConcurrentQueue<ZlinkStreamMessageKind>();
        await using var connector = CreateBoundMemberConnector(sessionHost.Services, receiveOrder);
        await connector.Connect.Async();
        var bindPayload = ZLinkStreamPacketPayloadCodec.Encode(
            new SealStageBind(actorId),
            typeof(SealStageBind),
            sessionHost.Runtime.Registration.Codecs
        );
        await connector.Send(bindPayload).PacketName(nameof(SealStageBind)).Async();
        await handler.Bound.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Volatile.Write(ref abortTargetConfigure, true);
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
            await targetConfigureStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
            Assert.True(sourceState.Handoff.BlocksLocalDispatch);

            var payload = ZLinkStreamPacketPayloadCodec.Encode(
                new BoundSessionOrderedWork("direct"),
                typeof(BoundSessionOrderedWork),
                sessionHost.Runtime.Registration.Codecs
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

            releaseTargetConfigure.TrySetResult();
            var moved = await moving.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, moved.Outcome);

            try
            {
                var reply = await request.WaitAsync(TimeSpan.FromSeconds(10));
                var ack = ZLinkFrameworkJsonPayloadCodec.Deserialize<BehaviorAck>(
                    reply.Payload.Span
                );
                Assert.Equal(new[] { "direct" }, trace.DeliveredMarkers);
                return $"ok:{ack?.Marker}";
            }
            catch (ZlinkStreamException ex)
            {
                return $"stream:{ex.Error.Code}:{ex.Error.Message.Split(':')[0]}";
            }
        }
        finally
        {
            releaseTargetConfigure.TrySetResult();
            await ((Task)moving).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    [Fact]
    public async Task SessionActorBinding_5_local_owner_unbind_while_captured_completes_cleanly()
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
            InitializeTarget = async (_, ct) =>
            {
                if (!Volatile.Read(ref holdTargetInitialization))
                    return;
                targetInitStarted.TrySetResult();
                await releaseTargetInit.Task.WaitAsync(ct);
            },
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var handler = new SealStageHandler
        {
            InFlight = async (actor, _) =>
                await actor
                    .Context.Runtime.UnbindSessionActorAsync(
                        actor.ActorId,
                        actor.Context,
                        actor.BindingToken
                    )
                    .ConfigureAwait(false),
        };
        var spotId = "zone-local-session-unbind-captured";
        var store = new ZLinkInMemoryProviderLocationStore();
        var actorId = $"local-session-owner-unbind-{Guid.NewGuid():N}";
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
            Assert.True(targetState.Handoff.BlocksLocalDispatch);
            Assert.True(targetState.TryGetBoundSession(out var binding));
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

            var payload = ZLinkStreamPacketPayloadCodec.Encode(
                new BoundSessionOrderedWork("prefix"),
                typeof(BoundSessionOrderedWork),
                target.Runtime.Registration.Codecs
            );
            var capturedRequest = connector
                .Request(payload)
                .PacketName(nameof(BoundSessionOrderedWork))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
                .AsTask();

            var early = await Task.WhenAny(capturedRequest, Task.Delay(200));
            if (early == capturedRequest)
                await capturedRequest;
            Assert.NotSame(capturedRequest, early);

            var unbindPayload = ZLinkStreamPacketPayloadCodec.Encode(
                new SealStageInFlightRequest(),
                typeof(SealStageInFlightRequest),
                target.Runtime.Registration.Codecs
            );
            await connector
                .Send(unbindPayload)
                .PacketName(nameof(SealStageInFlightRequest))
                .Async();
            var unbindDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (
                target.Runtime.TryGetSessionActorBinding(actorId, binding.BindingToken, out _)
                && DateTime.UtcNow < unbindDeadline
            )
                await Task.Delay(10);
            Assert.False(
                target.Runtime.TryGetSessionActorBinding(actorId, binding.BindingToken, out _)
            );

            releaseTargetInit.TrySetResult();
            var moved = await moving.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, moved.Outcome);

            var failure = await Assert.ThrowsAsync<ZlinkStreamException>(() =>
                capturedRequest.WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Contains("unavailable", failure.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(new[] { "prefix" }, trace.DeliveredMarkers);
            await targetState
                .Handoff.WaitForTargetReplayCompletionAsync(CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(targetState.Handoff.BlocksLocalDispatch);
            var settleDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (targetState.Handoff.MayBlockLocalDispatch && DateTime.UtcNow < settleDeadline)
                await Task.Delay(10);
            Assert.False(targetState.Handoff.MayBlockLocalDispatch);
        }
        finally
        {
            releaseTargetInit.TrySetResult();
            await ((Task)moving).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    [Fact]
    public async Task SessionActorBinding_5_local_owner_session_close_while_captured_completes_cleanly()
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
            InitializeTarget = async (_, ct) =>
            {
                if (!Volatile.Read(ref holdTargetInitialization))
                    return;
                targetInitStarted.TrySetResult();
                await releaseTargetInit.Task.WaitAsync(ct);
            },
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var handler = new SealStageHandler();
        var spotId = "zone-local-session-close-captured";
        var store = new ZLinkInMemoryProviderLocationStore();
        var actorId = $"local-session-owner-close-{Guid.NewGuid():N}";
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
            Assert.True(targetState.Handoff.BlocksLocalDispatch);
            Assert.True(targetState.TryGetBoundSession(out var binding));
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

            var payload = ZLinkStreamPacketPayloadCodec.Encode(
                new BoundSessionOrderedWork("prefix"),
                typeof(BoundSessionOrderedWork),
                target.Runtime.Registration.Codecs
            );
            var capturedRequest = connector
                .Request(payload)
                .PacketName(nameof(BoundSessionOrderedWork))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
                .AsTask();

            var early = await Task.WhenAny(capturedRequest, Task.Delay(200));
            if (early == capturedRequest)
                await capturedRequest;
            Assert.NotSame(capturedRequest, early);

            await connector.DisposeAsync();
            await handler.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(10));

            releaseTargetInit.TrySetResult();
            var moved = await moving.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, moved.Outcome);

            await Assert.ThrowsAnyAsync<Exception>(() =>
                capturedRequest.WaitAsync(TimeSpan.FromSeconds(5))
            );
            await targetState
                .Handoff.WaitForTargetReplayCompletionAsync(CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(targetState.Handoff.BlocksLocalDispatch);
            Assert.False(targetState.Handoff.MayBlockLocalDispatch);
        }
        finally
        {
            releaseTargetInit.TrySetResult();
            await ((Task)moving).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    [Fact]
    public void SessionActorBinding_5_local_owner_capture_full_completes_accepted_frame()
    {
        var completed = 0;
        var handoff = new ZLinkActorHandoffState(
            "actor-capture-full",
            TimeProvider.System,
            sourceIngressAdmission: new Zlink.Framework.Runtime.ZLinkBoundedIngressAdmission(
                recordCapacity: 1,
                byteCapacity: 1
            )
        );
        handoff.BeginCapture();

        using (var frame = CreateAcceptedLocalSessionFrame("actor-capture-full", () => completed++))
        {
            var result = handoff.TryCapture(frame);
            Assert.Equal(ZLinkActorHandoffCaptureResult.Full, result);
        }

        Assert.Equal(1, completed);
    }

    [Fact]
    public void SessionActorBinding_5_local_owner_capture_admit_failure_completes_accepted_frame()
    {
        var completed = 0;
        var handoff = new ZLinkActorHandoffState("actor-capture-admit-fail", TimeProvider.System);
        handoff.BeginCanonicalMaintenanceImport("handoff-admit-fail", []);
        handoff.MarkAuthorityCommitted("handoff-admit-fail", 1, 1);
        _ = handoff.PrepareImportedReplay([]);
        _ = handoff.AdmitDurablePrefix(
            "handoff-admit-fail",
            static _ => throw new InvalidOperationException("simulated admit failure")
        );

        using (
            var frame = CreateAcceptedLocalSessionFrame(
                "actor-capture-admit-fail",
                () => completed++
            )
        )
        {
            Assert.Throws<InvalidOperationException>(() => handoff.TryCapture(frame));
        }

        Assert.Equal(1, completed);
    }

    [Fact]
    public void SessionActorBinding_5_local_owner_prewarm_fail_parked_completes_accepted_frame()
    {
        var completed = 0;
        var failed = 0;
        var registry = new ZLinkActorJoinPrewarmRegistry();
        registry.Register("handoff-prewarm-fail", "actor-prewarm-fail", 1, static _ => { });

        using (var frame = CreateAcceptedLocalSessionFrame("actor-prewarm-fail", () => completed++))
        {
            var route = registry.ParkOrDeliver(
                "actor-prewarm-fail",
                1,
                captureFrame: () =>
                {
                    var captured = ZLinkActorHandoffFrames.Capture(frame, arrivalIndex: 0);
                    captured.TakeAcceptedSessionCompletion(frame);
                    return captured;
                },
                onFailed: () => failed++
            );
            Assert.Equal(ZLinkActorJoinPrewarmRegistry.IngressRoute.Parked, route);
        }

        Assert.Equal(0, completed);
        registry.Release("handoff-prewarm-fail");
        Assert.Equal(1, failed);
        Assert.Equal(1, completed);
    }

    private static ZLinkSpotActorFrame CreateAcceptedLocalSessionFrame(
        string actorId,
        Action onComplete
    )
    {
        var nodeRid = RoutingId.From("source"u8.ToArray());
        var sessionRid = RoutingId.From("session-1"u8.ToArray());
        var actorRef = new ZLinkBackendActorRef(nodeRid, actorId, 1);
        var routeContext = new ZLinkBackendActorRouteContext(
            OperationId: new(1, 1),
            MessageFollowHopCount: 0,
            TargetNodeGeneration: 1,
            AuthorityOwnerGeneration: 1,
            OwnerLeaseGeneration: 1,
            ReplyRequestId: 1,
            ReplyFlags: 1u,
            ReplyCapability: null,
            IsBoundSessionRoute: true,
            BoundSession: null
        );
        var metadata = ZLinkActorBoundSessionHandoffMetadata.Encode(
            new ZLinkActorBoundSessionHandoffFence(actorId, 1, sessionRid, "binding-1", 1, 1)
        );
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            new ZlinkStreamRequestSeq(1),
            nameof(BoundSessionOrderedWork),
            ZlinkStreamMetadata.Empty
        );
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence("owner-1", 1, nodeRid, 1);
        return new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Local,
            actorRef,
            actorRef,
            nodeRid,
            sessionRid,
            1,
            1U,
            routeContext,
            header,
            new Message((ReadOnlySpan<byte>)new byte[16]),
            sourceNodeGeneration: 1,
            requestSource: requestSource,
            applicationMetadata: metadata,
            acceptedSessionCompletion: new ZLinkAcceptedSessionFrameCompletion(onComplete)
        );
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
