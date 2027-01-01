using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Zlink.Framework.UnitTests.Runtime;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class BoundSessionReplacementLifecycleTests
{
    [Theory]
    [InlineData(10)]
    [InlineData(17)]
    public void SessionBindUsesOnlyTheBudgetLeftAfterOwnerLookup(int lookupSeconds)
    {
        var clock = new ReplacementTimeProvider();
        var registration = new Zlink.Framework.Runtime.Configuration.ZLinkFrameworkRegistration
        {
            TimeProvider = clock,
            DefaultRequestTimeout = TimeSpan.FromSeconds(17),
        };
        var started = clock.GetTimestamp();
        clock.Advance(TimeSpan.FromSeconds(lookupSeconds));
        var submissions = new List<TimeSpan>();
        void Submit() =>
            submissions.Add(
                ZLinkSessionActorCoordinator.RemainingBindTimeout(registration, started)
            );

        if (lookupSeconds == 17)
        {
            var error = Assert.Throws<ZLinkFrameworkException>(Submit);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
            Assert.Empty(submissions);
        }
        else
        {
            Submit();
            Assert.Equal(TimeSpan.FromSeconds(7), Assert.Single(submissions));
        }
    }

    [Theory]
    [InlineData("", 1UL)]
    [InlineData("owner", 0UL)]
    [InlineData(" ", 1UL)]
    public async Task Binding_table_rejects_missing_descriptor_identity_without_replacing_current(
        string ownerId,
        ulong ownerLease
    )
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        var token = fixture.BindRetiredSessionActor("actor-a");
        Assert.True(fixture.Runtime.TryGetSessionActorBinding("actor-a", token, out var original));
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            new ZLinkLocationOptions().SessionRelocationSealTimeout
        );
        var actorId = ZLinkActorId.FromBoundary("actor-a", "actorId");
        await table.BindAsync(
            actorId,
            original.Context,
            token,
            original.ActorRef,
            original.BindingGeneration,
            original.Route,
            original.SessionOwnerNodeGeneration,
            original.SessionOwnerNodeRid,
            original.SessionOwnerId,
            original.SessionOwnerLeaseGeneration
        );
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await table.BindAsync(
                actorId,
                original.Context,
                "invalid",
                original.ActorRef,
                original.BindingGeneration + 1,
                original.Route,
                original.SessionOwnerNodeGeneration,
                original.SessionOwnerNodeRid,
                ownerId,
                ownerLease
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(token, (await table.GetBindingAsync("actor-a", token))!.BindingToken);
        Assert.Null(await table.GetBindingAsync("actor-a", "invalid"));
    }

    [Theory]
    [InlineData(true, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(false, ZLinkFrameworkErrorKind.InvalidOperation)]
    public async Task Native_reliable_push_distinguishes_stale_and_missing_binding(
        bool replaced,
        ZLinkFrameworkErrorKind expected
    )
    {
        var nodeRid = RoutingId.From("native-binding-fence");
        await using var host = await HostedReplacementFixture.CreateAsync(
            nodeRid,
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var socket = context.CreateStreamSocket();
        var mesh = Assert.IsType<ZLinkBackendSpotNodeWrapper>(host.Node).NativeNode;
        await using var sessions = mesh.CreateStreamSessionService(socket);
        sessions.Start();
        var actor = mesh.CreateActor("binding-fence-actor");
        var sessionRid = host.SessionRid;
        Assert.Equal(SubmitResult.Ok, sessions.BindActor(sessionRid, actor, out _));
        var initial = Assert.Single(sessions.Bindings(sessionRid));
        var nodeGeneration = mesh.Status().LifecycleGeneration;
        var bindingToken = ZLinkActorBoundSessionBindingToken.Native(sessionRid);
        var state = host.Runtime.GetOrCreateActorState(actor.ActorId);
        state.BindNativeActorRef(
            new ZLinkBackendActorRef(actor.NodeRid, actor.ActorId, actor.ObjectGeneration)
        );
        host.Runtime.BindActorSession(
            actor.ActorId,
            nodeRid,
            sessionRid,
            bindingToken,
            bindingGeneration: initial.BindingGeneration,
            objectGeneration: actor.ObjectGeneration,
            authorityOwnerGeneration: 1,
            meshName: "actors",
            targetNodeGeneration: nodeGeneration,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: nodeGeneration
        );

        if (replaced)
        {
            var replacementRid = RoutingId.From("native-binding-replacement");
            Assert.Equal(SubmitResult.Ok, sessions.BindActor(replacementRid, actor, out _));
            Assert.NotEqual(
                initial.BindingGeneration,
                Assert.Single(sessions.Bindings(replacementRid)).BindingGeneration
            );
        }
        else
        {
            Assert.Equal(
                SubmitResult.Ok,
                sessions.UnbindActor(sessionRid, actor, initial.BindingGeneration, out _)
            );
            Assert.Empty(sessions.Bindings(sessionRid));
        }

        Assert.Null(await host.Runtime.GetSessionActorBindingAsync(actor.ActorId, bindingToken));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            new ZLinkBoundSessionService(host.Runtime)
                .Create(state)
                .Send("native-binding-fence")
                .Async()
                .AsTask()
        );
        Assert.Equal(expected, failure.Kind);
    }

    [Theory]
    [InlineData("send")]
    [InlineData("unreliable")]
    [InlineData("disconnect")]
    public async Task Retained_BoundSession_After_Relocation_Source_Retires(string operation)
    {
        const string actorId = "relocated-actor";
        await using var owner = await HostedReplacementFixture.CreateAsync(
            RoutingId.From("cleanup-session-owner"),
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        await using var source = await HostedReplacementFixture.CreateAsync(
            RoutingId.From("cleanup-source"),
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        source.Node.ConnectPeer(owner.Node.RoutingId, owner.Endpoint);
        await WaitUntilAsync(() =>
            source.Node.MeshStatus().AdmittedPeerCount == 1
            && owner.Node.MeshStatus().AdmittedPeerCount == 1
        );
        owner.BindRetiredSessionActor(actorId);

        var runtime = source.Runtime;
        var state = runtime.GetOrCreateActorState(actorId);
        var sourceActor = new ZLinkBackendActorRef(source.Node.RoutingId, actorId, 1);
        var targetActor = new ZLinkBackendActorRef(RoutingId.From("cleanup-target"), actorId, 1);
        state.BindNativeActorRef(sourceActor);
        runtime.BindActorSession(
            actorId,
            owner.Node.RoutingId,
            owner.SessionRid,
            ZLinkActorBoundSessionBindingToken.Canonical(
                owner.SessionOwnerNodeRid,
                owner.SessionOwnerNodeGeneration,
                owner.SessionOwnerId,
                owner.SessionOwnerLeaseGeneration,
                owner.SessionRid,
                owner.BindingGeneration
            ),
            bindingGeneration: owner.BindingGeneration,
            objectGeneration: sourceActor.Generation,
            authorityOwnerGeneration: 1,
            meshName: "actors",
            targetNodeGeneration: source.Node.MeshStatus().LifecycleGeneration,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: owner.SessionOwnerNodeGeneration,
            sessionOwnerId: owner.SessionOwnerId,
            sessionOwnerLeaseGeneration: owner.SessionOwnerLeaseGeneration
        );
        var retained = new ZLinkBoundSessionService(runtime).Create(state);
        state.Handoff.BeginCapture();
        _ = state.Handoff.CutoverCaptureToMessageFollow(
            0,
            sourceActor,
            targetActor,
            "actors",
            1,
            1,
            1,
            2,
            1,
            2,
            TimeSpan.FromSeconds(5)
        );
        await runtime.FinalizeMigratedActorSourceAsync(state, sourceActor);
        Assert.True(state.Handoff.IsSourceRetired);
        Assert.True(state.TryGetBoundSession(out _));
        Assert.Null(state.ResolveBoundSessionPush(close: false).Route);

        await Zlink.Framework.UnitTests.Runtime.EntrySpotActorDispatchTests.AssertBoundPushKindAsync(
            retained,
            operation,
            ZLinkFrameworkErrorKind.Unavailable
        );
        Assert.Equal(0, owner.Socket.SendCount);
        Assert.Equal(0, owner.Socket.DisconnectCount);
    }

    [Theory]
    [InlineData("send")]
    [InlineData("unreliable")]
    [InlineData("disconnect")]
    public async Task Retained_BoundSession_After_Relocation_Target_Rolls_Back(string operation)
    {
        var flowPath = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        );
        using var flow = flowPath is null ? null : new TestHostMessageFlowListener(flowPath);
        var actorId = $"rollback-actor-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId, ExpectedJoinAccepted = null };
        var transport = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true);
        var store = new ZLinkInMemoryProviderLocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        trace.SourceNodeRid = created.Actor.NodeRid;
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        await using var session = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success,
            sharedRuntime: target.Runtime
        );
        await WaitUntilAsync(() =>
            new[] { source, target }.All(host =>
                host.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.Status()
                    .ActivePeerCount == 1
            )
        );
        await session.Lifetime.Context.Actors.BindAsync(created.Actor);
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"{actorId}-spot", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        trace.ReleaseJoinHandler.SetResult();
        transport.ReleasePrepareCall.SetResult();
        try
        {
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
                .Async<BehaviorAck>();
            await transport.TargetPreparedBeforeReadySend.Task.WaitAsync(TimeSpan.FromSeconds(3));
            Assert.True(target.Runtime.TryGetActorState(actorId, out var staged));
            var stagedActor = Assert.IsType<BehaviorActor>(staged.Actor);
            Assert.Equal(target.LocalNodeRid, staged.NativeActorRef!.Value.NodeRid);
            var authority = target.Runtime.Registration.Locations.ResolveStore()!;
            var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var prepared = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await authority.ReadAuthorityAsync(authorityKey)
                )
                .Snapshot;
            Assert.Equal(source.LocalNodeRid, prepared.Allocation.Descriptor.Rid);
            Assert.Equal(transport.RelocationId, prepared.Relocation!.RelocationId);
            Assert.True(
                staged.TryGetStagedRelocationSessionRoute(
                    transport.RelocationId.ToString("N"),
                    out var stagedRoute
                )
            );
            Assert.Equal(target.LocalNodeRid, stagedRoute.NodeRid);
            Assert.Equal(session.SessionRid, stagedRoute.SessionRid);
            var retained = stagedActor.Context.BoundSession;

            await transport.AbortRetriedTargetPrepareAsync();
            await transport.TargetRollbackDestroyCompleted.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await WaitUntilAsync(() => !target.Runtime.TryGetActorState(actorId, out _));
            Assert.False(transport.CutoverSendStarted.Task.IsCompleted);
            var restored = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await authority.ReadAuthorityAsync(authorityKey)
                )
                .Snapshot;
            Assert.Equal(source.LocalNodeRid, restored.Allocation.Descriptor.Rid);

            var sendsBeforePush = session.Socket.SendCount;
            await EntrySpotActorDispatchTests.AssertBoundPushKindAsync(
                retained,
                operation,
                ZLinkFrameworkErrorKind.NotFound
            );
            Assert.Equal(0, session.Socket.SendCount - sendsBeforePush);
            Assert.Equal(0, session.Socket.DisconnectCount);
        }
        finally
        {
            transport.FailHeldTargetReadySend.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
        }
    }

    [Fact]
    public async Task Pending_remote_bound_push_is_unavailable_when_mesh_peer_intent_retires()
    {
        const string actorId = "actor-a";
        var suffix = Guid.NewGuid().ToString("N")[..8];
        await using var target = await HostedReplacementFixture.CreateAsync(
            RoutingId.From("push-target-" + suffix),
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        await using var source = await HostedReplacementFixture.CreateAsync(
            RoutingId.From("push-source-" + suffix),
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        var mesh = Assert.IsType<ZLinkBackendSpotNodeWrapper>(source.Node).NativeNode;
        var intent = mesh.ConnectPeer(target.Endpoint, target.Node.RoutingId);
        await WaitUntilAsync(() =>
            mesh.Status().AdmittedPeerCount == 1 && target.Node.MeshStatus().AdmittedPeerCount == 1
        );
        target.BindRetiredSessionActor(actorId);
        source.Runtime.BindActorSession(
            actorId,
            target.Node.RoutingId,
            target.SessionRid,
            ZLinkActorBoundSessionBindingToken.Canonical(
                target.Node.RoutingId,
                target.SessionOwnerNodeGeneration,
                target.SessionOwnerId,
                target.SessionOwnerLeaseGeneration,
                target.SessionRid,
                target.BindingGeneration
            ),
            bindingGeneration: target.BindingGeneration,
            objectGeneration: 1,
            authorityOwnerGeneration: 3,
            meshName: "actors",
            targetNodeGeneration: mesh.Status().LifecycleGeneration,
            ownerLeaseGeneration: 5,
            sessionOwnerNodeGeneration: target.SessionOwnerNodeGeneration
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var timeout = TimeSpan.FromSeconds(5);
        var blocker = Task.Factory.StartNew(
            () =>
            {
                entered.SetResult();
                Assert.True(release.Wait(timeout));
            },
            CancellationToken.None,
            TaskCreationOptions.None,
            mesh._routedSubmitScheduler.ExclusiveScheduler
        );
        Task push;
        var writes = target.Socket.SendCount;
        try
        {
            await entered.Task.WaitAsync(timeout);
#if DEBUG
            var queued = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            ZLinkStateLane.WorkObserver.Value = (stage, _) =>
            {
                if (stage == "bound-session-send-queued")
                    queued.TrySetResult();
            };
            try
            {
                push = SendPush();
            }
            finally
            {
                ZLinkStateLane.WorkObserver.Value = null;
            }
            await queued.Task.WaitAsync(timeout);
#else
            // A nested send on this remote canonical route reaches the routed
            // scheduler inline. Its first suspension waits for that submission.
            using var operation = (await source.Runtime.AdmitOperationAsync()).Enter();
            push = SendPush();
#endif
            Assert.False(push.IsCompleted);
            mesh.RemovePeerConnection(intent);
            await WaitUntilAsync(() => mesh.Status().AdmittedPeerCount == 0);
            Assert.Equal(0U, mesh.Status().AdmittedPeerCount);
        }
        finally
        {
            release.Set();
            await blocker;
        }

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            push.WaitAsync(timeout)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.True(source.Runtime.IsStarted);
        Assert.Equal(writes, target.Socket.SendCount);

        Task SendPush()
        {
            Assert.True(source.Runtime.TryGetActorState(actorId, out var state));
            return new ZLinkBoundSessionService(source.Runtime)
                .Create(state)
                .Send("pending-remote-push")
                .Unreliable(7)
                .Async()
                .AsTask();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Close_command_rejects_stale_identity_and_closes_only_current_session(
        bool remote
    )
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        await using var target = await HostedReplacementFixture.CreateAsync(
            RoutingId.From("close-target-" + suffix),
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        await using var source = await HostedReplacementFixture.CreateAsync(
            RoutingId.From("close-source-" + suffix),
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        if (remote)
        {
            source.Node.ConnectPeer(target.Node.RoutingId, target.Endpoint);
            await WaitUntilAsync(() =>
                target.Node.MeshStatus().AdmittedPeerCount == 1
                && source.Node.MeshStatus().AdmittedPeerCount == 1
            );
        }
        target.BindRetiredSessionActor("actor-a");
        var request = new Pb.BoundSessionClose
        {
            Correlation = 1,
            ActorId = "actor-a",
            ActorObjectGeneration = 1,
            Session = new()
            {
                SessionOwnerNodeRid = ByteString.CopyFrom(target.SessionOwnerNodeRid.ToBytes()),
                SessionOwnerNodeGeneration = target.SessionOwnerNodeGeneration,
                SessionOwnerId = target.SessionOwnerId,
                SessionOwnerLeaseGeneration = target.SessionOwnerLeaseGeneration,
                SessionRid = ByteString.CopyFrom(target.SessionRid.ToBytes()),
                RetiredBindingGeneration = target.BindingGeneration,
            },
        };
        var sender = Assert.IsAssignableFrom<IZLinkBackendBoundSessionClose>(
            (remote ? source : target).Node
        );
        var wrongActor = request.Clone();
        wrongActor.ActorId = "other-actor";
        var wrongObject = request.Clone();
        wrongObject.ActorObjectGeneration = 2;
        var wrongNode = request.Clone();
        wrongNode.Session.SessionOwnerNodeGeneration++;
        var wrongOwner = request.Clone();
        wrongOwner.Session.SessionOwnerId = "other-owner";
        var wrongLease = request.Clone();
        wrongLease.Session.SessionOwnerLeaseGeneration++;
        var wrongSession = request.Clone();
        wrongSession.Session.SessionRid = ByteString.CopyFromUtf8("other-session");
        var wrongBinding = request.Clone();
        wrongBinding.Session.RetiredBindingGeneration++;
        foreach (
            var rejected in new[]
            {
                wrongActor,
                wrongObject,
                wrongNode,
                wrongOwner,
                wrongLease,
                wrongSession,
                wrongBinding,
            }
        )
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await sender.CloseBoundSessionAsync(
                    rejected,
                    TimeSpan.FromSeconds(2),
                    CancellationToken.None
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Equal(0, target.Socket.DisconnectCount);
        }
        await sender.CloseBoundSessionAsync(
            request,
            TimeSpan.FromSeconds(2),
            CancellationToken.None
        );
        Assert.Equal(1, target.Socket.DisconnectCount);
        await target.Session.DisposeAsync();
        Assert.Empty(target.Lifetime.Context.Actors.Bound);
    }

    private const int DisconnectShutdownStressIterations = 100;

    private static void AssertNoActorUnbound(ReplacementFixture fixture) =>
        Assert.DoesNotContain(
            fixture.Socket.SentFrames,
            frame =>
            {
                Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var header, out _));
                return ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Name
                    == ZlinkStreamControlProtocol.UnboundControlName;
            }
        );

    [Fact]
    public async Task Client_Dispose_Immediately_Followed_By_Drain_Does_Not_Submit_Actor_Unbound()
    {
        for (var iteration = 0; iteration < DisconnectShutdownStressIterations; iteration++)
        {
            await using var fixture = await ReplacementFixture.CreateAsync(
                ReplacementCallbackBehavior.Success
            );
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                fixture.Session.EnqueueConnected("tcp://local", "remote")
            );
            fixture.BindRetiredSessionActor("actor-a");

            fixture.Session.EnqueueDisconnected(
                new ZLinkStreamError(ZLinkStreamSessionError.TransportError, "transport closed")
            );
            Assert.True(await fixture.Session.CloseForDrainAsync(CancellationToken.None));
            await fixture.Session.DisposeAsync();

            Assert.Null(fixture.Session.TerminalFailure);
            Assert.Empty(fixture.Lifetime.Context.Actors.Bound);
            AssertNoActorUnbound(fixture);
        }
    }

    [Fact]
    public async Task Physical_Close_Drain_Does_Not_Submit_Actor_Unbound()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            fixture.Session.EnqueueConnected("tcp://local", "remote")
        );
        fixture.BindRetiredSessionActor("actor-a");

        Assert.True(await fixture.Session.CloseForDrainAsync(CancellationToken.None));
        await fixture.Session.DisposeAsync();

        Assert.Null(fixture.Session.TerminalFailure);
        Assert.Equal(1, fixture.Socket.DisconnectCount);
        Assert.Empty(fixture.Lifetime.Context.Actors.Bound);
        AssertNoActorUnbound(fixture);
    }

    [Fact]
    public async Task StaleSlotRequestRepliesInvalidOperationWithoutCallingSessionHandler()
    {
        using var listener = CaptureStreamActivities(out var activities);
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        fixture.EnqueuePacket(ZlinkStreamMessageKind.Request, "stale.request", 99, 41);

        await WaitUntilAsync(() => !fixture.Socket.SentFrames.IsEmpty);
        var frame = Assert.Single(fixture.Socket.SentFrames);
        var headerSize = BinaryPrimitives.ReadUInt16BigEndian(frame.AsSpan(0, 2));
        var payloadSize = BinaryPrimitives.ReadUInt32BigEndian(frame.AsSpan(2, 4));
        var reply = ZLinkStreamProtocolDefaults.DecodeHeader(frame.AsMemory(6, headerSize));
        var error = JsonSerializer.Deserialize<ZLinkStreamWireError>(
            frame.AsSpan(6 + headerSize, checked((int)payloadSize)),
            ZLinkJsonSerializerOptions.Default
        );

        Assert.Equal(ZlinkStreamMessageKind.Error, reply.Kind);
        Assert.Equal(new ZlinkStreamRequestSeq(41), reply.RequestSeq);
        Assert.Equal("invalid_operation", error?.Code);
        Assert.Empty(fixture.Lifetime.Dispatches);
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Contains(
            activities,
            activity =>
                Equals(activity.GetTagItem("event_id"), "zlink.dispatch_error")
                && Equals(activity.GetTagItem("surface"), "stream")
                && Equals(activity.GetTagItem("message_kind"), "request")
                && Equals(activity.GetTagItem("outcome"), "failed")
                && Equals(activity.GetTagItem("reason"), "stale_target")
                && Equals(activity.GetTagItem("action"), "reply_error")
        );
    }

    [Fact]
    public async Task StaleSlotSendDropsAndNoSlotSendStillDispatches()
    {
        using var listener = CaptureStreamActivities(out var activities);
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        fixture.EnqueuePacket(ZlinkStreamMessageKind.Send, "stale.send", 99);
        fixture.EnqueuePacket(ZlinkStreamMessageKind.Send, "plain.send");

        await WaitUntilAsync(() => fixture.Lifetime.Dispatches.Count == 1);
        var dispatch = Assert.Single(fixture.Lifetime.Dispatches);
        Assert.Equal("plain.send", dispatch.PacketName);
        Assert.Null(dispatch.Actor);
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Contains(
            activities,
            activity =>
                Equals(activity.GetTagItem("surface"), "stream")
                && Equals(activity.GetTagItem("message_kind"), "send")
                && Equals(activity.GetTagItem("phase"), "dropped")
                && Equals(activity.GetTagItem("outcome"), "dropped")
                && Equals(activity.GetTagItem("reason"), "stale_target")
        );
    }

    internal static ActivityListener CaptureStreamActivities(
        out ConcurrentQueue<Activity> activities
    )
    {
        activities = new ConcurrentQueue<Activity>();
        var captured = activities;
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = captured.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    [Fact]
    public async Task Replacement_Closes_Application_Ingress_Allows_Guidance_And_Deduplicates_Callback()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        fixture.BindRetiredSessionActor("actor-a");

        Assert.True(fixture.NotifyReplacement("actor-a"));
        Assert.True(fixture.NotifyReplacement("actor-a"));

        var admissions = await Task.WhenAll(
            Enumerable
                .Range(0, 64)
                .Select(_ =>
                    Task.Run(() =>
                    {
                        using var header = Message.From([1]);
                        using var payload = Message.From([2]);
                        return fixture.Session.TryEnqueuePacket(
                            header,
                            payload,
                            decoded: new ZlinkStreamHeader(
                                ZlinkStreamMessageKind.Send,
                                ZlinkStreamCodec.Json,
                                ZlinkStreamHeaderFlags.None,
                                null,
                                "closed",
                                ZlinkStreamMetadata.Empty
                            )
                        );
                    })
                )
        );
        Assert.All(
            admissions,
            static admission => Assert.Equal(ZLinkSerialPostAdmission.Closed, admission)
        );
        await fixture.Lifetime.CallbackTerminal.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Socket.FrameSent.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Time.TimerScheduled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(() => fixture.Time.ActiveTimerCount == 1);

        Assert.Equal(1, fixture.Lifetime.CallbackCount);
        Assert.Equal(1, fixture.Socket.SendCount);
        Assert.Equal(0, fixture.Socket.DisconnectCount);
        fixture.Time.Advance(TimeSpan.FromMilliseconds(99));
        Assert.Equal(0, fixture.Socket.DisconnectCount);
        fixture.Time.Advance(TimeSpan.FromMilliseconds(1));
        await fixture.Socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, fixture.Socket.DisconnectCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rebind_On_Same_Runtime_Still_Closes_The_Retired_Transport(bool rebind)
    {
        await using var retired = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        retired.BindRetiredSessionActor("actor-a");
        Assert.True(retired.NotifyReplacement("actor-a"));
        await retired.Time.TimerScheduled.Task;

        await using var replacement = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success,
            sharedRuntime: retired.Runtime,
            sessionRid: RoutingId.From("replacement-session")
        );
        if (rebind)
            replacement.BindRetiredSessionActor("actor-a", "replacement-binding");

        retired.Time.Advance(TimeSpan.FromMilliseconds(99));
        Assert.Equal(0, retired.Socket.DisconnectCount);
        retired.Time.Advance(TimeSpan.FromMilliseconds(1));
        await retired.Socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, retired.Socket.DisconnectCount);
        Assert.Equal(0, replacement.Socket.DisconnectCount);
    }

    [Fact]
    public async Task Session_Owner_Without_A_Live_Descriptor_Has_No_Guessed_Identity()
    {
        // Session-Actor binding §4: the owner ID and lease generation are the host's
        // MeshNode descriptor values. A node without a live descriptor has no Session owner
        // identity, so a command 51 naming its RID and lifecycle generation is not its own.
        var nodeRid = RoutingId.From($"replacement-owner-{Guid.NewGuid():N}");
        await using var retired = await HostedReplacementFixture.CreateAsync(
            nodeRid,
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success,
            withLocationStore: false
        );
        var nodeGeneration = retired.Node.MeshStatus().LifecycleGeneration;
        var actor = new ActorRef("actor-a", 1, "actors", RoutingId.From("actor-owner"));
        _ = retired.Runtime.BindSessionActor(
            "actor-a",
            retired.Lifetime.Context,
            "binding-actor-a",
            new ZLinkSessionActor(
                retired.Lifetime.Context,
                "actor-a",
                retired.SessionRid,
                "binding-actor-a"
            ),
            retired.BindingGeneration,
            ZLinkSessionBindingRoute.Create(
                actor,
                "actors",
                targetNodeGeneration: 2,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 5
            ),
            nodeGeneration,
            nodeRid,
            nodeRid.ToHex(),
            nodeGeneration
        );
        var record = new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
            new ZLinkServiceWireCodec.BoundSessionReplacedActorAuthority(
                "actor-a",
                1,
                nodeRid,
                nodeGeneration,
                3,
                5
            ),
            new ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession(
                nodeRid,
                nodeGeneration,
                nodeRid.ToHex(),
                nodeGeneration,
                retired.SessionRid,
                retired.BindingGeneration
            )
        );

        var activities = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activities.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        Assert.False(
            retired.Runtime.TryHandleBoundSessionReplacedNotification(
                "actors",
                nodeRid,
                nodeRid,
                record
            )
        );
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var drop = Assert.Single(
            activities.Where(item =>
                Equals(item.GetTagItem("packet_name"), "boundSessionReplaced")
                && Equals(item.GetTagItem("source_rid"), nodeRid.ToHex())
            )
        );
        Assert.Equal("dropped", drop.GetTagItem("phase"));
        Assert.Equal("dropped", drop.GetTagItem("outcome"));
        Assert.Equal("stream", drop.GetTagItem("surface"));
        Assert.Equal("control", drop.GetTagItem("message_kind"));
        Assert.Equal("location_unavailable", drop.GetTagItem("reason"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Same_Node_Rebind_Closes_Only_The_Retired_Session(bool notificationFirst)
    {
        var nodeRid = RoutingId.From($"replacement-owner-{Guid.NewGuid():N}");
        await using var retired = await HostedReplacementFixture.CreateAsync(
            nodeRid,
            "tcp://127.0.0.1:0",
            ReplacementCallbackBehavior.Success
        );
        retired.BindRetiredSessionActor("actor-a");
        Assert.True(
            retired.Runtime.TryGetSessionActorBinding(
                "actor-a",
                "binding-actor-a",
                out var oldEntry
            )
        );
        await using var replacement = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success,
            sharedRuntime: retired.Runtime,
            sessionRid: RoutingId.From("new-session")
        );
        var record = new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
            new ZLinkServiceWireCodec.BoundSessionReplacedActorAuthority(
                "actor-a",
                1,
                nodeRid,
                retired.SessionOwnerNodeGeneration,
                3,
                5
            ),
            new ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession(
                retired.SessionOwnerNodeRid,
                retired.SessionOwnerNodeGeneration,
                retired.SessionOwnerId,
                retired.SessionOwnerLeaseGeneration,
                retired.SessionRid,
                retired.BindingGeneration
            )
        );
        if (notificationFirst)
        {
            Assert.True(
                retired.Runtime.TryHandleBoundSessionReplacedNotification(
                    "actors",
                    nodeRid,
                    nodeRid,
                    record
                )
            );
            await retired.Time.TimerScheduled.Task;
        }

        const string newToken = "replacement-binding";
        var newActor = new ZLinkSessionActor(
            replacement.Lifetime.Context,
            "actor-a",
            replacement.SessionRid,
            newToken
        );
        retired.Runtime.BindSessionActor(
            "actor-a",
            replacement.Lifetime.Context,
            newToken,
            newActor,
            oldEntry.BindingGeneration + 1,
            oldEntry.Route,
            oldEntry.SessionOwnerNodeGeneration,
            oldEntry.SessionOwnerNodeRid,
            oldEntry.SessionOwnerId,
            oldEntry.SessionOwnerLeaseGeneration
        );
        if (!notificationFirst)
        {
            Assert.True(
                retired.Runtime.TryHandleBoundSessionReplacedNotification(
                    "actors",
                    nodeRid,
                    nodeRid,
                    record
                )
            );
            await retired.Time.TimerScheduled.Task;
        }

        ZLinkSessionBindingEntry? ExactRetiredBinding() =>
            retired.Runtime.GetExactRetiredSessionBinding(
                ZLinkActorId.FromBoundary("actor-a", "actorId"),
                retired.SessionOwnerNodeRid,
                retired.SessionRid,
                retired.SessionOwnerNodeGeneration,
                retired.SessionOwnerId,
                retired.SessionOwnerLeaseGeneration,
                retired.BindingGeneration
            );
        Assert.NotNull(ExactRetiredBinding());
        var staleClose = new Pb.BoundSessionClose
        {
            Correlation = 1,
            ActorId = "actor-a",
            ActorObjectGeneration = 1,
            Session = new()
            {
                SessionOwnerNodeRid = ByteString.CopyFrom(retired.SessionOwnerNodeRid.ToBytes()),
                SessionOwnerNodeGeneration = retired.SessionOwnerNodeGeneration,
                SessionOwnerId = retired.SessionOwnerId,
                SessionOwnerLeaseGeneration = retired.SessionOwnerLeaseGeneration,
                SessionRid = ByteString.CopyFrom(retired.SessionRid.ToBytes()),
                RetiredBindingGeneration = retired.BindingGeneration,
            },
        };
        var rejected = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await ((IZLinkBackendBoundSessionClose)retired.Node).CloseBoundSessionAsync(
                staleClose,
                TimeSpan.FromSeconds(2),
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, rejected.Kind);
        Assert.Equal(0, replacement.Socket.DisconnectCount);

        retired.Time.Advance(TimeSpan.FromMilliseconds(99));
        Assert.Equal(0, retired.Socket.DisconnectCount);
        retired.Time.Advance(TimeSpan.FromMilliseconds(1));
        await retired.Socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, retired.Socket.DisconnectCount);
        Assert.Equal(0, replacement.Socket.DisconnectCount);
        await retired.Session.DisposeAsync();
        Assert.Equal(1, retired.Lifetime.CallbackCount);
        Assert.Equal(1, retired.Lifetime.DisconnectedCount);
        Assert.Null(ExactRetiredBinding());
        Assert.False(
            retired.Runtime.TryGetSessionActorBinding("actor-a", "binding-actor-a", out _)
        );
        Assert.True(
            retired.Runtime.TryGetSessionActorBinding("actor-a", newToken, out var surviving)
        );
        Assert.Same(replacement.Lifetime.Context, surviving.Context);
    }

    [Fact]
    public async Task Same_Physical_Session_Rebind_And_State_Updates_Keep_The_Current_Entry()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        var oldToken = fixture.BindRetiredSessionActor("actor-a");
        Assert.True(
            fixture.Runtime.TryGetSessionActorBinding("actor-a", oldToken, out var original)
        );
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            new ZLinkLocationOptions().SessionRelocationSealTimeout
        );
        var actorId = ZLinkActorId.FromBoundary("actor-a", "actorId");
        var token = oldToken;
        var generation = original.BindingGeneration;

        async Task<ZLinkSessionBindingEntry> AssertCurrentAsync()
        {
            var primary = Assert.IsType<ZLinkSessionBindingEntry>(
                await table.GetExactRetiredBindingAsync(
                    "actor-a",
                    original.SessionOwnerNodeRid,
                    fixture.SessionRid,
                    original.SessionOwnerNodeGeneration,
                    original.SessionOwnerId,
                    original.SessionOwnerLeaseGeneration,
                    generation
                )
            );
            Assert.Equal(token, primary.BindingToken);
            Assert.Same(primary, await table.GetBindingAsync("actor-a", token));
            return primary;
        }

        async Task BindAsync(ZLinkSessionActor actor) =>
            await table.BindAsync(
                actorId,
                original.Context,
                token,
                actor,
                generation,
                original.Route,
                original.SessionOwnerNodeGeneration,
                original.SessionOwnerNodeRid,
                original.SessionOwnerId,
                original.SessionOwnerLeaseGeneration
            );

        await BindAsync(original.ActorRef);
        var first = await AssertCurrentAsync();
        token = "same-session-replacement";
        generation++;
        var replacement = new ZLinkSessionActor(
            original.Context,
            "actor-a",
            fixture.SessionRid,
            token
        );
        await BindAsync(replacement);
        var rebound = await AssertCurrentAsync();
        Assert.NotSame(first, rebound);
        Assert.Same(replacement, rebound.ActorRef);
        Assert.Null(await table.GetBindingAsync("actor-a", oldToken));

        await table.AcceptAsync("actor-a", token);
        var accepted = await AssertCurrentAsync();
        Assert.NotSame(rebound, accepted);
        Assert.Equal(1UL, accepted.AcceptedHighWater);
        Assert.Equal(1, accepted.ActiveFrames);
        await table.CompleteAcceptedAsync("actor-a", token);
        var completed = await AssertCurrentAsync();
        Assert.NotSame(accepted, completed);
        Assert.Equal(0, completed.ActiveFrames);

        await table.TombstoneAsync(
            "actor-a",
            fixture.SessionRid,
            token,
            generation,
            original.SessionOwnerNodeGeneration,
            original.Route
        );
        Assert.Null(await table.GetBindingAsync("actor-a", token));
        Assert.Null(await table.GetEntryForSessionAsync("actor-a", original.Context));
    }

    [Fact]
    public async Task Rebind_Preserves_The_Exact_Retired_Notification_Target()
    {
        await using var retired = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        var oldToken = retired.BindRetiredSessionActor("actor-a");
        var oldEntry = Assert.IsType<ZLinkSessionBindingEntry>(
            retired.Runtime.TryGetSessionActorBinding("actor-a", oldToken, out var entry)
                ? entry
                : null
        );
        await using var replacement = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success,
            sharedRuntime: retired.Runtime,
            sessionRid: RoutingId.From("replacement-session")
        );
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            new ZLinkLocationOptions().SessionRelocationSealTimeout
        );
        var actorId = ZLinkActorId.FromBoundary("actor-a", "actorId");
        await table.BindAsync(
            actorId,
            oldEntry.Context,
            oldEntry.BindingToken,
            oldEntry.ActorRef,
            oldEntry.BindingGeneration,
            oldEntry.Route,
            oldEntry.SessionOwnerNodeGeneration,
            oldEntry.SessionOwnerNodeRid,
            oldEntry.SessionOwnerId,
            oldEntry.SessionOwnerLeaseGeneration
        );
        var newActor = new ZLinkSessionActor(
            replacement.Lifetime.Context,
            "actor-a",
            replacement.SessionRid,
            "replacement-binding"
        );
        await table.BindAsync(
            actorId,
            replacement.Lifetime.Context,
            newActor.BindingToken,
            newActor,
            oldEntry.BindingGeneration + 1,
            oldEntry.Route,
            oldEntry.SessionOwnerNodeGeneration,
            oldEntry.SessionOwnerNodeRid,
            oldEntry.SessionOwnerId,
            oldEntry.SessionOwnerLeaseGeneration
        );

        Assert.NotNull(
            await table.GetExactRetiredBindingAsync(
                "actor-a",
                oldEntry.SessionOwnerNodeRid,
                retired.SessionRid,
                oldEntry.SessionOwnerNodeGeneration,
                oldEntry.SessionOwnerId,
                oldEntry.SessionOwnerLeaseGeneration,
                oldEntry.BindingGeneration
            )
        );
        await table.TombstoneAsync(
            "actor-a",
            retired.SessionRid,
            oldToken,
            oldEntry.BindingGeneration,
            oldEntry.SessionOwnerNodeGeneration,
            oldEntry.Route
        );
        Assert.Null(
            await table.GetExactRetiredBindingAsync(
                "actor-a",
                oldEntry.SessionOwnerNodeRid,
                retired.SessionRid,
                oldEntry.SessionOwnerNodeGeneration,
                oldEntry.SessionOwnerId,
                oldEntry.SessionOwnerLeaseGeneration,
                oldEntry.BindingGeneration
            )
        );
        Assert.NotNull(await table.GetBindingAsync("actor-a", newActor.BindingToken));
    }

    [Fact]
    public async Task Callback_OperationCanceledException_Is_A_Failure_With_The_Fixed_Grace_Window()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.ThrowOperationCanceled
        );
        fixture.BindRetiredSessionActor("actor-a");

        Assert.True(fixture.NotifyReplacement("actor-a"));
        await fixture.Lifetime.CallbackTerminal.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Time.TimerScheduled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(() => fixture.Time.ActiveTimerCount == 1);

        Assert.Equal(0, fixture.Socket.DisconnectCount);
        fixture.Time.Advance(TimeSpan.FromMilliseconds(99));
        Assert.Equal(0, fixture.Socket.DisconnectCount);
        fixture.Time.Advance(TimeSpan.FromMilliseconds(1));
        await fixture.Socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, fixture.Socket.DisconnectCount);
    }

    [Fact]
    public async Task Callback_Deadline_Force_Closes_Without_Starting_The_Grace_Timer()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.WaitForDeadline,
            sessionReplacementCallbackTimeout: TimeSpan.FromMilliseconds(40)
        );
        fixture.BindRetiredSessionActor("actor-a");

        Assert.True(fixture.NotifyReplacement("actor-a"));
        await fixture.Lifetime.CallbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(1, fixture.Socket.DisconnectCount);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task Grace_Timer_Revalidates_The_Exact_Retired_Binding_Before_Close()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        var bindingToken = fixture.BindRetiredSessionActor("actor-a");

        Assert.True(fixture.NotifyReplacement("actor-a"));
        await fixture.Lifetime.CallbackTerminal.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Time.TimerScheduled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(() => fixture.Time.ActiveTimerCount == 1);
        fixture.Runtime.UnbindSessionActor("actor-a", fixture.Lifetime.Context, bindingToken);

        fixture.Time.Advance(TimeSpan.FromMilliseconds(100));
        await Task.Yield();
        Assert.Equal(0, fixture.Socket.DisconnectCount);
    }

    [Fact]
    public async Task Grace_Timer_After_Session_Dispose_Leaves_The_Closed_Session_Untouched()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        fixture.BindRetiredSessionActor("actor-a");

        Assert.True(fixture.NotifyReplacement("actor-a"));
        await fixture.Lifetime.CallbackTerminal.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Time.TimerScheduled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(() => fixture.Time.ActiveTimerCount == 1);
        await fixture.Session.DisposeAsync();
        var disconnectsAfterDispose = fixture.Socket.DisconnectCount;

        fixture.Time.Advance(TimeSpan.FromMilliseconds(100));
        await WaitUntilAsync(() => fixture.Time.ActiveTimerCount == 0);
        await Task.Yield();
        Assert.Equal(disconnectsAfterDispose, fixture.Socket.DisconnectCount);
    }

    [Fact]
    public async Task Physical_Close_Cleans_All_Retired_Actors_And_Preserves_The_Replacement()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        fixture.BindRetiredSessionActor("actor-a");
        fixture.BindRetiredSessionActor("actor-b");
        var newSessionRid = RoutingId.From("replacement-session");
        var replacementToken = ZLinkActorBoundSessionBindingToken.Native(newSessionRid);
        var oldToken = ZLinkActorBoundSessionBindingToken.Native(fixture.SessionRid);
        fixture.Runtime.BindActorSession(
            "actor-a",
            null,
            newSessionRid,
            replacementToken,
            objectGeneration: 1,
            authorityOwnerGeneration: 2,
            meshName: "actors",
            ownerLeaseGeneration: 2
        );
        fixture.Runtime.BindActorSession(
            "actor-b",
            null,
            fixture.SessionRid,
            oldToken,
            objectGeneration: 1,
            authorityOwnerGeneration: 1,
            meshName: "actors",
            ownerLeaseGeneration: 1
        );

        Assert.True(fixture.NotifyReplacement("actor-a"));
        await fixture.Lifetime.CallbackTerminal.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Time.TimerScheduled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(() => fixture.Time.ActiveTimerCount == 1);
        fixture.Time.Advance(TimeSpan.FromMilliseconds(100));
        await fixture.Socket.DisconnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await fixture.Session.DisposeAsync();

        Assert.True(fixture.Runtime.TryGetActorBoundSession("actor-a", out var replacement));
        Assert.Equal(newSessionRid, replacement.SessionRid);
        Assert.Equal(replacementToken, replacement.BindingToken);
        Assert.False(fixture.Runtime.TryGetActorBoundSession("actor-b", out _));
        Assert.False(
            fixture.Runtime.TryGetSessionActorBinding("actor-a", fixture.Lifetime.Context, out _)
        );
        Assert.False(
            fixture.Runtime.TryGetSessionActorBinding("actor-b", fixture.Lifetime.Context, out _)
        );
    }

    [Fact]
    public async Task Replacement_Transport_Reaches_Runtime_And_Requires_Exact_Owner_Fence()
    {
        var suffix = Guid.NewGuid().ToString("N");
        var targetRid = RoutingId.From($"replacement-target-{suffix}");
        var sourceRid = RoutingId.From($"replacement-source-{suffix}");
        var targetEndpoint = "tcp://127.0.0.1:0";
        var sourceEndpoint = "tcp://127.0.0.1:0";
        await using var target = await HostedReplacementFixture.CreateAsync(
            targetRid,
            targetEndpoint,
            ReplacementCallbackBehavior.Success
        );
        await using var source = await HostedReplacementFixture.CreateAsync(
            sourceRid,
            sourceEndpoint,
            ReplacementCallbackBehavior.Success
        );

        source.Node.ConnectPeer(targetRid, target.Endpoint);
        await WaitUntilAsync(() =>
            target.Node.MeshStatus().AdmittedPeerCount == 1
            && source.Node.MeshStatus().AdmittedPeerCount == 1
        );

        target.BindRetiredSessionActor("actor-a");
        var targetGeneration = target.Node.MeshStatus().LifecycleGeneration;
        var sourceGeneration = target
            .Node.MeshPeers()
            .Single(peer => peer.RoutingId == sourceRid)
            .LifecycleGeneration;
        var sourceSender =
            Assert.IsAssignableFrom<IZLinkBackendBoundSessionReplacementNotifications>(source.Node);

        ZLinkServiceWireCodec.BoundSessionReplacedRecord Record(
            string actorId = "actor-a",
            string sessionOwnerId = "",
            ulong? sessionOwnerLeaseGeneration = null,
            RoutingId? sessionRid = null,
            ulong? retiredBindingGeneration = null,
            RoutingId? authoritySourceNodeRid = null,
            ulong? authoritySourceNodeGeneration = null,
            ulong? sessionOwnerNodeGeneration = null
        ) =>
            new(
                new ZLinkServiceWireCodec.BoundSessionReplacedActorAuthority(
                    actorId,
                    ObjectGeneration: 1,
                    authoritySourceNodeRid ?? sourceRid,
                    authoritySourceNodeGeneration ?? sourceGeneration,
                    ExpectedAuthorityOwnerGeneration: 3,
                    ExpectedOwnerLeaseGeneration: 5
                ),
                new ZLinkServiceWireCodec.BoundSessionReplacedRetiredSession(
                    targetRid,
                    sessionOwnerNodeGeneration ?? targetGeneration,
                    string.IsNullOrEmpty(sessionOwnerId) ? target.SessionOwnerId : sessionOwnerId,
                    sessionOwnerLeaseGeneration ?? target.SessionOwnerLeaseGeneration,
                    sessionRid ?? target.SessionRid,
                    retiredBindingGeneration ?? target.BindingGeneration
                )
            );

        Assert.True(sourceSender.TrySendBoundSessionReplacedNotification(targetRid, Record()));
        await target.Lifetime.CallbackTerminal.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, Volatile.Read(ref target.Lifetime.CallbackCount));
        Assert.Equal(0, target.Socket.DisconnectCount);

        var invalidRecords = new[]
        {
            Record(authoritySourceNodeRid: RoutingId.From("forged-source")),
            Record(authoritySourceNodeGeneration: sourceGeneration + 1),
            Record(sessionOwnerNodeGeneration: targetGeneration + 1),
            Record(sessionOwnerId: "forged-owner"),
            Record(sessionOwnerLeaseGeneration: target.SessionOwnerLeaseGeneration + 1),
            Record(sessionRid: RoutingId.From("forged-session")),
            Record(retiredBindingGeneration: target.BindingGeneration + 1),
        };
        foreach (var invalid in invalidRecords)
        {
            Assert.True(sourceSender.TrySendBoundSessionReplacedNotification(targetRid, invalid));
        }

        target.BindRetiredSessionActor("actor-b", target.BindingGeneration + 1);
        Assert.True(
            sourceSender.TrySendBoundSessionReplacedNotification(
                targetRid,
                Record(actorId: "actor-b", retiredBindingGeneration: target.BindingGeneration + 1)
            )
        );
        await target.Lifetime.ActorBCallback.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // A third valid record is a serial transport/dispatch barrier.  Once
        // actor-c has entered the session executor, all earlier records from
        // this sender have been received and enqueued in order.
        target.BindRetiredSessionActor("actor-c", target.BindingGeneration + 2);
        Assert.True(
            sourceSender.TrySendBoundSessionReplacedNotification(
                targetRid,
                Record(actorId: "actor-c", retiredBindingGeneration: target.BindingGeneration + 2)
            )
        );
        await target.Lifetime.ActorCCallback.Task.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(
            new[] { "actor-a", "actor-b", "actor-c" },
            target.Lifetime.CallbackActorIds.ToArray()
        );
        Assert.Equal(3, Volatile.Read(ref target.Lifetime.CallbackCount));
        Assert.Equal(0, target.Socket.DisconnectCount);
    }

    [Fact]
    public async Task Retired_Binding_Lookup_Requires_Every_Owner_Fence_Field()
    {
        await using var fixture = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success
        );
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            new ZLinkLocationOptions().SessionRelocationSealTimeout
        );
        const string actorId = "actor-fence";
        const string bindingToken = "binding-fence";
        var actor = new ActorRef(actorId, 1, "actors", RoutingId.From("actor-node"));
        var bound = new ZLinkSessionActor(
            fixture.Lifetime.Context,
            actorId,
            fixture.SessionRid,
            bindingToken
        );
        var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        _ = await table.BindAsync(
            actorKey,
            fixture.Lifetime.Context,
            bindingToken,
            bound,
            ReplacementFixture.BindingGeneration,
            ZLinkSessionBindingRoute.Create(
                actor,
                "actors",
                targetNodeGeneration: 2,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 5
            ),
            ReplacementFixture.SessionOwnerNodeGeneration,
            ReplacementFixture.SessionOwnerNodeRid,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration
        );

        await AssertExactAsync(
            true,
            actorId,
            ReplacementFixture.SessionOwnerNodeRid,
            fixture.SessionRid,
            ReplacementFixture.SessionOwnerNodeGeneration,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration,
            ReplacementFixture.BindingGeneration
        );
        await AssertExactAsync(
            false,
            "other-actor",
            ReplacementFixture.SessionOwnerNodeRid,
            fixture.SessionRid,
            ReplacementFixture.SessionOwnerNodeGeneration,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration,
            ReplacementFixture.BindingGeneration
        );
        await AssertExactAsync(
            false,
            actorId,
            RoutingId.From("other-owner-node"),
            fixture.SessionRid,
            ReplacementFixture.SessionOwnerNodeGeneration,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration,
            ReplacementFixture.BindingGeneration
        );
        await AssertExactAsync(
            false,
            actorId,
            ReplacementFixture.SessionOwnerNodeRid,
            RoutingId.From("other-session"),
            ReplacementFixture.SessionOwnerNodeGeneration,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration,
            ReplacementFixture.BindingGeneration
        );
        await AssertExactAsync(
            false,
            actorId,
            ReplacementFixture.SessionOwnerNodeRid,
            fixture.SessionRid,
            ReplacementFixture.SessionOwnerNodeGeneration + 1,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration,
            ReplacementFixture.BindingGeneration
        );
        await AssertExactAsync(
            false,
            actorId,
            ReplacementFixture.SessionOwnerNodeRid,
            fixture.SessionRid,
            ReplacementFixture.SessionOwnerNodeGeneration,
            "other-owner",
            ReplacementFixture.SessionOwnerLeaseGeneration,
            ReplacementFixture.BindingGeneration
        );
        await AssertExactAsync(
            false,
            actorId,
            ReplacementFixture.SessionOwnerNodeRid,
            fixture.SessionRid,
            ReplacementFixture.SessionOwnerNodeGeneration,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration + 1,
            ReplacementFixture.BindingGeneration
        );
        await AssertExactAsync(
            false,
            actorId,
            ReplacementFixture.SessionOwnerNodeRid,
            fixture.SessionRid,
            ReplacementFixture.SessionOwnerNodeGeneration,
            ReplacementFixture.SessionOwnerId,
            ReplacementFixture.SessionOwnerLeaseGeneration,
            ReplacementFixture.BindingGeneration + 1
        );
        return;

        async Task AssertExactAsync(
            bool expected,
            string candidateActorId,
            RoutingId ownerNodeRid,
            RoutingId sessionRid,
            ulong ownerNodeGeneration,
            string ownerId,
            ulong ownerLeaseGeneration,
            ulong bindingGeneration
        )
        {
            Assert.Equal(
                expected,
                await table.GetExactRetiredBindingAsync(
                    candidateActorId,
                    ownerNodeRid,
                    sessionRid,
                    ownerNodeGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    bindingGeneration
                )
                    is not null
            );
        }
    }

    [Fact]
    public async Task Notification_Admission_Retries_Asynchronously_Until_Accepted()
    {
        var time = new ReplacementTimeProvider();
        var attempts = 0;

        var retry = ZLinkBoundSessionReplacementAdmissionRetry
            .RunAsync(
                () => Interlocked.Increment(ref attempts) == 3,
                TimeSpan.FromSeconds(1),
                time,
                CancellationToken.None
            )
            .AsTask();

        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.False(retry.IsCompleted);
        time.Advance(TimeSpan.FromMilliseconds(10));
        await WaitUntilAsync(() => Volatile.Read(ref attempts) == 2 && time.ActiveTimerCount == 1);
        time.Advance(TimeSpan.FromMilliseconds(10));

        Assert.True(await retry.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(3, Volatile.Read(ref attempts));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Notification_Admission_Stops_At_Its_Own_Deadline()
    {
        var time = new ReplacementTimeProvider();
        var attempts = 0;

        var retry = ZLinkBoundSessionReplacementAdmissionRetry
            .RunAsync(
                () =>
                {
                    Interlocked.Increment(ref attempts);
                    return false;
                },
                TimeSpan.FromMilliseconds(15),
                time,
                CancellationToken.None
            )
            .AsTask();

        time.Advance(TimeSpan.FromMilliseconds(10));
        await WaitUntilAsync(() => Volatile.Read(ref attempts) == 2 && time.ActiveTimerCount == 1);
        time.Advance(TimeSpan.FromMilliseconds(5));

        Assert.False(await retry.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(3, Volatile.Read(ref attempts));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    private static async Task WaitUntilAsync(Func<bool> predicate)
    {
        var deadlineTimeout = TimeSpan.FromSeconds(2);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (!predicate())
        {
            Assert.True(Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout);
            await Task.Delay(1);
        }
    }

    internal enum ReplacementCallbackBehavior
    {
        Success,
        ThrowOperationCanceled,
        WaitForDeadline,
    }

    private sealed class ReplacementSession(
        IZLinkSessionContext context,
        ReplacementLifetime lifetime
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = lifetime.Capture(context);

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref lifetime.DisconnectedCount);
            lifetime.Disconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public async ValueTask OnActorBindingReplacedAsync(
            string actorId,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref lifetime.CallbackCount);
            lifetime.CallbackActorIds.Enqueue(actorId);
            if (actorId == "actor-b")
                lifetime.ActorBCallback.TrySetResult();
            else if (actorId == "actor-c")
                lifetime.ActorCCallback.TrySetResult();
            lifetime.CallbackStarted.TrySetResult();
            if (lifetime.Behavior == ReplacementCallbackBehavior.WaitForDeadline)
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                return;
            }

            await Context.Client.Send(new ReplacementGuidance(actorId)).Async();
            lifetime.CallbackTerminal.TrySetResult();
            if (lifetime.Behavior == ReplacementCallbackBehavior.ThrowOperationCanceled)
                throw new OperationCanceledException("application callback failure");
        }

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            lifetime.Dispatches.Enqueue((dispatch.PacketName, dispatch.Actor));
            return ValueTask.CompletedTask;
        }
    }

    private sealed record ReplacementGuidance(string ActorId);

    internal sealed class ReplacementLifetime(ReplacementCallbackBehavior behavior)
    {
        public ReplacementCallbackBehavior Behavior { get; } = behavior;

        public ZLinkSessionContext Context { get; set; } = null!;

        internal IZLinkSessionContext Capture(IZLinkSessionContext context)
        {
            Context = Assert.IsType<ZLinkSessionContext>(context);
            return context;
        }

        public TaskCompletionSource CallbackStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CallbackTerminal { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ConcurrentQueue<string> CallbackActorIds { get; } = new();

        public ConcurrentQueue<(string PacketName, IZLinkSessionActor? Actor)> Dispatches { get; } =
            new();

        public TaskCompletionSource ActorBCallback { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ActorCCallback { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Disconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int CallbackCount;
        public int DisconnectedCount;
    }

    internal sealed class ReplacementFixture : IAsyncDisposable
    {
        internal const ulong BindingGeneration = 7;
        internal const ulong SessionOwnerNodeGeneration = 11;
        internal const string SessionOwnerId = "session-owner";
        internal const ulong SessionOwnerLeaseGeneration = 13;

        internal static readonly RoutingId SessionOwnerNodeRid = RoutingId.From(
            "session-owner-node"
        );

        private readonly ServiceProvider _provider;

        private ReplacementFixture(
            ServiceProvider provider,
            ZLinkFrameworkRuntime runtime,
            ReplacementTimeProvider time,
            ReplacementStreamSocket socket,
            ZLinkStreamSessionRuntime session,
            ReplacementLifetime lifetime,
            RoutingId sessionRid
        )
        {
            _provider = provider;
            Runtime = runtime;
            Time = time;
            Socket = socket;
            Session = session;
            Lifetime = lifetime;
            SessionRid = sessionRid;
        }

        internal ZLinkFrameworkRuntime Runtime { get; }
        internal ReplacementTimeProvider Time { get; }
        internal ReplacementStreamSocket Socket { get; }
        internal ZLinkStreamSessionRuntime Session { get; }
        internal ReplacementLifetime Lifetime { get; }
        internal RoutingId SessionRid { get; }

        internal void EnqueuePacket(
            ZlinkStreamMessageKind kind,
            string name,
            ushort? slot = null,
            uint? sequence = null
        )
        {
            var flags =
                (slot is not null ? ZlinkStreamHeaderFlags.HasActorSlot : 0)
                | (sequence is not null ? ZlinkStreamHeaderFlags.HasRequestSeq : 0);
            var header = new ZlinkStreamHeader(
                kind,
                ZlinkStreamCodec.Json,
                flags,
                sequence is { } value ? new ZlinkStreamRequestSeq(value) : null,
                name,
                ZlinkStreamMetadata.Empty,
                ActorSlot: slot
            );
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                Session.TryEnqueuePacket(
                    Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                    Message.From("{}"),
                    decoded: header
                )
            );
        }

        internal static async Task<ReplacementFixture> CreateAsync(
            ReplacementCallbackBehavior behavior,
            TimeSpan? sessionReplacementCallbackTimeout = null,
            ZLinkFrameworkRuntime? sharedRuntime = null,
            RoutingId? sessionRid = null
        )
        {
            var registration = new ZLinkFrameworkRegistration
            {
                DefaultRequestTimeout = TimeSpan.FromSeconds(5),
                SessionReplacementCallbackTimeout =
                    sessionReplacementCallbackTimeout ?? TimeSpan.FromSeconds(5),
            };
            registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            var lifetime = new ReplacementLifetime(behavior);
            ZLinkFrameworkRuntime runtime = null!;
            var services = new ServiceCollection()
                .AddSingleton(registration)
                .AddSingleton(lifetime)
                .AddSingleton(_ => runtime);
            var provider = services.BuildServiceProvider();
            runtime =
                sharedRuntime
                ?? new ZLinkFrameworkRuntime(
                    provider,
                    null!,
                    registration,
                    new ZLinkHandlerRegistry([]),
                    new ZLinkHandlerDispatcher(
                        provider.GetRequiredService<IServiceScopeFactory>(),
                        registration
                    )
                );
            var time = new ReplacementTimeProvider();
            var socket = new ReplacementStreamSocket();
            sessionRid ??= RoutingId.From("retired-session");
            var session = await ZLinkStreamSessionRuntime.CreateAsync(
                provider,
                socket,
                sessionRid.Value,
                typeof(ReplacementSession),
                static _ => { },
                "test",
                time
            );
            return new ReplacementFixture(
                provider,
                runtime,
                time,
                socket,
                session,
                lifetime,
                sessionRid.Value
            );
        }

        internal string BindRetiredSessionActor(string actorId, string? bindingToken = null)
        {
            bindingToken ??= $"binding-{actorId}";
            var actor = new ActorRef(actorId, 1, "actors", RoutingId.From("actor-owner"));
            var bound = new ZLinkSessionActor(Lifetime.Context, actorId, SessionRid, bindingToken);
            _ = Runtime.BindSessionActor(
                actorId,
                Lifetime.Context,
                bindingToken,
                bound,
                BindingGeneration,
                ZLinkSessionBindingRoute.Create(
                    actor,
                    "actors",
                    targetNodeGeneration: 2,
                    authorityOwnerGeneration: 3,
                    ownerLeaseGeneration: 5
                ),
                SessionOwnerNodeGeneration,
                SessionOwnerNodeRid,
                SessionOwnerId,
                SessionOwnerLeaseGeneration
            );
            return bindingToken;
        }

        internal bool NotifyReplacement(string actorId) =>
            Session.TryEnqueueActorBindingReplaced(
                actorId,
                SessionOwnerNodeRid,
                SessionOwnerNodeGeneration,
                SessionOwnerId,
                SessionOwnerLeaseGeneration,
                SessionRid,
                BindingGeneration
            );

        public async ValueTask DisposeAsync()
        {
            await Session.DisposeAsync();
            await _provider.DisposeAsync();
        }
    }

    internal sealed class HostedReplacementFixture : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly ZLinkLocationRuntime? _locationRuntime;

        private HostedReplacementFixture(
            ServiceProvider provider,
            ZLinkFrameworkRuntime runtime,
            IZLinkBackendSpotNode node,
            string endpoint,
            ReplacementTimeProvider time,
            ReplacementStreamSocket socket,
            ZLinkStreamSessionRuntime session,
            ReplacementLifetime lifetime,
            RoutingId sessionRid,
            ulong bindingGeneration,
            ZLinkLocationRuntime? locationRuntime
        )
        {
            _provider = provider;
            _locationRuntime = locationRuntime;
            Runtime = runtime;
            Node = node;
            Endpoint = node.Status().LocalEndpoint;
            Time = time;
            Socket = socket;
            Session = session;
            Lifetime = lifetime;
            SessionRid = sessionRid;
            BindingGeneration = bindingGeneration;
            SessionOwnerNodeRid = node.RoutingId;
            SessionOwnerNodeGeneration = node.MeshStatus().LifecycleGeneration;
            // Session-Actor binding §4: the identity is this host's descriptor value.
            var sessionOwner = runtime
                .GetSpotNodeRuntime("actors", node.RoutingId)
                .LocalSessionOwner;
            SessionOwnerId = sessionOwner?.OwnerId ?? "";
            SessionOwnerLeaseGeneration = sessionOwner?.LeaseGeneration ?? 0;
        }

        internal ZLinkFrameworkRuntime Runtime { get; }
        internal IZLinkBackendSpotNode Node { get; }
        internal string Endpoint { get; }
        internal ReplacementTimeProvider Time { get; }
        internal ReplacementStreamSocket Socket { get; }
        internal ZLinkStreamSessionRuntime Session { get; }
        internal ReplacementLifetime Lifetime { get; }
        internal RoutingId SessionRid { get; }
        internal ulong BindingGeneration { get; }
        internal RoutingId SessionOwnerNodeRid { get; }
        internal ulong SessionOwnerNodeGeneration { get; }
        internal string SessionOwnerId { get; }
        internal ulong SessionOwnerLeaseGeneration { get; }

        internal static async Task<HostedReplacementFixture> CreateAsync(
            RoutingId nodeRid,
            string endpoint,
            ReplacementCallbackBehavior behavior,
            bool withLocationStore = true,
            TimeSpan? callbackTimeout = null
        )
        {
            var registration = new ZLinkFrameworkRegistration
            {
                DefaultRequestTimeout = TimeSpan.FromSeconds(5),
                ImplicitHandlerAutoRegistrationEnabled = false,
            };
            if (callbackTimeout is { } timeout)
                registration.SessionReplacementCallbackTimeout = timeout;
            registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            registration.SpotNodes["actors"] = new ZLinkSpotNodeRegistration
            {
                SpotNodeName = "actors",
                RoutingId = nodeRid,
                Router = new ZLinkSpotRouterCapabilityRegistration { BindEndpoint = endpoint },
            };

            var lifetime = new ReplacementLifetime(behavior);
            ZLinkFrameworkRuntime runtime = null!;
            var serviceCollection = new ServiceCollection()
                .AddSingleton(registration)
                .AddSingleton(lifetime)
                .AddSingleton(_ => runtime);
            ZLinkLocationRuntime? locationRuntime = null;
            if (withLocationStore)
            {
                // A live host publishes its owner token through the Location Store.
                var locationTime = new ManualTimeProvider();
                var locationProvider = new ZLinkInMemoryProviderLocationStore(locationTime);
                var locationStore = new ZLinkProviderLocationRepository(locationProvider);
                var locationOptions = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
                var leaseTracker = new ZLinkOwnerLeaseTracker(
                    locationStore,
                    locationOptions,
                    locationTime
                );
                var locationResolvers = new ZLinkStoreLocationResolvers(
                    locationStore,
                    leaseTracker,
                    options: locationOptions
                );
                locationRuntime = new ZLinkLocationRuntime(
                    locationOptions,
                    locationStore,
                    locationTime
                );
                Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
                serviceCollection
                    .AddSingleton(locationRuntime)
                    .AddSingleton(new ZLinkLocationLifecycle(locationRuntime, locationResolvers))
                    .AddSingleton(leaseTracker)
                    .AddSingleton(locationResolvers)
                    .AddSingleton<IZLinkMeshNodeLocationResolver>(locationResolvers);
                registration.Locations.StoreInstance = locationProvider;
            }
            var services = serviceCollection.BuildServiceProvider();
            runtime = new ZLinkFrameworkRuntime(
                services,
                new ZLinkDotNetBackendAdapterFactory(),
                registration,
                new ZLinkHandlerRegistry([]),
                new ZLinkHandlerDispatcher(
                    services.GetRequiredService<IServiceScopeFactory>(),
                    registration
                )
            );
            await runtime.StartAsync(CancellationToken.None);

            var node = runtime.GetSpotNodeRuntime("actors", nodeRid).Node;
            var time = new ReplacementTimeProvider();
            var socket = new ReplacementStreamSocket();
            var sessionRid = RoutingId.From($"retired-session-{nodeRid.ToHex()}");
            var session = await ZLinkStreamSessionRuntime.CreateAsync(
                services,
                socket,
                sessionRid,
                typeof(ReplacementSession),
                static _ => { },
                "test",
                time
            );
            return new HostedReplacementFixture(
                services,
                runtime,
                node,
                endpoint,
                time,
                socket,
                session,
                lifetime,
                sessionRid,
                bindingGeneration: 7,
                locationRuntime
            );
        }

        internal void BindRetiredSessionActor(string actorId, ulong? bindingGeneration = null)
        {
            var bindingToken = $"binding-{actorId}";
            var exactBindingGeneration = bindingGeneration ?? BindingGeneration;
            var actor = new ActorRef(actorId, 1, "actors", RoutingId.From("actor-owner"));
            var bound = new ZLinkSessionActor(Lifetime.Context, actorId, SessionRid, bindingToken);
            _ = Runtime.BindSessionActor(
                actorId,
                Lifetime.Context,
                bindingToken,
                bound,
                exactBindingGeneration,
                ZLinkSessionBindingRoute.Create(
                    actor,
                    "actors",
                    targetNodeGeneration: 2,
                    authorityOwnerGeneration: 3,
                    ownerLeaseGeneration: 5
                ),
                SessionOwnerNodeGeneration,
                SessionOwnerNodeRid,
                SessionOwnerId,
                SessionOwnerLeaseGeneration
            );
        }

        public async ValueTask DisposeAsync()
        {
            await Session.DisposeAsync();
            await Runtime.StopAsync(CancellationToken.None);
            if (_locationRuntime is not null)
                await _locationRuntime.DisposeAsync();
            await _provider.DisposeAsync();
        }
    }

    internal sealed class ReplacementStreamSocket : IZLinkBackendStreamSocket
    {
        private int _disconnectCount;
        private int _sendCount;

        internal int DisconnectCount => Volatile.Read(ref _disconnectCount);
        internal int SendCount => Volatile.Read(ref _sendCount);

        internal TaskCompletionSource DisconnectStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource FrameSent { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal ConcurrentQueue<byte[]> SentFrames { get; } = new();

        public void Bind(string endpoint) { }

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) { }

        public IZLinkBackendSocketPoller CreateReceivePoller() => throw new NotSupportedException();

        public bool RecvPacket(
            out ZLinkBackendStreamReceive? received,
            RecvFlags flags = RecvFlags.None
        )
        {
            received = null;
            return false;
        }

        public Task SendAsync(
            RoutingId routingId,
            Message payload,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            SentFrames.Enqueue(payload.AsReadOnlyMemory().ToArray());
            Interlocked.Increment(ref _sendCount);
            FrameSent.TrySetResult();
            payload.Dispose();
            return Task.CompletedTask;
        }

        public void DisconnectPeer(RoutingId routingId)
        {
            Interlocked.Increment(ref _disconnectCount);
            DisconnectStarted.TrySetResult();
        }

        public ValueTask BindActorAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask UnbindActorAsync(
            RoutingId sessionRid,
            string actorId,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public bool SendBoundActor(
            RoutingId sessionRid,
            string actorId,
            IReadOnlyList<Message> parts,
            SendFlags flags
        ) => true;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    internal sealed class ReplacementTimeProvider : TimeProvider
    {
        private readonly object _gate = new();
        private readonly HashSet<ReplacementTimer> _timers = [];
        private long _timestamp;

        internal TaskCompletionSource TimerScheduled { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int ActiveTimerCount
        {
            get
            {
                lock (_gate)
                    return _timers.Count(timer => timer.IsScheduled);
            }
        }

        public override long GetTimestamp() => Volatile.Read(ref _timestamp);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var timer = new ReplacementTimer(this, callback, state);
            lock (_gate)
            {
                _timers.Add(timer);
                timer.ChangeCore(_timestamp, dueTime, period);
            }
            TimerScheduled.TrySetResult();
            return timer;
        }

        internal void Advance(TimeSpan delta)
        {
            if (delta < TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(delta));
            List<(TimerCallback Callback, object? State)> due = [];
            lock (_gate)
            {
                _timestamp = checked(_timestamp + delta.Ticks);
                foreach (var timer in _timers)
                {
                    if (timer.TryTakeDue(_timestamp, out var callback))
                        due.Add(callback);
                }
            }
            foreach (var callback in due)
                callback.Callback(callback.State);
        }

        private sealed class ReplacementTimer(
            ReplacementTimeProvider owner,
            TimerCallback callback,
            object? state
        ) : ITimer
        {
            private long? _dueAt;
            private TimeSpan _period;
            private bool _disposed;

            internal bool IsScheduled => !_disposed && _dueAt.HasValue;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner._gate)
                {
                    if (_disposed)
                        return false;
                    ChangeCore(owner._timestamp, dueTime, period);
                    return true;
                }
            }

            internal void ChangeCore(long now, TimeSpan dueTime, TimeSpan period)
            {
                _period = period;
                _dueAt = dueTime == Timeout.InfiniteTimeSpan ? null : checked(now + dueTime.Ticks);
            }

            internal bool TryTakeDue(long now, out (TimerCallback Callback, object? State) due)
            {
                if (_disposed || _dueAt is not { } dueAt || dueAt > now)
                {
                    due = default;
                    return false;
                }
                _dueAt =
                    _period > TimeSpan.Zero && _period != Timeout.InfiniteTimeSpan
                        ? checked(now + _period.Ticks)
                        : null;
                due = (callback, state);
                return true;
            }

            public void Dispose()
            {
                lock (owner._gate)
                {
                    if (_disposed)
                        return;
                    _disposed = true;
                    _dueAt = null;
                    owner._timers.Remove(this);
                }
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
