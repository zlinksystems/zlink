using System.Text;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class HeldWorkResumeTests
{
    [Fact]
    public void RemoteActorWireDeadlineRoundTripsAndOmitsWhenAbsent()
    {
        var clock = new ControllableTimeProvider();
        var deadlineUnixMs = checked(
            (ulong)clock.GetUtcNow().AddSeconds(5).ToUnixTimeMilliseconds()
        );
        var actor = new ActorRef("member", 1, "held-work", RoutingId.From("dst"));

        var withDeadline = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: 11,
            new MeshOperationId(2, 11),
            actor,
            targetGeneration: 3,
            authorityGeneration: 4,
            leaseGeneration: 5,
            payloadBytes: 8,
            deadlineUnixMs: deadlineUnixMs
        );
        Assert.True(withDeadline.ActorRequest.HasDeadlineUnixMs);
        Assert.Equal(deadlineUnixMs, withDeadline.ActorRequest.DeadlineUnixMs);

        var projected = ZLinkServiceWireCodec.ProjectStateful(withDeadline, "held-work", clock);
        Assert.Equal(deadlineUnixMs, projected.DeadlineUnixMs);
        Assert.True(projected.HasResolvedRequestDeadline);
        Assert.NotNull(projected.ReceivedRequestDeadline);

        var withoutDeadline = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: 12,
            new MeshOperationId(2, 12),
            actor,
            targetGeneration: 3,
            authorityGeneration: 4,
            leaseGeneration: 5,
            payloadBytes: 8,
            deadlineUnixMs: null
        );
        Assert.False(withoutDeadline.ActorRequest.HasDeadlineUnixMs);

        var projectedWithout = ZLinkServiceWireCodec.ProjectStateful(
            withoutDeadline,
            "held-work",
            clock
        );
        Assert.Equal(0UL, projectedWithout.DeadlineUnixMs);
        Assert.True(projectedWithout.HasResolvedRequestDeadline);
        Assert.Null(projectedWithout.ReceivedRequestDeadline);

        // Already expired at decode time -> ReceivedRequestDeadline is null.
        clock.Advance(TimeSpan.FromSeconds(10));
        var projectedExpired = ZLinkServiceWireCodec.ProjectStateful(
            withDeadline,
            "held-work",
            clock
        );
        Assert.Equal(deadlineUnixMs, projectedExpired.DeadlineUnixMs);
        Assert.True(projectedExpired.HasResolvedRequestDeadline);
        Assert.Null(projectedExpired.ReceivedRequestDeadline);
    }

    [Fact]
    public void RelayedActorRequestWithoutDeadlineRemainsOmittedOnWire()
    {
        var clock = new ControllableTimeProvider();
        var actor = new ActorRef("member", 1, "held-work", RoutingId.From("hop1"));
        var incomingWire = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: 21,
            new MeshOperationId(3, 21),
            actor,
            targetGeneration: 2,
            authorityGeneration: 3,
            leaseGeneration: 4,
            payloadBytes: 8,
            deadlineUnixMs: null
        );
        Assert.False(incomingWire.ActorRequest.HasDeadlineUnixMs);

        var incoming = ZLinkServiceWireCodec.ProjectStateful(incomingWire, "held-work", clock);
        var routeContext = new ZLinkBackendActorRouteContext(
            incoming.OperationId,
            incoming.MessageFollowHopCount,
            incoming.TargetNodeGeneration,
            incoming.AuthorityOwnerGeneration,
            incoming.OwnerLeaseGeneration,
            ReplyRequestId: incoming.Correlation,
            ReplyFlags: 1u,
            DeadlineUnixMs: incoming.DeadlineUnixMs
        );
        var followRoute = new ZLinkActorMessageFollowRoute(
            new ZLinkBackendActorRef(RoutingId.From("hop1"), "member", 1),
            new ZLinkBackendActorRef(RoutingId.From("hop2"), "member", 1),
            "held-work",
            SourceNodeGeneration: 2,
            SourceAuthorityOwnerGeneration: 3,
            SourceOwnerLeaseGeneration: 4,
            TargetNodeGeneration: 5,
            TargetAuthorityOwnerGeneration: 6,
            TargetOwnerLeaseGeneration: 7,
            Lease: default
        );
        var advanced = ZLinkActorMessageFollower.AdvanceRoute(
            followRoute,
            routeContext,
            incoming.Correlation,
            1u
        );
        Assert.Equal(0UL, advanced.DeadlineUnixMs);

        var relayedWire = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: advanced.ReplyRequestId,
            advanced.OperationId,
            new ActorRef("member", 1, "held-work", RoutingId.From("hop2")),
            advanced.TargetNodeGeneration,
            advanced.AuthorityOwnerGeneration,
            advanced.OwnerLeaseGeneration,
            payloadBytes: 8,
            hop: advanced.MessageFollowHopCount,
            deadlineUnixMs: advanced.DeadlineUnixMs > 0 ? advanced.DeadlineUnixMs : null
        );
        Assert.False(relayedWire.ActorRequest.HasDeadlineUnixMs);
    }

    [Fact]
    public void RelayedActorRequestPreservesOriginalDeadlineAcrossTwoHops()
    {
        var clock = new ControllableTimeProvider();
        var originalDeadline = checked(
            (ulong)clock.GetUtcNow().AddSeconds(30).ToUnixTimeMilliseconds()
        );
        var initialWire = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: 31,
            new MeshOperationId(4, 31),
            new ActorRef("member", 1, "held-work", RoutingId.From("hop0")),
            targetGeneration: 1,
            authorityGeneration: 1,
            leaseGeneration: 1,
            payloadBytes: 8,
            deadlineUnixMs: originalDeadline
        );

        // Hop 1 after clock advances
        clock.Advance(TimeSpan.FromSeconds(5));
        var hop1Incoming = ZLinkServiceWireCodec.ProjectStateful(initialWire, "held-work", clock);
        var hop1Context = new ZLinkBackendActorRouteContext(
            hop1Incoming.OperationId,
            hop1Incoming.MessageFollowHopCount,
            hop1Incoming.TargetNodeGeneration,
            hop1Incoming.AuthorityOwnerGeneration,
            hop1Incoming.OwnerLeaseGeneration,
            ReplyRequestId: hop1Incoming.Correlation,
            ReplyFlags: 1u,
            DeadlineUnixMs: hop1Incoming.DeadlineUnixMs
        );
        var hop1Advanced = ZLinkActorMessageFollower.AdvanceRoute(
            new ZLinkActorMessageFollowRoute(
                new ZLinkBackendActorRef(RoutingId.From("hop0"), "member", 1),
                new ZLinkBackendActorRef(RoutingId.From("hop1"), "member", 1),
                "held-work",
                1,
                1,
                1,
                2,
                2,
                2,
                default
            ),
            hop1Context,
            hop1Incoming.Correlation,
            1u
        );
        var hop1Wire = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: hop1Advanced.ReplyRequestId,
            hop1Advanced.OperationId,
            new ActorRef("member", 1, "held-work", RoutingId.From("hop1")),
            hop1Advanced.TargetNodeGeneration,
            hop1Advanced.AuthorityOwnerGeneration,
            hop1Advanced.OwnerLeaseGeneration,
            payloadBytes: 8,
            hop: hop1Advanced.MessageFollowHopCount,
            deadlineUnixMs: hop1Advanced.DeadlineUnixMs > 0 ? hop1Advanced.DeadlineUnixMs : null
        );
        Assert.True(hop1Wire.ActorRequest.HasDeadlineUnixMs);
        Assert.Equal(originalDeadline, hop1Wire.ActorRequest.DeadlineUnixMs);

        // Hop 2 after clock advances again
        clock.Advance(TimeSpan.FromSeconds(5));
        var hop2Incoming = ZLinkServiceWireCodec.ProjectStateful(hop1Wire, "held-work", clock);
        var hop2Context = new ZLinkBackendActorRouteContext(
            hop2Incoming.OperationId,
            hop2Incoming.MessageFollowHopCount,
            hop2Incoming.TargetNodeGeneration,
            hop2Incoming.AuthorityOwnerGeneration,
            hop2Incoming.OwnerLeaseGeneration,
            ReplyRequestId: hop2Incoming.Correlation,
            ReplyFlags: 1u,
            DeadlineUnixMs: hop2Incoming.DeadlineUnixMs
        );
        var hop2Advanced = ZLinkActorMessageFollower.AdvanceRoute(
            new ZLinkActorMessageFollowRoute(
                new ZLinkBackendActorRef(RoutingId.From("hop1"), "member", 1),
                new ZLinkBackendActorRef(RoutingId.From("hop2"), "member", 1),
                "held-work",
                2,
                2,
                2,
                3,
                3,
                3,
                default
            ),
            hop2Context,
            hop2Incoming.Correlation,
            1u
        );
        var hop2Wire = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: hop2Advanced.ReplyRequestId,
            hop2Advanced.OperationId,
            new ActorRef("member", 1, "held-work", RoutingId.From("hop2")),
            hop2Advanced.TargetNodeGeneration,
            hop2Advanced.AuthorityOwnerGeneration,
            hop2Advanced.OwnerLeaseGeneration,
            payloadBytes: 8,
            hop: hop2Advanced.MessageFollowHopCount,
            deadlineUnixMs: hop2Advanced.DeadlineUnixMs > 0 ? hop2Advanced.DeadlineUnixMs : null
        );
        Assert.True(hop2Wire.ActorRequest.HasDeadlineUnixMs);
        Assert.Equal(originalDeadline, hop2Wire.ActorRequest.DeadlineUnixMs);
        Assert.Equal(2u, hop2Wire.ActorRequest.MessageFollowHopCount);
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task RemoteActorRequestExpiredWhilePausedReturnsDeadlineExceededAndReleasesPermit(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        var deadlineUnixMs = checked(
            (ulong)host.Clock.GetUtcNow().AddSeconds(1).ToUnixTimeMilliseconds()
        );
        var wire = CreateRemoteActorRequestWire(host, correlation: 41, deadlineUnixMs);
        var stateful = ZLinkServiceWireCodec.ProjectStateful(wire, "held-work", host.Clock);

        var (replyTask, dispatchTask) = await AdmitRemoteFrameWhilePausedAsync(
            host,
            stateful,
            advanceBeforeAdmit: TimeSpan.Zero
        );
        await host.ConfirmAllAsync();
        await dispatchTask.WaitAsync(Limit);

        var replyParts = await replyTask.WaitAsync(Limit);
        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkActorReplyDecoder.DecodeTerminal(replyParts, captureFlow: false)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.Equal(0, host.Probe.Asked);
        await host.FlushMemberQueuesAsync();
        Assert.Equal(0, host.Actor._dispatchMailbox.PendingRequestCount);
        Assert.Equal("count", await host.Ask("count").WaitAsync(Limit));
        Assert.Equal(1, host.Probe.Asked);
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task RemoteActorRequestExpiredInReceiveQueueRunsHandlerZeroTimes(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var host = await RecoveryHost.StartAsync(mode);
        var deadlineUnixMs = checked(
            (ulong)host.Clock.GetUtcNow().AddSeconds(1).ToUnixTimeMilliseconds()
        );
        var wire = CreateRemoteActorRequestWire(host, correlation: 51, deadlineUnixMs);
        // Decoded while remaining > 0.
        var stateful = ZLinkServiceWireCodec.ProjectStateful(wire, "held-work", host.Clock);
        Assert.NotNull(stateful.ReceivedRequestDeadline);

        // Simulate waiting in receive queue past the deadline BEFORE AdmitInbound runs.
        var (replyTask, dispatchTask) = await AdmitRemoteFrameWhilePausedAsync(
            host,
            stateful,
            advanceBeforeAdmit: TimeSpan.FromSeconds(2)
        );
        await host.ConfirmAllAsync();
        await dispatchTask.WaitAsync(Limit);

        var replyParts = await replyTask.WaitAsync(Limit);
        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkActorReplyDecoder.DecodeTerminal(replyParts, captureFlow: false)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.Equal(0, host.Probe.Asked);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoteActorRequestWithoutDeadlineOrExpiredAtArrivalRunsOnceAfterPause(
        bool omitDeadline
    )
    {
        await using var host = await RecoveryHost.StartAsync(ZLinkUserSpotExecutionMode.PerActor);
        ulong? deadlineUnixMs = omitDeadline
            ? null
            : checked((ulong)host.Clock.GetUtcNow().AddSeconds(-1).ToUnixTimeMilliseconds());
        var wire = CreateRemoteActorRequestWire(host, correlation: 61, deadlineUnixMs);
        var stateful = ZLinkServiceWireCodec.ProjectStateful(wire, "held-work", host.Clock);
        Assert.Null(stateful.ReceivedRequestDeadline);

        var (replyTask, dispatchTask) = await AdmitRemoteFrameWhilePausedAsync(
            host,
            stateful,
            advanceBeforeAdmit: TimeSpan.Zero
        );
        await host.ConfirmAllAsync();
        await dispatchTask.WaitAsync(Limit);

        var replyParts = await replyTask.WaitAsync(Limit);
        ZLinkActorReplyDecoder.DecodeTerminal(replyParts, captureFlow: false);
        Assert.Equal(1, host.Probe.Asked);
    }

    [Fact]
    public async Task SessionDisconnectedControlRequestIsNotDroppedByHeldExpiration()
    {
        await using var host = await RecoveryHost.StartAsync(ZLinkUserSpotExecutionMode.PerActor);
        var actorRef = host.Actor.NativeActorRef!.Value;
        var remoteNode = RoutingId.From("remote-session-host");
        var sessionRid = RoutingId.From("session-1");
        var deadlineUnixMs = checked(
            (ulong)host.Clock.GetUtcNow().AddSeconds(1).ToUnixTimeMilliseconds()
        );
        var routeContext = new ZLinkBackendActorRouteContext(
            new MeshOperationId(9, 71),
            MessageFollowHopCount: 0,
            TargetNodeGeneration: 1,
            AuthorityOwnerGeneration: 1,
            OwnerLeaseGeneration: 1,
            ReplyRequestId: 71,
            ReplyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            DeadlineUnixMs: deadlineUnixMs,
            IsBoundSessionRoute: true,
            BoundSession: ZLinkServiceWireCodec.CreateActorBoundSessionTail(sessionRid, 1, 1)
        )
        {
            IsDisconnectNotification = true,
        };
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(71),
            ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
            ZlinkStreamMetadata.Empty
        );
        var body = Message.From(
            ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(remoteNode, 1, 1)
        );
        var replyTcs = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var frame = new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Remote,
            actorRef,
            actorRef,
            remoteNode,
            sessionRid,
            requestId: 71,
            flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            routeContext,
            header,
            body,
            sourceNodeGeneration: 1,
            requestSource: null,
            directReply: parts =>
            {
                var copy = new Message[parts.Count];
                for (var i = 0; i < parts.Count; i++)
                    copy[i] = parts[i].Copy();
                replyTcs.TrySetResult(copy);
                return SubmitResult.Ok;
            }
        );

        var pipeline = new ZLinkActorInboundPipeline(
            host.Runtime,
            new ZLinkEntrySpotActorInboundEndpoint(host.Runtime),
            "held-work"
        );
        Task? dispatchTask = null;
        var lane = await host.OccupyMailboxLaneAsync();
        pipeline.AdmitInbound(
            new ZLinkSpotActorFrameBatch([frame]),
            (batch, admission) =>
            {
                Assert.Null(frame.RequestDeadline);
                dispatchTask = Task.Run(async () =>
                {
                    using (admission.Lease)
                        await pipeline.DispatchAsync(batch, CancellationToken.None);
                });
                return true;
            }
        );
        Assert.NotNull(dispatchTask);
        await host.PauseAsync();
        await lane.ReleaseAsync();
        await host.ConfirmAllAsync();
        await dispatchTask!.WaitAsync(Limit);

        var replyParts = await replyTcs.Task.WaitAsync(Limit);
        // Must succeed (empty ok reply), NOT throw DeadlineExceeded.
        ZLinkActorReplyDecoder.DecodeTerminal(replyParts, captureFlow: false);
    }

    [Theory]
    [InlineData(-365)]
    [InlineData(365)]
    public async Task FallbackDeadlineUsesSystemUtcWhenExecutionClockUtcDiffers(int clockOffsetDays)
    {
        await using var host = await RecoveryHost.StartAsync(
            ZLinkUserSpotExecutionMode.PerActor,
            initialUtcNow: DateTimeOffset.UtcNow.AddDays(clockOffsetDays)
        );
        var deadlineUnixMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(1).ToUnixTimeMilliseconds()
        );
        var wire = CreateRemoteActorRequestWire(host, correlation: 72, deadlineUnixMs);
        var stateful = ZLinkServiceWireCodec.ProjectStateful(wire, "held-work", host.Clock) with
        {
            ReceivedRequestDeadline = null,
            HasResolvedRequestDeadline = false,
        };

        var (replyTask, dispatchTask) = await AdmitRemoteFrameWhilePausedAsync(
            host,
            stateful,
            advanceBeforeAdmit: TimeSpan.Zero
        );

        host.Clock.Advance(TimeSpan.FromSeconds(2));
        await host.ConfirmAllAsync();
        await dispatchTask.WaitAsync(Limit);

        var replyParts = await replyTask.WaitAsync(Limit);
        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkActorReplyDecoder.DecodeTerminal(replyParts, captureFlow: false)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.Equal(0, host.Probe.Asked);
    }

    private static Pb.ServiceRecord CreateRemoteActorRequestWire(
        RecoveryHost host,
        ulong correlation,
        ulong? deadlineUnixMs
    )
    {
        var actorRef = host.Actor.NativeActorRef!.Value;
        return ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: correlation,
            new MeshOperationId(7, correlation),
            new ActorRef(actorRef.ActorId, actorRef.Generation, "held-work", actorRef.NodeRid),
            targetGeneration: 1,
            authorityGeneration: 1,
            leaseGeneration: 1,
            payloadBytes: 16,
            deadlineUnixMs: deadlineUnixMs
        );
    }

    private static async Task<(
        Task<IReadOnlyList<Message>> Reply,
        Task Dispatch
    )> AdmitRemoteFrameWhilePausedAsync(
        RecoveryHost host,
        ZLinkServiceWireCodec.StatefulRecord stateful,
        TimeSpan advanceBeforeAdmit
    )
    {
        var actorRef = host.Actor.NativeActorRef!.Value;
        var remoteNode = RoutingId.From("remote-caller-host");
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "remote-owner",
            1,
            remoteNode,
            1
        );
        var routeContext = new ZLinkBackendActorRouteContext(
            stateful.OperationId,
            stateful.MessageFollowHopCount,
            stateful.TargetNodeGeneration,
            stateful.AuthorityOwnerGeneration,
            stateful.OwnerLeaseGeneration,
            ReplyRequestId: stateful.Correlation,
            ReplyFlags: 1u,
            DeadlineUnixMs: stateful.DeadlineUnixMs,
            IsBoundSessionRoute: stateful.BoundSession is not null,
            BoundSession: stateful.BoundSession
        )
        {
            RequestDeadline = stateful.ReceivedRequestDeadline,
            HasResolvedRequestDeadline = stateful.HasResolvedRequestDeadline,
        };
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(stateful.Correlation),
            nameof(String),
            ZlinkStreamMetadata.Empty
        );
        var body = Message.From(Encoding.UTF8.GetBytes("\"count\""));
        var replyTcs = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var frame = new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Remote,
            actorRef,
            actorRef,
            remoteNode,
            default,
            requestId: stateful.Correlation,
            flags: 1u,
            routeContext,
            header,
            body,
            sourceNodeGeneration: 1,
            requestSource: requestSource,
            directReply: parts =>
            {
                var copy = new Message[parts.Count];
                for (var i = 0; i < parts.Count; i++)
                    copy[i] = parts[i].Copy();
                replyTcs.TrySetResult(copy);
                return SubmitResult.Ok;
            }
        );

        if (advanceBeforeAdmit > TimeSpan.Zero)
            host.Clock.Advance(advanceBeforeAdmit);

        var pipeline = new ZLinkActorInboundPipeline(
            host.Runtime,
            new ZLinkEntrySpotActorInboundEndpoint(host.Runtime),
            "held-work"
        );
        var lane = await host.OccupyMailboxLaneAsync();
        var dispatched = host.Probe.ObserveDispatch();
        Task? dispatchTask = null;
        pipeline.AdmitInbound(
            new ZLinkSpotActorFrameBatch([frame]),
            (batch, admission) =>
            {
                dispatchTask = Task.Run(async () =>
                {
                    using (admission.Lease)
                        await pipeline.DispatchAsync(batch, CancellationToken.None);
                });
                return true;
            }
        );
        Assert.NotNull(dispatchTask);
        await dispatched.WaitAsync(Limit);
        await host.PauseAsync();
        await lane.ReleaseAsync();
        Assert.True(
            SpinWait.SpinUntil(() => host.Actor._dispatchMailbox.PendingRequestCount == 1, Limit)
        );
        return (replyTcs.Task, dispatchTask!);
    }
}
