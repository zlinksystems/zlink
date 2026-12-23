// SPDX-License-Identifier: Elastic-2.0

using System.Collections.Concurrent;
using System.Text.Json;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

// One turn accepts a frame: a capture takes it or the Actor FIFO does. A frame in the FIFO then has
// exactly one end: its handler, an answer, or the handoff that moves it. Each test forces one order.
public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_SealLeavesARunningPushAndMovesItsBatchSibling(
        ZLinkUserSpotExecutionMode? mode
    )
    {
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8)
        );
        await using var actor = await StartActorQueueAsync(mode);
        var payload = new CountingOwner();
        // The handler of "first" keeps its turn until the release.
        await actor.PushAsync(
            ["first", "p1"],
            new ZLinkApplicationJobQueueRecordOwner(payload, await AcquireQueuedPermitAsync(jobs))
        );
        await actor.Probe.ActorAFirstStarted.Task.WaitAsync(ActorQueueWait);

        actor.State.Handoff.BeginCapture();

        Assert.Equal<string[]>(["p1"], CapturedValues(actor.State));
        Assert.Equal(0, payload.Disposed);
        actor.Release();
        await actor.RanAsync([]);
        await EventuallyAsync(() => payload.Disposed != 0 && jobs.GetStatus().PermitsInUse == 0);
        await actor.RestoreAsync();
        await actor.RanAsync(["p1"]);
        Assert.Equal(1, payload.Disposed);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_SealMovesThePushWhoseTurnHasNotReachedItsHandler(
        ZLinkUserSpotExecutionMode? mode
    )
    {
        await using var actor = await StartActorQueueAsync(mode);
        await actor.HoldAsync();
        var payload = new CountingOwner();
        await actor.PushAsync(["p1"], payload);
        await actor.PushAsync("p2");
        // The turn of p1 passes its capture check and stops where it selects the placement.
        await actor.State._gate.WaitAsync();
        try
        {
            actor.Release();
            await EventuallyAsync(() => actor.State._unstartedFrame is not null);

            actor.State.Handoff.BeginCapture();
            await actor.PushAsync("late");

            Assert.Equal<string[]>(["p1", "p2", "late"], CapturedValues(actor.State));
            Assert.Equal(0, payload.Disposed);
        }
        finally
        {
            actor.State._gate.Release();
        }

        await actor.IdleAsync();
        await actor.RanAsync([]);
        Assert.Equal(1, payload.Disposed);
        await actor.RestoreAsync();
        await actor.RanAsync(["p1", "p2", "late"]);
    }

    [Fact]
    public async Task ActorQueue_SealMovesThePushThatASharedConsumerJustUnlinked()
    {
        await using var actor = await StartActorQueueAsync(ZLinkUserSpotExecutionMode.SpotWide);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        await actor.PushAsync("p2");
        var queue = actor.State._dispatchMailbox._queue;
        var sealedNow = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        // The consumer took p1 out of the queue and has not claimed it yet.
        queue.ConsumerSelected = () =>
        {
            var linked = 0;
            _ = queue.HasPendingAcceptedState(_ =>
            {
                linked++;
                return false;
            });
            if (linked != 1)
                return;
            queue.ConsumerSelected = null;
            actor.State.Handoff.BeginCapture();
            sealedNow.SetResult();
        };
        Assert.True(queue.HasSharedConsumer);
        actor.Release();
        await sealedNow.Task.WaitAsync(ActorQueueWait);

        Assert.Equal<string[]>(["p1", "p2"], CapturedValues(actor.State));
        await actor.IdleAsync();
        await actor.RanAsync([]);
        await actor.RestoreAsync();
        await actor.RanAsync(["p1", "p2"]);
    }

    // The arrival was read before the seal and is accepted after it, at each later boundary.
    [Theory]
    [InlineData("sealed")]
    [InlineData("held")]
    [InlineData("frozen")]
    [InlineData("cutover")]
    public async Task ActorQueue_PushAcceptedAfterTheSealFollowsTheMovedOnes(string boundary)
    {
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8)
        );
        await using var actor = await StartActorQueueAsync(null);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        var overlapping = ZLinkActorHandoffIngress.ReadFrames(
            ZLinkApplicationJobOrigin.Remote,
            actor.Runtime,
            actor.PushParts(["overlapping"]),
            new ZLinkApplicationJobQueueRecordOwner(null, await AcquireQueuedPermitAsync(jobs))
        );
        var handoff = actor.State.Handoff;
        handoff.BeginCapture();
        if (boundary != "sealed")
            handoff.SealCapture();
        if (boundary is "frozen" or "cutover")
            _ = handoff.FreezeCaptureCommitBoundary();
        if (boundary == "cutover")
            Assert.Empty(actor.CutOver(committedFrameCount: 1));

        new ZLinkActorInboundPipeline(
            actor.Runtime,
            new ZLinkEntrySpotActorInboundEndpoint(actor.Runtime),
            "entry"
        ).AdmitInbound(overlapping, open: true);
        await EventuallyAsync(() => jobs.GetStatus().PermitsInUse == 0);
        await actor.PushAsync("late");

        actor.Release();
        await actor.IdleAsync();
        await actor.RanAsync([]);
        if (boundary == "cutover")
        {
            await actor.RelayedAsync(["overlapping", "late"]);
            return;
        }
        await actor.RestoreAsync();
        await actor.RanAsync(["p1", "overlapping", "late"]);
    }

    // A deferred Join captures what arrives behind the queued pushes. Those pushes keep their place
    // when the Join ends on the same node, where no seal moves them.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_PushesAroundASameNodeJoinRunInOrder(
        ZLinkUserSpotExecutionMode mode
    )
    {
        await using var actor = await StartActorQueueAsync(mode);
        var target = await actor.Runtime.CreateAsync<SessionSendSpot>();
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        await actor.PushAsync("p2");
        var member = Assert.IsType<ProbeActor>(actor.State.Actor);
        using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
        {
            member.Context.JoinSpot(target.Spot.SpotId, ZLinkMessage.Empty).Defer();
            handler.Complete();
        }
        await actor.PushAsync("behind-1");
        await actor.PushAsync("behind-2");
        Assert.Equal(2, actor.State._dispatchMailbox.QueuedFrames().Count);

        actor.Release();

        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            await member.JoinCompletion.Task.WaitAsync(ActorQueueWait)
        );
        await actor.RanAsync(["p1", "p2", "behind-1", "behind-2"]);
        Assert.Equal(target.Spot.SpotId, member.Context.SpotId);
    }

    // The seal of a deferred Join finds the queued pushes behind the arrivals it captured first.
    [Fact]
    public async Task ActorQueue_SealOfADeferredJoinKeepsQueuedPushesAheadOfItsArrivals()
    {
        await using var actor = await StartActorQueueAsync(null);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        await actor.PushAsync("p2");
        Assert.Null(actor.State.Handoff.BeginDeferredJoinCapture());
        await actor.PushAsync("behind-1");
        await actor.PushAsync("behind-2");

        actor.State.Handoff.BeginCapture();
        await actor.PushAsync("late");

        string[] accepted = ["p1", "p2", "behind-1", "behind-2", "late"];
        Assert.Equal(accepted, CapturedValues(actor.State));
        actor.Release();
        await actor.IdleAsync();
        await actor.RestoreAsync();
        await actor.RanAsync(accepted);
    }

    // The FIFO ends the request without a turn. A seal starts while the answer is on its way.
    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_AnsweredRequestIsNotMovedToo(ZLinkUserSpotExecutionMode? mode)
    {
        await using var actor = await StartActorQueueAsync(mode);
        await actor.HoldAsync();
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        await actor.PushPartsAsync(
            actor.DirectRequestParts(
                "ask",
                kind =>
                {
                    actor.State.Handoff.BeginCapture();
                    replies.Enqueue(kind);
                }
            )
        );
        actor.State.FenceRuntimeGeneration(ZLinkObjectExecutionStatus.OwnershipLost);

        actor.Release();

        await EventuallyAsync(() => !replies.IsEmpty);
        Assert.Empty(actor.State.Handoff.SnapshotFrames());
        await actor.IdleAsync();
        Assert.Equal([ZLinkFrameworkErrorKind.Unavailable], replies);
        await actor.RanAsync([]);
    }

    [Fact]
    public async Task ActorQueue_RequestTheSealCannotHoldIsAnsweredAndItsSiblingMoves()
    {
        await using var actor = await StartActorQueueAsync(null);
        actor.State.Handoff.BeginCapture();
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        var payload = new CountingOwner();

        await actor.PushPartsAsync(
            [
                .. actor.DirectRequestParts("ask", replies.Enqueue, sourceNodeGeneration: 0),
                .. actor.PushParts(["sibling"]),
            ],
            payload
        );

        await EventuallyAsync(() => payload.Disposed != 0);
        Assert.Equal([ZLinkFrameworkErrorKind.Unavailable], replies);
        Assert.Equal<string[]>(["sibling"], CapturedValues(actor.State));
        Assert.Equal(1, payload.Disposed);
    }

    // The frame has its end. A resource that fails to return must not end it a second time.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorQueue_FailedPayloadReturnDoesNotEndTheFrameAgain(bool relayed)
    {
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8)
        );
        await using var actor = await StartActorQueueAsync(null);
        actor.State.Handoff.BeginCapture();
        if (relayed)
            Assert.Empty(actor.CutOver(committedFrameCount: 0));
        var payload = new CountingOwner(new InvalidOperationException("payload return"));

        await actor.PushAsync(
            ["p1"],
            new ZLinkApplicationJobQueueRecordOwner(payload, await AcquireQueuedPermitAsync(jobs))
        );
        await actor.PushAsync("p2");

        Assert.Equal(1, payload.Disposed);
        await EventuallyAsync(() => jobs.GetStatus().PermitsInUse == 0);
        if (relayed)
            await actor.RelayedAsync(["p1", "p2"]);
        else
            Assert.Equal<string[]>(["p1", "p2"], CapturedValues(actor.State));
    }

    // A forced stop fences the accepted operations before it cancels the shutdown token.
    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_TurnAfterTheStopFenceRunsNoHandler(
        ZLinkUserSpotExecutionMode? mode
    )
    {
        await using var actor = await StartActorQueueAsync(mode);
        await actor.HoldAsync();
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        await actor.PushAsync("p1");
        await actor.PushPartsAsync(actor.DirectRequestParts("ask", replies.Enqueue));
        var admission = actor.Runtime.TryEnterInboundOperation(countAsRequest: false);
        using (admission.Lease)
            admission.CaptureOperation()!.State!.FenceOperations();

        actor.Release();
        await actor.IdleAsync();

        Assert.False(actor.Runtime.ShutdownToken.IsCancellationRequested);
        Assert.Equal([ZLinkFrameworkErrorKind.ShuttingDown], replies);
        await actor.RanAsync([]);
    }
}
