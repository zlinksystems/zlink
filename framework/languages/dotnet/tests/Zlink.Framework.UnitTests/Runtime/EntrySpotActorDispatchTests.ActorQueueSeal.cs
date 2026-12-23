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

    // A lifecycle turn can start, and end, while the turn of p1 waits for its placement without the
    // shared gate. The seal still finds p1 first, and p2 does not pass it.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorQueue_SealMovesThePushThatALifecycleTurnOverlaps(bool lifecycleEnds)
    {
        await using var actor = await StartActorQueueAsync(ZLinkUserSpotExecutionMode.SpotWide);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        await actor.PushAsync("p2");
        var mailbox = actor.State._dispatchMailbox;
        Assert.True(mailbox._queue.HasSharedConsumer);
        ZLinkActorSerialExecutor.Turn lifecycle;
        await actor.State._gate.WaitAsync();
        try
        {
            actor.Release();
            await EventuallyAsync(() => actor.State._unstartedFrame is not null);
            lifecycle = await mailbox.EnterLifecycleAsync(default).AsTask().WaitAsync(ActorQueueWait);
            if (lifecycleEnds)
                lifecycle.Dispose();

            actor.State.Handoff.BeginCapture();

            Assert.Equal<string[]>(["p1", "p2"], CapturedValues(actor.State));
        }
        finally
        {
            actor.State._gate.Release();
        }
        lifecycle.Dispose();
        await actor.IdleAsync();
        await actor.RanAsync([]);
        await actor.RestoreAsync();
        await actor.RanAsync(["p1", "p2"]);
    }

    [Fact]
    public async Task ActorQueue_LifecycleTurnDoesNotLetTheNextPushPassTheWaitingOne()
    {
        await using var actor = await StartActorQueueAsync(ZLinkUserSpotExecutionMode.SpotWide);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        await actor.PushAsync("p2");
        var mailbox = actor.State._dispatchMailbox;
        var claims = 0;
        await actor.State._gate.WaitAsync();
        try
        {
            actor.Release();
            await EventuallyAsync(() => actor.State._unstartedFrame is not null);
            mailbox._queue.ConsumerSelected = () => Interlocked.Increment(ref claims);
            for (var turn = 0; turn < 2; turn++)
                (
                    await mailbox
                        .EnterLifecycleAsync(default)
                        .AsTask()
                        .WaitAsync(ActorQueueWait)
                ).Dispose();
            // The shared gate serves the mailbox once more before this Spot work ends.
            for (var pass = 0; pass < 2; pass++)
                await actor
                    .State.LiveActivation!._serial.ExecuteAsync(
                        static (_, _) => ValueTask.CompletedTask,
                        CancellationToken.None
                    )
                    .AsTask()
                    .WaitAsync(ActorQueueWait);

            Assert.Equal(2, Volatile.Read(ref claims));
        }
        finally
        {
            mailbox._queue.ConsumerSelected = null;
            actor.State._gate.Release();
        }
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

    // What arrives while a deferred Join runs waits behind its barrier in the Actor FIFO. The Join
    // ends on the same node, where no seal moves it, so the capacity of a seal does not matter.
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, true)]
    public async Task ActorQueue_ArrivalsAroundASameNodeJoinRunInOrder(
        ZLinkUserSpotExecutionMode mode,
        bool full
    )
    {
        await using var actor = await StartActorQueueAsync(mode);
        var target = await actor.Runtime.CreateAsync<SessionSendSpot>();
        if (full)
            await actor.State.Handoff._sourceIngressAdmission.CloseAndWaitForEmptyAsync(default);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        var member = Defer(actor, target.Spot.SpotId);
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        await actor.PushAsync("behind-1");
        await actor.PushPartsAsync(actor.StreamRequestParts("ask", replies.Enqueue));
        await actor.PushAsync("behind-2");
        Assert.Equal(5, actor.State._dispatchMailbox._queue.ApplicationPendingCount);
        Assert.Empty(actor.State.Handoff.SnapshotFrames());

        actor.Release();

        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            await member.JoinCompletion.Task.WaitAsync(ActorQueueWait)
        );
        await actor.RanAsync(["p1", "behind-1", "ask", "behind-2"]);
        Assert.Equal(target.Spot.SpotId, member.Context.SpotId);
        await EventuallyAsync(() => !replies.IsEmpty);
        Assert.Null(Assert.Single(replies));
    }

    // A burst of lifecycle turns yields to application work. It must not yield to work that waits
    // behind a deferred Join.
    [Fact]
    public async Task ActorQueue_LifecycleBurstDoesNotLetAnArrivalPassTheDeferredJoin()
    {
        await using var actor = await StartActorQueueAsync(ZLinkUserSpotExecutionMode.PerActor);
        var target = await actor.Runtime.CreateAsync<SessionSendSpot>();
        await actor.HoldAsync();
        var burst = Enumerable
            .Range(0, ZLinkExecutionLanePolicy.Default.LifecycleBurstLimit)
            .Select(async _ =>
                (await actor.State._dispatchMailbox.EnterLifecycleAsync(default)).Dispose()
            )
            .ToArray();
        var member = Defer(actor, target.Spot.SpotId);
        string? handledAt = null;
        actor.Probe.HandlerStarted = value =>
        {
            if (value == "behind")
                handledAt = member.Context.SpotId;
        };
        await actor.PushAsync("behind");

        actor.Release();

        await Task.WhenAll(burst).WaitAsync(ActorQueueWait);
        await actor.RanAsync(["behind"]);
        Assert.Equal(target.Spot.SpotId, handledAt);
    }

    // The seal of a deferred Join moves what waits before and behind its barrier, also a STREAM
    // request. The request keeps its route and gets one answer from the place where it runs.
    [Fact]
    public async Task ActorQueue_SealOfADeferredJoinMovesWaitingFramesInAcceptanceOrder()
    {
        await using var actor = await StartActorQueueAsync(null);
        await actor.HoldAsync();
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        await actor.PushAsync("p1");
        Assert.Null(actor.State.Handoff.BeginDeferredJoin());
        await actor.PushAsync("behind-1");
        await actor.PushPartsAsync(actor.StreamRequestParts("ask", replies.Enqueue));
        await actor.PushAsync("behind-2");

        actor.State.Handoff.BeginCapture();
        await actor.PushAsync("late");

        string[] accepted = ["p1", "behind-1", "ask", "behind-2", "late"];
        Assert.Equal(accepted, CapturedValues(actor.State));
        actor.Release();
        await actor.IdleAsync();
        Assert.Empty(replies);
        await actor.RestoreAsync();
        await actor.RanAsync(accepted);
        await EventuallyAsync(() => !replies.IsEmpty);
        Assert.Null(Assert.Single(replies));
    }

    // A full seal refuses what waits and what arrives. Each ends once, and none runs after an abort.
    [Fact]
    public async Task ActorQueue_FullSealAnswersTheRequestAndRecordsEachSend()
    {
        using var observer = new CapturingMessageFlowObserver();
        await using var actor = await StartActorQueueAsync(null, observer: observer);
        await actor.HoldAsync();
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        var payloads = Enumerable.Range(0, 4).Select(static _ => new CountingOwner()).ToArray();
        await actor.PushAsync(["p1"], payloads[0]);
        await actor.PushPartsAsync(actor.StreamRequestParts("ask", replies.Enqueue), payloads[1]);
        await actor.PushAsync(["p2"], payloads[2]);
        await actor.State.Handoff._sourceIngressAdmission.CloseAndWaitForEmptyAsync(default);

        actor.State.Handoff.BeginCapture();
        await actor.PushAsync(["late"], payloads[3]);

        // The handler ahead of them still runs.
        await EventuallyAsync(() => payloads.All(static payload => payload.Disposed == 1));
        Assert.Equal([ZLinkFrameworkErrorKind.Unavailable], replies);
        Assert.Empty(actor.State.Handoff.SnapshotFrames());
        AssertDropped(observer, 3);
        actor.Release();
        await actor.IdleAsync();
        await actor.RestoreAsync();
        await actor.RanAsync([]);
        Assert.All(payloads, static payload => Assert.Equal(1, payload.Disposed));
        Assert.Single(replies);
        AssertDropped(observer, 3);
    }

    // A send without its source fence cannot be held. It is recorded once and its sibling moves.
    [Fact]
    public async Task ActorQueue_SendTheSealCannotHoldIsRecordedAndItsSiblingMoves()
    {
        using var observer = new CapturingMessageFlowObserver();
        await using var actor = await StartActorQueueAsync(null, observer: observer);
        actor.State.Handoff.BeginCapture();
        var payload = new CountingOwner();

        await actor.PushPartsAsync(
            [
                .. actor
                    .PushParts(["unfenced"])
                    .Select(static part => part with { SourceNodeGeneration = 0 }),
                .. actor.PushParts(["sibling"]),
            ],
            payload
        );

        await EventuallyAsync(() => payload.Disposed == 1);
        Assert.Equal<string[]>(["sibling"], CapturedValues(actor.State));
        AssertDropped(observer, 1);
    }

    // One frame that fails in the middle of the seal keeps neither the moved one nor the next.
    [Fact]
    public async Task ActorQueue_UnexpectedCaptureFailureEndsOnlyThatFrame()
    {
        using var observer = new CapturingMessageFlowObserver();
        await using var actor = await StartActorQueueAsync(null, observer: observer);
        await actor.HoldAsync();
        var payloads = Enumerable.Range(0, 3).Select(static _ => new CountingOwner()).ToArray();
        await actor.PushAsync(["p1"], payloads[0]);
        await actor.PushPartsAsync(
            [
                .. actor
                    .PushParts(["broken"])
                    // The accepted journal cannot encode a frame without its target generation.
                    .Select(static part =>
                        part with
                        {
                            RouteContext = part.RouteContext with { TargetNodeGeneration = 0 },
                        }
                    ),
            ],
            payloads[1]
        );
        await actor.PushAsync(["p3"], payloads[2]);

        actor.State.Handoff.BeginCapture();

        Assert.Equal<string[]>(["p1", "p3"], CapturedValues(actor.State));
        await EventuallyAsync(() => payloads.All(static payload => payload.Disposed == 1));
        AssertDropped(observer, 1);
        actor.Release();
        await actor.IdleAsync();
        await actor.RestoreAsync();
        await actor.RanAsync(["p1", "p3"]);
        Assert.All(payloads, static payload => Assert.Equal(1, payload.Disposed));
    }

    // Another caller can run the lane turn that accepts a push. The push keeps its own permit.
    [Theory]
    [InlineData("handoff")]
    [InlineData("mailbox")]
    public async Task ActorQueue_PushAcceptedInAnotherCallersLaneTurnKeepsItsPermit(string contended)
    {
        ZLinkApplicationJobQueue NewJobs() =>
            new(new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8));
        using var foreignJobs = NewJobs();
        using var firstJobs = NewJobs();
        using var secondJobs = NewJobs();
        await using var actor = await StartActorQueueAsync(null);
        await actor.HoldAsync();
        var handoff = actor.State.Handoff._lane;
        var lane = contended == "handoff" ? handoff : actor.State._dispatchMailbox._lane;
        using var foreign = new ZLinkApplicationJobQueueInvocation.Scope(
            null,
            await AcquireQueuedPermitAsync(foreignJobs)
        );
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holder = Task.Run(async () =>
        {
            using var ambient = ZLinkApplicationJobQueueInvocation.Enter(foreign);
            await lane.RunAsync(() =>
            {
                entered.SetResult();
                Assert.True(release.Wait(ActorQueueWait));
            });
        });
        await entered.Task.WaitAsync(ActorQueueWait);
        Task Push(string value, ZLinkApplicationJobQueueLease permit) =>
            Task.Run(() =>
                actor.PushAsync([value], new ZLinkApplicationJobQueueRecordOwner(null, permit))
            );
        var first = Push("p1", await AcquireQueuedPermitAsync(firstJobs));
        await EventuallyAsync(() => lane.QueuedWorkCount == 1);
        var second = Push("p2", await AcquireQueuedPermitAsync(secondJobs));
        await EventuallyAsync(() =>
            lane.QueuedWorkCount + (contended == "handoff" ? 0 : handoff.QueuedWorkCount) == 2
        );

        release.Set();
        await Task.WhenAll(holder, first, second).WaitAsync(ActorQueueWait);

        Assert.Equal(0, foreign.OwnerReservationTransferred);
        var p1 = actor.State.Handoff._firstWaiting!;
        Assert.Equal(1, p1.Accepted!._permit!.OwnerReservationTransferred);
        Assert.Same(firstJobs, p1.Accepted._permit.Owner);
        Assert.Equal(1, p1.NextWaiting!.Accepted!._permit!.OwnerReservationTransferred);
        Assert.Same(secondJobs, p1.NextWaiting.Accepted._permit.Owner);
        actor.Release();
        await actor.RanAsync(["p1", "p2"]);
        await EventuallyAsync(() =>
            firstJobs.GetStatus().PermitsInUse == 0 && secondJobs.GetStatus().PermitsInUse == 0
        );
        Assert.Equal(1UL, foreignJobs.GetStatus().PermitsInUse);
        Assert.Null(actor.State.Handoff._firstWaiting);
    }

    // A request that the FIFO refuses or ends keeps the cause. Only a moving Actor answers "moving".
    [Theory]
    [InlineData("admission-closed", ZLinkFrameworkErrorKind.Rejected)]
    [InlineData("join-completion-failed", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("ownership-lost", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("sealed", ZLinkFrameworkErrorKind.Unavailable)]
    public async Task ActorQueue_RefusedRequestKeepsItsCause(
        string cause,
        ZLinkFrameworkErrorKind expected
    )
    {
        using var observer = new CapturingMessageFlowObserver();
        await using var actor = await StartActorQueueAsync(null, observer: observer);
        await actor.HoldAsync();
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        var mailbox = actor.State._dispatchMailbox;
        ZLinkActorSerialExecutor.BarrierReservation? closed = null;
        if (cause == "admission-closed")
            closed = mailbox.CloseAdmissionAndReserveLifecycleBarrier();
        else if (cause == "join-completion-failed")
            actor.State.SealFailedJoinCompletion(new InvalidOperationException("completion"));
        else if (cause == "sealed")
            actor.State.Handoff.BeginCapture();

        await actor.PushPartsAsync(
            actor.DirectRequestParts(
                "ask",
                replies.Enqueue,
                sourceNodeGeneration: cause == "sealed" ? 0UL : 1
            )
        );
        if (cause == "ownership-lost")
        {
            actor.State.FenceRuntimeGeneration(ZLinkObjectExecutionStatus.OwnershipLost);
            actor.Release();
        }

        await EventuallyAsync(() => !replies.IsEmpty);
        Assert.Equal([expected], replies);
        Assert.Null(actor.State.Handoff._firstWaiting);
        var recorded = observer.Events.Where(flow =>
            flow.Outcome == "failed" && flow.PacketName == "ask"
        );
        if (cause == "sealed")
            Assert.Empty(recorded);
        else
            Assert.Equal("stale_target", Assert.Single(recorded).Reason);
        actor.Release();
        closed?.Discard();
        await actor.IdleAsync();
        await EventuallyAsync(mailbox.TryReopenAdmissionForIncomingHandoff);
        Assert.DoesNotContain("actor-a:ask:start", actor.Probe.Events);
    }

    // The runner owns an answer before it starts. When it takes no more work, only the resources
    // return.
    [Fact]
    public async Task ActorQueue_LostRequestAfterTheRunnerClosedReturnsItsResourcesOnly()
    {
        var actor = await StartActorQueueAsync(null);
        var replies = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        var payload = new CountingOwner();
        var frames = ZLinkActorHandoffIngress.ReadFrames(
            ZLinkApplicationJobOrigin.Remote,
            actor.Runtime,
            actor.DirectRequestParts("ask", replies.Enqueue),
            payload
        );
        await actor.DisposeAsync();

        new ZLinkActorInboundPipeline.AcceptedFrames(
            new ZLinkActorInboundPipeline(
                actor.Runtime,
                new ZLinkEntrySpotActorInboundEndpoint(actor.Runtime),
                "entry"
            ),
            actor.Runtime,
            frames,
            operation: null
        ).Accept(frames[0], admits: true);

        Assert.Equal(1, payload.Disposed);
        Assert.Empty(replies);
    }

    private static ProbeActor Defer(ActorQueueHost actor, string spotId)
    {
        var member = Assert.IsType<ProbeActor>(actor.State.Actor);
        using var handler = ZLinkDeferredActorJoinHandlerScope.Open();
        member.Context.JoinSpot(spotId, ZLinkMessage.Empty).Defer();
        handler.Complete();
        return member;
    }

    private static void AssertDropped(CapturingMessageFlowObserver observer, int count)
    {
        var drops = observer.Events.Where(static flow => flow.Action == "drop").ToArray();
        Assert.Equal(count, drops.Length);
        Assert.All(
            drops,
            static drop =>
                Assert.Equal(
                    ("actor", "send", "stale_target"),
                    (drop.Surface, drop.MessageKind, drop.Reason)
                )
        );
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
        Assert.Equal([ZLinkFrameworkErrorKind.NotFound], replies);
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
