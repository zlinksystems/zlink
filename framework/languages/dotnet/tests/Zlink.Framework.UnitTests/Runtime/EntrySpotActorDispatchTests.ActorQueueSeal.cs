// SPDX-License-Identifier: Elastic-2.0

using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

// A push that waits in the Actor FIFO when the source seals has exactly one end: its turn or the
// handoff. Each test forces one side of that race.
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
        await actor
            .Runtime.RestoreStandaloneActorRelocationSourceAsync(actor.State, "entry")
            .AsTask()
            .WaitAsync(ActorQueueWait);
        await actor.RanAsync(["p1"]);
        Assert.Equal(1, payload.Disposed);
    }

    [Fact]
    public async Task ActorQueue_PushRefusedInItsTurnByTheSealStaysAheadOfTheMovedOnes()
    {
        await using var actor = await StartActorQueueAsync(null);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        await actor.PushAsync("p2");
        var inTurn = actor.State._dispatchMailbox.WaitingFrames()[0];
        Assert.True(inTurn.TryClaim());

        actor.State.Handoff.BeginCapture();
        Assert.Equal<string[]>(["p2"], CapturedValues(actor.State));
        var refused = actor.State.Handoff.TryCapture(
            inTurn,
            actor.Runtime,
            static (runtime, frame) =>
                ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(runtime, frame)
        );
        inTurn.Accepted!.EndMoved(inTurn, captured: true);

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, refused);
        Assert.Equal<string[]>(["p1", "p2"], CapturedValues(actor.State));
    }

    [Fact]
    public async Task ActorQueue_PushAdmittedWhileTheSealBeganKeepsItsAcceptancePlace()
    {
        await using var actor = await StartActorQueueAsync(null);
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        // This push passed its arrival check before the seal and reaches the FIFO after it.
        var arrived = ZLinkActorHandoffIngress.CaptureMovingFrames(
            ZLinkApplicationJobOrigin.Remote,
            actor.Runtime,
            actor.PushParts(["overlapping"])
        );
        actor.State.Handoff.BeginCapture();
        await actor.PushAsync("late");

        new ZLinkActorInboundPipeline(
            actor.Runtime,
            new ZLinkEntrySpotActorInboundEndpoint(actor.Runtime),
            "entry"
        ).AdmitInbound(arrived, open: true);

        Assert.Equal<string[]>(["p1", "overlapping", "late"], CapturedValues(actor.State));
        actor.Release();
        await actor.RanAsync([]);
    }
}
