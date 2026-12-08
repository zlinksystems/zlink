using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public Task RejectedSuccessorSealPreservesSourceLeaveCallback() =>
        AssertSourceLeaveSupersessionAsync(successorSeals: false, sendLateCommand: false);

    [Fact]
    public Task SuccessfulSuccessorSealPreservesSourceLeaveCallback() =>
        AssertSourceLeaveSupersessionAsync(successorSeals: true, sendLateCommand: false);

    [Fact]
    public Task SuccessfulSuccessorSealRejectsLateSourceLeave() =>
        AssertSourceLeaveSupersessionAsync(successorSeals: true, sendLateCommand: true);

    [Fact]
    public async Task SuccessfulSuccessorSealReplacesSourceLeaveAwaitingSettlement()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var clock = new ControllableTimeProvider();
        var runtime = CreateSourceNoticeRuntime(services, clock);
        await using var activation = CreateSourceLeaveActivation(runtime, services);
        var (spot, sourceRef, state, previous) = await StageSourceLeaveAsync(runtime, activation);
        var sessions = runtime._actorSessionManager;
        var registry = sessions._actorSessions;

        var previousHandoff = new ZLinkActorHandoffState(sourceRef.ActorId, clock);
        previousHandoff.BeginCapture();
        await SealSourceLeaveForTestAsync(sessions, previousHandoff, previous);
        Assert.Equal(1, await registry.CountSourceMembershipNoticesAsync());

        var successor = previous with { PreviousAuthorityOwnerGeneration = 2 };
        Assert.Equal(previous.Key, successor.Key);
        state.Handoff.BeginCapture();
        await SealSourceLeaveForTestAsync(sessions, state.Handoff, successor);
        Assert.Equal(1, await registry.CountSourceMembershipNoticesAsync());

        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                previous.TargetNodeRid,
                previous.TargetNodeGeneration,
                SourceCommand(previous)
            )
        );
        Assert.Null(await registry.ConfirmSourceMembershipCommitAsync(previous));
        Assert.Equal(0, spot.LeaveCount);

        CutOverSourceLeave(state, sourceRef, successor);
        await sessions.ConfirmSourceMembershipCommitAsync(successor);
        await sessions.FinalizeMigratedSourceAsync(state, sourceRef);
        Assert.Equal(0, spot.LeaveCount);

        var command = SourceCommand(successor, currentGeneration: 3);
        await sessions.SubmitSourceMembershipLeaveAsync(
            successor.TargetNodeRid,
            successor.TargetNodeGeneration,
            command
        );
        await sessions.SubmitSourceMembershipLeaveAsync(
            successor.TargetNodeRid,
            successor.TargetNodeGeneration,
            command
        );
        await activation._serial.ExecuteLifecycleAsync(
            (_, _) => ValueTask.CompletedTask,
            CancellationToken.None
        );
        Assert.Equal(1, spot.LeaveCount);
        Assert.Equal(0, await registry.CountSourceMembershipNoticesAsync());
    }

    private static async Task AssertSourceLeaveSupersessionAsync(
        bool successorSeals,
        bool sendLateCommand
    )
    {
        var log = new SourceLeaveLogger();
        await using var services = new ServiceCollection()
            .AddLogging(builder => builder.AddProvider(log))
            .BuildServiceProvider();
        var clock = new ControllableTimeProvider();
        var runtime = CreateSourceNoticeRuntime(services, clock);
        await using var activation = CreateSourceLeaveActivation(runtime, services);
        var (spot, sourceRef, state, previous) = await StageSourceLeaveAsync(runtime, activation);
        var sessions = runtime._actorSessionManager;
        var registry = sessions._actorSessions;
        state.Handoff.BeginCapture();
        await SealSourceLeaveForTestAsync(sessions, state.Handoff, previous);
        CutOverSourceLeave(state, sourceRef, previous);

        var command = SourceCommand(previous);
        Assert.Equal(
            (true, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                previous.TargetNodeRid,
                previous.TargetNodeGeneration,
                command
            )
        );
        Assert.Equal(0, spot.LeaveCount);

        var successor = previous with { PreviousAuthorityOwnerGeneration = 2 };
        Assert.Equal(previous.Key, successor.Key);
        var successorHandoff = new ZLinkActorHandoffState(sourceRef.ActorId, clock);
        if (successorSeals)
        {
            successorHandoff.BeginCapture();
            await SealSourceLeaveForTestAsync(sessions, successorHandoff, successor);
        }
        else
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                SealSourceLeaveForTestAsync(sessions, successorHandoff, successor)
            );
        }

        if (sendLateCommand)
        {
            Assert.Equal(
                (false, null),
                await registry.ReceiveSourceMembershipNoticeAsync(
                    previous.TargetNodeRid,
                    previous.TargetNodeGeneration,
                    command
                )
            );
        }
        Assert.Equal(0, spot.LeaveCount);

        await sessions.ConfirmSourceMembershipCommitAsync(previous);
        await sessions.FinalizeMigratedSourceAsync(state, sourceRef);
        await sessions.ConfirmSourceMembershipCommitAsync(previous);
        await activation._serial.ExecuteLifecycleAsync(
            (_, _) => ValueTask.CompletedTask,
            CancellationToken.None
        );
        Assert.Equal(1, spot.LeaveCount);
        Assert.Equal(successorSeals ? 1 : 0, await registry.CountSourceMembershipNoticesAsync());
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                previous.TargetNodeRid,
                previous.TargetNodeGeneration,
                command
            )
        );
        await registry.ResetGenerationAsync();
    }

    private static ZLinkUserSpotActivation CreateSourceLeaveActivation(
        ZLinkFrameworkRuntime runtime,
        ServiceProvider services
    ) =>
        new(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "source-spot",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );

    private static async Task<(
        SourceLeaveProbeSpot Spot,
        ZLinkBackendActorRef SourceRef,
        ZLinkActorRuntimeState State,
        ZLinkActorSessionRegistry.SourceMembershipNotice Notice
    )> StageSourceLeaveAsync(ZLinkFrameworkRuntime runtime, ZLinkUserSpotActivation activation)
    {
        var spot = new SourceLeaveProbeSpot(activation);
        activation.AttachSpot(spot);
        await activation.BindDescriptorsAsync(CancellationToken.None);
        var sourceRef = new ZLinkBackendActorRef(RoutingId.From("source-node"), "actor-a", 1);
        var actor = RegisterProbeActor(runtime, sourceRef);
        var state = runtime.GetOrCreateActorState(sourceRef.ActorId);
        activation.StageRelocatedPerActorMember(actor, state);
        activation.PublishRelocatedPerActorMember(actor, state);

        var notice = SourceNotice() with
        {
            ActorRef = new(new(sourceRef.ActorId), new(sourceRef.Generation)),
            PreviousMembership = new(new(new(activation.SpotId), new(activation.ObjectGeneration))),
            Actor = actor,
            UserSpot = activation,
        };
        return (spot, sourceRef, state, notice);
    }

    private static void CutOverSourceLeave(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef sourceRef,
        ZLinkActorSessionRegistry.SourceMembershipNotice notice
    )
    {
        var targetRef = new ZLinkBackendActorRef(
            notice.TargetNodeRid,
            sourceRef.ActorId,
            sourceRef.Generation
        );
        state.BindNativeActorRef(targetRef);
        _ = state.Handoff.FreezeCaptureCommitBoundary();
        _ = state.Handoff.CutoverCaptureToMessageFollow(
            0,
            sourceRef,
            targetRef,
            "mesh",
            1,
            notice.TargetNodeGeneration,
            sourceAuthorityOwnerGeneration: notice.PreviousAuthorityOwnerGeneration,
            targetAuthorityOwnerGeneration: notice.PreviousAuthorityOwnerGeneration + 1,
            sourceOwnerLeaseGeneration: 1,
            targetOwnerLeaseGeneration: 2,
            TimeSpan.FromSeconds(1)
        );
    }

    private static Task SealSourceLeaveForTestAsync(
        ZLinkActorSessionManager sessions,
        ZLinkActorHandoffState handoff,
        ZLinkActorSessionRegistry.SourceMembershipNotice notice
    ) =>
        sessions
            .SealSourceMembershipNoticeAsync(notice, handoff, new SourceRetirementReservation())
            .AsTask();
}
