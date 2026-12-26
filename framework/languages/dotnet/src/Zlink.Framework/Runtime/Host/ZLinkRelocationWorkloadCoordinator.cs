using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Host;

internal enum ZLinkRelocationEligibility
{
    Move = 0,
    PendingClosing = 1,
    Skip = 2,
}

internal readonly record struct ZLinkRelocationDecision(
    ZLinkRelocationEligibility Eligibility,
    Task? PendingClosing = null
);

internal enum ZLinkRelocationUnitOutcome
{
    Pending = 0,
    Completed = 1,
    TerminalFailure = 2,
    Skipped = 3,
}

internal enum ZLinkRelocationCommitKnowledge
{
    NotCommitted = 0,
    Committed = 1,
    Unknown = 2,
}

internal readonly record struct ZLinkRelocationUnitResult
{
    private ZLinkRelocationUnitResult(
        ZLinkRelocationUnitOutcome outcome,
        ZLinkRelocationCommitKnowledge commitKnowledge,
        ZLinkFrameworkRelocationReason? terminalReason,
        bool sourceTerminalized
    )
    {
        Outcome = outcome;
        CommitKnowledge = commitKnowledge;
        TerminalReason = terminalReason;
        SourceTerminalized = sourceTerminalized;
    }

    internal ZLinkRelocationUnitOutcome Outcome { get; }

    internal ZLinkRelocationCommitKnowledge CommitKnowledge { get; }

    internal ZLinkFrameworkRelocationReason? TerminalReason { get; }

    internal bool SourceTerminalized { get; }

    internal ulong CommittedUnitCount =>
        CommitKnowledge == ZLinkRelocationCommitKnowledge.Committed ? 1UL : 0UL;

    internal static ZLinkRelocationUnitResult Pending() =>
        new(
            ZLinkRelocationUnitOutcome.Pending,
            ZLinkRelocationCommitKnowledge.NotCommitted,
            null,
            true
        );

    internal static ZLinkRelocationUnitResult Completed() =>
        new(
            ZLinkRelocationUnitOutcome.Completed,
            ZLinkRelocationCommitKnowledge.Committed,
            null,
            true
        );

    internal static ZLinkRelocationUnitResult Skipped() =>
        new(
            ZLinkRelocationUnitOutcome.Skipped,
            ZLinkRelocationCommitKnowledge.NotCommitted,
            null,
            true
        );

    internal static ZLinkRelocationUnitResult Terminal(
        ZLinkFrameworkRelocationReason reason,
        ZLinkRelocationCommitKnowledge commitKnowledge,
        bool sourceTerminalized
    ) =>
        new(
            ZLinkRelocationUnitOutcome.TerminalFailure,
            commitKnowledge,
            reason,
            sourceTerminalized
        );
}

internal readonly record struct ZLinkRelocationWorkloadDrainControl(
    Func<bool> StopRequested,
    CancellationToken CancellationToken,
    DateTimeOffset AbsoluteDeadline = default
);

internal sealed class ZLinkRelocationWorkloadCoordinator(
    Func<ZLinkSpotRelocationPhase, CancellationToken, ValueTask<ZLinkSpotDrainResult>> drainSpots,
    Func<DateTimeOffset, CancellationToken, ValueTask<ZLinkActorDrainResult>> drainActors
)
{
    internal async ValueTask<ZLinkRelocationWorkloadDrainResult> DrainAsync(
        ZLinkRelocationWorkloadDrainControl control
    )
    {
        var shells = await drainSpots(
                ZLinkSpotRelocationPhase.PerActorShells,
                control.CancellationToken
            )
            .ConfigureAwait(false);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_phase_per_actor completed={shells.Completed} committed={shells.CommittedUnitCount}"
        );
        if (!shells.Completed || control.StopRequested())
            return new ZLinkRelocationWorkloadDrainResult(
                false,
                shells.TerminalReason,
                shells.CommittedUnitCount,
                shells.SourceTerminalized,
                shells.CommitKnowledge,
                shells.AuthorityError,
                shells.HasNonCancelUnknownCommit
            );

        ZLinkActorDrainResult actors;
        try
        {
            actors = await drainActors(control.AbsoluteDeadline, control.CancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException error)
            when (control.CancellationToken.IsCancellationRequested)
        {
            ZLinkRelocationDrainAggregation.ThrowIfCancellationOnly(
                error,
                shells.AuthorityError,
                shells.CommittedUnitCount,
                shells.HasNonCancelUnknownCommit
            );
            return new ZLinkRelocationWorkloadDrainResult(
                false,
                ZLinkFrameworkRelocationReason.RelocationFailed,
                shells.CommittedUnitCount,
                false,
                ZLinkRelocationCommitKnowledge.Unknown,
                shells.AuthorityError,
                shells.HasNonCancelUnknownCommit
            );
        }
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_phase_actors completed={actors.Completed} committed={actors.CommittedUnitCount} reason={actors.TerminalReason}"
        );
        var committed = checked(shells.CommittedUnitCount + actors.CommittedUnitCount);
        var priorAuthorityError = shells.AuthorityError || actors.AuthorityError;
        var priorHasNonCancelUnknownCommit =
            shells.HasNonCancelUnknownCommit || actors.HasNonCancelUnknownCommit;
        if (!actors.Completed || actors.TerminalReason is not null)
            return new ZLinkRelocationWorkloadDrainResult(
                actors.Completed,
                actors.TerminalReason,
                committed,
                shells.SourceTerminalized && actors.SourceTerminalized,
                ZLinkRelocationDrainAggregation.CombineCommitKnowledge(
                    shells.CommitKnowledge,
                    actors.CommitKnowledge,
                    committed
                ),
                priorAuthorityError,
                priorHasNonCancelUnknownCommit
            );
        if (control.StopRequested())
            return new ZLinkRelocationWorkloadDrainResult(
                false,
                null,
                committed,
                shells.SourceTerminalized && actors.SourceTerminalized,
                ZLinkRelocationDrainAggregation.CombineCommitKnowledge(
                    shells.CommitKnowledge,
                    actors.CommitKnowledge,
                    committed
                ),
                priorAuthorityError,
                priorHasNonCancelUnknownCommit
            );

        ZLinkSpotDrainResult aggregates;
        try
        {
            aggregates = await drainSpots(
                    ZLinkSpotRelocationPhase.Aggregates,
                    control.CancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException error)
            when (control.CancellationToken.IsCancellationRequested)
        {
            ZLinkRelocationDrainAggregation.ThrowIfCancellationOnly(
                error,
                priorAuthorityError,
                committed,
                priorHasNonCancelUnknownCommit
            );
            return new ZLinkRelocationWorkloadDrainResult(
                false,
                ZLinkFrameworkRelocationReason.RelocationFailed,
                committed,
                false,
                ZLinkRelocationCommitKnowledge.Unknown,
                priorAuthorityError,
                priorHasNonCancelUnknownCommit
            );
        }
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_phase_aggregates completed={aggregates.Completed} committed={aggregates.CommittedUnitCount}"
        );
        var totalCommitted = checked(committed + aggregates.CommittedUnitCount);
        return new ZLinkRelocationWorkloadDrainResult(
            aggregates.Completed,
            aggregates.TerminalReason,
            totalCommitted,
            shells.SourceTerminalized && actors.SourceTerminalized && aggregates.SourceTerminalized,
            ZLinkRelocationDrainAggregation.CombineCommitKnowledge(
                ZLinkRelocationDrainAggregation.CombineCommitKnowledge(
                    shells.CommitKnowledge,
                    actors.CommitKnowledge,
                    committed
                ),
                aggregates.CommitKnowledge,
                totalCommitted
            ),
            priorAuthorityError || aggregates.AuthorityError,
            priorHasNonCancelUnknownCommit || aggregates.HasNonCancelUnknownCommit
        );
    }
}

internal static class ZLinkRelocationDrainAggregation
{
    internal static bool IsNonCancelUnknownCommit(
        ZLinkRelocationCommitKnowledge commitKnowledge,
        bool sourceTerminalized
    ) => commitKnowledge == ZLinkRelocationCommitKnowledge.Unknown || !sourceTerminalized;

    internal static ZLinkRelocationCommitKnowledge CombineCommitKnowledge(
        ZLinkRelocationCommitKnowledge left,
        ZLinkRelocationCommitKnowledge right,
        ulong committedUnitCount
    )
    {
        if (
            left == ZLinkRelocationCommitKnowledge.Unknown
            || right == ZLinkRelocationCommitKnowledge.Unknown
        )
            return ZLinkRelocationCommitKnowledge.Unknown;
        return
            left == ZLinkRelocationCommitKnowledge.Committed
            || right == ZLinkRelocationCommitKnowledge.Committed
            || committedUnitCount != 0
            ? ZLinkRelocationCommitKnowledge.Committed
            : ZLinkRelocationCommitKnowledge.NotCommitted;
    }

    internal static void ThrowIfCancellationOnly(
        OperationCanceledException? cancellation,
        bool authorityError,
        ulong committedUnitCount,
        bool hasNonCancelUnknownCommit
    )
    {
        if (
            cancellation is not null
            && !authorityError
            && committedUnitCount == 0
            && !hasNonCancelUnknownCommit
        )
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(cancellation).Throw();
    }
}
