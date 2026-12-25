using System.Runtime.ExceptionServices;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.Runtime.Actors;

internal sealed partial class ZLinkActorSessionManager
{
    /// <summary>
    /// Starts or joins the destroy of this incarnation and returns the result of its Closing CAS
    /// (Actor model §6.8).
    /// </summary>
    public async ValueTask DestroyActorAsync(
        RoutingId entrySpotNodeRid,
        IZLinkActor actor,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(actor);

        if (
            !_actorSessions.TryGet(
                ZLinkActorId.FromBoundary(actor.Context.ActorId, nameof(actor)),
                out var state
            )
        )
            return;

        var callerTurns = CurrentDestroyTurns(state);
        var teardown = await state
            .ExecuteLockedAsync<(
                ZLinkBackendActorRef Actor,
                ZLinkActorTeardownOperation Operation
            )?>(
                () =>
                {
                    if (state.Actor is null)
                        return null;

                    if (!ReferenceEquals(state.Actor, actor))
                        return null;

                    if (LocationLifecycle is not null && state.Handoff.IsSourceMigrationInProgress)
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            $"Actor '{actor.Context.ActorId}' is sealed for relocation."
                        );

                    if (state.Activation is not null)
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NotFound,
                            $"Actor '{actor.Context.ActorId}' must leave its current SPOT before destroy."
                        );

                    var actorRef =
                        state.NativeActorRef
                        ?? throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NotFound,
                            $"Actor '{actor.Context.ActorId}' does not have a native Actor ref."
                        );

                    if (actorRef.NodeRid != entrySpotNodeRid)
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NotFound,
                            $"Actor '{actor.Context.ActorId}' is not owned by this Entry Spot."
                        );

                    return (
                        actorRef,
                        state.BeginOrJoinTeardownAttemptOnLane(
                            actorRef,
                            publishClosing: LocationLifecycle is not null,
                            callerTurns
                        )
                    );
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        if (teardown is not { } transaction)
            return;

        if (transaction.Operation.OwnsExecution)
            _ = RunActorDestroyAsync(
                state,
                transaction.Actor,
                transaction.Operation,
                CallerTurnEnd(state, callerTurns)
            );
        if (transaction.Operation.Closing is { } closing)
        {
            if (await closing.WaitAsync(cancellationToken).ConfigureAwait(false) is { } failure)
                ExceptionDispatchInfo.Capture(failure).Throw();
        }
        else if (transaction.Operation.OwnsExecution)
            runtime.NotifyRelocationWorkChanged();
    }

    /// <summary>
    /// The one execution of a destroy. Its callers receive the Closing CAS result, so only this
    /// task reports a failure of the steps after it.
    /// </summary>
    private async Task RunActorDestroyAsync(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef nativeActor,
        ZLinkActorTeardownOperation operation,
        Task? callerTurnEnd
    )
    {
        var closingPublished = false;
        Exception? failure = null;
        if (operation.Closing is not null)
        {
            try
            {
                closingPublished = await LocationLifecycle!
                    .ActorOwnership.PublishClosingAsync(state, nativeActor)
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                failure = exception;
            }
        }

        var teardown = await state
            .ExecuteLockedAsync(
                () =>
                    state.FinishClosingOnLane(
                        operation,
                        failure,
                        PrepareActorTeardown(
                            state,
                            nativeActor,
                            operation,
                            callerTurnEnd,
                            closingPublished,
                            CancellationToken.None
                        )
                    ),
                CancellationToken.None
            )
            .ConfigureAwait(false);
        if (failure is null)
            runtime.NotifyRelocationWorkChanged();
        if (teardown is not null)
            await ObserveActorTeardownAsync(
                    state,
                    nativeActor,
                    teardown,
                    reconcile: !closingPublished
                )
                .ConfigureAwait(false);
    }

    /// <summary>
    /// The turns of Actor model §6.8 that this call runs in: a Spot turn of the Actor's Entry
    /// Spot and the Actor's own turn. A joined callback runs in both, and the teardown waits for
    /// both.
    /// </summary>
    private static object[] CurrentDestroyTurns(ZLinkActorRuntimeState state)
    {
        var spotTurn = state.NativeActorRef is { } nativeActor
            ? ZLinkEntrySpotActivation.CurrentTurnOf(nativeActor.NodeRid)
            : null;
        return new object?[] { spotTurn, state.CurrentDispatch }
            .OfType<object>()
            .ToArray();
    }

    /// <summary>
    /// The end of the caller's turns that the teardown waits for. The Actor's mailbox already
    /// orders the teardown after the Actor's own turn, whose reply can still be on its way.
    /// </summary>
    private static Task? CallerTurnEnd(ZLinkActorRuntimeState state, object[] callerTurns)
    {
        var spotTurnEnd = callerTurns.OfType<ZLinkSerialTurn>().SingleOrDefault()?.Item.Completion;
        if (!callerTurns.OfType<ZLinkActorRuntimeState.DispatchOwnership>().Any())
            return spotTurnEnd;
        var reply = ZLinkBoundSessionDispatchScope.CurrentEnd(state.ActorId);
        if (reply is null)
            return spotTurnEnd;
        return spotTurnEnd is null ? reply : Task.WhenAll(reply, spotTurnEnd);
    }

    /// <summary>
    /// Actor model §6.5: the turn that destroyed an Actor cannot create its ActorId again.
    /// </summary>
    internal async ValueTask EnsureNotDestroyedInCurrentTurnAsync(string actorId, bool createOnly)
    {
        if (
            !TryGetState(actorId, out var state)
            || !state.IsTeardownPending
            || CurrentDestroyTurns(state) is not { Length: > 0 } turns
        )
            return;

        var destroy = await state
            .ExecuteLockedAsync(
                () => state.FindDestroyCalledFromOnLane(turns),
                CancellationToken.None
            )
            .ConfigureAwait(false);
        if (destroy is not { } operation)
            return;

        // Closing publication does not wait for the caller's turn (Actor model §6.8).
        if (operation.Closing is { } closing && await closing.ConfigureAwait(false) is not null)
            return;
        if (operation.Completion.IsCompleted)
            return;

        throw new ZLinkFrameworkException(
            createOnly
                ? ZLinkFrameworkErrorKind.AlreadyExists
                : ZLinkFrameworkErrorKind.InvalidOperation,
            $"Actor '{actorId}' was destroyed in this turn and can be created again after the turn ends."
        );
    }
}
