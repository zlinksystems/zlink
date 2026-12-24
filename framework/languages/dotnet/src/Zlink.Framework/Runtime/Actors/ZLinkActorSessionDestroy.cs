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

        var callerTurn = CurrentDestroyTurn(state);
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
                            callerTurn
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
                CallerTurnEnd(state, callerTurn)
            );
        if (
            transaction.Operation.Closing is { } closing
            && await closing.WaitAsync(cancellationToken).ConfigureAwait(false) is { } failure
        )
            ExceptionDispatchInfo.Capture(failure).Throw();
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
        if (operation.Closing is not null)
        {
            Exception? failure = null;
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

            if (
                !await state
                    .ExecuteLockedAsync(
                        () => state.FinishClosingOnLane(operation, failure),
                        CancellationToken.None
                    )
                    .ConfigureAwait(false)
            )
                return;
        }

        await ObserveActorTeardownAsync(
                state,
                nativeActor,
                StartActorTeardown(
                    state,
                    nativeActor,
                    operation,
                    callerTurnEnd,
                    closingPublished,
                    CancellationToken.None
                ),
                reconcile: !closingPublished
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// The turn that this call runs in when it is one of the two turns of Actor model §6.8: a
    /// Spot turn of the Actor's Entry Spot or the Actor's own turn.
    /// </summary>
    private static object? CurrentDestroyTurn(ZLinkActorRuntimeState state) =>
        (
            state.NativeActorRef is { } nativeActor
                ? ZLinkEntrySpotActivation.CurrentTurnOf(nativeActor.NodeRid)
                : null
        ) ?? (object?)state.CurrentDispatch;

    /// <summary>
    /// The end of a caller's turn that the teardown waits for. The Actor's mailbox already
    /// orders the teardown after the Actor's own turn, whose reply can still be on its way.
    /// </summary>
    private static Task? CallerTurnEnd(ZLinkActorRuntimeState state, object? callerTurn)
    {
        if (callerTurn is ZLinkSerialTurn spotTurn)
            return spotTurn.Item.Completion;
        if (callerTurn is null)
            return null;
        var replied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return ZLinkBoundSessionDispatchScope.TryDefer(
            state.ActorId,
            _ =>
            {
                replied.TrySetResult();
                return ValueTask.CompletedTask;
            }
        )
            ? replied.Task
            : null;
    }

    /// <summary>
    /// Actor model §6.5: the turn that destroyed an Actor cannot create its ActorId again.
    /// </summary>
    internal async ValueTask EnsureNotDestroyedInCurrentTurnAsync(string actorId, bool createOnly)
    {
        if (
            !TryGetState(actorId, out var state)
            || !state.IsTeardownPending
            || CurrentDestroyTurn(state) is not { } turn
            || !await state
                .ExecuteLockedAsync(
                    () => state.IsDestroyCalledFromOnLane(turn),
                    CancellationToken.None
                )
                .ConfigureAwait(false)
        )
            return;

        throw new ZLinkFrameworkException(
            createOnly
                ? ZLinkFrameworkErrorKind.AlreadyExists
                : ZLinkFrameworkErrorKind.InvalidOperation,
            $"Actor '{actorId}' was destroyed in this turn and can be created again after the turn ends."
        );
    }
}
