using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.Runtime.Actors;

internal sealed partial class ZLinkActorSessionManager
{
    private const string TeardownOperationName = "actor-teardown";

    public async ValueTask RollbackTransferredActorAsync(
        string actorId,
        CancellationToken cancellationToken = default,
        bool startTeardownReconciliation = true
    )
    {
        if (
            !_actorSessions.TryGet(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                out var state
            )
        )
            return;

        await RollbackTransferredActorAsync(state, cancellationToken, startTeardownReconciliation)
            .ConfigureAwait(false);
    }

    internal async ValueTask RollbackTransferredActorAsync(
        ZLinkActorRuntimeState state,
        CancellationToken cancellationToken,
        bool startTeardownReconciliation
    )
    {
        var actorId = state.ActorId;
        var actorRef = state.NativeActorRef;
        if (actorRef is not { } nativeActor)
            throw new InvalidOperationException(
                $"Actor '{actorId}' handoff rollback cannot complete without its native actor ref."
            );

        try
        {
            await ExecuteActorTeardownAttemptAsync(state, nativeActor, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception cleanupFailure)
        {
            if (startTeardownReconciliation)
                StartActorTeardownReconciliation(state, nativeActor, "actor-handoff-rollback");
            throw new InvalidOperationException(
                $"Actor '{actorId}' handoff rollback is quarantined until cleanup can be reconciled.",
                cleanupFailure
            );
        }
    }

    public async ValueTask FinalizeMigratedSourceAsync(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef sourceActor,
        CancellationToken cancellationToken = default,
        Func<ValueTask>? prepareSource = null
    )
    {
        if (!state.Handoff.IsSourceMigrationInProgress)
            return;

        List<Exception>? failures = null;
        if (prepareSource is not null)
        {
            try
            {
                await prepareSource().ConfigureAwait(false);
            }
            catch (Exception failure)
            {
                (failures ??= []).Add(failure);
            }
        }

        // The source stops owning disconnect cleanup, but its exact
        // bound-session fence remains available while Message Follow can
        // forward delayed frames to the target actor. Only a rebind or
        // disconnect invalidates that binding (spec 31 §6).
        try
        {
            if (state.TryGetBoundSession(out var boundSession))
                runtime.RetireMigratedActorSession(state.ActorId, boundSession.BindingToken);
        }
        catch (Exception failure)
        {
            (failures ??= []).Add(failure);
        }

        var terminal = state.BeginHandlerActivationCompletion(() =>
        {
            if (state.Actor is { } actor)
                state.LiveActivation?.ForgetDiscardedActorMembership(actor);
            state.RetireMigratedActorInstanceOnLane(sourceActor);
            return true;
        });
        if (terminal.RequiresDispatchRelease)
        {
            _ = ObserveDeferredMigratedSourceFinalizationAsync(
                state,
                terminal.Completion,
                failures
            );
            return;
        }

        await ObserveDeferredMigratedSourceFinalizationAsync(state, terminal.Completion, failures)
            .ConfigureAwait(false);
    }

    private async ValueTask PrepareRetiredSourceForActivationAsync(
        ZLinkActorRuntimeState state,
        CancellationToken cancellationToken
    )
    {
        if (
            await state
                .ExecuteLockedAsync(
                    () => state.Actor is null && state.Handoff.IsSourceRetired,
                    cancellationToken
                )
                .ConfigureAwait(false)
        )
            await PrepareForTransferredActivationAsync(state, cancellationToken)
                .ConfigureAwait(false);
    }

    public async ValueTask PrepareForTransferredActivationAsync(
        ZLinkActorRuntimeState state,
        CancellationToken cancellationToken
    )
    {
        await state.Handoff.WaitForSourceCompletionAsync(cancellationToken).ConfigureAwait(false);
        var retired = await state
            .ExecuteLockedAsync(() => state.RetiredLocalActorRef, cancellationToken)
            .ConfigureAwait(false);
        if (retired is { } retiredActor && getActorSpotNode() is { } node)
        {
            await DestroyNativeActorAttemptAsync(node, retiredActor, cancellationToken)
                .ConfigureAwait(false);
            await state
                .ExecuteLockedAsync(
                    () => state.CompleteRetiredNativeActorDestroy(retiredActor),
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }

        await state.PrepareForTransferredActivationAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Ownership-loss rule (location resolver store draft, section 9):
    /// another owner replaced this actor's location row, so the local
    /// instance must deactivate to keep single-activation. The context is
    /// invalidated first so in-flight callers fail fast. The native actor ref
    /// remains quarantined until native destruction reaches a terminal result;
    /// only then is ownership released and local state cleared.
    /// </summary>
    public async ValueTask DeactivateActorOnOwnershipLossAsync(
        string actorId,
        CancellationToken cancellationToken = default
    )
    {
        if (
            !_actorSessions.TryGet(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                out var state
            )
        )
            return;
        var teardown = await state
            .ExecuteLockedAsync<(
                ZLinkBackendActorRef Actor,
                ZLinkActorTeardownOperation Operation
            )?>(
                () =>
                {
                    if (ZLinkLocationRuntime.IsRelocationLifecycleOwned(state))
                        return null;
                    var nativeRef = state.NativeActorRef;
                    return nativeRef is { } nativeActor
                        ? (nativeActor, state.BeginOrJoinTeardownAttemptOnLane(nativeActor))
                        : null;
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        if (teardown is not { } transaction)
            return;

        try
        {
            await ExecuteActorTeardownAttemptAsync(
                    state,
                    transaction.Actor,
                    transaction.Operation,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"ownership-loss teardown retry for '{actorId}': {exception.Message}"
            );
            StartActorTeardownReconciliation(state, transaction.Actor, "actor-ownership-loss");
        }
    }

    private async ValueTask ExecuteActorTeardownAttemptAsync(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef nativeActor,
        CancellationToken cancellationToken
    )
    {
        var transaction = await state
            .ExecuteLockedAsync(
                () => state.BeginOrJoinTeardownAttemptOnLane(nativeActor),
                CancellationToken.None
            )
            .ConfigureAwait(false);
        await ExecuteActorTeardownAttemptAsync(state, nativeActor, transaction, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask ExecuteActorTeardownAttemptAsync(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef nativeActor,
        ZLinkActorTeardownOperation transaction,
        CancellationToken cancellationToken
    )
    {
        if (transaction.OwnsExecution)
        {
            var teardown = state.BeginHandlerActivationAsyncCompletion(
                PrepareActorTeardown(
                    state,
                    nativeActor,
                    transaction,
                    callerTurnEnd: null,
                    closingPublished: false,
                    cancellationToken
                )
            );
            if (state.OwnsCurrentDispatch)
            {
                _ = ObserveActorTeardownAsync(state, nativeActor, teardown, reconcile: true);
                return;
            }

            await teardown.ConfigureAwait(false);
        }

        var completion =
            state.OwnsCurrentDispatch && !transaction.Completion.IsCompleted
                ? transaction.Closing
                : transaction.Completion;
        if (completion is null)
            return;

        var sharedFailure = await completion.WaitAsync(cancellationToken).ConfigureAwait(false);
        if (sharedFailure is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(sharedFailure).Throw();
    }

    /// <summary>
    /// Runs steps 2 to 4 of Actor model §6.8 after the Actor's accepted turns and
    /// <paramref name="callerTurnEnd"/>, and returns their failure.
    /// </summary>
    private Func<ValueTask<Exception?>> PrepareActorTeardown(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef nativeActor,
        ZLinkActorTeardownOperation transaction,
        Task? callerTurnEnd,
        bool closingPublished,
        CancellationToken cancellationToken
    ) =>
        async () =>
        {
            if (callerTurnEnd is not null)
                await callerTurnEnd.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            var nativeDestroyed = transaction.NativeAlreadyDestroyed;
            try
            {
                if (!nativeDestroyed)
                {
                    var node =
                        getActorSpotNode()
                        ?? throw new InvalidOperationException(
                            $"Actor '{state.ActorId}' teardown cannot confirm native destruction without a SpotNode."
                        );
                    await DestroyNativeActorAttemptAsync(node, nativeActor, cancellationToken)
                        .ConfigureAwait(false);
                    await state
                        .ExecuteLockedAsync(
                            () => state.MarkNativeDestroyed(transaction),
                            CancellationToken.None
                        )
                        .ConfigureAwait(false);
                    nativeDestroyed = true;
                }

                await state.DisposeHandlerActivationAsync().ConfigureAwait(false);

                if (state.TryGetBoundSession(out var session))
                {
                    runtime.RemoveActorSessionBinding(state.ActorId, session.BindingToken);
                    try
                    {
                        var unboundSend = runtime.SendActorBoundSessionUnboundAsync(
                            state.ActorId,
                            session,
                            CancellationToken.None
                        );
                        if (!unboundSend.IsCompleted)
                            _ = unboundSend
                                .AsTask()
                                .ContinueWith(
                                    static _ => { },
                                    CancellationToken.None,
                                    TaskContinuationOptions.ExecuteSynchronously,
                                    TaskScheduler.Default
                                );
                    }
                    catch (Exception)
                    {
                        // §5: unbound delivery failure must not prevent Actor destroy teardown.
                    }
                }

                if (LocationLifecycle is { } lifecycle)
                    await lifecycle
                        .ActorOwnership.ReleaseActorAsync(
                            state.RuntimeActorId,
                            nativeActor.Generation,
                            cancellationToken
                        )
                        .ConfigureAwait(false);

                await state
                    .ExecuteLockedAsync(
                        () =>
                        {
                            if (state.Actor is { } instance)
                                runtime.ForgetDiscardedActorMembership(
                                    instance,
                                    null,
                                    nativeActor.NodeRid
                                );
                            _actorSessions.RemoveIfCurrent(state.RuntimeActorId, state);
                            state.CompleteTeardownAttemptOnLane(transaction);
                        },
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception failure)
            {
                await state
                    .ExecuteLockedAsync(
                        () =>
                            state.FailTeardownAttempt(
                                transaction,
                                nativeDestroyed,
                                failure,
                                keepTerminal: closingPublished
                            ),
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
                return failure;
            }
            return null;
        };

    private async Task ObserveActorTeardownAsync(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef nativeActor,
        Task<Exception?> completion,
        bool reconcile
    )
    {
        Exception? failure;
        try
        {
            failure = await completion.ConfigureAwait(false);
        }
        catch (Exception exception) when (!runtime.ShutdownToken.IsCancellationRequested)
        {
            failure = exception;
        }
        if (failure is not null)
        {
            runtime.ErrorSink.ReportRuntimeTaskException(TeardownOperationName, failure);
            if (reconcile)
                StartActorTeardownReconciliation(state, nativeActor, TeardownOperationName);
        }
    }

    private async Task ObserveDeferredMigratedSourceFinalizationAsync(
        ZLinkActorRuntimeState state,
        Task<bool> completion,
        List<Exception>? failures
    )
    {
        try
        {
            _ = await completion.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            (failures ??= []).Add(exception);
        }
        if (failures is not null)
            runtime.ErrorSink.ReportRuntimeTaskException(
                $"actor-source-handoff-cleanup:{state.ActorId}",
                failures.Count == 1 ? failures[0] : new AggregateException(failures)
            );
    }

    private void StartActorTeardownReconciliation(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef nativeActor,
        string operationName
    )
    {
        if (!runtime.IsStarted)
            return;

        runtime.RunDetached(
            operationName,
            async cancellationToken =>
            {
                await ZLinkReconciliationRunner
                    .RunAsync(
                        token => ExecuteActorTeardownAttemptAsync(state, nativeActor, token),
                        exception =>
                            ZLinkFrameworkDebugLog.SpotDiscovery(
                                $"{operationName} retry for '{state.ActorId}': {exception.Message}"
                            ),
                        cancellationToken,
                        static exception => exception is OperationCanceledException
                    )
                    .ConfigureAwait(false);
            }
        );
    }

    internal async ValueTask CompensateUncommittedNativeActorAsync(
        IZLinkBackendSpotNode node,
        ZLinkBackendActorRef nativeActor,
        string operationName
    )
    {
        try
        {
            await DestroyNativeActorAttemptAsync(node, nativeActor, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception cleanupFailure)
        {
            var scheduled = runtime.TryRunDetached(
                operationName,
                async cancellationToken =>
                {
                    await ZLinkReconciliationRunner
                        .RunAsync(
                            token => DestroyNativeActorAttemptAsync(node, nativeActor, token),
                            exception =>
                                ZLinkFrameworkDebugLog.SpotDiscovery(
                                    $"{operationName} retry for '{nativeActor.ActorId}': {exception.Message}"
                                ),
                            cancellationToken,
                            static exception => exception is OperationCanceledException
                        )
                        .ConfigureAwait(false);
                }
            );
            throw new InvalidOperationException(
                scheduled
                    ? $"Actor '{nativeActor.ActorId}' admission cleanup is quarantined until native destruction can be reconciled."
                    : $"Actor '{nativeActor.ActorId}' admission cleanup failed after runtime reconciliation stopped.",
                cleanupFailure
            );
        }
    }

    private async ValueTask DestroyNativeActorAttemptAsync(
        IZLinkBackendSpotNode node,
        ZLinkBackendActorRef nativeActor,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await node.DestroyActorAsync(
                    nativeActor,
                    runtime.Registration.DefaultRequestTimeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (ZlinkRequestException exception)
            when (exception.Result == ZlinkRequestException.ErrorCode.NotFound) { }
    }

    /// <summary>
    /// The actor moved to another node whose runtime claimed the location
    /// itself (hosting handoff): this owner releases its row and stops
    /// tracking. A release racing the new owner's Takeover is ignored as
    /// stale by the store, which is the intended fencing outcome.
    /// </summary>
    public async ValueTask ReleaseActorLocationAfterMoveAsync(
        ZLinkActorRuntimeState state,
        ulong objectGeneration,
        CancellationToken cancellationToken = default
    )
    {
        if (LocationLifecycle is not { } lifecycle)
            return;

        await lifecycle
            .ActorOwnership.ReleaseActorAsync(
                state.RuntimeActorId,
                objectGeneration,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask ReleaseActorLocationAfterMoveAsync(
        ZLinkActorRuntimeState state,
        ZLinkAuthoritySnapshot expectedSourceSnapshot,
        CancellationToken cancellationToken = default
    )
    {
        if (LocationLifecycle is not { } lifecycle)
            return;

        await lifecycle
            .ActorOwnership.ReleaseActorAfterMoveAsync(
                state.RuntimeActorId,
                expectedSourceSnapshot,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// The actor moved to another node's entry spot through the native
    /// join path, where no framework runtime claims the row on the target:
    /// this owner keeps the row and renews it with the new node rid so
    /// resolvers keep finding the actor.
    /// </summary>
    public async ValueTask RenewActorLocationAfterEntrySpotMoveAsync(
        ZLinkActorRuntimeState state,
        RoutingId targetNodeRid,
        CancellationToken cancellationToken = default
    )
    {
        if (LocationLifecycle is not { } lifecycle)
            return;

        await lifecycle
            .ActorOwnership.NotifyActorMovedToEntrySpotAsync(
                state.RuntimeActorId,
                targetNodeRid,
                cancellationToken
            )
            .ConfigureAwait(false);
    }
}
