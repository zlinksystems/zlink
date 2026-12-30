using Zlink.Framework.Runtime.Timers;

namespace Zlink.Framework.Runtime.Spots;

internal sealed partial class ZLinkEntrySpotActivation
{
    public ValueTask<IZLinkTimer> AddTimer<THandler>(
        string name,
        TimeSpan period,
        ZLinkTimerOptions? options = null,
        CancellationToken cancellationToken = default
    )
        where THandler : class
    {
        _handlerInstances.Prepare(typeof(THandler));
        return _timers.AddAsync(
            name,
            period,
            options,
            typeof(THandler),
            EntrySpot.GetType(),
            _stopSource.Token,
            DispatchTimerAsync,
            PublishTimerFailureAsync,
            cancellationToken
        );
    }

    /// <summary>
    ///     Runs Entry Spot-owned callbacks on the Entry Spot serial execution
    ///     line. Lifecycle, route packets, subscriptions, timers, and worker
    ///     completions go through this line. Entry Spot actor packets are
    ///     serialized by the target actor mailbox instead.
    /// </summary>
    private async ValueTask ExecuteAsync(
        Func<ZLinkEntrySpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        if (CurrentTurn is not null)
        {
            using var _ = ZLinkSpotAmbientContext.Push(this);
            await operation(this, cancellationToken).ConfigureAwait(false);
            return;
        }

        await _serial
            .RunAsync(ct => RunOnLineAsync(operation, ct), cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask ExecuteAsync<TState>(
        Func<ZLinkEntrySpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        if (CurrentTurn is not null)
        {
            using var _ = ZLinkSpotAmbientContext.Push(this);
            await operation(this, state, cancellationToken).ConfigureAwait(false);
            return;
        }

        var capturedOperation = operation;
        var capturedState = state;
        await _serial
            .RunAsync(
                ct =>
                    RunOnLineAsync(
                        (activation, innerCt) =>
                            capturedOperation(activation, capturedState, innerCt),
                        ct
                    ),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<bool> DispatchTimerAsync(
        ZLinkSpotTimerDescriptor descriptor,
        ZLinkTimerTick tick,
        ZLinkTimerTurn runInTurnAsync,
        CancellationToken cancellationToken
    )
    {
        var admission = (
            await _runtime
                .TryAdmitInboundOperationAsync(countAsRequest: false)
                .ConfigureAwait(false)
        ).EnterInbound();
        if (!admission.Accepted)
            return false;
        var delivered = false;
        using (admission.Lease)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var queued = _serial.TryPostApplicationWithAdmission(
                ct =>
                    RunOnLineAsync(
                        async (activation, innerCt) =>
                            delivered = await runInTurnAsync(
                                    async handlerCt =>
                                    {
                                        await activation
                                            ._invoker.InvokeTimerAsync(descriptor, tick, handlerCt)
                                            .ConfigureAwait(false);
                                        return true;
                                    },
                                    innerCt
                                )
                                .ConfigureAwait(false),
                        ct
                    ),
                transferred: false,
                out var item,
                executionState: this
            );
            if (queued != ZLinkSerialPostAdmission.Accepted)
                return false;
            await item.Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        return delivered;
    }

    private async ValueTask ExecuteLifecycleAsync(
        Func<ZLinkEntrySpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        if (CurrentTurn is not null)
        {
            using var _ = ZLinkSpotAmbientContext.Push(this);
            await operation(this, cancellationToken).ConfigureAwait(false);
            return;
        }

        await _serial
            .RunLifecycleAsync(ct => RunOnLineAsync(operation, ct), cancellationToken, initialize)
            .ConfigureAwait(false);
    }

    private async ValueTask ExecuteLifecycleAsync<TState>(
        Func<ZLinkEntrySpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        if (CurrentTurn is not null)
        {
            using var _ = ZLinkSpotAmbientContext.Push(this);
            await operation(this, state, cancellationToken).ConfigureAwait(false);
            return;
        }

        var capturedOperation = operation;
        var capturedState = state;
        await _serial
            .RunLifecycleAsync(
                ct =>
                    RunOnLineAsync(
                        (activation, innerCt) =>
                            capturedOperation(activation, capturedState, innerCt),
                        ct
                    ),
                cancellationToken,
                initialize
            )
            .ConfigureAwait(false);
    }

    private async ValueTask ExecuteActorPacketAsync<TState>(
        Func<ZLinkEntrySpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        var previous = Current.Value;
        Current.Value = this;
        try
        {
            using var _ = ZLinkSpotAmbientContext.Push(this);
            using var turn = ZLinkSerialTurn.Suppress();
            cancellationToken.ThrowIfCancellationRequested();
            await operation(this, state, _stopSource.Token).ConfigureAwait(false);
        }
        finally
        {
            Current.Value = previous;
        }
    }

    private ZLinkSerialPostAdmission QueueLifecycle(
        Func<ZLinkEntrySpotActivation, CancellationToken, ValueTask> operation
    )
    {
        return _serial.TryPostNextWithAdmission(ct => RunOnLineAsync(operation, ct), out _);
    }

    private async ValueTask RunOnLineAsync(
        Func<ZLinkEntrySpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        if (IsDisposed)
            return;

        var previous = Current.Value;
        Current.Value = this;
        try
        {
            using var _ = ZLinkSpotAmbientContext.Push(this);
            await operation(this, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            Current.Value = previous;
        }
    }

    private ValueTask PublishTimerFailureAsync(
        ZLinkSpotTimerDescriptor descriptor,
        ZLinkTimerTick tick,
        Exception exception,
        bool stopped,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        _runtime.ReportTimerFailure(
            SpotNodeName,
            SpotId,
            true,
            descriptor.Name,
            descriptor.HandlerType,
            tick,
            exception,
            stopped
        );
        return ValueTask.CompletedTask;
    }

    public ValueTask DispatchRouteDrainAsync(CancellationToken cancellationToken)
    {
        return DispatchRouteDrainTurnAsync(cancellationToken);
    }

    internal ValueTask DispatchRouteDrainAsync(
        CancellationToken cancellationToken,
        out Func<CancellationToken, ValueTask>? drain
    )
    {
        return _serial.RunLifecycleAsync(
            ct =>
                RunOnLineAsync(
                    static (activation, innerCt) => activation.DispatchRouteDrainTurnAsync(innerCt),
                    ct
                ),
            cancellationToken,
            out drain
        );
    }

    public ValueTask DispatchRouteAsync(
        ZLinkBackendRouteReceived received,
        CancellationToken cancellationToken
    )
    {
        return ExecuteAsync(
            static (activation, state, ct) => activation._dispatcher.DispatchRouteAsync(state, ct),
            received,
            cancellationToken
        );
    }

    internal ValueTask DispatchRouteAsync(
        ZLinkBackendRouteReceived received,
        CancellationToken cancellationToken,
        out Func<CancellationToken, ValueTask>? drain
    )
    {
        try
        {
            return _serial.RunAsync(
                async ct =>
                {
                    using (received)
                        await RunOnLineAsync(
                                (activation, innerCt) =>
                                    activation._dispatcher.DispatchRouteAsync(received, innerCt),
                                ct
                            )
                            .ConfigureAwait(false);
                },
                cancellationToken,
                out drain
            );
        }
        catch
        {
            received.Dispose();
            throw;
        }
    }

    public ValueTask DispatchActorJoinDrainAsync(CancellationToken cancellationToken)
    {
        return DispatchActorJoinDrainTurnAsync(cancellationToken);
    }

    private async ValueTask DispatchRouteDrainTurnAsync(CancellationToken cancellationToken)
    {
        var hasMore = false;
        await ExecuteLifecycleAsync(
                async (activation, ct) =>
                    hasMore = await activation
                        ._dispatcher.DispatchRouteDrainAsync(ct)
                        .ConfigureAwait(false),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (hasMore && !cancellationToken.IsCancellationRequested)
            QueueRouteDrainTurn();
    }

    private async ValueTask DispatchActorJoinDrainTurnAsync(CancellationToken cancellationToken)
    {
        var hasMore = false;
        await ExecuteLifecycleAsync(
                async (activation, ct) =>
                    hasMore = await activation
                        ._dispatcher.DispatchActorJoinDrainAsync(ct)
                        .ConfigureAwait(false),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (hasMore && !cancellationToken.IsCancellationRequested)
            QueueActorJoinDrainTurn();
    }

    private void QueueRouteDrainTurn()
    {
        _ = _serial.TryPostNextWithAdmission(
            ct =>
                RunOnLineAsync(
                    static (activation, innerCt) => activation.DispatchRouteDrainTurnAsync(innerCt),
                    ct
                ),
            out _
        );
    }

    private void QueueActorJoinDrainTurn()
    {
        _ = _serial.TryPostNextWithAdmission(
            ct =>
                RunOnLineAsync(
                    static (activation, innerCt) =>
                        activation.DispatchActorJoinDrainTurnAsync(innerCt),
                    ct
                ),
            out _
        );
    }

    public async ValueTask DispatchSubscriptionsAsync(CancellationToken cancellationToken)
    {
        await ExecuteAsync(
                static (activation, ct) => activation._dispatcher.DispatchSubscriptionsAsync(ct),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask DiscardSubscriptionsAsync(CancellationToken cancellationToken)
    {
        await ExecuteAsync(
                static (activation, ct) => activation._dispatcher.DiscardSubscriptionsAsync(ct),
                cancellationToken
            )
            .ConfigureAwait(false);
    }
}
