using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkBoundSessionDispatchScope : IAsyncDisposable
{
    private const int MaxDeferredOperations = 4096;
    private static readonly AsyncLocal<ZLinkBoundSessionDispatchScope?> CurrentScope = new();
    private readonly string _actorId;
    private readonly ZLinkStateLane _lane = new();
    private readonly Queue<Func<CancellationToken, ValueTask>> _deferredOperations = new();

    // This serializes the external deferred-operation protocol. It is not state ownership:
    // the queue and drained flag remain owned by _lane.
    private readonly SemaphoreSlim _drainGate = new(1, 1);
    private readonly ZLinkBoundSessionDispatchScope? _previous;
    private bool _drained;
    private Action? _activateJoin;
    private readonly TaskCompletionSource _disposed = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    private ZLinkBoundSessionDispatchScope(string actorId)
    {
        _actorId = actorId;
        _previous = CurrentScope.Value;
        CurrentScope.Value = this;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await DrainAsync(CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                Action? activate = null;
                try
                {
                    activate = await _lane.RunAsync(TakeJoin).ConfigureAwait(false);
                }
                finally
                {
                    CurrentScope.Value = _previous;
                    _disposed.TrySetResult();
                }
                activate?.Invoke();
            }
            finally
            {
                await _lane.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    public static ZLinkBoundSessionDispatchScope Enter(string actorId)
    {
        return new ZLinkBoundSessionDispatchScope(actorId);
    }

    internal static Task? CurrentEnd(string actorId) =>
        CurrentScope.Value is { } scope
        && string.Equals(scope._actorId, actorId, StringComparison.Ordinal)
            ? scope._disposed.Task
            : null;

    internal static bool TryDeferJoin(string actorId, Action activate)
    {
        if (CurrentEnd(actorId) is not { IsCompleted: false })
            return false;
        var scope = CurrentScope.Value!;

        // The Actor already owns its membership barrier. Its single pending Join
        // belongs to the reply boundary, independently of one-way submissions.
        return AwaitStateLane(
            scope._lane.RunAsync(() =>
            {
                if (scope._drained)
                    return false;
                scope._activateJoin = activate;
                return true;
            })
        );
    }

    private Action? TakeJoin()
    {
        _drained = true;
        var activate = _activateJoin;
        _activateJoin = null;
        return activate;
    }

    public static bool TryDefer(
        string actorId,
        Func<CancellationToken, ValueTask> operationAsync
    ) =>
        TrySubmitDeferred(actorId, operationAsync) switch
        {
            ZLinkOneWaySubmitStatus.Submitted => true,
            ZLinkOneWaySubmitStatus.Backpressured => throw new InvalidOperationException(
                "Bound-session deferred submit queue is full."
            ),
            _ => false,
        };

    internal static ZLinkOneWaySubmitStatus? TrySubmitDeferred(
        string actorId,
        Func<CancellationToken, ValueTask> operationAsync
    )
    {
        var scope = CurrentScope.Value;
        if (scope is null || !string.Equals(scope._actorId, actorId, StringComparison.Ordinal))
            return null;
        if (scope._disposed.Task.IsCompleted)
            return null;

        try
        {
            return AwaitStateLane(scope._lane.RunAsync(() => scope.Defer(operationAsync)));
        }
        catch (ObjectDisposedException) when (scope._disposed.Task.IsCompleted)
        {
            return null;
        }
    }

    public async ValueTask DrainAsync(CancellationToken cancellationToken)
    {
        await _drainGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        var joinTaken = false;
        try
        {
            while (true)
            {
                var step = await _lane.RunAsync(PrepareDrain).ConfigureAwait(false);
                var operation = step.Operation;
                if (operation is null)
                {
                    joinTaken = true;
                    step.ActivateJoin?.Invoke();
                    return;
                }

                await operation(cancellationToken).ConfigureAwait(false);
                await _lane.RunAsync(() => CompleteDrain(operation)).ConfigureAwait(false);
            }
        }
        finally
        {
            try
            {
                if (!joinTaken)
                {
                    var activate = await _lane.RunAsync(TakeJoin).ConfigureAwait(false);
                    activate?.Invoke();
                }
            }
            finally
            {
                _drainGate.Release();
            }
        }
    }

    private ZLinkOneWaySubmitStatus? Defer(Func<CancellationToken, ValueTask> operationAsync)
    {
        if (_drained)
            return null;
        if (_deferredOperations.Count >= MaxDeferredOperations)
            return ZLinkOneWaySubmitStatus.Backpressured;
        _deferredOperations.Enqueue(operationAsync);
        return ZLinkOneWaySubmitStatus.Submitted;
    }

    private DrainStep PrepareDrain()
    {
        if (_deferredOperations.TryPeek(out var operation))
            return new DrainStep(operation, null);
        return new DrainStep(null, TakeJoin());
    }

    private void CompleteDrain(Func<CancellationToken, ValueTask> operation)
    {
        if (
            !_deferredOperations.TryDequeue(out var completed)
            || !ReferenceEquals(completed, operation)
        )
            throw new InvalidOperationException(
                "Bound-session deferred operation order changed while draining."
            );
    }

    private readonly record struct DrainStep(
        Func<CancellationToken, ValueTask>? Operation,
        Action? ActivateJoin
    );
}
