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
            var activate = await _lane.RunAsync(TakeJoin).ConfigureAwait(false);
            CurrentScope.Value = _previous;
            _disposed.TrySetResult();
            activate?.Invoke();
            await _lane.DisposeAsync().ConfigureAwait(false);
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
        try
        {
            while (true)
            {
                var operation = await _lane.RunAsync(PrepareDrain).ConfigureAwait(false);
                if (operation is null)
                {
                    var activate = await _lane.RunAsync(TakeJoin).ConfigureAwait(false);
                    activate?.Invoke();
                    return;
                }

                await operation(cancellationToken).ConfigureAwait(false);
                await _lane.RunAsync(() => CompleteDrain(operation)).ConfigureAwait(false);
            }
        }
        finally
        {
            _drainGate.Release();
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

    private Func<CancellationToken, ValueTask>? PrepareDrain()
    {
        if (_drained)
            return null;
        if (_deferredOperations.TryPeek(out var operation))
            return operation;
        _drained = true;
        return null;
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
}
