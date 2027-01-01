using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkSessionSerialExecutor : IAsyncDisposable
{
    private readonly ZLinkSerialExecutionQueue _queue;

    internal bool IsCurrentTurn => _queue.IsCurrentTurn || _queue.IsCurrentLifecycleTurn;

    internal void CollectRunning(List<string> items, string id) =>
        _queue.CollectRunning(items, id, "session");

    private readonly CancellationTokenSource _stopSource = new();
    private readonly ZLinkStateLane _lane = new();
    private Task? _disposeTask;
    private Task _stopCancellation = Task.CompletedTask;
    private bool _stopSourceDisposed;
    private bool _stopSourceFinalizing;

    public ZLinkSessionSerialExecutor(
        object executionOwner,
        IZLinkRuntimeFailureReporter errorSink,
        ZLinkExecutionLanePolicy? lanePolicy = null
    )
    {
        _queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errorSink, _stopSource.Token, executionOwner),
            errorSink,
            _stopSource.Token,
            lanePolicy ?? ZLinkExecutionLanePolicy.Default
        );
    }

    public ValueTask DisposeAsync()
    {
        return new ValueTask(
            AwaitStateLane(_lane.RunAsync(() => _disposeTask ??= StartDisposeCore()))
        );
    }

    private Task StartDisposeCore()
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(DisposeCoreAsync, CancellationToken.None);

        using (ExecutionContext.SuppressFlow())
            return Task.Run(DisposeCoreAsync, CancellationToken.None);
    }

    private async Task DisposeCoreAsync()
    {
        RequestStop();
        await _queue.DisposeAsync().ConfigureAwait(false);
        var cancellation = await _lane
            .RunAsync(() =>
            {
                _stopSourceFinalizing = true;
                return _stopCancellation;
            })
            .ConfigureAwait(false);
        try
        {
            await cancellation.ConfigureAwait(false);
        }
        finally
        {
            await _lane
                .RunAsync(() =>
                {
                    if (!_stopSourceDisposed)
                    {
                        _stopSource.Dispose();
                        _stopSourceDisposed = true;
                    }
                })
                .ConfigureAwait(false);
        }
    }

    public void RequestStop()
    {
        _queue.Complete();
    }

    public void ForceStop()
    {
        _queue.Complete();
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _stopSourceDisposed
                    || _stopSourceFinalizing
                    || _stopSource.IsCancellationRequested
                )
                    return;
                _stopCancellation = _stopSource.CancelAsync();
            })
        );
    }

    public bool ExecuteInfrastructure(Func<ValueTask> work)
    {
        return _queue.TryPostNext(_ => work(), out _);
    }

    // The terminal callback also uses the application FIFO and may await binding cleanup.
    // Capture the accepted prefix before posting that callback.
    internal Task SealAcceptedPackets()
    {
        _queue.CloseApplicationAdmission();
        return _queue.ApplicationDrained;
    }

    public void CloseApplicationAdmission() => _queue.CloseApplicationAdmission();

    public ZLinkSerialPostAdmission ExecuteApplication(Func<CancellationToken, ValueTask> work)
    {
        return _queue.TryPostApplicationWithAdmission(work, out _);
    }

    internal ZLinkSerialPostAdmission ExecuteApplication(
        Func<CancellationToken, ValueTask> work,
        bool transferred,
        IZLinkSerialTerminalRelease? terminalRelease = null
    )
    {
        return _queue.TryPostApplicationWithAdmission(
            work,
            transferred,
            out _,
            terminalRelease: terminalRelease
        );
    }

    public ZLinkSerialPostAdmission ExecuteControl(Func<CancellationToken, ValueTask> work)
    {
        return _queue.TryPostNextWithAdmission(work, out _);
    }

    public ZLinkSerialPostAdmission ExecuteControl(
        Func<CancellationToken, ValueTask> work,
        bool transferred
    )
    {
        return _queue.TryPostNextWithAdmission(work, transferred, out _);
    }

    public bool ExecuteFinal(Func<ValueTask> work)
    {
        return _queue.TryPostFinal(_ => work(), out _);
    }
}
