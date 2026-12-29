using System.Diagnostics;

namespace Zlink.Framework.Runtime.Execution;

// The application task can outlive the caller's deadline. Only its actual terminal
// releases the worker. The links are for shutdown diagnostics, never admission.
internal abstract class ZLinkIoWork
{
    internal ZLinkIoWork? Previous;
    internal ZLinkIoWork? Next;
    internal long StartedAt;
    internal abstract ZLinkSpotWorkers? Owner { get; }
    internal abstract string Name { get; }
}

internal sealed class ZLinkIoWorkerShard
{
    private readonly object _gate = new();
    private ZLinkIoWork? _first;
    private int _running;
    private TaskCompletionSource? _drained;
    private bool _closed;

    internal void Start(ZLinkIoWork work, CancellationToken token)
    {
        lock (_gate)
        {
            token.ThrowIfCancellationRequested();
            if (_closed)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "Worker pool is closed."
                );
            work.Owner?.Start();
            work.StartedAt = Stopwatch.GetTimestamp();
            work.Next = _first;
            if (_first is not null)
                _first.Previous = work;
            _first = work;
            _running++;
        }
    }

    internal void Finish(ZLinkIoWork work)
    {
        lock (_gate)
        {
            if (work.Previous is { } previous)
                previous.Next = work.Next;
            else
                _first = work.Next;
            if (work.Next is { } next)
                next.Previous = work.Previous;
            work.Previous = work.Next = null;
            work.Owner?.Finish();
            if (--_running == 0)
                _drained?.TrySetResult();
        }
    }

    internal Task Close()
    {
        lock (_gate)
        {
            _closed = true;
            if (_running == 0)
                return Task.CompletedTask;
            _drained ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            return _drained.Task;
        }
    }

    internal void CollectRunning(List<string> items)
    {
        lock (_gate)
            for (var item = _first; item is not null; item = item.Next)
                items.Add(
                    $"{(item.Owner is { } owner ? "spot=" + owner.SpotId : "host")} io-worker {item.Name} {Stopwatch.GetElapsedTime(item.StartedAt).TotalMilliseconds:F0}ms"
                );
    }
}
