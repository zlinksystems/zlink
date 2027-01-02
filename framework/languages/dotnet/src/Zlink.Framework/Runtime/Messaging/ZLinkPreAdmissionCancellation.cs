namespace Zlink.Framework.Runtime.Messaging;

// Pooled pre-admission cancellation bridge for native request submissions.
// Cancels only while a Backpressured submission is waiting for outbound admission
// (phase == Writable). Once admitted (SubmitResult.Ok or Admitted completed),
// CancelBeforeAdmission is a no-op so binding's phase == Reply cleanup stays unchanged.
internal sealed class ZLinkPreAdmissionCancellation : IDisposable
{
    private static readonly int MaxPooledEntries = Math.Clamp(
        Environment.ProcessorCount * 32,
        64,
        1024
    );

    [ThreadStatic]
    private static ZLinkPreAdmissionCancellation? _threadLocalSpare;

    private static readonly object PoolGate = new();
    private static readonly ZLinkPreAdmissionCancellation?[] Pool =
        new ZLinkPreAdmissionCancellation?[MaxPooledEntries];
    private static int _poolCount;

    private readonly CancellationTokenSource _source;
    private CancellationToken _callerCancellation;
    private CancellationTokenRegistration _callerRegistration;
    private Task? _admitted;
    private int _backpressured;
    private int _disposed;

    private ZLinkPreAdmissionCancellation(CancellationTokenSource source) => _source = source;

    internal static ZLinkPreAdmissionCancellation Rent(CancellationToken callerCancellation)
    {
        var entry = _threadLocalSpare;
        if (entry is not null)
        {
            _threadLocalSpare = null;
        }
        else
        {
            lock (PoolGate)
            {
                if (_poolCount > 0)
                {
                    entry = Pool[--_poolCount];
                    Pool[_poolCount] = null;
                }
            }
        }
        entry ??= new ZLinkPreAdmissionCancellation(new CancellationTokenSource());
        entry.Initialize(callerCancellation);
        return entry;
    }

    private void Initialize(CancellationToken callerCancellation)
    {
        Volatile.Write(ref _disposed, 0);
        Volatile.Write(ref _backpressured, 0);
        Volatile.Write(ref _admitted, null);
        _callerCancellation = callerCancellation;
        _callerRegistration = callerCancellation.CanBeCanceled
            ? callerCancellation.UnsafeRegister(
                static state => ((ZLinkPreAdmissionCancellation)state!).Cancel(),
                this
            )
            : default;
    }

    internal CancellationToken Token => _source.Token;

    internal CancellationToken CallerToken => _callerCancellation;

    internal void ObserveAdmission(Task admitted)
    {
        if (admitted.IsCompleted)
            return;
        Interlocked.Exchange(ref _backpressured, 1);
        Volatile.Write(ref _admitted, admitted);
    }

    internal void CancelBeforeAdmission()
    {
        var admitted = Volatile.Read(ref _admitted);
        if (admitted is not { IsCompleted: false })
            return;
        Cancel();
    }

    private void Cancel()
    {
        try
        {
            _source.Cancel();
        }
        catch (AggregateException)
        {
            // The submission is withdrawn even if a cancellation callback fails.
        }
        catch (ObjectDisposedException)
        {
            // The submission already finished.
        }
    }

    public void Dispose() => Release(canRecycle: false);

    internal void Complete() => Release(canRecycle: true);

    private void Release(bool canRecycle)
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        var callerCanceled = _callerCancellation.IsCancellationRequested;
        _callerRegistration.Dispose();
        _callerRegistration = default;
        _callerCancellation = default;
        if (
            canRecycle
            && !callerCanceled
            && Volatile.Read(ref _backpressured) == 0
            && Volatile.Read(ref _admitted) is null
            && !_source.IsCancellationRequested
        )
        {
            if (_threadLocalSpare is null)
            {
                _threadLocalSpare = this;
                return;
            }
            lock (PoolGate)
            {
                if (_poolCount < Pool.Length)
                {
                    Pool[_poolCount++] = this;
                    return;
                }
            }
        }
        _source.Dispose();
    }
}
