namespace Zlink.Framework.Runtime.Locations;

/// <summary>Owns raw Store calls after the host has closed their result observers.</summary>
internal sealed class ZLinkStoreLifetime(object provider)
{
    private readonly object _gate = new();
    private readonly HashSet<Call> _pending = [];
    private CancellationToken _deadline;
    private static readonly AsyncLocal<bool> Renewal = new();
    private bool _renewalStopped;
    private bool _expired;

    internal static RenewalScope EnterRenewal() => new(Renewal.Value);

    internal readonly struct RenewalScope : IDisposable
    {
        private readonly bool _previous;

        internal RenewalScope(bool previous)
        {
            _previous = previous;
            Renewal.Value = true;
        }

        public void Dispose() => Renewal.Value = _previous;
    }

    internal void StopRenewals() => Expire(stopRenewals: true);

    private bool _handedOff;
    private TaskCompletionSource? _closing;

    internal bool HandedOff
    {
        get
        {
            lock (_gate)
                return _handedOff;
        }
    }

    // Test seam: enter the gate and report whether no Store call is pending; pair with ExitGate.
    internal bool EnterGateAndIsIdle()
    {
        Monitor.Enter(_gate);
        return _pending.Count == 0;
    }

    internal void ExitGate() => Monitor.Exit(_gate);

    internal static bool IsCallCancellation(Exception error, CancellationToken caller) =>
        error is ShutdownCancellation
        || (error is OperationCanceledException && caller.IsCancellationRequested);

    private sealed class ShutdownCancellation()
        : OperationCanceledException("The Store call is no longer observed by the runtime.");

    internal void BindDeadline(CancellationToken deadline)
    {
        lock (_gate)
            _deadline = deadline;
        deadline.UnsafeRegister(static state => ((ZLinkStoreLifetime)state!).Expire(), this);
    }

    internal ValueTask<TResult> Submit<TProvider, TInput, TResult>(
        TInput input,
        Func<TProvider, TInput, CancellationToken, ValueTask<TResult>> submit,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        Call<TInput, TResult> call;
        lock (_gate)
        {
            if (
                _closing is not null
                || (Renewal.Value ? _renewalStopped : _expired || _deadline.IsCancellationRequested)
            )
                return ValueTask.FromException<TResult>(new ShutdownCancellation());
            call = new(this, input) { IsRenewal = Renewal.Value };
            _pending.Add(call);
        }
        call.Start((TProvider)provider, submit, cancellationToken);
        return new(call.Result);
    }

    private void Expire(bool stopRenewals = false)
    {
        Call[] pending;
        TaskCompletionSource? closing;
        lock (_gate)
        {
            if (stopRenewals)
            {
                _renewalStopped = true;
                if (!_expired)
                    return;
            }
            _expired = true;
            _deadline = default;
            pending =
            [
                .. _pending.Where(call => !call.Detached && (stopRenewals || !call.IsRenewal)),
            ];
            _handedOff |= pending.Length != 0;
            foreach (var call in pending)
                call.Detached = true;
            closing = _handedOff ? _closing : null;
        }
        foreach (var call in pending)
            call.Detach();
        closing?.TrySetResult();
    }

    internal Task CloseAsync()
    {
        TaskCompletionSource closing;
        lock (_gate)
        {
            if (_closing is not null)
                return _closing.Task;
            _closing = closing = new(TaskCreationOptions.RunContinuationsAsynchronously);
            if (_pending.Count != 0)
            {
                if (_handedOff)
                    closing.TrySetResult();
                return closing.Task;
            }
        }
        _ = DisposeProviderAsync(closing);
        return closing.Task;
    }

    private bool Complete(Call call)
    {
        TaskCompletionSource? closing;
        bool observed;
        lock (_gate)
        {
            _pending.Remove(call);
            closing = _pending.Count == 0 ? _closing : null;
            observed = !call.Detached;
        }
        if (closing is not null)
            _ = DisposeProviderAsync(closing);
        return observed;
    }

    private async Task DisposeProviderAsync(TaskCompletionSource closing)
    {
        try
        {
            if (provider is IAsyncDisposable asyncDisposable)
                await asyncDisposable.DisposeAsync().ConfigureAwait(false);
            else if (provider is IDisposable disposable)
                disposable.Dispose();
            closing.TrySetResult();
        }
        catch (Exception failure)
        {
            closing.TrySetException(failure);
        }
    }

    private abstract class Call
    {
        internal bool IsRenewal { get; init; }
        internal bool Detached;
        internal abstract void Detach();
    }

    private sealed class Call<TInput, TResult>(ZLinkStoreLifetime owner, TInput input) : Call
    {
        private readonly CancellationTokenSource _providerCancellation = new();
        private readonly TaskCompletionSource<TResult> _result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private Action? _unregisterCaller;
        private readonly TaskCompletionSource _registered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal Task<TResult> Result => _result.Task;

        internal void Start<TProvider>(
            TProvider provider,
            Func<TProvider, TInput, CancellationToken, ValueTask<TResult>> submit,
            CancellationToken cancellationToken
        )
        {
            var registration = cancellationToken.UnsafeRegister(
                static state => ((CancellationTokenSource)state!).Cancel(),
                _providerCancellation
            );
            _unregisterCaller = () => registration.Unregister();
            _registered.TrySetResult();
            if (ExecutionContext.IsFlowSuppressed())
                StartRaw(provider, submit);
            else
            {
                using var suppressed = ExecutionContext.SuppressFlow();
                StartRaw(provider, submit);
            }
        }

        private void StartRaw<TProvider>(
            TProvider provider,
            Func<TProvider, TInput, CancellationToken, ValueTask<TResult>> submit
        )
        {
            try
            {
                _providerCancellation.Token.ThrowIfCancellationRequested();
                _ = ObserveRawAsync(submit(provider, input, _providerCancellation.Token));
            }
            catch (Exception failure)
            {
                _ = ObserveRawAsync(ValueTask.FromException<TResult>(failure));
            }
        }

        private async Task ObserveRawAsync(ValueTask<TResult> raw)
        {
            try
            {
                var value = await raw.ConfigureAwait(false);
                if (owner.Complete(this))
                    _result.TrySetResult(value);
            }
            catch (Exception failure)
            {
                if (owner.Complete(this))
                    _result.TrySetException(failure);
            }
            finally
            {
                Interlocked.Exchange(ref _unregisterCaller, null)?.Invoke();
            }
        }

        internal override void Detach()
        {
            _ = CancelProviderAsync();
            _result.TrySetException(new ShutdownCancellation());
        }

        private async Task CancelProviderAsync()
        {
            await _registered.Task.ConfigureAwait(false);
            Interlocked.Exchange(ref _unregisterCaller, null)?.Invoke();
            await _providerCancellation.CancelAsync().ConfigureAwait(false);
        }
    }
}
