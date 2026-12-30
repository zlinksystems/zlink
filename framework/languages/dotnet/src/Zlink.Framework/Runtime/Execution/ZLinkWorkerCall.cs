using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Execution;

// One activation owns this barrier. A caller timeout cannot release its worker.
internal sealed class ZLinkSpotWorkers(string spotId, Action? onFinish = null)
{
    private int _running;
    private TaskCompletionSource? _drained;

    internal string SpotId => spotId;

    internal bool HasRunning
    {
        get
        {
            lock (this)
                return _running != 0;
        }
    }

    internal void Start()
    {
        lock (this)
        {
            _running++;
        }
    }

    internal void Finish()
    {
        TaskCompletionSource? drained = null;
        lock (this)
        {
            onFinish?.Invoke();
            if (--_running == 0)
            {
                drained = _drained;
                _drained = null;
            }
        }
        drained?.TrySetResult();
    }

    internal Task DrainAsync()
    {
        lock (this)
        {
            if (_running == 0)
                return Task.CompletedTask;
            _drained ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            return _drained.Task;
        }
    }

    internal async ValueTask DrainBeforeClosingAsync(Func<bool>? isHostShutdownActive = null)
    {
        while (HasRunning)
        {
            if (ZLinkSerialTurn.Current is { } turn)
            {
                try
                {
                    await turn.YieldFrameworkCallAsync(
                            _ => new ValueTask(DrainAsync()),
                            CancellationToken.None
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception ex)
                    when (ex is OperationCanceledException or ObjectDisposedException
                        && isHostShutdownActive?.Invoke() == true
                    )
                {
                    // HostShutdown cancelled or completed the serial queue while draining;
                    // continue draining outside the turn and proceed with the shutdown deadline.
                }
            }
            else
            {
                await DrainAsync().ConfigureAwait(false);
            }
        }
    }
}

internal interface IZLinkWorkerOperation
{
    string Name { get; }
    ZLinkSpotWorkers? Owner { get; }
}

/// <summary>
///     Fluent CPU worker call. The work delegate runs on a pool thread. The
///     <c>Async()</c> keeps the current framework turn, while <c>Yield()</c>
///     releases it and resumes through the serial queue. A late completion
///     after a timeout is dropped.
/// </summary>
internal sealed class ZLinkWorkerCall<TResult>(
    ZLinkWorkerPool pool,
    Func<CancellationToken, TResult> work,
    ZLinkSpotWorkers? owner = null
) : IZLinkWorkerCall<TResult>
{
    private readonly ZLinkSerialTurn? _turn = ZLinkSerialTurn.Current;
    private int _terminated;
    private TimeSpan? _timeout;

    public IZLinkWorkerCall<TResult> Timeout(TimeSpan timeout)
    {
        ZLinkRequestTimeoutValidation.Validate(timeout, nameof(timeout));

        _timeout = timeout;
        return this;
    }

    public ValueTask<TResult> Async(CancellationToken cancellationToken = default)
    {
        EnsureSingleTerminator();
        return ExecuteAsync(cancellationToken);
    }

    public void Submit(CancellationToken cancellationToken = default)
    {
        ZLinkApplicationExecutionContext.EnsureBlockingSubmitAllowed();
        _ = Async(cancellationToken).AsTask().GetAwaiter().GetResult();
    }

    public ValueTask<TResult> Yield(CancellationToken cancellationToken = default)
    {
        EnsureSingleTerminator();
        var turn = ZLinkApplicationExecutionContext.RequireYieldTurn(_turn, "CPU worker");
        return turn.YieldFrameworkCallAsync(ExecuteAsync, cancellationToken);
    }

    private ValueTask<TResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        var completion = new TaskCompletionSource<TResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Start(
            result => completion.TrySetResult(result),
            error => completion.TrySetException(error),
            token => completion.TrySetCanceled(token),
            cancellationToken
        );
        return new ValueTask<TResult>(completion.Task);
    }

    private void Start(
        Action<TResult> complete,
        Action<Exception> fail,
        Action<CancellationToken> cancel,
        CancellationToken callerToken
    )
    {
        var execution = new Execution(work, complete, fail, cancel, _timeout, owner);
        execution.Start(pool, callerToken);
    }

    private void EnsureSingleTerminator()
    {
        if (Interlocked.Exchange(ref _terminated, 1) != 0)
            throw new InvalidOperationException(
                "CPU worker call already has a terminator. Call Async or Yield once."
            );
    }

    private sealed class Execution(
        Func<CancellationToken, TResult> work,
        Action<TResult> complete,
        Action<Exception> fail,
        Action<CancellationToken> cancel,
        TimeSpan? timeout,
        ZLinkSpotWorkers? workers
    ) : IZLinkWorkerOperation
    {
        public string Name => work.Method.Name;
        public ZLinkSpotWorkers? Owner => workers;

        private readonly ZLinkStateLane _lane = new();
        private readonly Action<CancellationToken> _cancel = cancel;
        private readonly Action<TResult> _complete = complete;
        private readonly Action<Exception> _fail = fail;
        private CancellationToken _callerToken;
        private CancellationTokenRegistration _stopRegistration;
        private const int Queued = 0;
        private const int Running = 1;
        private const int Settled = 2;
        private int _state;
        private CancellationTokenRegistration _timeoutRegistration;
        private CancellationTokenSource? _timeoutSource;
        private CancellationTokenSource? _workTokenSource;

        public void Start(ZLinkWorkerPool pool, CancellationToken callerToken)
        {
            workers?.Start();
            try
            {
                Bind(pool, callerToken);
            }
            catch
            {
                if (Interlocked.Exchange(ref _state, Settled) == Queued)
                    workers?.Finish();
                Cleanup();
                throw;
            }
            if (!TrySubmit(pool, out var submitResult))
            {
                Cleanup();
                return;
            }

            switch (submitResult)
            {
                case ZLinkWorkerSubmitResult.Accepted:
                    break;
                case ZLinkWorkerSubmitResult.Stopped:
                    FailStopped();
                    Cleanup();
                    break;
                default:
                    throw new ArgumentOutOfRangeException();
            }
        }

        private void Bind(ZLinkWorkerPool pool, CancellationToken callerToken)
        {
            _workTokenSource = CancellationTokenSource.CreateLinkedTokenSource(
                pool.ShutdownToken,
                callerToken
            );
            if (timeout is { } timeoutValue)
            {
                _timeoutSource = new CancellationTokenSource(timeoutValue);
                _timeoutRegistration = _timeoutSource.Token.Register(FailTimedOut);
            }

            _callerToken = callerToken;
            _stopRegistration = _workTokenSource.Token.Register(
                static state =>
                {
                    var execution = (Execution)state!;
                    execution.SettleCancellationOrShutdown();
                },
                this
            );
        }

        private bool TrySubmit(ZLinkWorkerPool pool, out ZLinkWorkerSubmitResult submitResult)
        {
            var result = AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (Volatile.Read(ref _state) != Queued)
                        return (Submitted: false, Result: default(ZLinkWorkerSubmitResult));

                    return (
                        Submitted: true,
                        Result: pool.TrySubmit(
                            Run,
                            () =>
                            {
                                FailStopped();
                                Cleanup();
                            }
                        )
                    );
                })
            );
            submitResult = result.Result;
            return result.Submitted;
        }

        public void Run(CancellationToken shutdownToken)
        {
            _ = shutdownToken;
            try
            {
                using var linked = _timeoutSource is null
                    ? null
                    : CancellationTokenSource.CreateLinkedTokenSource(
                        _workTokenSource!.Token,
                        _timeoutSource.Token
                    );
                if (Interlocked.CompareExchange(ref _state, Running, Queued) != Queued)
                    return;
                TResult result;
                try
                {
                    result = work(linked?.Token ?? _workTokenSource!.Token);
                }
                finally
                {
                    workers?.Finish();
                }
                TrySettle(static (self, state) => self._complete((TResult)state!), this, result);
            }
            catch (OperationCanceledException) when (_workTokenSource!.IsCancellationRequested)
            {
                SettleCancellationOrShutdown();
            }
            catch (Exception ex)
            {
                TrySettle(
                    static (self, state) =>
                        self._fail(
                            new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.InternalFailure,
                                "Worker call failed.",
                                ZLinkRetryAdvice.DoNotRetry,
                                (Exception)state!
                            )
                        ),
                    this,
                    ex
                );
            }
            finally
            {
                Cleanup();
            }
        }

        public void FailStopped()
        {
            TrySettle(
                static (self, _) =>
                    self._fail(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.ShuttingDown,
                            "Worker call was stopped because the framework runtime stopped."
                        )
                    ),
                this
            );
        }

        private void FailTimedOut()
        {
            _lane.TryPost(() =>
                TrySettle(
                    static (self, _) =>
                        self._fail(
                            new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.DeadlineExceeded,
                                "Worker call timed out.",
                                ZLinkRetryAdvice.DoNotRetry
                            )
                        ),
                    this
                )
            );
        }

        private void TrySettle(
            Action<Execution, object?> settle,
            Execution self,
            object? state = null
        )
        {
            var previous = Interlocked.Exchange(ref _state, Settled);
            if (previous == Settled)
                // Late completion after timeout/cancellation: drop the result.
                return;

            if (previous == Queued)
                workers?.Finish();
            settle(self, state);
        }

        private void Cleanup()
        {
            _timeoutRegistration.Dispose();
            _stopRegistration.Dispose();
            _timeoutSource?.Dispose();
            _workTokenSource?.Dispose();
        }

        private void SettleCancellationOrShutdown()
        {
            _lane.TryPost(() =>
            {
                if (_callerToken.IsCancellationRequested)
                    TrySettle(
                        static (self, state) => self._cancel((CancellationToken)state!),
                        this,
                        _callerToken
                    );
                else
                    FailStopped();
            });
        }
    }
}
