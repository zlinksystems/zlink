using System.Threading.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using ThreadChannels = System.Threading.Channels;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkChannelApplicationDispatchQueue<TWork> : IAsyncDisposable
{
    private readonly Channel<TWork> _queue;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly CancellationTokenSource _stop;
    private readonly string _name;
    private readonly ZLinkProcessExecutionPool.ApplicationSource _applicationSource;
    private readonly Func<TWork, CancellationToken, ValueTask> _dispatch;
    private readonly Action<TWork> _reject;
    private readonly CancellationToken _disposeDeadline;
    private readonly ZLinkChannelReplyGate? _replyGate;
    private int _stopped;

    internal bool IsStopped => Volatile.Read(ref _stopped) != 0;

    internal ZLinkChannelApplicationDispatchQueue(
        string name,
        IZLinkRuntimeFailureReporter errorSink,
        CancellationToken laneCancellationToken,
        CancellationToken disposeDeadline,
        Func<TWork, CancellationToken, ValueTask> dispatch,
        Action<TWork> reject,
        int maximumConcurrentTurns = 1,
        ZLinkChannelReplyGate? replyGate = null
    )
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumConcurrentTurns);
        _name = name;
        _disposeDeadline = disposeDeadline;
        _replyGate = replyGate;
        _errorSink = errorSink;
        _dispatch = dispatch ?? throw new ArgumentNullException(nameof(dispatch));
        _reject = reject ?? throw new ArgumentNullException(nameof(reject));
        _queue = ThreadChannels.Channel.CreateUnbounded<TWork>(
            new UnboundedChannelOptions
            {
                SingleReader = maximumConcurrentTurns == 1,
                SingleWriter = false,
                AllowSynchronousContinuations = false,
            }
        );
        _stop = CancellationTokenSource.CreateLinkedTokenSource(laneCancellationToken);
        // The queue is built inside state-lane turns (fanout subscriber registration). Its worker
        // runs application handlers, so it must not inherit that turn's lane ownership
        // (06-state-ownership-and-lanes §6 type 2).
        _applicationSource = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ => RunTurnAsync(_stop.Token),
            Report,
            maximumConcurrentTurns: maximumConcurrentTurns,
            hasMoreWork: () => _queue.Reader.TryPeek(out _)
        );
    }

    internal bool TryEnqueue(
        TWork work,
        CancellationToken cancellationToken,
        bool deferSignal = false
    )
    {
        if (
            Volatile.Read(ref _stopped) != 0
            || cancellationToken.IsCancellationRequested
            || !_queue.Writer.TryWrite(work)
        )
        {
            Reject(work);
            return false;
        }

        if (!deferSignal)
            _applicationSource.Signal();
        return true;
    }

    internal void FlushSignals(int count) => _applicationSource.Signal(count);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0)
            return;

        _queue.Writer.TryComplete();
        await _stop.CancelAsync().ConfigureAwait(false);

        // Accepted handlers deliver their replies until the host deadline; the reply path
        // closes after them (client-server channel section 6, steps 3 and 4).
        await ZLinkApplicationSourceStop
            .StopAsync(
                _applicationSource,
                _disposeDeadline,
                CloseReplyGateAsync,
                CompleteStopAsync,
                Report
            )
            .ConfigureAwait(false);
    }

    private ValueTask RunTurnAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            while (_queue.Reader.TryRead(out var pending))
                Reject(pending);
            return ValueTask.CompletedTask;
        }
        for (
            var count = 0;
            count < ZLinkReceiveBatchBudget.MaximumRecords && _queue.Reader.TryRead(out var work);
            count++
        )
        {
            if (cancellationToken.IsCancellationRequested)
            {
                Reject(work);
                while (_queue.Reader.TryRead(out var pending))
                    Reject(pending);
                break;
            }
            try
            {
                var result = _dispatch(work, cancellationToken);
                if (!result.IsCompleted)
                    _applicationSource.Retain(CompleteDispatchAsync(result, cancellationToken));
                else
                    result.GetAwaiter().GetResult();
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            catch (Exception exception)
            {
                Report(exception);
            }
        }
        return ValueTask.CompletedTask;
    }

    private async ValueTask CompleteDispatchAsync(
        ValueTask dispatch,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await dispatch.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception exception)
        {
            Report(exception);
        }
    }

    private async Task CompleteStopAsync(Task disposal)
    {
        var failures = new ZLinkFailureCollector();
        await failures.CaptureAsync(() => new ValueTask(disposal)).ConfigureAwait(false);
        while (_queue.Reader.TryRead(out var pending))
            failures.Capture(() => Reject(pending));
        await failures.CaptureAsync(CloseReplyGateAsync).ConfigureAwait(false);
        failures.Capture(_stop.Dispose);
        failures.ThrowIfAny();
    }

    private ValueTask CloseReplyGateAsync() => _replyGate?.CloseAsync() ?? ValueTask.CompletedTask;

    private void Reject(TWork work)
    {
        try
        {
            _reject(work);
        }
        catch (Exception exception)
        {
            Report(exception);
        }
    }

    private void Report(Exception exception)
    {
        try
        {
            _errorSink.ReportRuntimeTaskException(_name, exception);
        }
        catch (Exception reportingFailure)
        {
            throw ReferenceEquals(exception, reportingFailure)
                ? exception
                : new AggregateException(exception, reportingFailure);
        }
    }
}

internal sealed class ZLinkChannelReplyGate
{
    private const int ClosedBit = int.MinValue;
    private int _state;
    private TaskCompletionSource? _repliesDrained;
    private ReplyDeadline? _deadline;
    private ZLinkClientServerReplyQueue? _replies;

    private sealed record ReplyDeadline(TimeSpan At, TimeProvider Clock);

    /// <summary>
    /// Time left for replies: null until a stop sets a deadline, zero once it has passed.
    /// </summary>
    internal TimeSpan? Remaining
    {
        get
        {
            if (Volatile.Read(ref _deadline) is not { } deadline)
                return null;
            var remaining =
                deadline.At - deadline.Clock.GetElapsedTime(0, deadline.Clock.GetTimestamp());
            return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
        }
    }

    /// <summary>Sets the monotonic reply deadline. It only ever moves earlier.</summary>
    internal void LimitDeadline(TimeSpan deadline, TimeProvider clock)
    {
        var next = new ReplyDeadline(deadline, clock);
        var current = Volatile.Read(ref _deadline);
        while (current is null || deadline < current.At)
        {
            var observed = Interlocked.CompareExchange(ref _deadline, next, current);
            if (ReferenceEquals(observed, current))
                return;
            current = observed;
        }
    }

    /// <summary>The replies of a ClientServer listener that wait for room, once one was made.</summary>
    internal ZLinkClientServerReplyQueue? Replies => Volatile.Read(ref _replies);

    internal ZLinkClientServerReplyQueue AddReplies(ZLinkClientServerReplyQueue replies) =>
        Interlocked.CompareExchange(ref _replies, replies, null) ?? replies;

    internal ValueTask<bool> TryInvokeAsync(Action reply) =>
        reply is null
            ? ValueTask.FromException<bool>(new ArgumentNullException(nameof(reply)))
            : ValueTask.FromResult(TryInvoke(static callback => callback(), reply));

    internal ValueTask<bool> TryInvokeAsync<TState>(Action<TState> reply, TState state) =>
        reply is null
            ? ValueTask.FromException<bool>(new ArgumentNullException(nameof(reply)))
            : ValueTask.FromResult(TryInvoke(reply, state));

    internal bool TryInvoke(Action reply)
    {
        ArgumentNullException.ThrowIfNull(reply);
        return TryInvoke(static callback => callback(), reply);
    }

    internal bool TryInvoke<TState>(Action<TState> reply, TState state)
    {
        ArgumentNullException.ThrowIfNull(reply);
        if (!TryBeginReply())
            return false;
        try
        {
            reply(state);
        }
        finally
        {
            EndReply();
        }
        return true;
    }

    /// <summary>Gives what the reply returned.</summary>
    internal bool TryInvoke<TState, TResult>(
        Func<TState, TResult> reply,
        TState state,
        out TResult? result
    )
    {
        ArgumentNullException.ThrowIfNull(reply);
        result = default;
        if (!TryBeginReply())
            return false;
        try
        {
            result = reply(state);
        }
        finally
        {
            EndReply();
        }
        return true;
    }

    internal ValueTask CloseAsync()
    {
        var drained = EnsureDrainedSource();
        // Full fence via Interlocked.Or guarantees _repliesDrained is visible
        // to any concurrent EndReply that observes ClosedBit.
        var previous = Interlocked.Or(ref _state, ClosedBit);
        if ((previous & ~ClosedBit) == 0)
            return ValueTask.CompletedTask;
        return new ValueTask(drained.Task);
    }

    private bool TryBeginReply()
    {
        var current = Volatile.Read(ref _state);
        while (true)
        {
            if ((current & ClosedBit) != 0)
                return false;
            var observed = Interlocked.CompareExchange(ref _state, checked(current + 1), current);
            if (observed == current)
                return true;
            current = observed;
        }
    }

    private void EndReply()
    {
        if (Interlocked.Decrement(ref _state) == ClosedBit)
            Volatile.Read(ref _repliesDrained)?.TrySetResult();
    }

    private TaskCompletionSource EnsureDrainedSource()
    {
        var existing = Volatile.Read(ref _repliesDrained);
        if (existing is not null)
            return existing;
        var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return Interlocked.CompareExchange(ref _repliesDrained, created, null) ?? created;
    }
}
