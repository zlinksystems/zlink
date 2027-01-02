namespace Zlink.Framework.Runtime.Messaging;

// This source only observes acceptance by the existing transport/mailbox owner.
// It never grants capacity or determines whether an operation may be submitted.
internal sealed class ZLinkRequestAdmission
{
    // The existing completion slot holds either the successful admission task or
    // the source needed when admission is still pending at observation time.
    // Until then it holds the count this request joins, and the source keeps it as its state.
    private object? _completion;

    /// <summary>
    /// Counts this request in <paramref name="sentRequests"/> from its admission until
    /// <see cref="End"/>. Called before the request is submitted or observed.
    /// </summary>
    internal void CountIn(ZLinkSentRequests sentRequests) => _completion = sentRequests;

    /// <summary>The count this request joins, until it is admitted.</summary>
    internal ZLinkSentRequests? SentRequests =>
        Volatile.Read(ref _completion) switch
        {
            TaskCompletionSource pending => pending.Task.AsyncState as ZLinkSentRequests,
            var completion => completion as ZLinkSentRequests,
        };

    internal void Complete()
    {
        // Counted before the caller can hear of the admission.
        var sentRequests = SentRequests;
        sentRequests?.Begin();
        if (!TryComplete())
            sentRequests?.End();
    }

    /// <summary>
    /// Ends the request with its result. An admission reported after this no longer counts.
    /// </summary>
    internal void End(ZLinkSentRequests sentRequests, Exception? failure)
    {
        var endedBeforeAdmission = failure is null ? TryComplete() : TryFail(failure);
        if (!endedBeforeAdmission)
            sentRequests.End();
    }

    private bool TryComplete()
    {
        while (true)
        {
            var completion = Volatile.Read(ref _completion);
            if (completion is Task)
                return false;
            if (completion is TaskCompletionSource pending)
                return pending.TrySetResult();
            if (
                Interlocked.CompareExchange(ref _completion, Task.CompletedTask, completion)
                == completion
            )
                return true;
        }
    }

    internal bool TryFail(Exception failure)
    {
        if (
            ObserveCompletion() is not TaskCompletionSource pending
            || !pending.TrySetException(failure)
        )
            return false;
        // A caller awaiting the request consumes only Reply.
        _ = pending.Task.Exception;
        return true;
    }

    internal bool IsAdmitted =>
        Volatile.Read(ref _completion) switch
        {
            Task completed => completed.IsCompletedSuccessfully,
            TaskCompletionSource pending => pending.Task.IsCompletedSuccessfully,
            _ => false,
        };

    private object ObserveCompletion()
    {
        var completion = Volatile.Read(ref _completion);
        if (completion is not (null or ZLinkSentRequests))
            return completion;
        var pending = new TaskCompletionSource(
            completion,
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var current = Interlocked.CompareExchange(ref _completion, pending, completion);
        return current == completion ? pending : current!;
    }

    private ValueTask Admitted =>
        ObserveCompletion() switch
        {
            Task completed => new ValueTask(completed),
            TaskCompletionSource pending => new ValueTask(pending.Task),
            _ => throw new InvalidOperationException("Unknown admission completion storage."),
        };

    internal static ZLinkRequest<TReply> Run<TReply>(
        Func<ZLinkRequestAdmission, ValueTask<TReply>> execute
    ) => Run(execute, static (execute, admission) => execute(admission));

    // The state form lets a call pass itself and its token without a closure
    // and delegate per request.
    internal static ZLinkRequest<TReply> Run<TState, TReply>(
        TState state,
        Func<TState, ZLinkRequestAdmission, ValueTask<TReply>> execute
    )
    {
        var admission = new ZLinkRequestAdmission();
        ValueTask<TReply> reply;
        try
        {
            reply = execute(state, admission);
            // Once transport/mailbox has completed admission, execution owns the reply.
            if (admission.IsAdmitted)
                return new ZLinkRequest<TReply>(admission.Admitted, reply);
        }
        catch (Exception error)
        {
            reply = ValueTask.FromException<TReply>(error);
        }
        var observed = ObserveAsync(reply, admission);
        // A caller may stop at a failed Admitted and never await Reply.
        if (!observed.IsCompletedSuccessfully)
            _ = observed.ContinueWith(
                static task => _ = task.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
        return new ZLinkRequest<TReply>(admission.Admitted, new ValueTask<TReply>(observed));

        static async Task<TReply> ObserveAsync(
            ValueTask<TReply> completion,
            ZLinkRequestAdmission admission
        )
        {
            try
            {
                var reply = await completion.ConfigureAwait(false);
                // A successful reply proves admission even when the execution
                // path did not expose its earlier acceptance notification.
                admission.Complete();
                return reply;
            }
            catch (Exception error)
            {
                admission.TryFail(error);
                throw;
            }
        }
    }
}
