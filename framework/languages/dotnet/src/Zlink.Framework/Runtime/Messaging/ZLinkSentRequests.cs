namespace Zlink.Framework.Runtime.Messaging;

/// <summary>
/// Counts the requests that left this host and have no result yet, so that host shutdown can wait
/// for their replies.
/// </summary>
internal sealed class ZLinkSentRequests
{
    private int _count;
    private TaskCompletionSource? _answered;

    internal void Begin() => Interlocked.Increment(ref _count);

    internal void End()
    {
        if (Interlocked.Decrement(ref _count) == 0)
            CompleteWait();
    }

    /// <summary>
    /// Waits until every request that left has its result. A request still waiting to be sent is
    /// not included. Host shutdown asks after it refuses new requests, and sets the deadline.
    /// </summary>
    internal Task WaitAsync()
    {
        // Published before the count is read, so the last result cannot be missed.
        var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var answered = Interlocked.CompareExchange(ref _answered, created, null) ?? created;
        if (Volatile.Read(ref _count) == 0)
            CompleteWait();
        return answered.Task;
    }

    // Taken, so that a wait after this one starts anew.
    private void CompleteWait()
    {
        if (Volatile.Read(ref _answered) is not null)
            Interlocked.Exchange(ref _answered, null)?.TrySetResult();
    }
}
