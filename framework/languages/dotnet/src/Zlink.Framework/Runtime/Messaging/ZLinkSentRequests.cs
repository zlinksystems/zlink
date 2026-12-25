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
            Volatile.Read(ref _answered)?.TrySetResult();
    }

    /// <summary>
    /// Waits until every request that left has its result. A request still waiting to be sent is
    /// not included. Host shutdown asks once, after it refuses new requests, and sets the
    /// deadline.
    /// </summary>
    internal Task WaitAsync()
    {
        // Published before the count is read, so the last result cannot be missed.
        var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var answered = Interlocked.CompareExchange(ref _answered, created, null) ?? created;
        if (Volatile.Read(ref _count) == 0)
            answered.TrySetResult();
        return answered.Task;
    }
}
