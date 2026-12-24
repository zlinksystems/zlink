using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>Single permits for tests that stand in for a source or for a waiting job.</summary>
internal static class ApplicationJobQueueTestAccess
{
    /// <summary>The job memory in which this many jobs without a payload fit.</summary>
    internal static ulong MemoryFor(ulong jobs) =>
        jobs * ZLinkApplicationJobQueueLease.FixedMemoryBytes;

    /// <summary>The permit of a waiting job without a payload.</summary>
    internal static ValueTask<ZLinkApplicationJobQueueLease> AcquireAsync(
        this ZLinkApplicationJobQueue queue,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    ) => queue.AcquireQueuedAsync(0, cancellationToken, origin);

    /// <summary>The permit of a waiting job, when the source may receive now.</summary>
    internal static bool TryAcquire(
        this ZLinkApplicationJobQueue queue,
        out ZLinkApplicationJobQueueLease? lease,
        ZLinkApplicationJobOrigin origin
    )
    {
        lease =
            queue.TryReserveBatch(1, origin) == 0
                ? null
                : new ZLinkApplicationJobQueueLease(queue, origin, 0);
        lease?.MarkQueued();
        return lease is not null;
    }

    /// <summary>The permit of one received record that has not entered an owner queue yet.</summary>
    internal static async ValueTask<ZLinkApplicationJobQueueLease> ReserveOneAsync(
        this ZLinkApplicationJobQueue queue,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    ) => (await queue.AcquireBatchAsync(1, cancellationToken, origin)).Claim(0)!;
}
