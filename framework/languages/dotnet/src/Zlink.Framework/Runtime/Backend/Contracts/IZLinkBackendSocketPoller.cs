using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.Runtime.Backend.Contracts;

[Flags]
internal enum ZLinkBackendSocketReadiness
{
    None = 0,
    Readable = 1,
    Writable = 2,
    Error = 4,
    Priority = 8,
}

// Framework receive loops use this seam to wait for native socket readiness.
// The .NET backend implementation owns the public Systems.Zlink poller and the
// socket registration; callers only receive the readiness flags they need.
internal interface IZLinkBackendSocketPoller : IAsyncDisposable
{
    ValueTask<ZLinkBackendSocketReadiness> WaitAsync(
        TimeSpan timeout,
        CancellationToken cancellationToken
    );
    ValueTask ResumeAsync();
    void Wake() => throw new NotSupportedException();

    // See ReceiveSource.TryTakeBudget. A granted permit completes WaitAsync.
    bool TryTakeBudget(
        bool readable,
        ZLinkApplicationJobQueue queue,
        int maximum,
        CancellationToken cancellationToken,
        out ZLinkApplicationJobQueueReservation budget
    );
}
