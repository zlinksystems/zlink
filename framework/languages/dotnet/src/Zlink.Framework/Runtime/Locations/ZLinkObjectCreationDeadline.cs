// SPDX-License-Identifier: Elastic-2.0

using System.Runtime.ExceptionServices;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Bounded stored-result lookup after a creation reply is lost (Location runtime §7).
/// </summary>
internal static class ZLinkObjectCreationDeadline
{
    /// <summary>
    /// Reads the stored creation terminal record once when a creation reply is lost.
    /// The read is bounded by the caller's own deadline and by <paramref name="ownerLeaseRenewTimeout"/>,
    /// without clamping the renew timeout to the remaining deadline so the caller's deadline token
    /// determines <see cref="ZLinkFrameworkErrorKind.DeadlineExceeded"/> cleanly.
    /// </summary>
    internal static async ValueTask<ZLinkCreationTerminalRecord?> ReadStoredResultAfterLostReplyAsync(
        IZLinkLocationRepository store,
        ZLinkCreationOperationId operation,
        Exception originalFailure,
        DateTimeOffset deadlineAt,
        TimeSpan ownerLeaseRenewTimeout,
        TimeProvider timeProvider,
        CancellationToken deadlineToken,
        CancellationToken callerToken
    )
    {
        if (callerToken.IsCancellationRequested)
            throw new OperationCanceledException(callerToken);
        if (
            originalFailure is ZLinkFrameworkException
            {
                Kind: ZLinkFrameworkErrorKind.DeadlineExceeded,
            }
        )
            throw originalFailure;
        if (deadlineToken.IsCancellationRequested || timeProvider.GetUtcNow() >= deadlineAt)
            throw CreateDeadlineExceeded(originalFailure);

        using var renewTimeout = new CancellationTokenSource(ownerLeaseRenewTimeout, timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            renewTimeout.Token,
            deadlineToken,
            callerToken
        );
        ZLinkCreationTerminalReadResult read;
        try
        {
            read = await store
                .ReadCreationTerminalAsync(operation, linked.Token)
                .AsTask()
                .WaitAsync(linked.Token)
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException dataLost)
            when (dataLost.Kind == ZLinkFrameworkErrorKind.DataLost)
        {
            if (callerToken.IsCancellationRequested)
                throw new OperationCanceledException(callerToken);
            if (deadlineToken.IsCancellationRequested || timeProvider.GetUtcNow() >= deadlineAt)
                throw CreateDeadlineExceeded(originalFailure);
            throw;
        }
        catch (OperationCanceledException)
        {
            if (callerToken.IsCancellationRequested)
                throw new OperationCanceledException(callerToken);
            if (deadlineToken.IsCancellationRequested || timeProvider.GetUtcNow() >= deadlineAt)
                throw CreateDeadlineExceeded(originalFailure);
            ExceptionDispatchInfo.Throw(originalFailure);
            throw;
        }
        catch
        {
            if (callerToken.IsCancellationRequested)
                throw new OperationCanceledException(callerToken);
            if (deadlineToken.IsCancellationRequested || timeProvider.GetUtcNow() >= deadlineAt)
                throw CreateDeadlineExceeded(originalFailure);
            ExceptionDispatchInfo.Throw(originalFailure);
            throw;
        }

        // The Store may answer right after the caller canceled or reached its deadline before
        // the cancellation timer callback executed.
        if (callerToken.IsCancellationRequested)
            throw new OperationCanceledException(callerToken);
        if (deadlineToken.IsCancellationRequested || timeProvider.GetUtcNow() >= deadlineAt)
            throw CreateDeadlineExceeded(originalFailure);
        return read is ZLinkCreationTerminalReadResult.Found found ? found.Record : null;
    }

    internal static ZLinkFrameworkException CreateDeadlineExceeded(
        Exception? innerException = null
    ) =>
        new(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            "Object creation deadline elapsed.",
            ZLinkRetryAdvice.RetryAfterBackoff,
            innerException
        );
}
