using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Spots;

internal static class ZLinkSpotClosingInvocation
{
    internal static void PrepareWorkItem(ZLinkSerialWorkItem item)
    {
        // The lifecycle caller observes the closing terminal. The activation
        // token belongs to the work the activation is shutting down.
        item.ExecutionToken = CancellationToken.None;
        item.ErrorReporter = static _ => { };
    }

    internal static bool IsDeadlineExceeded(Exception exception) =>
        exception is DeadlineExceededException
        || exception is AggregateException aggregate
            && aggregate.InnerExceptions.Count > 0
            && aggregate.InnerExceptions.All(IsDeadlineExceeded);

    public static async ValueTask InvokeAsync(
        Func<ZLinkSpotClosingContext, CancellationToken, ValueTask> callback,
        ZLinkSpotCloseReason reason,
        DateTimeOffset deadline,
        TimeProvider timeProvider,
        CancellationToken shutdownDeadline = default
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        using var cleanupSource = new CancellationTokenSource();
        var localDeadline = TimeSpan.Zero;
        IDisposable? timer = null;
        if (!shutdownDeadline.CanBeCanceled)
        {
            var now = timeProvider.GetElapsedTime(0, timeProvider.GetTimestamp());
            localDeadline = now + (deadline - timeProvider.GetUtcNow());
            if (localDeadline <= now)
                throw new DeadlineExceededException(
                    "The SPOT closing deadline elapsed before the lifecycle callback started."
                );
            timer = ZLinkDeadlineDelay.ScheduleCancellation(
                localDeadline,
                timeProvider,
                cleanupSource
            );
        }

        using var localTimer = timer;
        try
        {
            var closing = callback(
                new ZLinkSpotClosingContext(reason, deadline),
                cleanupSource.Token
            );
            // The closing turn starts with a fresh token even after host expiry. Registering
            // with an expired host token cancels this token before awaiting the turn.
            using var registration = shutdownDeadline.Register(cleanupSource.Cancel);
            await closing.ConfigureAwait(false);
        }
        catch (OperationCanceledException cancellation)
            when (cleanupSource.IsCancellationRequested
                && cancellation.CancellationToken == cleanupSource.Token
            )
        {
            throw new DeadlineExceededException(
                "The SPOT closing deadline elapsed during the lifecycle callback.",
                cancellation
            );
        }
        catch (Exception exception)
            when (reason == ZLinkSpotCloseReason.HostShutdown
                && exception is OperationCanceledException or ObjectDisposedException
            )
        {
            throw new InvalidOperationException("The SPOT closing callback failed.", exception);
        }

        if (
            reason == ZLinkSpotCloseReason.HostShutdown
            && (
                cleanupSource.IsCancellationRequested
                || (
                    !shutdownDeadline.CanBeCanceled
                    && localDeadline <= timeProvider.GetElapsedTime(0, timeProvider.GetTimestamp())
                )
            )
        )
            throw new DeadlineExceededException(
                "The SPOT closing deadline elapsed during the lifecycle callback."
            );
    }

    private sealed class DeadlineExceededException(string message, Exception? inner = null)
        : OperationCanceledException(message, inner);
}
