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
        TimeProvider timeProvider
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        var remaining = deadline - timeProvider.GetUtcNow();
        if (remaining <= TimeSpan.Zero)
            throw new DeadlineExceededException(
                "The SPOT closing deadline elapsed before the lifecycle callback started."
            );

        using var cleanupSource = new CancellationTokenSource();
        using var timer = ZLinkDeadlineDelay.ScheduleUtcCancellation(
            deadline,
            timeProvider,
            cleanupSource
        );
        try
        {
            await callback(new ZLinkSpotClosingContext(reason, deadline), cleanupSource.Token)
                .ConfigureAwait(false);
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

        if (reason == ZLinkSpotCloseReason.HostShutdown && timeProvider.GetUtcNow() >= deadline)
            throw new DeadlineExceededException(
                "The SPOT closing deadline elapsed during the lifecycle callback."
            );
    }

    private sealed class DeadlineExceededException(string message, Exception? inner = null)
        : OperationCanceledException(message, inner);
}
