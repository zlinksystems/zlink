using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Spots;

internal static class ZLinkSpotClosingInvocation
{
    internal static void PrepareWorkItem(ZLinkSerialWorkItem item)
    {
        // The lifecycle caller observes the closing terminal. The activation
        // token belongs to the work the activation is shutting down.
        item.ExecutionToken = CancellationToken.None;
        item.AllowCancelBeforeStart();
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
        CancellationToken deadlineSignal
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        if (deadlineSignal.IsCancellationRequested)
            throw new DeadlineExceededException(
                "The SPOT closing deadline elapsed before the lifecycle callback started."
            );

        try
        {
            await callback(new ZLinkSpotClosingContext(reason, deadline), deadlineSignal)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException cancellation)
            when (deadlineSignal.IsCancellationRequested
                && cancellation.CancellationToken == deadlineSignal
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

        if (reason == ZLinkSpotCloseReason.HostShutdown && deadlineSignal.IsCancellationRequested)
            throw new DeadlineExceededException(
                "The SPOT closing deadline elapsed during the lifecycle callback."
            );
    }

    private sealed class DeadlineExceededException(string message, Exception? inner = null)
        : OperationCanceledException(message, inner);
}
