using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Dispatch;

/// <summary>Releases runtime waits at the deadline and joins every started turn.</summary>
internal static class ZLinkApplicationSourceStop
{
    internal static async ValueTask StopAsync(
        ZLinkProcessExecutionPool.ApplicationSource source,
        CancellationToken deadline,
        Func<ValueTask> expire,
        Func<Task, Task> complete
    )
    {
        var disposal = source.DisposeAsync().AsTask();
        try
        {
            await source.Completion.WaitAsync(deadline).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            await expire().ConfigureAwait(false);
        }
        finally
        {
            await complete(disposal).ConfigureAwait(false);
        }
    }
}
