using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Dispatch;

/// <summary>
/// Stops one application source. Accepted handlers run until the host deadline; a handler that
/// ignores its cancellation does not keep the host past it (host relocation flow §14).
/// </summary>
internal static class ZLinkApplicationSourceStop
{
    /// <param name="expire">
    /// Runs when the deadline ends the wait and refuses what a remaining handler still submits.
    /// </param>
    /// <param name="complete">
    /// Awaits the source disposal and releases what a handler can use. After an expired deadline
    /// it runs once the last handler has ended, and its failure goes to <paramref name="report"/>.
    /// </param>
    internal static async ValueTask StopAsync(
        ZLinkProcessExecutionPool.ApplicationSource source,
        CancellationToken deadline,
        Func<ValueTask> expire,
        Func<Task, Task> complete,
        Action<Exception> report
    )
    {
        var disposal = source.DisposeAsync().AsTask();
        try
        {
            await source.Completion.WaitAsync(deadline).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            _ = CompleteLateAsync();
            await expire().ConfigureAwait(false);
            return;
        }
        catch
        {
            await complete(disposal).ConfigureAwait(false);
            throw;
        }

        await complete(disposal).ConfigureAwait(false);
        return;

        async Task CompleteLateAsync()
        {
            try
            {
                await complete(disposal).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception exception)
            {
                report(exception);
            }
        }
    }
}
