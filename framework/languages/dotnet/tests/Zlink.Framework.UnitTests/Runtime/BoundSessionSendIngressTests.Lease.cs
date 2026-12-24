using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed partial class BoundSessionSendIngressTests
{
    /// <summary>
    /// A push has no application turn on the Session owner, so its ingress
    /// admission lease is held until its routed operation starts and then
    /// released. Pushes queued behind a running one keep their leases, which is
    /// what bounds the routed queue under load: with the queue's permits all
    /// held by waiting pushes, nothing else is admitted until they run.
    /// </summary>
    [Fact]
    public async Task Ingress_lease_is_held_until_the_routed_operation_starts()
    {
        const int permits = 1;
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, permits, 1, permits, 100, 50),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(permits)
        );
        await using var fixture = await RawIngressFixture.StartAsync(queue);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = 0;
        fixture.OnBoundSessionSend(
            (_, _, _) =>
            {
                Interlocked.Increment(ref started);
                entered.TrySetResult();
                // Blocks the exclusive routed scheduler itself (an await would free it).
                release.Task.Wait();
                return ValueTask.CompletedTask;
            }
        );

        try
        {
            // One push runs (its lease is released at start); the others queue behind
            // it on the routed scheduler holding theirs until the permits run out.
            // Core backpressures the sender once the node stops receiving, so the
            // sends run in the background and finish after the release.
            var sending = Task.Run(async () =>
            {
                for (var index = 0; index < permits + 1; index++)
                    await fixture.SendAsync(GoldenHead("canonical", "reliable"));
            });
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Once every permit is held by a waiting push, a new admission cannot
            // complete while the running push blocks the routed scheduler. Before that
            // (pushes still arriving) it completes and is given back.
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            Task<ZLinkApplicationJobQueueLease>? blocked = null;
            while (blocked is null)
            {
                var attempt = queue
                    .AcquireAsync(default, ZLinkApplicationJobOrigin.Remote)
                    .AsTask();
                if (await Task.WhenAny(attempt, Task.Delay(200, deadline.Token)) == attempt)
                {
                    (await attempt).Dispose();
                    // Let the receive loop take the freed permit before trying again.
                    await Task.Delay(20, deadline.Token);
                }
                else
                    blocked = attempt;
            }
            Assert.Equal(1, Volatile.Read(ref started));

            release.SetResult();
            using var permit = await blocked.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                permits + 1,
                await RawIngressFixture.WaitStartedAsync(
                    () => Volatile.Read(ref started),
                    permits + 1
                )
            );
            await sending.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            release.TrySetResult();
        }
    }
}
