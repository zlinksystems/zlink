namespace Zlink.Framework.UnitTests;

public sealed class ControllableTimeProviderTests
{
    [Fact]
    public async Task WaitForNextTimerAsync_counts_concurrent_timer_creations()
    {
        const int workerCount = 8;
        const int timersPerWorker = 20_000;
        const int waitCount = 256;
        var dueTime = TimeSpan.FromSeconds(1);
        var clock = new ControllableTimeProvider();

        // Every creation counts down all waits, so workers that overlap even briefly count on
        // the same wait at the same time. The workers never wait for each other: a rendezvous
        // per timer costs a context switch when the machine has no free core.
        var waits = Enumerable
            .Range(0, waitCount)
            .Select(_ =>
                clock.WaitForNextTimerAsync(dueTime, occurrences: workerCount * timersPerWorker)
            )
            .ToArray();
        var workers = Enumerable
            .Range(0, workerCount)
            .Select(_ => Task.Factory.StartNew(CreateTimers, TaskCreationOptions.LongRunning))
            .ToArray();
        await Task.WhenAll(workers).WaitAsync(TimeSpan.FromSeconds(30));

        // A wait completes synchronously inside the last CreateTimer call, so a lost
        // decrement leaves the task pending forever.
        var lost = waits.Count(wait => !wait.IsCompleted);
        Assert.True(lost == 0, $"{lost}/{waitCount} waits missed a concurrent timer creation");

        void CreateTimers()
        {
            for (var i = 0; i < timersPerWorker; i++)
                clock.CreateTimer(static _ => { }, null, dueTime, Timeout.InfiniteTimeSpan);
        }
    }
}
