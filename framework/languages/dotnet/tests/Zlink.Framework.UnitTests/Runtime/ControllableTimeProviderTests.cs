namespace Zlink.Framework.UnitTests;

public sealed class ControllableTimeProviderTests
{
    private const int Iterations = 200_000;

    [Fact]
    public void WaitForNextTimerAsync_counts_concurrent_timer_creations()
    {
        var dueTime = TimeSpan.FromSeconds(1);
        var clocks = new ControllableTimeProvider[Iterations];
        var waits = new Task[Iterations];
        for (var i = 0; i < Iterations; i++)
        {
            clocks[i] = new ControllableTimeProvider();
            waits[i] = clocks[i].WaitForNextTimerAsync(dueTime, occurrences: 2);
        }

        using var barrier = new Barrier(2);
        var workers = Enumerable
            .Range(0, 2)
            .Select(_ =>
                new Thread(() =>
                {
                    for (var i = 0; i < Iterations; i++)
                    {
                        barrier.SignalAndWait();
                        clocks[i]
                            .CreateTimer(
                                static _ => { },
                                null,
                                dueTime,
                                Timeout.InfiniteTimeSpan
                            );
                    }
                })
                {
                    IsBackground = true,
                }
            )
            .ToArray();
        foreach (var worker in workers)
            worker.Start();
        foreach (var worker in workers)
            Assert.True(worker.Join(TimeSpan.FromSeconds(30)));

        // The wait completes synchronously inside the second CreateTimer call, so a lost
        // decrement leaves the task pending forever.
        var lost = waits.Count(wait => !wait.IsCompleted);
        Assert.True(lost == 0, $"{lost}/{Iterations} waits missed a concurrent timer creation");
    }
}
