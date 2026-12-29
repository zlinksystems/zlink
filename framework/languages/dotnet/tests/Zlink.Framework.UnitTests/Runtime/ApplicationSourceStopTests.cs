using System.Collections.Concurrent;
using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>The one stop that the channel queues and the mesh pump share.</summary>
public sealed class ApplicationSourceStopTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Expired_deadline_refuses_new_work_and_completes_after_the_last_turn()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var expired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failure = new InvalidOperationException("late release failed");
        var steps = new ConcurrentQueue<string>();
        using var deadline = new CancellationTokenSource();
        var source = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                entered.TrySetResult();
                return new ValueTask(release.Task);
            },
            static error => throw error
        );
        try
        {
            source.Signal();
            await entered.Task.WaitAsync(Limit);
            var stop = ZLinkApplicationSourceStop
                .StopAsync(
                    source,
                    deadline.Token,
                    () =>
                    {
                        steps.Enqueue("refused");
                        expired.SetResult();
                        return ValueTask.CompletedTask;
                    },
                    async disposal =>
                    {
                        await disposal;
                        steps.Enqueue("completed");
                        throw failure;
                    }
                )
                .AsTask();
            Assert.False(stop.IsCompleted);
            Assert.Empty(steps);

            deadline.Cancel();
            await expired.Task.WaitAsync(Limit);
            Assert.False(stop.IsCompleted);
            Assert.Equal(["refused"], steps);

            release.TrySetResult();
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<InvalidOperationException>(() => stop.WaitAsync(Limit))
            );
            Assert.Equal(["refused", "completed"], steps);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task Turns_that_end_before_the_deadline_complete_inside_the_stop()
    {
        var failure = new InvalidOperationException("release failed");
        using var deadline = new CancellationTokenSource();
        var source = ZLinkProcessExecutionPool.CreateApplicationSource(
            static _ => ValueTask.CompletedTask,
            static error => throw error
        );
        source.Signal();

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ZLinkApplicationSourceStop
                .StopAsync(
                    source,
                    deadline.Token,
                    static () => throw new InvalidOperationException("the deadline did not expire"),
                    async disposal =>
                    {
                        await disposal;
                        throw failure;
                    }
                )
                .AsTask()
                .WaitAsync(Limit)
        );

        Assert.Same(failure, thrown);
    }
}
