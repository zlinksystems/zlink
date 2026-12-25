using System.Diagnostics;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests;

public sealed class ReceiveSourceDeadlineTests
{
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LargeFiniteWaitRemainsPendingUntilWoken(bool additionOverflowOnly)
    {
        var timeout = TimeSpan.MaxValue;
        if (additionOverflowOnly)
        {
            var now = Stopwatch.GetTimestamp();
            var delta = long.MaxValue - now / 2;
            timeout = TimeSpan.FromTicks(
                (long)
                    Int128.Min(
                        TimeSpan.MaxValue.Ticks,
                        (Int128)delta * TimeSpan.TicksPerSecond / Stopwatch.Frequency
                    )
            );
            var representedDelta =
                (Int128)timeout.Ticks * Stopwatch.Frequency / TimeSpan.TicksPerSecond;
            Assert.True(representedDelta <= long.MaxValue);
            Assert.True(now + representedDelta > long.MaxValue);
        }

        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        var waiting = source.WaitAsync([], timeout).AsTask();
        try
        {
            // The registered deadline itself establishes that no elapsed-time race can
            // turn this enormous finite wait into an immediate empty receive.
            Assert.Equal(long.MaxValue, source.Deadline);
            Assert.False(waiting.IsCompleted);
        }
        finally
        {
            source.Wake();
            Assert.Equal(0, await waiting.WaitAsync(Guard));
        }
    }

    [Fact]
    public async Task RepresentableFiniteWaitStillExpiresWithoutWake()
    {
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        var started = Stopwatch.GetTimestamp();
        var waiting = source.WaitAsync([], TimeSpan.FromMilliseconds(20)).AsTask();
        Assert.InRange(source.Deadline, started + 1, long.MaxValue - 1);
        Assert.Equal(0, await waiting.WaitAsync(Guard));
        Assert.True(Stopwatch.GetTimestamp() >= source.Deadline);
    }

    [Fact]
    public async Task InfiniteWaitRemainsWakeableAndZeroWaitCompletes()
    {
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        var infinite = source.WaitAsync([], Timeout.InfiniteTimeSpan).AsTask();
        Assert.Equal(long.MaxValue, source.Deadline);
        Assert.False(infinite.IsCompleted);
        source.Wake();
        Assert.Equal(0, await infinite.WaitAsync(Guard));
        Assert.Equal(0, await source.WaitAsync([], TimeSpan.Zero).AsTask().WaitAsync(Guard));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Resume_keeps_a_wake_for_the_next_wait(int resumes)
    {
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        await using var other = ZLinkProcessExecutionPool.CreateReceiveSource();
        source.Wake();
        for (var resume = 0; resume < resumes; resume++)
            await source.ResumeAsync().AsTask().WaitAsync(Guard);

        await source.WaitAsync([], Timeout.InfiniteTimeSpan).AsTask().WaitAsync(Guard);

        var next = source.WaitAsync([], Timeout.InfiniteTimeSpan).AsTask();
        // Each of these waits is one more turn of the receive thread.
        for (var turn = 0; turn < 3; turn++)
            await other.WaitAsync([], TimeSpan.Zero).AsTask().WaitAsync(Guard);
        Assert.False(next.IsCompleted);
        source.Wake();
        await next.WaitAsync(Guard);
    }

    [Fact]
    public async Task NormalPoolStop_BeforeRegistrationCompletes_FailsWaitRegisteredAsyncWithObjectDisposedException()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ReceiveSourceDeadlineTests),
                nameof(
                    NormalPoolStop_BeforeRegistrationCompletes_FailsWaitRegisteredAsyncWithObjectDisposedException
                )
            )
        )
            return;

        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var source = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        try
        {
            await poller.FirstWait.Task.WaitAsync(Guard);

            using var context = Systems.Zlink.Zlink.CreateContext();
            using var dealer = context.CreateDealerSocket();
            source.Add(dealer, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);

            var waitTask = source.WaitRegisteredAsync().AsTask();
            Assert.False(waitTask.IsCompleted);

            // Disposing the sole source drops pool references to zero and drives
            // the real normal pool stop path before registration completes.
            var disposeTask = source.DisposeAsync().AsTask();
            var closingDeadline = DateTime.UtcNow + Guard;
            while (!source.IsTerminated && DateTime.UtcNow < closingDeadline)
                await Task.Delay(1);
            Assert.True(source.IsTerminated);

            poller.AllowWait();
            await disposeTask.WaitAsync(Guard);

            await Assert.ThrowsAsync<ObjectDisposedException>(() =>
                waitTask.WaitAsync(TimeSpan.FromSeconds(1))
            );

            // Verify the pool fully stopped and a fresh generation starts cleanly.
            await using var restarted = ZLinkProcessExecutionPool.CreateReceiveSource();
            Assert.Equal(0, await restarted.WaitAsync([], TimeSpan.Zero).AsTask().WaitAsync(Guard));
        }
        finally
        {
            poller.ReleaseWait();
            await source.DisposeAsync();
        }
    }
}
