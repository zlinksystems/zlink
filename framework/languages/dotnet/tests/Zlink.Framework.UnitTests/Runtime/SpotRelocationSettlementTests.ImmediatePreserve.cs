using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotRelocationSettlementTests
{
    [Fact]
    public async Task Source_preserves_immediately_before_relay_ready_on_connection_loss_and_keeps_reason_after_deadline()
    {
        await using var move = new Move(SpotKind.SpotWide, TargetWrite.None)
        {
            Deadline = TimeSpan.FromMinutes(5),
        };
        await move.StartAsync();
        await move.HoldOneMessageBeforePrepareAsync();

        var firstPreserveAttempted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondPreserveEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseSecondPreserve = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var preserveAttempts = 0;

        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (!call.Ends)
                return invoke();
            var attempt = Interlocked.Increment(ref preserveAttempts);
            if (attempt == 1)
            {
                firstPreserveAttempted.TrySetResult();
                return Fail<ZLinkAuthorityCompareExchangeResult>();
            }
            if (attempt == 2)
                return HoldSecondPreserveAsync(invoke);
            return invoke();
        };

        move.Transport.BeforePrepare = static () =>
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
        move.Transport.ReleasePrepareCall.SetResult();

        try
        {
            await firstPreserveAttempted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await secondPreserveEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.False(move.Relocation.IsCompleted);
            Assert.Empty(move.Steps.Values);

            move.Clock.Advance(move.Deadline + TimeSpan.FromSeconds(1));
        }
        finally
        {
            releaseSecondPreserve.TrySetResult();
        }

        await move.AssertSourceTookTheSpotBackAsync(
            ZLinkFrameworkRelocationReason.RelocationFailed
        );
        Assert.True(Volatile.Read(ref preserveAttempts) >= 2);

        async ValueTask<ZLinkAuthorityCompareExchangeResult> HoldSecondPreserveAsync(
            Func<object?> invoke
        )
        {
            secondPreserveEntered.TrySetResult();
            await releaseSecondPreserve.Task;
            return await (ValueTask<ZLinkAuthorityCompareExchangeResult>)invoke()!;
        }
    }

    [Fact]
    public async Task Source_preserves_immediately_before_relay_ready_on_deadline_exceeded()
    {
        await using var move = new Move(SpotKind.SpotWide, TargetWrite.None)
        {
            Deadline = TimeSpan.FromMinutes(5),
        };
        await move.StartAsync();
        await move.HoldOneMessageBeforePrepareAsync();

        var preserveAttempts = 0;
        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (call.Ends)
                Interlocked.Increment(ref preserveAttempts);
            return invoke();
        };

        move.Transport.BeforePrepare = static () =>
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "Prepare timed out before relay-ready."
            );
        move.Transport.ReleasePrepareCall.SetResult();

        _ = await move.Relocation.WaitAsync(TimeSpan.FromSeconds(5));
        await move.AssertSourceTookTheSpotBackAsync(
            ZLinkFrameworkRelocationReason.DeadlineExceeded
        );
        Assert.True(Volatile.Read(ref preserveAttempts) >= 1);
    }

    [Fact]
    public async Task Source_waits_for_restore_deadline_after_relay_ready_even_when_stage_fails()
    {
        await using var move = new Move(SpotKind.SpotWide, TargetWrite.None)
        {
            Deadline = TimeSpan.FromMinutes(5),
        };
        await move.StartAsync();
        await move.RelayHeldWorkAsync();

        var reads = 0;
        var preserveAttempts = 0;
        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (call.IsRead)
                Interlocked.Increment(ref reads);
            if (call.Ends)
                Interlocked.Increment(ref preserveAttempts);
            return invoke();
        };

        move.Transport.ReleaseCutoverSend.SetException(
            new InvalidOperationException("Cutover failed after relay-ready.")
        );

        await WaitAsync(() => Volatile.Read(ref reads) >= 3);
        Assert.Equal(0, Volatile.Read(ref preserveAttempts));
        Assert.False(move.Relocation.IsCompleted);

        move.Clock.Advance(move.Deadline);
        await move.AssertSourceTookTheSpotBackAsync(
            ZLinkFrameworkRelocationReason.RelocationFailed
        );
        Assert.True(Volatile.Read(ref preserveAttempts) >= 1);
    }
}
