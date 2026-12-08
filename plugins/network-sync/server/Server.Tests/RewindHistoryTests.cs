using Xunit;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class RewindHistoryTests
{
    [Fact]
    public void TryGetReturnsTheValidatedTickPairAndFraction()
    {
        var state = "";
        var history = CreateHistory(() => state);
        state = "after-10"; history.Capture(10);
        state = "after-11"; history.Capture(11);
        Assert.True(history.TryGet(new(NetworkSyncActionValidationStatus.Accepted, 10, 11, 0.25), out var frame));
        Assert.Equal((10L, "after-10", 11L, "after-11", 0.25),
            (frame.FromTick, frame.From, frame.ToTick, frame.To, frame.Fraction));
    }

    [Fact]
    public void TryGetSupportsClampAndRejectsInvalidStatusesAndMissingTicks()
    {
        var state = "";
        var history = CreateHistory(() => state);
        state = "ten"; history.Capture(10);
        state = "eleven"; history.Capture(11);
        Assert.True(history.TryGet(new(NetworkSyncActionValidationStatus.Clamped, 10, 11, 0.75), out var clamped));
        Assert.Equal(0.75, clamped.Fraction);
        Assert.True(history.TryGet(new(NetworkSyncActionValidationStatus.Clamped, 10, 10, 0), out var boundary));
        Assert.Equal((10L, "ten", 10L, "ten", 0d),
            (boundary.FromTick, boundary.From, boundary.ToTick, boundary.To, boundary.Fraction));
        Assert.False(history.TryGet(new(NetworkSyncActionValidationStatus.Rejected, 10, 11, 0.5), out _));
        Assert.False(history.TryGet(new(NetworkSyncActionValidationStatus.Current, 10, 11, 0.5), out _));
        Assert.False(history.TryGet(null, out _));
        Assert.False(history.TryGet(new(NetworkSyncActionValidationStatus.Accepted, 9, 10, 0.5), out _));
    }

    [Fact]
    public void RingHasFixedCapacityAndEpochResetClearsRecords()
    {
        const int tickRate = 10;
        var delay = TimeSpan.Zero;
        var capacity = RewindValidator.HistoryCapacity(tickRate, delay);
        Assert.Equal(3, capacity);
        var state = "";
        var history = CreateHistory(() => state, capacity);
        state = "one"; history.Capture(1);
        state = "two"; history.Capture(2);
        state = "three"; history.Capture(3);
        state = "four"; history.Capture(4);
        Assert.False(history.TryGet(new(NetworkSyncActionValidationStatus.Accepted, 1, 2, 0.5), out _));
        Assert.True(history.TryGet(new(NetworkSyncActionValidationStatus.Accepted, 3, 4, 0.5), out _));
        history.ResetEpoch();
        Assert.False(history.TryGet(new(NetworkSyncActionValidationStatus.Accepted, 3, 4, 0.5), out _));
    }

    [Fact]
    public void CaptureRunsOnceForEachCompletedTickAndStoresTheReturnedState()
    {
        var captured = 0;
        var state = 0;
        var history = CreateHistory(() => { captured++; return state; }, 3);
        state = 1;
        history.Capture(20);
        state = 2;
        history.Capture(21);
        Assert.Equal(2, captured);
        Assert.True(history.TryGet(new(NetworkSyncActionValidationStatus.Accepted, 20, 21, 0.5), out var frame));
        Assert.Equal((1, 2), (frame.From, frame.To));
    }

    [Fact]
    public void CapacityUsesTheValidatorRewindBoundAndInterpolationDelay()
    {
        Assert.Equal(12, RewindValidator.HistoryCapacity(30, TimeSpan.FromMilliseconds(150)));
    }

    private static NetworkSyncRewindHistory<T> CreateHistory<T>(Func<T> capture, int capacity = 4)
    {
        var history = new NetworkSyncRewindHistory<T>(capture);
        history.Initialize(capacity);
        return history;
    }
}
