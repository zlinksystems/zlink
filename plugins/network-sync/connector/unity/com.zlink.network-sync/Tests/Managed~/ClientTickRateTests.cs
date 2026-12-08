// SPDX-License-Identifier: LicenseRef-Zlink
using Xunit;

namespace Zlink.NetworkSync.Tests;

public sealed class ClientTickRateTests
{
    [Theory]
    [InlineData(101UL, 2_000UL, 0.02, 0.98)]
    [InlineData(102UL, 98_000UL, -0.02, 1.02)]
    public void IntervalAdjustmentIsProportionalToDiscrepancy(ulong nextTick, ulong sinceTickUs, double expectedError, double expectedRatio)
    {
        var clock = CreateClock(tickUs: 100_000, sinceTickUs: sinceTickUs);
        var interval = clock.ClientTickInterval(1000, nextTick, out var resync);
        Assert.False(resync);
        Assert.Equal(100_000m * (decimal)expectedRatio, interval);
        Assert.Equal((decimal)expectedError, GetDiscrepancy(clock, 1000, nextTick));
    }

    [Fact]
    public void ZeroDiscrepancyUsesNominalInterval()
    {
        var clock = CreateClock();
        Assert.Equal(33_333m, clock.ClientTickInterval(1000, 101, out var resync));
        Assert.False(resync);
    }

    [Theory]
    [InlineData(99UL, 0.95)]
    [InlineData(103UL, 1.05)]
    public void AdjustmentIsCappedAtFivePercent(ulong nextTick, double expectedRatio)
    {
        var clock = CreateClock();
        Assert.Equal(33_333m * (decimal)expectedRatio, clock.ClientTickInterval(1000, nextTick, out var resync));
        Assert.False(resync);
    }

    [Theory]
    [InlineData(91UL)]
    [InlineData(111UL)]
    public void TenTickDiscrepancyRequestsResynchronizationWithoutAdjustment(ulong tick)
    {
        var clock = CreateClock();
        Assert.Equal(33_333m, clock.ClientTickInterval(1000, tick, out var resync));
        Assert.True(resync);
    }

    [Fact]
    public void ALongApplicationPauseRequestsResynchronization()
    {
        var clock = CreateClock();
        Assert.Equal(33_333m, clock.ClientTickInterval(400_000, 100, out var resync));
        Assert.True(resync);
    }

    [Fact]
    public void ProportionalAdjustmentConvergesWithoutOvershooting()
    {
        var clock = CreateClock(1000, sinceTickUs: 50_000, tickUs: 100_000);
        var now = 1000UL;
        ulong nextTick = 100;
        decimal previousError = decimal.MaxValue;
        for (var i = 0; i < 200 && previousError >= 0.01m; i++)
        {
            var error = GetDiscrepancy(clock, now, nextTick);
            Assert.True(error >= 0, $"error crossed zero at iteration {i}: {error}");
            Assert.True(error <= previousError, $"error increased at iteration {i}: {error} > {previousError}");
            var interval = clock.ClientTickInterval(now, nextTick, out var resync);
            Assert.False(resync);
            Assert.InRange(interval, 100_000m * 0.95m, 100_000m * 1.05m);
            now += (ulong)decimal.ToUInt64(decimal.Round(interval));
            nextTick++;
            previousError = error;
        }
        Assert.True(previousError < 0.01m, $"error did not converge: {previousError}");
    }

    private static decimal GetDiscrepancy(MatchClock clock, ulong now, ulong nextTick) =>
        clock.LeadUs / clock.TickUs - (nextTick - clock.TickAt(now));

    private static MatchClock CreateClock(ulong now = 1000, ulong sinceTickUs = 0, ulong tickUs = 33_333)
    {
        var clock = new MatchClock();
        clock.Reset(tickUs);
        clock.Observe(new MatchTimelineAnchor { Tick = 100, TickUs = tickUs, SinceTickUs = sinceTickUs }, now, 0, null);
        return clock;
    }
}
