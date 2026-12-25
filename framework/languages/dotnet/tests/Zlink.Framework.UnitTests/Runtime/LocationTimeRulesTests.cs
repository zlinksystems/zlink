using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

/// <summary>Location runtime §5: the relations that a host checks before it starts.</summary>
public sealed class LocationTimeRulesTests
{
    private const string Renewal = "must be less than OwnerLeaseTtl - OwnerLeaseFencingMargin.";
    private const string Drift = "0.0005 * (OwnerIsolationTimeout + OwnerLeaseFencingMargin)";
    private const string News =
        "must be less than OwnerIsolationTimeout + OwnerLeaseFencingMargin.";
    private static readonly TimeSpan Tick = TimeSpan.FromTicks(1);

    [Fact]
    public void TheDefaultTimesAreAccepted() => Accepts(_ => { });

    [Theory]
    [InlineData(5, 3, 13)]
    [InlineData(2, 6, 17)]
    public void TwoAttemptsEndBeforeTheMargin(int interval, int renewTimeout, int boundaryTtl)
    {
        // max(interval, renew timeout) + renew timeout = TTL - 5
        void Use(ZLinkLocationOptions options, TimeSpan ttl)
        {
            options.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(interval);
            options.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(renewTimeout);
            options.OwnerLeaseTtl = ttl;
        }
        var boundary = TimeSpan.FromSeconds(boundaryTtl);
        Rejects(options => Use(options, boundary - Tick), Renewal);
        Rejects(options => Use(options, boundary), Renewal);
        Accepts(options => Use(options, boundary + Tick));
    }

    [Fact]
    public void TheMarginCoversTheDriftOfStoreTimeUntilTheRelease()
    {
        // 0.0005 * (7995 + 5) + 1 = 5
        var boundary = TimeSpan.FromSeconds(7_995);
        Accepts(options => options.OwnerIsolationTimeout = boundary - Tick);
        Accepts(options => options.OwnerIsolationTimeout = boundary);
        Rejects(options => options.OwnerIsolationTimeout = boundary + Tick, Drift);
        // The default isolation timeout follows the TTL.
        Accepts(options => options.OwnerLeaseTtl = boundary - TimeSpan.FromSeconds(30));
        Rejects(
            options => options.OwnerLeaseTtl = boundary - TimeSpan.FromSeconds(30) + Tick,
            Drift
        );
    }

    [Fact]
    public void TheMarginIsLongerThanOneStoreClockStep()
    {
        Rejects(options => options.OwnerLeaseFencingMargin = TimeSpan.FromSeconds(1), Drift);
        Accepts(options => options.OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(1_031));
    }

    [Fact]
    public void NewsOfTheExpiryArrivesBeforeTheRelease()
    {
        // (10 + 3 + 30) + (5 + 3 + 5) = 51 + 5
        var boundary = TimeSpan.FromSeconds(51);
        Rejects(options => options.OwnerIsolationTimeout = boundary - Tick, News);
        Rejects(options => options.OwnerIsolationTimeout = boundary, News);
        Accepts(options => options.OwnerIsolationTimeout = boundary + Tick);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void EveryTimeIsPositive(long ticks)
    {
        var refused = TimeSpan.FromTicks(ticks);
        foreach (
            var set in new Action<ZLinkLocationOptions>[]
            {
                options => options.OwnerLeaseRenewInterval = refused,
                options => options.OwnerLeaseRenewTimeout = refused,
                options => options.OwnerLeaseTtl = refused,
                options => options.OwnerLeaseFencingMargin = refused,
                options => options.OwnerIsolationTimeout = refused,
            }
        )
            Rejects(set, "must all be greater than zero");
    }

    [Fact]
    public void TheLongestTimesAreComparedWithoutOverflow()
    {
        Rejects(options => options.OwnerLeaseTtl = TimeSpan.MaxValue, Drift);
        Rejects(options => options.OwnerLeaseRenewInterval = TimeSpan.MaxValue, Renewal);
        Accepts(options =>
        {
            options.OwnerLeaseTtl = TimeSpan.MaxValue / 2;
            options.OwnerLeaseFencingMargin = TimeSpan.MaxValue / 1_000;
            options.OwnerIsolationTimeout = TimeSpan.MaxValue;
        });
    }

    [Fact]
    public void TheReleaseWaitFollowsTheIsolationTimeout()
    {
        var options = new ZLinkLocationOptions();
        Assert.Null(options.OwnerIsolationTimeout);
        Assert.Equal(TimeSpan.FromSeconds(35), ZLinkLocationTimeRules.ReleaseWait(options));

        // Unset, it stays 30 seconds longer than the TTL.
        options.OwnerLeaseTtl = TimeSpan.FromSeconds(45);
        Assert.Equal(TimeSpan.FromSeconds(35), ZLinkLocationTimeRules.ReleaseWait(options));

        options.OwnerIsolationTimeout = TimeSpan.FromSeconds(100);
        Assert.Equal(TimeSpan.FromSeconds(60), ZLinkLocationTimeRules.ReleaseWait(options));
    }

    private static void Accepts(Action<ZLinkLocationOptions> configure) =>
        new ServiceCollection().AddZLinkFramework(options =>
            configure(options.ConfigureLocations())
        );

    private static void Rejects(Action<ZLinkLocationOptions> configure, string relation) =>
        Assert.Contains(
            relation,
            Assert.Throws<ZLinkConfigurationException>(() => Accepts(configure)).Message,
            StringComparison.Ordinal
        );
}
