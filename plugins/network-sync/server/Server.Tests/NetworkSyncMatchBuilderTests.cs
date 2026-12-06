#pragma warning disable CS0618 // The legacy builder is under test until it is removed.
using Xunit;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class NetworkSyncMatchBuilderTests
{
    [Fact]
    public void OptionsCanOnlyBeSetOnce()
    {
        AssertDuplicate(builder => builder.TickRate(30), builder => builder.TickRate(31));
        AssertDuplicate(builder => builder.SnapshotRate(20), builder => builder.SnapshotRate(21));
        AssertDuplicate(builder => builder.WakeupBudget(TimeSpan.FromMilliseconds(1)),
            builder => builder.WakeupBudget(TimeSpan.FromMilliseconds(2)));
        AssertDuplicate(builder => builder.MaxInterpolationDelay(TimeSpan.FromMilliseconds(1)),
            builder => builder.MaxInterpolationDelay(TimeSpan.FromMilliseconds(2)));
        AssertDuplicate(builder => builder.RewindFailurePolicy(RewindFailurePolicy.Current),
            builder => builder.RewindFailurePolicy(RewindFailurePolicy.Clamp));
        AssertDuplicate(builder => builder.OverloadPolicy(NetworkSyncOverloadPolicy.Resync),
            builder => builder.OverloadPolicy(NetworkSyncOverloadPolicy.Resync));
        AssertDuplicate(builder => builder.LateActionPolicy(NetworkSyncLateActionPolicy.Drop),
            builder => builder.LateActionPolicy(NetworkSyncLateActionPolicy.NextTick));
    }

    [Fact]
    public void OptionsValidateTheirRanges()
    {
        var builder = CreateBuilder();
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.TickRate(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateBuilder().TickRate(1_000_001));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateBuilder().SnapshotRate(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateBuilder().WakeupBudget(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateBuilder().MaxInterpolationDelay(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateBuilder().RewindFailurePolicy((RewindFailurePolicy)99));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateBuilder().OverloadPolicy((NetworkSyncOverloadPolicy)99));
        Assert.Throws<ArgumentOutOfRangeException>(() => CreateBuilder().LateActionPolicy((NetworkSyncLateActionPolicy)99));
    }

    [Fact]
    public void UnconfiguredOptionsKeepMatchDefaults()
    {
        var builder = CreateBuilder();

        Assert.Equal(30, builder.BuildSettings().TickRate);
        Assert.Equal(20, builder.BuildSettings().SnapshotRate);
        Assert.Null(builder.BuildSettings().WakeupBudget);
        Assert.Equal(TimeSpan.FromMilliseconds(150), builder.BuildMaxInterpolationDelay());
        Assert.Equal(NetworkSyncRewindFailurePolicy.Current, builder.BuildRewindFailurePolicy());
        Assert.Equal(NetworkSyncOverloadPolicy.Resync, builder.BuildSettings().OverloadPolicy);
        Assert.Equal(NetworkSyncLateActionPolicy.Drop, builder.BuildSettings().LateActionPolicy);
    }

    [Fact]
    public void ConfiguredOptionsBuildMatchAndValidatorSettings()
    {
        var delay = TimeSpan.FromMilliseconds(250);
        var builder = CreateBuilder().TickRate(60).SnapshotRate(15)
            .WakeupBudget(TimeSpan.FromMilliseconds(8)).MaxInterpolationDelay(delay)
            .RewindFailurePolicy(RewindFailurePolicy.Reject)
            .OverloadPolicy(NetworkSyncOverloadPolicy.Resync)
            .LateActionPolicy(NetworkSyncLateActionPolicy.NextTick);

        var settings = builder.BuildSettings();
        Assert.Equal(60, settings.TickRate);
        Assert.Equal(15, settings.SnapshotRate);
        Assert.Equal(TimeSpan.FromMilliseconds(8), settings.WakeupBudget);
        Assert.Equal(NetworkSyncOverloadPolicy.Resync, settings.OverloadPolicy);
        Assert.Equal(NetworkSyncLateActionPolicy.NextTick, settings.LateActionPolicy);
        Assert.Equal(delay, builder.BuildMaxInterpolationDelay());
        Assert.Equal(NetworkSyncRewindFailurePolicy.Reject, builder.BuildRewindFailurePolicy());

        var validator = new RewindValidator("match", 1_000_000, settings.TickRate, builder.BuildMaxInterpolationDelay());
        validator.RecordSent(1, 9, 100);
        validator.RecordSent(1, 10, 110);
        Assert.True(validator.Observe(1, "match", 1, 9, 120));
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted,
            validator.Validate(1, 20, 9, 10, 0.5, 200, builder.BuildRewindFailurePolicy()).Status);
        Assert.Equal(NetworkSyncActionValidationStatus.Rejected,
            validator.Validate(1, 20, 1, 2, 0.5, 200, builder.BuildRewindFailurePolicy()).Status);
    }

    private static NetworkSyncMatchBuilder CreateBuilder() =>
        new(TimeSpan.TicksPerSecond);

    private static void AssertDuplicate(Action<NetworkSyncMatchBuilder> configure, Action<NetworkSyncMatchBuilder> duplicate)
    {
        var builder = CreateBuilder();
        configure(builder);
        Assert.Throws<InvalidOperationException>(() => duplicate(builder));
    }
}
