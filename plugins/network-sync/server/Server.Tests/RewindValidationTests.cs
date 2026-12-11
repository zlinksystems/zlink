using Xunit;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class RewindValidationTests
{
    [Fact]
    public void OnlyFirstForwardSentSnapshotReportsBecomeSamples()
    {
        var validator = new RewindValidator("match", 1_000, 100, TimeSpan.FromMilliseconds(20));
        validator.RecordSent(1, 10, 100);
        validator.RecordSent(1, 11, 110);

        Assert.True(validator.Observe(1, "match", 1, 10, 130));
        var lifetime = validator.OldestSampleExpiresAt;
        Assert.False(validator.Observe(1, "match", 1, 10, 900));
        Assert.Equal(lifetime, validator.OldestSampleExpiresAt);
        Assert.True(validator.Observe(1, "match", 1, 11, 150));
        Assert.Equal(2, validator.SampleCount);
    }

    [Fact]
    public void UnsentAndOtherEpochSnapshotsAreNotSamples()
    {
        var validator = new RewindValidator("match", 1_000, 100, TimeSpan.FromMilliseconds(20));
        validator.RecordSent(2, 10, 100);
        Assert.False(validator.Observe(2, "match", 1, 10, 120));
        Assert.False(validator.Observe(2, "other", 2, 10, 120));
        Assert.Equal(0, validator.SampleCount);
    }

    [Fact]
    public void InRangeClaimReturnsInterpolatedMoment()
    {
        var validator = CreatePopulated();
        var result = validator.Validate(1, 20, 17, 18, 0.25, 200, NetworkSyncRewindFailurePolicy.Reject);
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, result.Status);
        Assert.Equal(new NetworkSyncActionValidation(NetworkSyncActionValidationStatus.Accepted, 17, 18, 0.25), result);
    }

    [Theory]
    [InlineData(0.5, NetworkSyncActionValidationStatus.Accepted)]
    [InlineData(0.49, NetworkSyncActionValidationStatus.Rejected)]
    public void ClaimUsesFractionAcrossTheWholeSnapshotInterval(double fraction,
        NetworkSyncActionValidationStatus expected)
    {
        var validator = new RewindValidator("match", 1_000, 100, TimeSpan.Zero);
        validator.RecordSent(1, 100, 100);
        validator.RecordSent(1, 104, 110);
        validator.Observe(1, "match", 1, 100, 130);

        var result = validator.Validate(1, 105, 100, 104, fraction, 200,
            NetworkSyncRewindFailurePolicy.Reject);

        Assert.Equal(expected, result.Status);
    }

    [Fact]
    public void OutOfRangeClaimsFollowEachSelectedPolicy()
    {
        foreach (var (policy, expected) in new[]
        {
            (NetworkSyncRewindFailurePolicy.Reject, NetworkSyncActionValidationStatus.Rejected),
            (NetworkSyncRewindFailurePolicy.Current, NetworkSyncActionValidationStatus.Current),
            (NetworkSyncRewindFailurePolicy.Clamp, NetworkSyncActionValidationStatus.Clamped),
        })
            Assert.Equal(expected, CreatePopulated().Validate(1, 20, 1, 2, 0.5, 200, policy).Status);
    }

    [Fact]
    public void ClampUsesNearestEndOfTheAllowedInterval()
    {
        var result = CreatePopulated().Validate(1, 20, 30, 31, 0.5, 200, NetworkSyncRewindFailurePolicy.Clamp);
        Assert.Equal(NetworkSyncActionValidationStatus.Clamped, result.Status);
        Assert.Equal(new NetworkSyncActionValidation(NetworkSyncActionValidationStatus.Clamped, 18, 18, 0), result);
    }

    [Fact]
    public void ClampUsesLowerEndWhenClaimIsTooOld()
    {
        var result = CreatePopulated().Validate(1, 20, 1, 2, 0.5, 200, NetworkSyncRewindFailurePolicy.Clamp);
        Assert.Equal(NetworkSyncActionValidationStatus.Clamped, result.Status);
        Assert.Equal(new NetworkSyncActionValidation(NetworkSyncActionValidationStatus.Clamped, 17, 17, 0), result);
    }

    [Fact]
    public void MaximumQ16FractionRemainsBelowOneAndIsAccepted()
    {
        const ushort fractionQ16 = ushort.MaxValue;
        var fraction = fractionQ16 / 65536d;
        Assert.True(fraction < 1);
        var result = CreatePopulated().Validate(1, 20, 17, 18, fraction, 200, NetworkSyncRewindFailurePolicy.Reject);
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, result.Status);
        Assert.Equal(fraction, result.Fraction);
    }

    [Fact]
    public void RewindIsBoundedByTwoHundredMilliseconds()
    {
        var validator = new RewindValidator("match", 1_000_000, 1_000, TimeSpan.FromMilliseconds(100));
        validator.RecordSent(1, 700, 750_000);
        validator.RecordSent(1, 701, 750_000);
        validator.Observe(1, "match", 1, 700, 1_000_000);
        var result = validator.Validate(1, 1_000, 700, 701, 0.5, 1_000_000, NetworkSyncRewindFailurePolicy.Clamp);
        // Sent snapshots end at 701 but the 200 ms bound starts at 800: no allowed moment, judge at arrival.
        Assert.Equal(new NetworkSyncActionValidation(NetworkSyncActionValidationStatus.Current, 1_000, 1_000, 0), result);
    }

    [Fact]
    public void ClientTimestampDoesNotAffectValidation()
    {
        static RewindValidator Run(ulong clientTimestamp)
        {
            var validator = new RewindValidator("match", 1_000, 100, TimeSpan.FromMilliseconds(20));
            validator.RecordSent(1, 17, 100);
            validator.RecordSent(1, 18, 110);
            var input = new NetworkSyncInputV1<int, int>("match", 1, 1, clientTimestamp, 0, [new(1, 0, new ViewV1 { FromTick = 17, ToTick = 18 })]);
            validator.Observe(1, input.MatchId, (long)input.Epoch, (long)input.Actions![0].View!.ToTick, 120);
            return validator;
        }

        var first = Run(1).Validate(1, 20, 17, 18, 0.25, 200, NetworkSyncRewindFailurePolicy.Reject);
        var second = Run(ulong.MaxValue).Validate(1, 20, 17, 18, 0.25, 200, NetworkSyncRewindFailurePolicy.Reject);
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, first.Status);
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, second.Status);
        Assert.Equal(first, second);
    }

    [Fact]
    public void EpochResetDropsOldSentSnapshotsAndSamples()
    {
        var validator = new RewindValidator("match", 1_000, 100, TimeSpan.FromMilliseconds(20));
        validator.RecordSent(1, 10, 100);
        Assert.True(validator.Observe(1, "match", 1, 10, 120));
        validator.ResetEpoch(2);
        Assert.False(validator.Observe(2, "match", 2, 10, 130));
        Assert.Equal(0, validator.SampleCount);
        Assert.Equal(NetworkSyncActionValidationStatus.Rejected,
            validator.Validate(2, 20, 10, 11, 0.5, 200, NetworkSyncRewindFailurePolicy.Reject).Status);
    }

    private static RewindValidator CreatePopulated()
    {
        var validator = new RewindValidator("match", 1_000, 100, TimeSpan.FromMilliseconds(20));
        validator.RecordSent(1, 17, 100);
        validator.RecordSent(1, 18, 110);
        validator.Observe(1, "match", 1, 17, 120);
        return validator;
    }
}
