using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SpotRequestDeadlineCaptureTests
{
    [Theory]
    [InlineData(300)]
    [InlineData(-300)]
    public void CaptureRequestDeadline_preserves_remaining_budget_and_subtracts_wait_time_regardless_of_runtime_clock_offset(
        int runtimeClockOffsetSeconds
    )
    {
        var nowUtc = DateTimeOffset.UtcNow;
        var waitedAfterReceipt = TimeSpan.FromSeconds(5);
        var receivedAt = nowUtc - waitedAfterReceipt;
        var initialBudget = TimeSpan.FromSeconds(20);
        var due = receivedAt + initialBudget;

        var clock = new ManualTimeProvider();
        clock.AdvanceWallClockOnly(
            nowUtc + TimeSpan.FromSeconds(runtimeClockOffsetSeconds) - clock.GetUtcNow()
        );
        clock.AdvanceMonotonicOnly(TimeSpan.FromSeconds(42));

        using var received = CreateReceived(due, receivedAt);

        var captured = ZLinkSpotActivation.CaptureRequestDeadline(received, clock);

        Assert.NotNull(captured);
        var remaining = captured.Value - clock.GetElapsedTime(0);
        Assert.InRange(remaining, TimeSpan.FromSeconds(12), TimeSpan.FromSeconds(17));
    }

    [Fact]
    public void CaptureRequestDeadline_returns_null_when_deadline_already_passed_at_receipt()
    {
        var receivedAt = DateTimeOffset.UtcNow;
        var due = receivedAt - TimeSpan.FromSeconds(1);
        var clock = new ManualTimeProvider();
        clock.AdvanceMonotonicOnly(TimeSpan.FromSeconds(10));

        using var received = CreateReceived(due, receivedAt);

        Assert.Null(ZLinkSpotActivation.CaptureRequestDeadline(received, clock));
    }

    private static ZLinkBackendRouteReceived CreateReceived(
        DateTimeOffset due,
        DateTimeOffset receivedAt
    )
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "spot",
            "Query",
            ZLinkEnvelopeCodec.DefaultContentType,
            "req-1",
            due,
            null,
            null,
            null
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, "payload", typeof(string), codecs: null);
        return new ZLinkBackendRouteReceived(
            parts,
            default,
            "spot-1",
            requestSeq: 1,
            reply: null,
            receivedAt: receivedAt
        );
    }
}
