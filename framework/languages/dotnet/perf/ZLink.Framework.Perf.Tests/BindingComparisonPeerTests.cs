using Xunit;

namespace ZLink.Framework.Perf.Tests;

// The binding target compares request fields directly instead of building an expected request.
public sealed class BindingComparisonPeerTests
{
    private static readonly global::EchoRequest Valid = new(
        "run",
        "cell",
        "0",
        "warmup",
        0,
        "1",
        "cell/warmup/0/1",
        "1",
        "clock",
        null,
        null,
        "payload"
    );

    public static TheoryData<string> Fields =>
        new()
        {
            "RunId",
            "CellId",
            "ResetSeq",
            "Phase",
            "ClientId below",
            "ClientId above",
            "Sequence zero",
            "Sequence leading zero",
            "Sequence trailing NUL",
            "Sequence not a number",
            "CorrelationId",
            "SentTicks",
            "ClockDomainId",
            "ReturnSpotId",
            "ReturnChannel",
            "Payload",
        };

    // Each value keeps every other field consistent, so only the named check can reject it.
    private static global::EchoRequest Broken(string field) =>
        field switch
        {
            "RunId" => Valid with { RunId = "other" },
            "CellId" => Valid with { CellId = "other" },
            "ResetSeq" => Valid with { ResetSeq = "1" },
            "Phase" => Valid with { Phase = "measured" },
            "ClientId below" => Valid with { ClientId = -1, CorrelationId = "cell/warmup/-1/1" },
            "ClientId above" => Valid with { ClientId = 1, CorrelationId = "cell/warmup/1/1" },
            "Sequence zero" => Valid with { Sequence = "0", CorrelationId = "cell/warmup/0/0" },
            "Sequence leading zero" => Valid with
            {
                Sequence = "01",
                CorrelationId = "cell/warmup/0/01",
            },
            "Sequence trailing NUL" => Valid with
            {
                Sequence = "1\0",
                CorrelationId = "cell/warmup/0/1\0",
            },
            "Sequence not a number" => Valid with
            {
                Sequence = "x",
                CorrelationId = "cell/warmup/0/x",
            },
            "CorrelationId" => Valid with { CorrelationId = "other" },
            "SentTicks" => Valid with { SentTicks = "-0" },
            "ClockDomainId" => Valid with { ClockDomainId = "" },
            "ReturnSpotId" => Valid with { ReturnSpotId = "spot" },
            "ReturnChannel" => Valid with { ReturnChannel = "channel" },
            "Payload" => Valid with { Payload = "other" },
            _ => throw new ArgumentOutOfRangeException(nameof(field), field, null),
        };

    private static bool Accepts(global::EchoRequest request) =>
        global::RouterPeer.IsValidRequest(request, "run", "cell", "warmup", 1, "payload");

    [Fact]
    public void TargetAcceptsAValidRequest() => Assert.True(Accepts(Valid));

    [Theory]
    [MemberData(nameof(Fields))]
    public void TargetRejectsARequestWithOneWrongField(string field) =>
        Assert.False(Accepts(Broken(field)));
}
