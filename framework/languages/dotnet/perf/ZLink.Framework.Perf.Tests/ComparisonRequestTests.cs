using System.Reflection;
using Xunit;

namespace ZLink.Framework.Perf.Tests;

public sealed class ComparisonRequestTests
{
    [Fact]
    public void ReusedFrameworkRequestKeepsItsJsonAcrossPhases()
    {
        var codec = Assembly
            .Load("Zlink.Framework")
            .GetType(
                "Zlink.Framework.Runtime.Messaging.ZLinkFrameworkJsonPayloadCodec",
                throwOnError: true
            )!;
        var serialize = codec.GetMethod(
            "Serialize",
            BindingFlags.Static | BindingFlags.NonPublic,
            null,
            [typeof(object), typeof(Type)],
            null
        )!;
        var payload = Comparison.Payload(1024);
        var reused = Fresh("warmup", "0", 0, 0, payload);
        foreach (var (phase, reset, sequence, ticks) in Cases)
        {
            reused.phase = phase;
            reused.resetSeq = reset;
            reused.UpdateComparisonOperation(sequence, ticks);
            Assert.Equal(Encode(Fresh(phase, reset, sequence, ticks, payload)), Encode(reused));
        }

        byte[] Encode(PerfEchoRequest value) =>
            (byte[])serialize.Invoke(null, [value, typeof(PerfEchoRequest)])!;
    }

    [Fact]
    public void ReusedBindingRequestKeepsItsJsonAcrossPhases()
    {
        var payload = Comparison.Payload(1024);
        var reused = Comparison.StreamRequest("run", "cell", 3, payload);
        foreach (var (phase, _, sequence, ticks) in Cases)
        {
            var identity = Comparison.Identity("run", "cell", phase, 3, sequence);
            var sentTicks = DecimalText.Of(ticks);
            var expected = Comparison.EncodeBytes(
                new global::EchoRequest(
                    identity,
                    sentTicks,
                    Comparison.ClockDomain,
                    null,
                    null,
                    payload
                )
            );
            Comparison.SetPhase(reused, phase);
            var actual = Comparison.EncodeOperation(
                reused,
                "cell",
                phase,
                3,
                identity.Sequence,
                sentTicks
            );
            Assert.Equal(expected, actual);
        }
    }

    [Fact]
    public void FrameworkAndBindingOptionsProduceIdenticalBytesForSameObject()
    {
        var codec = Assembly
            .Load("Zlink.Framework")
            .GetType(
                "Zlink.Framework.Runtime.Messaging.ZLinkFrameworkJsonPayloadCodec",
                throwOnError: true
            )!;
        var serialize = codec.GetMethod(
            "Serialize",
            BindingFlags.Static | BindingFlags.NonPublic,
            null,
            [typeof(object), typeof(Type)],
            null
        )!;
        var request = Fresh("warmup", "0", 7, 101, Comparison.Payload(1024));
        var frameworkBytes = (byte[])serialize.Invoke(null, [request, typeof(PerfEchoRequest)])!;
        var bindingBytes = Comparison.EncodeBytes(request);
        Assert.Equal(frameworkBytes, bindingBytes);
    }

    [Fact]
    public void FrameworkAndBindingRequestsMatchFieldsTypesValuesAndLength()
    {
        var codec = Assembly
            .Load("Zlink.Framework")
            .GetType(
                "Zlink.Framework.Runtime.Messaging.ZLinkFrameworkJsonPayloadCodec",
                throwOnError: true
            )!;
        var serialize = codec.GetMethod(
            "Serialize",
            BindingFlags.Static | BindingFlags.NonPublic,
            null,
            [typeof(object), typeof(Type)],
            null
        )!;
        var payload = Comparison.Payload(1024);
        var frameworkBytes = (byte[])
            serialize.Invoke(null, [Fresh("warmup", "0", 7, 101, payload), typeof(PerfEchoRequest)])!;
        var bindingBytes = Comparison.EncodeBytes(
            new global::EchoRequest(
                Comparison.Identity("run", "cell", "warmup", 3, 7),
                "101",
                "clock",
                null,
                null,
                payload
            )
        );
        Assert.Equal(frameworkBytes.Length, bindingBytes.Length);

        using var frameworkDoc = System.Text.Json.JsonDocument.Parse(frameworkBytes);
        using var bindingDoc = System.Text.Json.JsonDocument.Parse(bindingBytes);
        var frameworkFields = frameworkDoc.RootElement.EnumerateObject()
            .ToDictionary(p => p.Name, p => (p.Value.ValueKind, p.Value.GetRawText()));
        var bindingFields = bindingDoc.RootElement.EnumerateObject()
            .ToDictionary(p => p.Name, p => (p.Value.ValueKind, p.Value.GetRawText()));
        Assert.Equal(frameworkFields.Count, bindingFields.Count);
        foreach (var (name, expected) in frameworkFields)
        {
            Assert.True(bindingFields.TryGetValue(name, out var actual), name);
            Assert.Equal(expected, actual);
        }
    }

    private static readonly (string Phase, string Reset, ulong Sequence, long Ticks)[] Cases =
    [
        ("warmup", "0", 7, 101),
        ("measured", "1", 8, 202),
    ];

    private static PerfEchoRequest Fresh(
        string phase,
        string reset,
        ulong sequence,
        long ticks,
        string payload
    ) =>
        new()
        {
            runId = "run",
            cellId = "cell",
            phase = phase,
            resetSeq = reset,
            clientId = 3,
            sequence = DecimalText.Of(sequence),
            correlationId = $"cell/{phase}/3/{sequence}",
            sentTicks = DecimalText.Of(ticks),
            clockDomainId = "clock",
            returnSpotId = null,
            returnChannel = null,
            payload = payload,
        };
}
