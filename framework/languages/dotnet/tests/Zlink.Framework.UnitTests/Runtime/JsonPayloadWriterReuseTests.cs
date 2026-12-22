using System.Text.Json;
using System.Text.Json.Serialization;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class JsonPayloadWriterReuseTests
{
    [Fact]
    public void PooledSerializationMatchesStandardJsonForDifferentPayloads()
    {
        var payloads = new object[]
        {
            new SmallPayload(17, "first"),
            new StringPayload(new string('x', 1024)),
            new OtherPayload(true, 3.5),
        };

        foreach (var payload in payloads)
        {
            using var pooled = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
                payload,
                payload.GetType()
            );
            Assert.Equal(
                ZLinkFrameworkJsonPayloadCodec.Serialize(payload, payload.GetType()),
                pooled.WrittenSpan.ToArray()
            );
        }
    }

    [Fact]
    public void SerializationAfterFailureProducesValidJson()
    {
        var cycle = new CyclePayload();
        cycle.Next = cycle;

        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.SerializePooled(cycle, typeof(CyclePayload))
        );

        var payload = new SmallPayload(23, "after failure");
        using var pooled = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
            payload,
            typeof(SmallPayload)
        );
        Assert.Equal(
            ZLinkFrameworkJsonPayloadCodec.Serialize(payload, typeof(SmallPayload)),
            pooled.WrittenSpan.ToArray()
        );
    }

    [Fact]
    public void FailureThatDisposedTheWriterKeepsItsExceptionAndTheNextCallWorks()
    {
        var error = Assert.Throws<InvalidOperationException>(() =>
            ZLinkFrameworkJsonPayloadCodec.SerializePooled(
                new WriterDisposingPayload(),
                typeof(WriterDisposingPayload)
            )
        );
        Assert.Equal("converter failed", error.Message);

        var payload = new SmallPayload(31, "after disposed writer");
        using var pooled = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
            payload,
            typeof(SmallPayload)
        );
        Assert.Equal(
            ZLinkFrameworkJsonPayloadCodec.Serialize(payload, typeof(SmallPayload)),
            pooled.WrittenSpan.ToArray()
        );
    }

    [Fact]
    public void FailureAfterTheBufferOutgrewTheRetainedSizeLeavesTheNextCallIntact()
    {
        var error = Assert.Throws<InvalidOperationException>(() =>
            ZLinkFrameworkJsonPayloadCodec.SerializePooled(
                new LargeThenFailingPayload(
                    new string('y', 70 * 1024),
                    new WriterDisposingPayload()
                ),
                typeof(LargeThenFailingPayload)
            )
        );
        Assert.Equal("converter failed", error.Message);

        var payload = new SmallPayload(41, "after large failure");
        using var pooled = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
            payload,
            typeof(SmallPayload)
        );
        Assert.Equal(
            ZLinkFrameworkJsonPayloadCodec.Serialize(payload, typeof(SmallPayload)),
            pooled.WrittenSpan.ToArray()
        );
    }

    [Fact]
    public void SerializationInsideAConverterDoesNotShareTheOuterWriter()
    {
        using var pooled = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
            new NestingPayload(),
            typeof(NestingPayload)
        );
        Assert.Equal(
            """["before",{"id":37,"name":"inner"},"after"]""",
            System.Text.Encoding.UTF8.GetString(pooled.WrittenSpan)
        );
    }

    [Fact]
    public void SmallSerializationWorksAfterOversizedBufferIsDiscarded()
    {
        using (
            ZLinkFrameworkJsonPayloadCodec.SerializePooled(
                new StringPayload(new string('z', 70 * 1024)),
                typeof(StringPayload)
            )
        ) { }

        var payload = new SmallPayload(29, "small again");
        using var pooled = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
            payload,
            typeof(SmallPayload)
        );
        Assert.Equal(
            ZLinkFrameworkJsonPayloadCodec.Serialize(payload, typeof(SmallPayload)),
            pooled.WrittenSpan.ToArray()
        );
    }

    [Fact]
    public void WarmPooledSerializationKeepsWriterAndLimitsAllocations()
    {
        var payload = new StringPayload(new string('a', 1024));
        for (var index = 0; index < 32; index++)
        {
            using var warmup = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
                payload,
                typeof(StringPayload)
            );
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var index = 0; index < 1000; index++)
        {
            using var result = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
                payload,
                typeof(StringPayload)
            );
        }
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // A new Utf8JsonWriter costs at least 120 bytes per call (120,000 here), so the limit
        // has to stay well below that for this test to notice a writer that is not reused.
        Assert.True(allocated < 32 * 1024, $"Allocated {allocated} bytes after warmup.");
    }

    private sealed record SmallPayload(int Id, string Name);

    private sealed record StringPayload(string Value);

    private sealed record OtherPayload(bool Enabled, double Ratio);

    private sealed record LargeThenFailingPayload(string Text, WriterDisposingPayload Failing);

    private sealed class CyclePayload
    {
        public CyclePayload? Next { get; set; }
    }

    [JsonConverter(typeof(WriterDisposingConverter))]
    private sealed class WriterDisposingPayload;

    private sealed class WriterDisposingConverter : JsonConverter<WriterDisposingPayload>
    {
        public override WriterDisposingPayload Read(
            ref Utf8JsonReader reader,
            Type typeToConvert,
            JsonSerializerOptions options
        ) => throw new NotSupportedException();

        public override void Write(
            Utf8JsonWriter writer,
            WriterDisposingPayload value,
            JsonSerializerOptions options
        )
        {
            writer.Dispose();
            throw new InvalidOperationException("converter failed");
        }
    }

    [JsonConverter(typeof(NestingConverter))]
    private sealed class NestingPayload;

    private sealed class NestingConverter : JsonConverter<NestingPayload>
    {
        public override NestingPayload Read(
            ref Utf8JsonReader reader,
            Type typeToConvert,
            JsonSerializerOptions options
        ) => throw new NotSupportedException();

        public override void Write(
            Utf8JsonWriter writer,
            NestingPayload value,
            JsonSerializerOptions options
        )
        {
            writer.WriteStartArray();
            writer.WriteStringValue("before");
            using (
                var inner = ZLinkFrameworkJsonPayloadCodec.SerializePooled(
                    new SmallPayload(37, "inner"),
                    typeof(SmallPayload)
                )
            )
                writer.WriteRawValue(inner.WrittenSpan);
            writer.WriteStringValue("after");
            writer.WriteEndArray();
        }
    }
}
