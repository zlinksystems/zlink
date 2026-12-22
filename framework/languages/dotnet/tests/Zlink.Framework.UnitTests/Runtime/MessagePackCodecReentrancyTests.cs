using System.Buffers;
using MessagePack;
using MessagePack.Formatters;
using Xunit.Abstractions;
using Zlink.Framework.Codecs.MessagePack;
using Zlink.Framework.Runtime.Codecs;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
///     Application code that runs inside a serialization (a getter, a formatter,
///     <c>OnBeforeSerialize</c>) may serialize another value on the same thread. Neither
///     result may contain bytes of the other.
/// </summary>
public sealed class MessagePackCodecReentrancyTests(ITestOutputHelper output)
{
    private const int WindowCalls = 1024;
    private static readonly IZLinkMessageSerializer ServerSerializer = ResolveServerSerializer();

    public enum Surface
    {
        Stream,
        Server,
        Library,
    }

    public enum Callback
    {
        Getter,
        Formatter,
        BeforeSerialize,
    }

    public static TheoryData<Surface, Callback, Surface, int> ReentrantCases()
    {
        var cases = new TheoryData<Surface, Callback, Surface, int>();
        foreach (var outer in new[] { Surface.Stream, Surface.Server })
        foreach (var callback in Enum.GetValues<Callback>())
        foreach (var inner in Enum.GetValues<Surface>())
        foreach (var innerLength in new[] { 24, 100_000 })
            cases.Add(outer, callback, inner, innerLength);
        return cases;
    }

    [Theory]
    [MemberData(nameof(ReentrantCases))]
    public void Serialization_Inside_A_Payload_Callback_Keeps_Both_Results(
        Surface outer,
        Callback callback,
        Surface inner,
        int innerLength
    )
    {
        var innerValue = new PlainPayload { Text = new string('i', innerLength) };
        var expectedInner = Reference(innerValue);
        var expectedOuter = Reference(CreatePayload(callback, null));
        byte[]? actualInner = null;

        var actualOuter = Serialize(
            outer,
            CreatePayload(callback, () => actualInner = Serialize(inner, innerValue))
        );

        Assert.Equal(expectedInner, actualInner);
        Assert.Equal(expectedOuter, actualOuter);
        // The buffers the two calls gave back are usable again.
        Assert.Equal(expectedOuter, Serialize(outer, CreatePayload(callback, null)));
        Assert.Equal(expectedInner, Serialize(outer, innerValue));
    }

    [Theory]
    [InlineData(Surface.Stream)]
    [InlineData(Surface.Server)]
    public void Failed_Inner_Serialization_Keeps_The_Outer_Result(Surface surface)
    {
        var failing = new GetterPayload
        {
            Before = "inner-text-longer-than-the-outer-payload",
            Action = () => throw new InvalidOperationException(),
        };

        var actual = Serialize(
            surface,
            CreatePayload(
                Callback.Getter,
                () =>
                    Assert.Throws<MessagePackSerializationException>(() =>
                        Serialize(surface, failing)
                    )
            )
        );

        Assert.Equal(Reference(CreatePayload(Callback.Getter, null)), actual);
    }

    [Theory]
    [InlineData(Surface.Stream)]
    [InlineData(Surface.Server)]
    public void Results_Do_Not_Share_Storage_With_Later_Calls(Surface surface)
    {
        var first = Encode(new() { Text = "first" });
        var expected = first.ToArray();

        Encode(new() { Text = "other" });

        Assert.Equal(expected, first.ToArray());

        // Not copied here: a copy would hide a result that aliases the reused buffer.
        ReadOnlyMemory<byte> Encode(PlainPayload value) =>
            surface == Surface.Stream
                ? ZLinkMessagePackCodec.Default.Encode(value).Payload
                : ServerSerializer.Serialize(value, typeof(PlainPayload)).Bytes;
    }

    [Theory]
    [InlineData(16, 96, 96)]
    [InlineData(4 * 1024, 4_176, 8_256)]
    [InlineData(100_000, 400_112, 500_096)]
    public void Serialization_Allocates_No_More_Than_The_Library_Arrays(
        int textLength,
        long streamLimit,
        long serverLimit
    )
    {
        // The limits are what the array-returning library overloads allocated here.
        var payload = new PlainPayload { Text = new string('a', textLength) };
        var value = new ValuePayload { Text = payload.Text };
        var calls = textLength > 64 * 1024 ? 16 : WindowCalls;

        var stream = Measure(() => ZLinkMessagePackCodec.Default.Encode(payload));
        var streamValue = Measure(() => ZLinkMessagePackCodec.Default.Encode(value));
        var server = Measure(() => ServerSerializer.Serialize(payload, typeof(PlainPayload)));

        output.WriteLine(
            $"text={textLength}: stream={stream}, stream struct={streamValue}, server={server} B/call"
        );
        Assert.True(stream <= streamLimit, $"Stream: {stream}/{streamLimit} B/call.");
        Assert.True(
            streamValue <= streamLimit,
            $"Stream struct: {streamValue}/{streamLimit} B/call."
        );
        Assert.True(server <= serverLimit, $"Server: {server}/{serverLimit} B/call.");

        long Measure(Action action) =>
            PerCallAllocation.MinWindow(action, calls, warmup: 128) / calls;
    }

    private static object CreatePayload(Callback callback, Action? action) =>
        callback switch
        {
            Callback.Getter => new GetterPayload { Action = action },
            Callback.Formatter => new FormatterPayload
            {
                Child = new FormattedChild { Action = action },
            },
            _ => new BeforeSerializePayload
            {
                Child = new BeforeSerializeChild { Action = action },
            },
        };

    private static byte[] Serialize(Surface surface, object value) =>
        surface switch
        {
            Surface.Stream => EncodeStream(value),
            Surface.Server => ServerSerializer.Serialize(value, value.GetType()).ToArray(),
            _ => MessagePackSerializer.Serialize(
                value.GetType(),
                value,
                MessagePackSerializerOptions.Standard
            ),
        };

    private static byte[] EncodeStream(object value) =>
        (
            value switch
            {
                PlainPayload typed => ZLinkMessagePackCodec.Default.Encode(typed),
                GetterPayload typed => ZLinkMessagePackCodec.Default.Encode(typed),
                FormatterPayload typed => ZLinkMessagePackCodec.Default.Encode(typed),
                BeforeSerializePayload typed => ZLinkMessagePackCodec.Default.Encode(typed),
                _ => throw new ArgumentOutOfRangeException(nameof(value)),
            }
        ).Payload.ToArray();

    // The library writes to a buffer of this call only, so the codec under test and the
    // library's per-thread array are both absent from the expected bytes.
    private static byte[] Reference(object value)
    {
        var buffer = new ArrayBufferWriter<byte>();
        MessagePackSerializer.Serialize(
            value.GetType(),
            buffer,
            value,
            MessagePackSerializerOptions.Standard
        );
        return buffer.WrittenSpan.ToArray();
    }

    private static IZLinkMessageSerializer ResolveServerSerializer()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.Use(ZLinkMessagePackCodec.Default);
        Assert.True(codecs.TryResolveSerializer(typeof(PlainPayload), out _, out var serializer));
        return serializer!;
    }

    [MessagePackObject]
    public sealed class PlainPayload
    {
        [Key(0)]
        public string Text { get; set; } = string.Empty;
    }

    [MessagePackObject]
    public struct ValuePayload
    {
        [Key(0)]
        public string Text { get; set; }
    }

    [MessagePackObject]
    public sealed class GetterPayload
    {
        [IgnoreMember]
        public Action? Action { get; init; }

        [Key(0)]
        public string Before { get; set; } = "outer-before";

        [Key(1)]
        public string Second
        {
            get
            {
                Action?.Invoke();
                return "outer-second";
            }
            set => _ = value;
        }

        [Key(2)]
        public string After { get; set; } = "outer-after";
    }

    [MessagePackObject]
    public sealed class FormatterPayload
    {
        [Key(0)]
        public string Before { get; set; } = "outer-before";

        [Key(1)]
        public FormattedChild Child { get; set; } = new();

        [Key(2)]
        public string After { get; set; } = "outer-after";
    }

    [MessagePackFormatter(typeof(FormattedChildFormatter))]
    public sealed class FormattedChild
    {
        public Action? Action { get; init; }
    }

    public sealed class FormattedChildFormatter : IMessagePackFormatter<FormattedChild?>
    {
        public void Serialize(
            ref MessagePackWriter writer,
            FormattedChild? value,
            MessagePackSerializerOptions options
        )
        {
            value?.Action?.Invoke();
            writer.Write("child");
        }

        public FormattedChild? Deserialize(
            ref MessagePackReader reader,
            MessagePackSerializerOptions options
        )
        {
            reader.Skip();
            return new FormattedChild();
        }
    }

    [MessagePackObject]
    public sealed class BeforeSerializePayload
    {
        [Key(0)]
        public string Before { get; set; } = "outer-before";

        [Key(1)]
        public BeforeSerializeChild Child { get; set; } = new();

        [Key(2)]
        public string After { get; set; } = "outer-after";
    }

    [MessagePackObject]
    public sealed class BeforeSerializeChild : IMessagePackSerializationCallbackReceiver
    {
        [IgnoreMember]
        public Action? Action { get; init; }

        [Key(0)]
        public string Text { get; set; } = "child";

        public void OnBeforeSerialize() => Action?.Invoke();

        public void OnAfterDeserialize() { }
    }
}
