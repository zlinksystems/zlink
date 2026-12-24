using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Messaging;
using Type = System.Type;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ProtobufInJsonTests
{
    // A repeated field that holds a oneof: STJ writes both without an error and loses both.
    internal static ListValue Message() => new() { Values = { Value.ForString("kept") } };

    public static TheoryData<string, object, Type> Shapes()
    {
        return new TheoryData<string, object, Type>
        {
            { "value itself", Message(), typeof(ListValue) },
            { "value declared as object", Message(), typeof(object) },
            { "value declared as IMessage", Message(), typeof(IMessage) },
            { "field", new Field(Message()), typeof(Field) },
            { "nullable field", new NullableField(Message()), typeof(NullableField) },
            {
                "list value",
                new List<ListValue> { Message() },
                typeof(List<ListValue>)
            },
            { "list field", new ListField([Message()]), typeof(ListField) },
            {
                "map",
                new Dictionary<string, ListValue> { ["key"] = Message() },
                typeof(Dictionary<string, ListValue>)
            },
            {
                "map field",
                new MapField(new Dictionary<string, ListValue> { ["key"] = Message() }),
                typeof(MapField)
            },
            { "two levels deep", new Outer(new Middle(new Field(Message()))), typeof(Outer) },
            { "object field", new ObjectField(Message()), typeof(ObjectField) },
            {
                "nullable object field",
                new NullableObjectField(Message()),
                typeof(NullableObjectField)
            },
            { "object list", new ObjectList([Message()]), typeof(ObjectList) },
            { "IMessage field", new MessageField(Message()), typeof(MessageField) },
            { "interface field", new InterfaceField(Message()), typeof(InterfaceField) },
            {
                "nullable interface field",
                new NullableInterfaceField(Message()),
                typeof(NullableInterfaceField)
            },
            {
                "interface list",
                new List<IDeepCloneable<ListValue>> { Message() },
                typeof(List<IDeepCloneable<ListValue>>)
            },
            {
                "abstract class field",
                new AbstractField(new Labelled("label")),
                typeof(AbstractField)
            },
        };
    }

    [Theory]
    [MemberData(nameof(Shapes))]
    public void Framework_and_connector_refuse_to_encode(string shape, object value, Type declared)
    {
        var message = shape == "abstract class field" ? typeof(Labelled) : typeof(ListValue);

        AssertRefusal(
            message,
            Assert.ThrowsAny<JsonException>(() =>
                ZLinkFrameworkJsonPayloadCodec.Serialize(value, declared)
            )
        );
        AssertRefusal(
            message,
            Assert.ThrowsAny<JsonException>(() =>
                ZLinkFrameworkJsonPayloadCodec.SerializePart(value, declared)
            )
        );
        AssertRefusal(
            message,
            Assert.ThrowsAny<JsonException>(() =>
                JsonSerializer.SerializeToUtf8Bytes(
                    value,
                    declared,
                    ZlinkStreamJsonCodec.SerializerOptions
                )
            )
        );
    }

    [Fact]
    public void Encode_failure_names_the_message_type_and_the_field_path()
    {
        var failure = Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Serialize(new NullableField(Message()))
        );

        Assert.Equal(
            "Message 'NullableField' ($.Body): framework-json-v1 does not accept Protobuf message "
                + "'Google.Protobuf.WellKnownTypes.ListValue'. If it is inside another value, send "
                + "it as the message itself. If it is the whole value, send it with the Protobuf codec.",
            failure.Message
        );
    }

    [Fact]
    public void Framework_and_connector_refuse_to_decode_a_protobuf_type()
    {
        var json = "{\"values\":[]}"u8.ToArray();
        AssertDecodeRefusal(
            Assert.ThrowsAny<JsonException>(() =>
                ZLinkFrameworkJsonPayloadCodec.Deserialize<ListValue>(json)
            )
        );
        AssertDecodeRefusal(
            Assert.ThrowsAny<JsonException>(() =>
                new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Json, json).FromJson<ListValue>()
            )
        );
        AssertDecodeRefusal(
            Assert.ThrowsAny<JsonException>(() =>
                ZLinkFrameworkJsonPayloadCodec.Deserialize<NullableField>(
                    "{\"body\":{\"values\":[]}}"u8
                )
            )
        );
    }

    [Fact]
    public void Values_without_a_protobuf_message_keep_their_json()
    {
        Assert.Equal("{\"body\":null}", Json(new NullableField(null)));
        Assert.Equal("{\"body\":{\"label\":\"plain\"}}", Json(new LabelField(new Plain("plain"))));
        Assert.Equal("{\"body\":null}", Json(new NullableInterfaceField(null)));
        Assert.Equal("[{\"label\":\"plain\"}]", Json(new List<ILabelled> { new Plain("plain") }));
    }

    [Fact]
    public void A_non_nullable_object_field_is_written_by_its_runtime_type()
    {
        Assert.Equal("{\"body\":{\"label\":\"plain\"}}", Json(new ObjectField(new Plain("plain"))));
        Assert.Equal("{\"body\":7}", Json(new ObjectField(7)));
        Assert.Equal("{\"body\":{}}", Json(new ObjectField(new object())));
        Assert.Throws<JsonException>(() => Json(new ObjectField(null!)));
        var decoded = ZLinkFrameworkJsonPayloadCodec.Deserialize<ObjectField>("{\"body\":7}"u8)!;
        Assert.Equal(7, Assert.IsType<JsonElement>(decoded.Body).GetInt32());
    }

    [Fact]
    public void A_top_level_protobuf_message_keeps_the_protobuf_codec()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        Assert.True(
            codecs.TryResolveSerializer(typeof(ListValue), out var contentType, out var serializer)
        );
        Assert.Equal("application/x-protobuf", contentType);
        using var body = ZLinkEnvelopeCodec.EncodeBody(Message(), typeof(ListValue), codecs);
        Assert.Equal(Message().ToByteArray(), body.ToArray());
        Assert.Equal(
            Message(),
            serializer.Deserialize(ZLinkEncodedPayload.From(body.ToArray()), typeof(ListValue))
        );
    }

    [Fact]
    public async Task Session_push_and_reply_send_nothing_and_the_requester_gets_an_error()
    {
        var pushFailures = new ConcurrentQueue<Exception?>();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(pushFailures);
        builder.Services.AddZLinkFramework(options =>
            options
                .AddStreamNode("protobuf-json.stream")
                .Bind("tcp://127.0.0.1:0")
                .AddSession<PushSession>()
        );
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var state = await host
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetStartedStateForRoutingAsync(CancellationToken.None);
            await using var connector = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = new Uri(state.StreamNodes.Values.Single().BoundEndpoint!),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new() { Enabled = false },
                    Heartbeat = new() { Enabled = false },
                }
            );
            var pushes = new ConcurrentQueue<Notice>();
            var valid = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var registration = connector.On<Notice>(
                (message, _) =>
                {
                    pushes.Enqueue(message.Payload);
                    if (message.Payload.Text == "valid")
                        valid.TrySetResult();
                    return ValueTask.CompletedTask;
                }
            );
            await connector.Connect.Async();

            var rejected = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
                await connector
                    .Request(new Notice("request"))
                    .Timeout(TimeSpan.FromSeconds(10))
                    .Async<Notice>()
            );

            Assert.Equal(ZlinkStreamErrorCode.RemoteError, rejected.Error.Code);
            await valid.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("valid", Assert.Single(pushes).Text);
            AssertRefusal(typeof(ListValue), Assert.Single(pushFailures));
            await connector.Close.Async();
        }
        finally
        {
            await host.StopAsync();
        }
    }

    internal static void AssertRefusal(Type message, Exception? failure)
    {
        Assert.NotNull(failure);
        Assert.Contains($"Protobuf message '{message.FullName}'", failure.Message);
        Assert.Contains("message itself", failure.Message);
        Assert.Contains("Protobuf codec", failure.Message);
    }

    internal static void AssertDecodeRefusal(Exception? failure)
    {
        Assert.NotNull(failure);
        Assert.Contains(
            $"cannot decode Protobuf message '{typeof(ListValue).FullName}'",
            failure.Message
        );
        Assert.Contains("reply arrived as JSON", failure.Message);
        Assert.Contains("Protobuf codec", failure.Message);
    }

    private static string Json<T>(T value) =>
        Encoding.UTF8.GetString(ZLinkFrameworkJsonPayloadCodec.Serialize(value));

    public sealed record Field(ListValue Body);

    public sealed record NullableField(ListValue? Body);

    public sealed record ListField(List<ListValue> Items);

    public sealed record MapField(Dictionary<string, ListValue> Items);

    public sealed record Middle(Field Inner);

    public sealed record Outer(Middle Middle);

    public sealed record ObjectField(object Body);

    public sealed record NullableObjectField(object? Body);

    public sealed record ObjectList(List<object> Items);

    public sealed record MessageField(IMessage Body);

    // Every generated message implements IDeepCloneable<T>, which has no property to write.
    public sealed record InterfaceField(IDeepCloneable<ListValue> Body);

    public sealed record LabelField(ILabelled Body);

    public sealed record NullableInterfaceField(IDeepCloneable<ListValue>? Body);

    public sealed record AbstractField(LabelledBase Body);

    public sealed record Notice(string Text, ListValue? Body = null);

    public interface ILabelled
    {
        string Label { get; }
    }

    public abstract class LabelledBase : ILabelled
    {
        public abstract string Label { get; }
    }

    public sealed record Plain(string Label) : ILabelled;

    // An application can add an interface or a base class to a generated partial message class.
    public sealed class Labelled(string label) : LabelledBase, IMessage
    {
        public override string Label { get; } = label;

        MessageDescriptor IMessage.Descriptor => StringValue.Descriptor;

        public int CalculateSize() => 0;

        public void WriteTo(CodedOutputStream output) { }

        public void MergeFrom(CodedInputStream input) { }
    }

    public sealed class PushSession(
        IZLinkSessionContext context,
        ConcurrentQueue<Exception?> pushFailures
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            pushFailures.Enqueue(
                await Record.ExceptionAsync(async () =>
                    await Context.Client.Send(new Notice("refused", Message())).Async()
                )
            );
            await Context.Client.Send(new Notice("valid")).Async();
            await Context.Client.Reply(new Notice("refused", Message())).Async();
        }
    }
}
