using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed class FrameworkJsonProfileTests
{
    [Fact]
    public void Global_object_reference_json_round_trips_with_canonical_wire_types()
    {
        var actor = new ActorRef("actor-1", 7, "mesh", RoutingId.From("node"));
        var spot = new SpotRef("spot-1", 9, "mesh", RoutingId.From("node"));

        Assert.Equal(
            "{\"actorId\":\"actor-1\",\"objectGeneration\":\"7\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}",
            JsonSerializer.Serialize(actor)
        );
        Assert.Equal(
            "{\"spotId\":\"spot-1\",\"objectGeneration\":\"9\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}",
            JsonSerializer.Serialize(spot)
        );
        Assert.Equal(
            actor,
            JsonSerializer.Deserialize<ActorRef>(
                "{\"actorId\":\"actor-1\",\"objectGeneration\":\"7\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
            )
        );
        Assert.Equal(
            spot,
            JsonSerializer.Deserialize<SpotRef>(
                "{\"spotId\":\"spot-1\",\"objectGeneration\":\"9\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
            )
        );
    }

    [Theory]
    [InlineData(
        "{\"actorId\":\"actor-1\",\"objectGeneration\":7,\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"actorId\":\"actor-1\",\"objectGeneration\":\"07\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"actorId\":\"actor-1\",\"objectGeneration\":\"7\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\",\"extra\":true}"
    )]
    [InlineData(
        "{\"actorId\":\"actor-1\",\"objectGeneration\":\"7\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\",\"actorId\":\"other\"}"
    )]
    public void Global_object_reference_json_rejects_noncontract_input(string json)
    {
        Assert.ThrowsAny<JsonException>(() => JsonSerializer.Deserialize<ActorRef>(json));
    }

    [Theory]
    [InlineData(
        "{\"actorId\":\"\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"actorId\":\"\\u0000\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"actorId\":\"actor-1\",\"objectGeneration\":\"9223372036854775808\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"actorId\":\"actor-1\",\"objectGeneration\":\"1\",\"meshName\":\"\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"actorId\":\"actor-1\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"\"}"
    )]
    public void Actor_reference_json_rejects_invalid_identity_values(string json)
    {
        Assert.ThrowsAny<JsonException>(() => JsonSerializer.Deserialize<ActorRef>(json));
    }

    [Theory]
    [InlineData(
        "{\"spotId\":\"\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"spotId\":\"\\u0000\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"spotId\":\"spot-1\",\"objectGeneration\":\"0\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"spotId\":\"spot-1\",\"objectGeneration\":\"9223372036854775808\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"spotId\":\"spot-1\",\"objectGeneration\":\"1\",\"meshName\":\"\",\"nodeRid\":\"6e6f6465\"}"
    )]
    [InlineData(
        "{\"spotId\":\"spot-1\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"\"}"
    )]
    public void Spot_reference_json_rejects_invalid_identity_values(string json)
    {
        Assert.ThrowsAny<JsonException>(() => JsonSerializer.Deserialize<SpotRef>(json));
    }

    [Fact]
    public void Global_object_reference_json_rejects_invalid_default_values_on_encode()
    {
        Assert.ThrowsAny<ArgumentException>(() => JsonSerializer.Serialize(default(ActorRef)));
        Assert.ThrowsAny<ArgumentException>(() => JsonSerializer.Serialize(default(SpotRef)));

        var oversizedSpotId = new string('s', 256);
        var json =
            "{\"spotId\":\""
            + oversizedSpotId
            + "\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}";
        Assert.ThrowsAny<JsonException>(() => JsonSerializer.Deserialize<SpotRef>(json));

        var actorJson =
            "{\"actorId\":\""
            + oversizedSpotId
            + "\",\"objectGeneration\":\"1\",\"meshName\":\"mesh\",\"nodeRid\":\"6e6f6465\"}";
        Assert.ThrowsAny<JsonException>(() => JsonSerializer.Deserialize<ActorRef>(actorJson));
    }

    [Fact]
    public void Shared_Golden_Fixture_Is_Enforced_By_The_Application_Decode_Path()
    {
        using var fixture = ReadFixture();

        foreach (var vector in fixture.RootElement.GetProperty("valid").EnumerateArray())
        {
            var payload = Encoding.UTF8.GetBytes(vector.GetProperty("jsonUtf8").GetString()!);
            using var message = Message.From(payload);
            var decoded = Assert.IsType<ProfileMessage>(
                ZLinkEnvelopeCodec.DecodeBody(
                    message,
                    typeof(ProfileMessage),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    null
                )
            );

            Assert.Equal(long.MinValue, decoded.Signed64);
            Assert.Equal(ulong.MaxValue, decoded.Unsigned64);
            Assert.Equal(ProfileState.Ready, decoded.State);
            Assert.Equal([1, 2], decoded.Bytes);
        }

        foreach (var vector in fixture.RootElement.GetProperty("invalid").EnumerateArray())
        {
            var payload = Encoding.UTF8.GetBytes(vector.GetProperty("jsonUtf8").GetString()!);
            using var message = Message.From(payload);
            Assert.ThrowsAny<JsonException>(() =>
                ZLinkEnvelopeCodec.DecodeBody(
                    message,
                    typeof(ProfileMessage),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    null
                )
            );
        }
    }

    [Fact]
    public void Encoder_Uses_Canonical_64_Bit_Strings_And_Exact_Enum_Names()
    {
        var encoded = ZLinkFrameworkJsonPayloadCodec.Serialize(
            new ProfileMessage
            {
                Signed64 = -1,
                Unsigned64 = 2,
                Int32 = 3,
                Ratio = 1.5,
                State = ProfileState.Closed,
                Bytes = [1, 2],
                Nullable = null,
                Labels = new Dictionary<string, int> { ["a"] = 1 },
            }
        );

        Assert.Contains("\"signed64\":\"-1\"", Encoding.UTF8.GetString(encoded));
        Assert.Contains("\"unsigned64\":\"2\"", Encoding.UTF8.GetString(encoded));
        Assert.Contains("\"state\":\"Closed\"", Encoding.UTF8.GetString(encoded));
    }

    [Theory]
    [InlineData("{\"state\":1}")]
    [InlineData("{\"state\":\"1\"}")]
    public void Decoder_Rejects_Numeric_Enum_Representations(string json)
    {
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<ProfileEnumMessage>(
                Encoding.UTF8.GetBytes(json)
            )
        );
    }

    [Theory]
    [InlineData("{\"signed64\":\"01\"}")]
    [InlineData("{\"signed64\":\"+1\"}")]
    [InlineData("{\"unsigned64\":\"01\"}")]
    [InlineData("{\"int32\":\"1\"}")]
    [InlineData("{\"labels\":{\"a\":1,\"a\":2}}")]
    public void Decoder_Rejects_Noncanonical_And_Nested_Duplicate_Input(string json)
    {
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<ProfileMessage>(Encoding.UTF8.GetBytes(json))
        );
    }

    [Fact]
    public void Decoder_Rejects_Utf8_Bom_Before_Deserialization()
    {
        var json = Encoding.UTF8.GetBytes("{}");
        var payload = new byte[json.Length + 3];
        new byte[] { 0xef, 0xbb, 0xbf }.CopyTo(payload, 0);
        json.CopyTo(payload, 3);

        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<ProfileMessage>(payload)
        );
    }

    [Fact]
    public void Decoder_Rejects_Null_For_A_Nonnullable_Property()
    {
        var json = """
            {"signed64":"0","unsigned64":"0","int32":0,"ratio":0,"state":"Ready","bytes":null,"nullable":null,"labels":{}}
            """;

        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<ProfileMessage>(Encoding.UTF8.GetBytes(json))
        );
    }

    [Fact]
    public void Application_Dto_Required_Presence_Matches_Shared_Vectors()
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/framework-json-required-presence.txt"
        );

        foreach (var line in File.ReadLines(path))
        {
            var parts = line.Split('\t', 2);
            var expectedValid = parts[0] == "valid";
            var payload = Encoding.UTF8.GetBytes(parts[1]);
            if (!expectedValid)
            {
                Assert.ThrowsAny<JsonException>(() =>
                    ZLinkFrameworkJsonPayloadCodec.Deserialize<RequiredPresenceMessage>(payload)
                );
                Assert.ThrowsAny<JsonException>(() =>
                    ZLinkFrameworkJsonPayloadCodec.Deserialize<ReadOnlyRequiredPresenceMessage>(
                        payload
                    )
                );
                continue;
            }

            var decoded = Assert.IsType<RequiredPresenceMessage>(
                ZLinkFrameworkJsonPayloadCodec.Deserialize<RequiredPresenceMessage>(payload)
            );
            Assert.Equal(
                parts[1].Contains("\"attempts\"", StringComparison.Ordinal) ? 12 : 5,
                decoded.Attempts
            );
            var readOnlyDecoded = Assert.IsType<ReadOnlyRequiredPresenceMessage>(
                ZLinkFrameworkJsonPayloadCodec.Deserialize<ReadOnlyRequiredPresenceMessage>(payload)
            );
            Assert.Equal(decoded.Attempts, readOnlyDecoded.Attempts);
            Assert.Null(readOnlyDecoded.AccessToken);
        }
    }

    [Fact]
    public void Codec_Rejects_Implicit_Language_Specific_Types()
    {
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Serialize(new UnsupportedMessage { Id = Guid.Empty })
        );
    }

    private static JsonDocument ReadFixture()
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath("golden/framework-json-v1.json");
        return JsonDocument.Parse(File.ReadAllText(path));
    }

    private enum ProfileState
    {
        Ready,
        Closed,
    }

    private sealed class ProfileEnumMessage
    {
        [JsonRequired]
        public ProfileState State { get; init; }
    }

    private sealed class ProfileMessage
    {
        [JsonRequired]
        public long Signed64 { get; init; }

        [JsonRequired]
        public ulong Unsigned64 { get; init; }

        [JsonRequired]
        public int Int32 { get; init; }

        [JsonRequired]
        public double Ratio { get; init; }

        [JsonRequired]
        public ProfileState State { get; init; }

        [JsonRequired]
        public byte[] Bytes { get; init; } = [];

        [JsonRequired]
        public string? Nullable { get; init; }

        [JsonRequired]
        public Dictionary<string, int> Labels { get; init; } = [];
    }

    [Fact]
    public void Encoder_rejects_null_for_a_non_nullable_reference_and_writes_declared_null()
    {
        var text = Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Serialize(new NullOnEncode { Label = null! })
        );
        Assert.Contains("Property 'label' does not allow null.", text.Message);
        var child = Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Serialize(new NullOnEncode { Child = null! })
        );
        Assert.Contains("Property 'child' does not allow null.", child.Message);
        Assert.Equal(
            "{\"label\":\"x\",\"child\":{\"label\":\"y\"},\"note\":null}",
            Encoding.UTF8.GetString(ZLinkFrameworkJsonPayloadCodec.Serialize(new NullOnEncode()))
        );
    }

    private sealed class NullOnEncode
    {
        public string Label { get; set; } = "x";
        public EncodeChild Child { get; set; } = new();
        public string? Note { get; set; }
    }

    private sealed class EncodeChild
    {
        public string Label { get; set; } = "y";
    }

    [Fact]
    public void Decoder_rejects_null_for_a_readonly_constructor_argument()
    {
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<ReadOnlyBytes>(
                Encoding.UTF8.GetBytes("{\"body\":null}")
            )
        );
    }

    [Fact]
    public void Constructor_nullability_is_independent_of_default_presence()
    {
        Assert.Equal(
            new DefaultedNullability(),
            ZLinkFrameworkJsonPayloadCodec.Deserialize<DefaultedNullability>(
                Encoding.UTF8.GetBytes("{\"body\":null}")
            )
        );
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<DefaultedNullability>(
                Encoding.UTF8.GetBytes("{\"label\":null}")
            )
        );
    }

    [Fact]
    public void Decoder_preserves_declared_input_nullability_metadata()
    {
        var payload = Encoding.UTF8.GetBytes("{\"body\":null}");
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<SetterDisallowsNull>(payload)
        );
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<ConstructorInput>(payload)
        );
        Assert.Null(ZLinkFrameworkJsonPayloadCodec.Deserialize<SetterAllowsNull>(payload)!.Body);
    }

    [Fact]
    public void Decoder_preserves_the_deserialization_callback_after_null_validation()
    {
        Assert.Equal(
            "ok!",
            ZLinkFrameworkJsonPayloadCodec
                .Deserialize<DeserializedCallback>(Encoding.UTF8.GetBytes("{\"label\":\"ok\"}"))!
                .Label
        );
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<DeserializedCallback>(
                Encoding.UTF8.GetBytes("{\"label\":null}")
            )
        );
    }

    private sealed class DeserializedCallback : IJsonOnDeserialized
    {
        public string Label { get; set; } = "";

        void IJsonOnDeserialized.OnDeserialized() => Label += "!";
    }

    [Fact]
    public void Decoder_rejects_null_before_constructor_normalization()
    {
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<NormalizingConstructor>(
                Encoding.UTF8.GetBytes("{\"body\":null}")
            )
        );
    }

    [Fact]
    public void Decoder_rejects_null_before_setter_normalization()
    {
        Assert.ThrowsAny<JsonException>(() =>
            ZLinkFrameworkJsonPayloadCodec.Deserialize<NormalizingSetter>(
                Encoding.UTF8.GetBytes("{\"body\":null}")
            )
        );
    }

    private sealed class NormalizingConstructor(byte[] body)
    {
        public byte[] Body { get; } = body ?? [];
    }

    private sealed class NormalizingSetter
    {
        private byte[] _body = [];
        public byte[] Body
        {
            get => _body;
            set => _body = value ?? [];
        }
    }

    private sealed class SetterDisallowsNull
    {
        [System.Diagnostics.CodeAnalysis.DisallowNull]
        public byte[]? Body { get; init; } = [];
    }

    private sealed class SetterAllowsNull
    {
        [System.Diagnostics.CodeAnalysis.AllowNull]
        public byte[] Body { get; init; } = [];
    }

    private sealed class ConstructorInput(byte[] body)
    {
        public byte[]? Body { get; } = body;
    }

    private sealed class ReadOnlyBytes(byte[] body)
    {
        public byte[] Body { get; } = body;
    }

    private sealed record DefaultedNullability(string Label = "default", byte[]? Body = null);

    private sealed class UnsupportedMessage
    {
        public Guid Id { get; init; }
    }

    public sealed record RequiredPresenceMessage(
        string Code,
        string? AccessToken,
        int AccountId,
        int Attempts = 5
    );

    private sealed class ReadOnlyRequiredPresenceMessage(
        string code,
        string? accessToken,
        int accountId,
        int attempts = 5
    )
    {
        public string Code { get; } = code;
        public string? AccessToken { get; } = accessToken;
        public int AccountId { get; } = accountId;
        public int Attempts { get; } = attempts;
    }
}

public sealed class JsonCollectionValidationTests
{
    [Theory]
    [InlineData(16)]
    [InlineData(1527)]
    public void Known_names_in_readonly_list_elements_do_not_allocate(int count)
    {
        var items = string.Join(
            ',',
            Enumerable.Repeat("{\"count\":1,\"id\":\"item\",\"slot\":0}", count)
        );
        var payload = Encoding.UTF8.GetBytes("{\"items\":[" + items + "]}");
        var type = ZLinkJsonSerializerOptions.FrameworkPayload.GetTypeInfo(typeof(ItemList));

        Assert.Equal(
            count,
            ZLinkFrameworkJsonPayloadCodec.Deserialize<ItemList>(payload)!.Items.Count
        );
        Assert.Equal(0, MeasureValidation(payload, type));
    }

    [Theory]
    [InlineData(typeof(Item[]), "[{\"id\":\"a\"},{\"id\":\"b\"}]")]
    [InlineData(typeof(List<Item[]>), "[[{\"\\u0069d\":\"a\"}],[{\"id\":\"b\"}]]")]
    [InlineData(typeof(ReadOnlyMemory<Item>), "[{\"id\":\"a\"}]")]
    public void Known_names_in_root_and_nested_arrays_do_not_allocate(Type contract, string json)
    {
        var payload = Encoding.UTF8.GetBytes(json);
        var type = ZLinkJsonSerializerOptions.FrameworkPayload.GetTypeInfo(contract);

        Assert.Equal(0, MeasureValidation(payload, type));
    }

    [Theory]
    [InlineData(
        "\"extra\":1,\"\\u0065xtra\":2,\"count\":1e999",
        "Duplicate JSON property 'extra'."
    )]
    [InlineData(
        "\"count\":1e999,\"extra\":1,\"\\u0065xtra\":2",
        "framework-json-v1 only accepts finite JSON numbers."
    )]
    [InlineData("\"id\":\"a\",\"\\u0069d\":\"b\"", "Duplicate JSON property 'id'.")]
    public void Reports_the_first_violation_in_an_array_element(string fields, string message)
    {
        var payload = Encoding.UTF8.GetBytes("{\"items\":[{" + fields + "}]}");
        var type = ZLinkJsonSerializerOptions.FrameworkPayload.GetTypeInfo(typeof(ItemList));

        var error = Assert.Throws<JsonException>(() =>
            ZLinkFrameworkJsonDocument.ValidateDocument(payload, type)
        );

        Assert.Equal("framework-json-v1 payload is malformed.", error.Message);
        Assert.Equal(message, Assert.IsType<JsonException>(error.InnerException).Message);
    }

    [Theory]
    [InlineData(64, "p63")]
    [InlineData(65, "p64")]
    public void Wide_element_contracts_preserve_duplicate_detection(int propertyCount, string last)
    {
        var resolver = new DefaultJsonTypeInfoResolver();
        resolver.Modifiers.Add(type =>
        {
            if (type.Type != typeof(WideItem))
                return;
            for (var index = 0; index < propertyCount; index++)
                type.Properties.Add(type.CreateJsonPropertyInfo(typeof(int), $"p{index:00}"));
        });
        var options = new JsonSerializerOptions { TypeInfoResolver = resolver };
        options.MakeReadOnly();
        var type = options.GetTypeInfo(typeof(WideItem[]));
        var valid = Encoding.UTF8.GetBytes($$"""[{"p00":0,"{{last}}":1},{"{{last}}":2}]""");
        var duplicate = Encoding.UTF8.GetBytes($$"""[{"p00":0,"{{last}}":1,"{{last}}":2}]""");

        var allocated = MeasureValidation(valid, type);
        if (propertyCount == 64)
            Assert.Equal(0, allocated);
        else
            Assert.True(allocated > 0);
        var error = Assert.Throws<JsonException>(() =>
            ZLinkFrameworkJsonDocument.ValidateDocument(duplicate, type)
        );
        Assert.Equal(
            $"Duplicate JSON property '{last}'.",
            Assert.IsType<JsonException>(error.InnerException).Message
        );
    }

    [Fact]
    public void Nonnull_wrapper_keeps_a_user_collection_converter_opaque()
    {
        var type = ZLinkJsonSerializerOptions.FrameworkPayload.GetTypeInfo(
            typeof(ConvertedItemList)
        );
        var valid = """{"items":[{"id":"a"}]}"""u8.ToArray();
        var duplicate = """{"items":[{"id":"a","\u0069d":"b"}]}"""u8.ToArray();

        Assert.Empty(ZLinkFrameworkJsonPayloadCodec.Deserialize<ConvertedItemList>(valid)!.Items);
        Assert.True(MeasureValidation(valid, type) > 0);
        var error = Assert.Throws<JsonException>(() =>
            ZLinkFrameworkJsonDocument.ValidateDocument(duplicate, type)
        );
        Assert.Equal(
            "Duplicate JSON property 'id'.",
            Assert.IsType<JsonException>(error.InnerException).Message
        );
    }

    private static long MeasureValidation(byte[] payload, JsonTypeInfo type)
    {
        ZLinkFrameworkJsonDocument.ValidateDocument(payload, type);
        var before = GC.GetAllocatedBytesForCurrentThread();
        ZLinkFrameworkJsonDocument.ValidateDocument(payload, type);
        return GC.GetAllocatedBytesForCurrentThread() - before;
    }

    private sealed record Item(int Count = 0, string Id = "", int Slot = 0);

    private sealed record ItemList(IReadOnlyList<Item> Items);

    private sealed class WideItem { }

    private sealed record ConvertedItemList(
        [property: JsonConverter(typeof(ItemListConverter))] IReadOnlyList<Item> Items
    );

    private sealed class ItemListConverter : JsonConverter<IReadOnlyList<Item>>
    {
        public override IReadOnlyList<Item> Read(
            ref Utf8JsonReader reader,
            Type typeToConvert,
            JsonSerializerOptions options
        )
        {
            reader.Skip();
            return [];
        }

        public override void Write(
            Utf8JsonWriter writer,
            IReadOnlyList<Item> value,
            JsonSerializerOptions options
        ) => throw new NotSupportedException();
    }
}
