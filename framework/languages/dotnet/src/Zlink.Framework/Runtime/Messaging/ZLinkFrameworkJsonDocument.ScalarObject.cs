using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Zlink.Framework.Runtime.Messaging;

internal static partial class ZLinkFrameworkJsonDocument
{
    internal static bool TryReadScalarObject(
        ReadOnlySpan<byte> payload,
        JsonTypeInfo type,
        out object? value
    )
    {
        value = null;
        var contract = GetContract(type, JsonTypeInfoKind.Object);
        return contract.ScalarReader is { } reader && reader.TryRead(payload, type, out value);
    }

    private delegate object? ReadScalar(ref Utf8JsonReader reader);

    [InlineArray(MaxIndexedProperties)]
    private struct ScalarValues
    {
        private object? _first;
    }

    // STJ still handles contracts that require its object, collection, or user converter pipeline.
    private sealed class ScalarObjectReader(
        Property[] properties,
        ReadScalar[] readers,
        ulong required
    )
    {
        internal static ScalarObjectReader? Create(JsonTypeInfo type, Property[] properties)
        {
            if (
                type.Options != ZLinkJsonSerializerOptions.FrameworkPayload
                || type.CreateObject is null
                || type.PolymorphismOptions is not null
                || type.UnmappedMemberHandling is JsonUnmappedMemberHandling.Disallow
                || type.NumberHandling is not (null or JsonNumberHandling.Strict)
                || type.OnDeserializing is not null
                || type.OnDeserialized is not null
                || type.PreferredPropertyObjectCreationHandling
                    is JsonObjectCreationHandling.Populate
            )
                return null;

            var readers = new ReadScalar[properties.Length];
            ulong required = 0;
            for (var index = 0; index < properties.Length; index++)
            {
                var property = properties[index].Metadata;
                if (
                    property.Set is null
                    || property.AttributeProvider is not PropertyInfo member
                    || member.SetMethod?.IsDefined(typeof(CompilerGeneratedAttribute), false)
                        != true
                    || property.IsExtensionData
                    || property.ObjectCreationHandling is JsonObjectCreationHandling.Populate
                    || property.NumberHandling is not (null or JsonNumberHandling.Strict)
                    || !ZLinkJsonSerializerOptions.UsesTypeConverter(property)
                    || CreateReader(property, type.Options) is not { } reader
                )
                    return null;
                readers[index] = reader;
                if (property.IsRequired)
                    required |= 1UL << index;
            }

            return new ScalarObjectReader(properties, readers, required);
        }

        private static ReadScalar? CreateReader(
            JsonPropertyInfo property,
            JsonSerializerOptions options
        )
        {
            var type = property.PropertyType;
            var converter = property.CustomConverter ?? options.GetConverter(type);
            return converter switch
            {
                JsonConverter<string> value => ReadWith(value, options),
                JsonConverter<byte[]> value => ReadWith(value, options),
                JsonConverter<bool> value => ReadWith(value, options),
                JsonConverter<int> value => ReadWith(value, options),
                JsonConverter<uint> value => ReadWith(value, options),
                JsonConverter<long> value => ReadWith(value, options),
                JsonConverter<ulong> value => ReadWith(value, options),
                JsonConverter<float> value => ReadWith(value, options),
                JsonConverter<double> value => ReadWith(value, options),
                _ => null,
            };
        }

        private static ReadScalar ReadWith<T>(
            JsonConverter<T> converter,
            JsonSerializerOptions options
        ) =>
            (ref Utf8JsonReader reader) =>
                reader.TokenType == JsonTokenType.Null
                && !typeof(T).IsValueType
                && !converter.HandleNull
                    ? null
                    : converter.Read(ref reader, typeof(T), options);

        internal bool TryRead(ReadOnlySpan<byte> payload, JsonTypeInfo type, out object? value)
        {
            value = null;
            var reader = new Utf8JsonReader(payload);
            ScalarValues values = default;
            Span<byte> order = stackalloc byte[properties.Length];
            var count = 0;
            try
            {
                if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
                    return false;

                var names = new ObjectNames(properties);
                while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
                {
                    var index = names.Add(ref reader);
                    reader.Read();
                    switch (reader.TokenType)
                    {
                        case JsonTokenType.StartObject:
                        case JsonTokenType.StartArray:
                            if (index >= 0)
                                return false;
                            ValidateTokens(ref reader, null);
                            break;
                        case JsonTokenType.Number:
                            ValidateNumber(ref reader);
                            break;
                    }

                    if (index < 0)
                        continue;
                    values[count] = readers[index](ref reader);
                    order[count++] = (byte)index;
                }

                if (reader.Read() || (names.Seen & required) != required)
                    return false;
            }
            catch (Exception error)
                when (error is JsonException or InvalidOperationException or FormatException)
            {
                // The general decoder retains STJ's error details and document error precedence.
                return false;
            }

            // Defer constructing the DTO until the complete document has passed validation.
            value = type.CreateObject!();
            for (var index = 0; index < count; index++)
                properties[order[index]].Metadata.Set!(value, values[index]);
            return true;
        }
    }
}
