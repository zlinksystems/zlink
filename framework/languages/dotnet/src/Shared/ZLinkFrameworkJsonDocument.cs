using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

#if ZLINK_FRAMEWORK
namespace Zlink.Framework.Runtime.Messaging;

#else
namespace Systems.Zlink.Stream.Connector.Internal;

#endif

internal static partial class ZLinkFrameworkJsonDocument
{
    private const int MaxIndexedProperties = 64;
    private static readonly Contract EmptyContract = new([], null);
    private static readonly ConditionalWeakTable<JsonTypeInfo, Contract> Contracts = new();

    private sealed record Property(byte[] Name, JsonPropertyInfo Metadata);

    private sealed record Contract(Property[] Properties, JsonTypeInfo? Element)
    {
#if ZLINK_FRAMEWORK
        internal ScalarObjectReader? ScalarReader { get; init; }
#endif
    }

    private static Contract CreateObjectContract(JsonTypeInfo type)
    {
        var properties = type
            .Properties.Select(static property => new Property(
                Encoding.UTF8.GetBytes(property.Name),
                property
            ))
            .ToArray();
#if ZLINK_FRAMEWORK
        return new Contract(properties, null)
        {
            ScalarReader = ScalarObjectReader.Create(type, properties),
        };
#else
        return new Contract(properties, null);
#endif
    }

    private static Contract GetContract(JsonTypeInfo? typeInfo, JsonTypeInfoKind kind) =>
        typeInfo?.Kind == kind
            ? Contracts.GetValue(
                typeInfo,
                static type =>
                    type.Kind switch
                    {
                        JsonTypeInfoKind.Object
                            when type.Properties.Count is > 0 and <= MaxIndexedProperties =>
                            CreateObjectContract(type),
                        JsonTypeInfoKind.Enumerable when GetElementType(type.Type) is { } element =>
                            new Contract([], type.Options.GetTypeInfo(element)),
                        _ => EmptyContract,
                    }
            )
            : EmptyContract;

    // STJ 8 exposes the collection kind but not its element type. Infer it only
    // from an unambiguous CLR collection shape after checking the STJ kind.
    private static Type? GetElementType(Type collection)
    {
        if (collection.IsArray)
            return collection.GetElementType();
        if (collection.IsGenericType)
        {
            var definition = collection.GetGenericTypeDefinition();
            if (
                definition == typeof(IEnumerable<>)
                || definition == typeof(IAsyncEnumerable<>)
                || definition == typeof(Memory<>)
                || definition == typeof(ReadOnlyMemory<>)
            )
                return collection.GetGenericArguments()[0];
        }

        Type? element = null;
        foreach (var implemented in collection.GetInterfaces())
        {
            if (!implemented.IsGenericType)
                continue;
            var definition = implemented.GetGenericTypeDefinition();
            if (definition != typeof(IEnumerable<>) && definition != typeof(IAsyncEnumerable<>))
                continue;
            var candidate = implemented.GetGenericArguments()[0];
            if (element is not null && element != candidate)
                return null;
            element = candidate;
        }
        return element;
    }

    internal static void ValidateDocument(ReadOnlySpan<byte> payload, JsonTypeInfo? typeInfo = null)
    {
        if (payload.Length >= 3 && payload[0] == 0xef && payload[1] == 0xbb && payload[2] == 0xbf)
            throw new JsonException("framework-json-v1 does not allow a UTF-8 BOM.");

        try
        {
            var reader = new Utf8JsonReader(payload);
            ValidateTokens(ref reader, typeInfo, documentRoot: true);
        }
        catch (JsonException error)
        {
            throw new JsonException("framework-json-v1 payload is malformed.", error);
        }
    }

    private static void ValidateTokens(
        ref Utf8JsonReader reader,
        JsonTypeInfo? typeInfo,
        bool documentRoot = false
    )
    {
        var properties =
            reader.TokenType == JsonTokenType.StartObject
                ? GetContract(typeInfo, JsonTypeInfoKind.Object).Properties
                : [];
        var element =
            reader.TokenType == JsonTokenType.StartArray
                ? GetContract(typeInfo, JsonTypeInfoKind.Enumerable).Element
                : null;
        var names = new ObjectNames(properties);
        JsonPropertyInfo? property = null;
        while (reader.Read())
        {
            switch (reader.TokenType)
            {
                case JsonTokenType.StartObject:
                case JsonTokenType.StartArray:
                    var child = documentRoot ? typeInfo : element;
                    if (
                        property is not null
                        && typeInfo is not null
                        && (property.Get is not null || property.Set is not null)
                        && ZLinkJsonSerializerOptions.UsesTypeConverter(property)
                    )
                        child = typeInfo.Options.GetTypeInfo(property.PropertyType);
                    ValidateTokens(ref reader, child);
                    property = null;
                    break;
                case JsonTokenType.PropertyName:
                    var index = names.Add(ref reader);
                    property = index >= 0 ? properties[index].Metadata : null;
                    break;
                case JsonTokenType.EndObject:
                case JsonTokenType.EndArray:
                    return;
                case JsonTokenType.Number:
                    ValidateNumber(ref reader);
                    property = null;
                    break;
                default:
                    property = null;
                    break;
            }
        }
    }

    private static void ValidateNumber(ref Utf8JsonReader reader)
    {
        if (!reader.TryGetDouble(out var number) || double.IsInfinity(number))
            throw new JsonException("framework-json-v1 only accepts finite JSON numbers.");
    }

    private struct ObjectNames(Property[] properties)
    {
        private int _next;
        private HashSet<string>? _other;
        internal ulong Seen { get; private set; }

        internal int Add(ref Utf8JsonReader reader)
        {
            var index = FindProperty(ref reader);
            if (index >= 0)
            {
                var bit = 1UL << index;
                if ((Seen & bit) != 0)
                    throw new JsonException($"Duplicate JSON property '{reader.GetString()}'.");
                Seen |= bit;
                _next = index + 1;
                return index;
            }

            _other ??= new HashSet<string>(StringComparer.Ordinal);
            var name = reader.GetString() ?? throw new JsonException("JSON property name is null.");
            if (!_other.Add(name))
                throw new JsonException($"Duplicate JSON property '{name}'.");
            return -1;
        }

        private int FindProperty(ref Utf8JsonReader reader)
        {
            if (
                (uint)_next < (uint)properties.Length
                && PropertyMatches(ref reader, properties[_next].Name)
            )
                return _next;
            for (var index = 0; index < properties.Length; index++)
                if (index != _next && PropertyMatches(ref reader, properties[index].Name))
                    return index;
            return -1;
        }
    }

    private static bool PropertyMatches(ref Utf8JsonReader reader, byte[] name) =>
        reader.ValueIsEscaped ? reader.ValueTextEquals(name) : reader.ValueSpan.SequenceEqual(name);

#if ZLINK_FRAMEWORK
    internal static string? PropertyPathAt(ReadOnlySpan<byte> payload, long tokenOffset)
    {
        var containers = new List<(bool Array, int Index, string? Property)>();
        var reader = new Utf8JsonReader(payload);
        while (reader.Read() && reader.TokenStartIndex <= tokenOffset)
        {
            switch (reader.TokenType)
            {
                case JsonTokenType.PropertyName:
                    containers[^1] = (false, -1, reader.GetString());
                    continue;
                case JsonTokenType.EndArray:
                case JsonTokenType.EndObject:
                    containers.RemoveAt(containers.Count - 1);
                    continue;
            }

            if (containers.Count != 0 && containers[^1] is (true, var index, _))
                containers[^1] = (true, index + 1, null);
            if (reader.TokenStartIndex == tokenOffset)
            {
                var path = new StringBuilder("$");
                foreach (var container in containers)
                {
                    if (container.Array)
                        path.Append('[').Append(container.Index).Append(']');
                    else if (container.Property is { } name)
                        path.Append('.').Append(name);
                }
                return path.ToString();
            }

            if (reader.TokenType is JsonTokenType.StartArray or JsonTokenType.StartObject)
                containers.Add((reader.TokenType == JsonTokenType.StartArray, -1, null));
        }
        return null;
    }
#endif
}
