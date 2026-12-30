using System.Text.Json;
using MessagePack;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Codecs.MessagePack;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class MessagePackPayloadContractTests
{
    [MessagePackObject]
    public sealed record Values(
        [property: Key("str")] string Text,
        [property: Key("bin")] byte[] Binary,
        [property: Key("i64min")] long Min,
        [property: Key("i64max")] long Max,
        [property: Key("safeEdge")] long Edge,
        [property: Key("safeOutside")] long Outside,
        [property: Key("negativeSafeEdge")] long NegativeEdge,
        [property: Key("negativeSafeOutside")] long NegativeOutside,
        [property: Key("fraction")] double Fraction,
        [property: Key("enum")] string State,
        [property: Key("nil")] string? Nil,
        [property: Key("array")] int[] Items,
        [property: Key("map")] Dictionary<string, int> Map,
        [property: Key("date")] string Date,
        [property: Key("decimal")] string Amount,
        [property: Key("uuid")] string Id
    );

    [Fact]
    public void SharedPayload()
    {
        using var fixture = Fixture("typed-msgpack-payloads.json");
        var vector = fixture.RootElement.GetProperty("vectors").GetProperty("all-types");
        var value = RoundTrip<Values>(vector);
        Assert.Equal("hello", value.Text);
        Assert.Equal(new byte[] { 0, 255, 127 }, value.Binary);
        Assert.Equal(long.MinValue, value.Min);
        Assert.Equal(long.MaxValue, value.Max);
        Assert.Equal(9007199254740991L, value.Edge);
        Assert.Equal(9007199254740992L, value.Outside);
        Assert.Equal(-value.Edge, value.NegativeEdge);
        Assert.Equal(-value.Outside, value.NegativeOutside);
        Assert.Equal(1.5, value.Fraction);
        Assert.Equal("READY", value.State);
        Assert.Null(value.Nil);
        Assert.Equal(new[] { 1, 2 }, value.Items);
        Assert.Equal(1, value.Map["x"]);
        Assert.Equal("2026-12-28", value.Date);
        Assert.Equal("12.340", value.Amount);
        Assert.Equal("123e4567-e89b-12d3-a456-426614174000", value.Id);
    }

    [Fact]
    public void SharedBoundaries()
    {
        using var fixture = Fixture("typed-msgpack-boundaries.json");
        var integers = fixture.RootElement.GetProperty("integers");
        Assert.Equal(
            integers.GetProperty("expected").Deserialize<long[]>(),
            RoundTrip<long[]>(integers)
        );
        var flags = RoundTrip<Dictionary<string, Dictionary<string, bool>>>(
            fixture.RootElement.GetProperty("flags")
        );
        Assert.True(flags["가"]["ok"]);
        Assert.False(flags["가"]["no"]);
    }

    private static T RoundTrip<T>(JsonElement vector)
    {
        var bytes = Convert.FromHexString(vector.GetProperty("hex").GetString()!);
        var codec = ZLinkMessagePackCodec.Default;
        var value = codec.Decode<T>(
            new ZlinkStreamEncodedPayload(ZlinkStreamCodec.MessagePack, bytes)
        );
        Assert.Equal(bytes, codec.Encode(value).Payload.ToArray());
        return value;
    }

    private static JsonDocument Fixture(string name)
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        var path = Path.Combine("framework", "test", "fixtures", name);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, path)))
            directory = directory.Parent;
        Assert.NotNull(directory);
        return JsonDocument.Parse(File.ReadAllText(Path.Combine(directory.FullName, path)));
    }
}
