using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class WireFixturesTests
{
    private static JsonDocument ReadFixtures() =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "fixtures.json")));

    internal static string Payload(string name)
    {
        using var doc = ReadFixtures();
        return doc.RootElement.EnumerateArray().Single(row => row.GetProperty("name").GetString() == name)
            .GetProperty("payload").GetString()!;
    }

    public static IEnumerable<object?[]> Fixtures()
    {
        using var doc = ReadFixtures();
        foreach (var fixture in doc.RootElement.EnumerateArray())
        {
            var name = fixture.GetProperty("name").GetString()!;
            var packet = fixture.GetProperty("packet").GetString()!;
            // The configured input handler checks the codec in ProtobufHandlerDropsInvalidInputAndAppliesTheNextInput.
            // The Framework resolves packet names before decoding, and the server never receives Pong.
            // The server only sends snapshots: the state/delta exclusivity and snapshot_us range rules are enforced
            // by protocol/validate.py, not by the server's DTOs.
            if (name is "name-mismatch" or "zero-tick-interval" or "snapshot-delta-missing-base-tick"
                or "snapshot-state-and-delta" or "snapshot-without-state-or-delta" or "snapshot-us-zero"
                or "input-unknown-codec" or "input-uppercase-codec")
                continue;
            yield return [name, packet, fixture.GetProperty("payload").GetString()!, fixture.GetProperty("valid").GetBoolean(),
                fixture.TryGetProperty("canonical_payload", out var canonical) ? canonical.GetString() : null];
        }
    }

    [Theory]
    [MemberData(nameof(Fixtures))]
    public void UsesFrameworkJsonV1(string name, string packet, string json, bool valid, string? canonical)
    {
        if (!valid)
        {
            Assert.Throws<JsonException>(() => RoundTrip(packet, json));
            return;
        }

        var expected = JsonNode.Parse(canonical ?? json)!.AsObject();
        if (name == "ping")
            expected.Remove("future_field");
        var actual = JsonNode.Parse(RoundTrip(packet, json).Payload.Span);
        Assert.True(JsonNode.DeepEquals(expected, actual), $"Expected {expected}, received {actual}.");
    }

    private static ZlinkStreamEncodedPayload RoundTrip(string packet, string json)
    {
        using var document = JsonDocument.Parse(json);
        var fields = document.RootElement;
        var binary = fields.TryGetProperty("payload_codec", out var codec) && codec.ValueKind != JsonValueKind.Null;
        var delta = fields.TryGetProperty("delta", out _);
        var payload = new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Json, Encoding.UTF8.GetBytes(json));
        return packet switch
        {
            "NetworkSyncInputV1" when binary => RoundTripBinaryInput(payload),
            "NetworkSyncInputV1" => RoundTrip<NetworkSyncInputV1<JsonElement, JsonElement>>(payload),
            "NetworkSyncPingV1" => RoundTrip<NetworkSyncPingV1>(payload),
            "NetworkSyncSnapshotV1" when delta && binary => RoundTrip<NetworkSyncDeltaSnapshotV1<byte[]>>(payload),
            "NetworkSyncSnapshotV1" when delta => RoundTrip<NetworkSyncDeltaSnapshotV1<JsonElement>>(payload),
            "NetworkSyncSnapshotV1" when binary => RoundTrip<NetworkSyncSnapshotV1<byte[]>>(payload),
            "NetworkSyncSnapshotV1" => RoundTrip<NetworkSyncSnapshotV1<JsonElement>>(payload),
            "NetworkSyncPongV1" => RoundTrip<NetworkSyncPongV1>(payload),
            _ => throw new InvalidDataException($"Unknown fixture packet {packet}."),
        };
    }

    private static ZlinkStreamEncodedPayload RoundTripBinaryInput(ZlinkStreamEncodedPayload payload)
    {
        var input = payload.FromJson<NetworkSyncInputV1<JsonElement, JsonElement>>();
        NetworkSyncBinaryCodec.ReadBytes(input.Input);
        foreach (var action in input.Actions!)
            NetworkSyncBinaryCodec.ReadBytes(action.Payload);
        return input.ToJson();
    }

    private static ZlinkStreamEncodedPayload RoundTrip<T>(ZlinkStreamEncodedPayload payload) =>
        payload.FromJson<T>().ToJson();
}
