// SPDX-License-Identifier: LicenseRef-Zlink
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

namespace Zlink.NetworkSync.Tests;

public sealed class WireTests
{
    public static IEnumerable<object?[]> Fixtures()
    {
        using var document = JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "fixtures.json")));
        foreach (var row in document.RootElement.EnumerateArray())
        {
            // The connector sends View values; strict rejection of server input is covered by the server fixture test.
            if (row.GetProperty("name").GetString() == "numeric-fraction-q16")
                continue;
            yield return new object?[]
            {
                row.GetProperty("name").GetString()!,
                row.GetProperty("packet").GetString()!,
                row.GetProperty("payload").GetString()!,
                row.GetProperty("valid").GetBoolean(),
                row.TryGetProperty("canonical_payload", out var canonical) ? canonical.GetString() : null,
            };
        }
    }

    [Theory]
    [MemberData(nameof(Fixtures))]
    public void UsesConnectorJsonProfile(string name, string packet, string json, bool valid, string? canonical)
    {
        if (!valid)
        {
            Assert.ThrowsAny<JsonException>(() => RoundTrip(packet, json));
            return;
        }

        var expected = JsonNode.Parse(canonical ?? json)!;
        if (name == "ping")
            expected.AsObject().Remove("future_field");

        var actual = JsonNode.Parse(RoundTrip(packet, json).Payload.Span)!;
        Assert.True(JsonNode.DeepEquals(expected, actual), $"Fixture {name} produced {actual}");
    }

    private static ZlinkStreamEncodedPayload RoundTrip(string packet, string json)
    {
        using var document = JsonDocument.Parse(json);
        var binary = document.RootElement.TryGetProperty("payload_codec", out var codec) && codec.ValueKind != JsonValueKind.Null;
        if (binary && (codec.ValueKind != JsonValueKind.String ||
            NetworkSyncBinaryCodec.CodecForContentType(codec.GetString()) is null))
            throw new JsonException("Unknown payload_codec.");
        var payload = new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Json, Encoding.UTF8.GetBytes(json));
        return packet switch
        {
            NetworkSyncPackets.Input when binary =>
                RoundTripBinaryInput(payload),
            NetworkSyncPackets.Input => payload.FromJson<NetworkSyncInputV1<JsonElement, JsonElement>>().ToJson(),
            NetworkSyncPackets.Ping => payload.FromJson<NetworkSyncPingV1>().ToJson(),
            NetworkSyncPackets.Snapshot when binary => RoundTripBinarySnapshot(payload),
            NetworkSyncPackets.Snapshot => payload.FromJson<NetworkSyncSnapshotV1<JsonElement>>().ToJson(),
            NetworkSyncPackets.Pong => payload.FromJson<NetworkSyncPongV1>().ToJson(),
            _ => throw new JsonException($"Unknown network sync packet {packet}."),
        };
    }

    private static ZlinkStreamEncodedPayload RoundTripBinaryInput(ZlinkStreamEncodedPayload payload)
    {
        var input = payload.FromJson<NetworkSyncInputV1<JsonElement, JsonElement>>();
        NetworkSyncBinaryCodec.ReadBytes(input.Input);
        foreach (var action in input.Actions)
            NetworkSyncBinaryCodec.ReadBytes(action.Payload);
        return input.ToJson();
    }

    private static ZlinkStreamEncodedPayload RoundTripBinarySnapshot(ZlinkStreamEncodedPayload payload)
    {
        var snapshot = payload.FromJson<NetworkSyncSnapshotV1<JsonElement>>();
        if (snapshot.HasDelta)
            NetworkSyncBinaryCodec.ReadBytes(snapshot.Delta);
        else
            NetworkSyncBinaryCodec.ReadBytes(snapshot.State);
        return snapshot.ToJson();
    }

}
