using System.Text.Json;
using System.Text.Json.Serialization;
using Zlink.Framework.Contracts.Handlers;

namespace Zlink.NetworkSync.Server;

[ZLinkPacket(NetworkSyncSession.InputPacket)]
internal sealed record NetworkSyncInputV1<TInput, TAction>(
    [property: JsonPropertyName("match_id")] string MatchId,
    ulong Epoch,
    [property: JsonPropertyName("target_tick")] ulong TargetTick,
    [property: JsonPropertyName("t1_us")] ulong T1Us,
    TInput Input,
    // The input handler rejects both a missing array and an explicit null before accepting the packet.
    ActionV1<TAction>[]? Actions = null,
    [property: JsonPropertyName("payload_codec"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    string? PayloadCodec = null);

internal readonly record struct ActionV1<TAction>(
    [property: JsonPropertyName("action_id")] ulong Id,
    TAction Payload,
    [property: JsonRequired, JsonPropertyName("view")] ViewV1? View);

internal sealed class ViewV1 : IJsonOnDeserialized
{
    [JsonRequired, JsonPropertyName("from_tick")]
    public ulong FromTick { get; set; }

    [JsonRequired, JsonPropertyName("to_tick")]
    public ulong ToTick { get; set; }

    [JsonRequired, JsonPropertyName("fraction_q16")]
    public ulong FractionQ16 { get; set; }

    public void OnDeserialized()
    {
        if (FromTick >= ToTick)
            throw new JsonException("view.from_tick must be less than view.to_tick.");
        if (FractionQ16 > ushort.MaxValue)
            throw new JsonException("view.fraction_q16 must be an unsigned 16-bit integer.");
    }
}

internal sealed record NetworkSyncPingV1(
    [property: JsonPropertyName("match_id")] string MatchId,
    [property: JsonPropertyName("probe_id")] ulong ProbeId,
    [property: JsonPropertyName("t1_us")] ulong T1Us);

internal sealed record NetworkSyncPongV1(
    AnchorV1 Anchor,
    [property: JsonPropertyName("probe_id")] ulong ProbeId,
    [property: JsonPropertyName("t1_us")] ulong T1Us,
    [property: JsonPropertyName("hold_us")] ulong HoldUs);

internal readonly record struct AnchorV1(
    [property: JsonPropertyName("match_id")] string MatchId,
    ulong Epoch,
    ulong Tick,
    [property: JsonPropertyName("tick_us")] ulong TickUs,
    [property: JsonPropertyName("since_tick_us")] ulong SinceTickUs,
    [property: JsonPropertyName("snapshot_us"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    ulong? SnapshotUs = null);
