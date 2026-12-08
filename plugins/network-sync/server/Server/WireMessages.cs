using System.Text.Json;
using System.Text.Json.Serialization;
using Zlink.Framework.Contracts.Handlers;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

[ZLinkPacket(NetworkSyncSession.InputPacket)]
internal sealed record NetworkSyncInputV1<TInput>(
    [property: JsonPropertyName("match_id")] string MatchId,
    ulong Epoch,
    [property: JsonPropertyName("target_tick")] ulong TargetTick,
    [property: JsonPropertyName("t1_us")] ulong T1Us,
    [property: JsonPropertyName("last_snapshot_tick")] ulong? LastSnapshotTick,
    TInput Input)
{
    [JsonRequired]
    public JsonElement[] Actions
    {
        get => [];
        init
        {
            if (value is not { Length: 0 })
                throw new JsonException("actions must be an empty array.");
        }
    }
}

[ZLinkPacket(NetworkSyncSession.ActionsPacket)]
internal sealed record NetworkSyncActionsV1<TAction>(
    [property: JsonRequired, JsonPropertyName("match_id")] string MatchId,
    [property: JsonRequired] ulong Epoch,
    [property: JsonRequired, JsonPropertyName("target_tick")] ulong TargetTick,
    [property: JsonRequired] ActionV1<TAction>[] Actions) : IJsonOnDeserialized
{
    public void OnDeserialized()
    {
        if (Actions is not { Length: > 0 })
            throw new JsonException("actions must contain at least one action.");
    }
}

internal readonly record struct ActionV1<TAction>(
    [property: JsonRequired, JsonPropertyName("action_id")] ulong Id,
    [property: JsonRequired] TAction Payload,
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

[ZLinkPacket("NetworkSyncSnapshotV1")]
internal sealed record NetworkSyncSnapshotV1<TState>(
    AnchorV1 Anchor,
    TState State,
    [property: JsonPropertyName("last_action_id")] ulong? LastActionId,
    [property: JsonPropertyName("last_applied_input_tick")] ulong? LastAppliedInputTick,
    [property: JsonPropertyName("used_fallback_input")] bool UsedFallbackInput,
    [property: JsonPropertyName("input_feedback")] FeedbackV1? InputFeedback);

/// <summary>The delta form of a snapshot (12 spec section 4): <c>base_tick</c> and <c>delta</c> replace <c>state</c>.</summary>
[ZLinkPacket("NetworkSyncSnapshotV1")]
internal sealed record NetworkSyncDeltaSnapshotV1<TDelta>(
    AnchorV1 Anchor,
    [property: JsonPropertyName("base_tick")] ulong BaseTick,
    TDelta Delta,
    [property: JsonPropertyName("last_action_id")] ulong? LastActionId,
    [property: JsonPropertyName("last_applied_input_tick")] ulong? LastAppliedInputTick,
    [property: JsonPropertyName("used_fallback_input")] bool UsedFallbackInput,
    [property: JsonPropertyName("input_feedback")] FeedbackV1? InputFeedback);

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

internal readonly record struct FeedbackV1(
    [property: JsonPropertyName("target_tick")] ulong TargetTick,
    [property: JsonPropertyName("t1_us")] ulong T1Us,
    [property: JsonPropertyName("hold_us")] ulong HoldUs,
    [property: JsonPropertyName("arrival_margin_us")] long ArrivalMarginUs,
    WireInputDisposition Disposition);
