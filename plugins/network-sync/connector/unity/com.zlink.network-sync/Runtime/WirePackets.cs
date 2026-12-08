// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Zlink.NetworkSync
{
    internal static class NetworkSyncPackets
    {
        internal const string Input = "NetworkSyncInputV1";
        internal const string Actions = "NetworkSyncActionsV1";
        internal const string Ping = "NetworkSyncPingV1";
        internal const string Snapshot = "NetworkSyncSnapshotV1";
        internal const string Pong = "NetworkSyncPongV1";
    }

    internal enum InputDisposition
    {
        Accepted,
        Late,
        Duplicate,
        Rejected,
    }

    internal sealed class NetworkSyncInputV1<TInput>
    {
        private static readonly JsonElement EmptyArray = JsonSerializer.SerializeToElement(Array.Empty<JsonElement>());
        [JsonRequired, JsonPropertyName("match_id")]
        public string MatchId { get; set; } = null!;

        [JsonRequired, JsonPropertyName("epoch")]
        public ulong Epoch { get; set; }

        [JsonRequired, JsonPropertyName("target_tick")]
        public ulong TargetTick { get; set; }

        [JsonRequired, JsonPropertyName("t1_us")]
        public ulong T1Us { get; set; }

        [JsonRequired, JsonPropertyName("last_snapshot_tick")]
        public ulong? LastSnapshotTick { get; set; }

        [JsonRequired, JsonPropertyName("input")]
        public TInput? Input { get; set; }

        [JsonRequired, JsonPropertyName("actions")]
        public JsonElement EmptyActions
        {
            get => EmptyArray;
            set
            {
                if (value.ValueKind != JsonValueKind.Array || value.GetArrayLength() != 0)
                    throw new JsonException("actions must be an empty array.");
            }
        }
    }

    internal sealed class NetworkSyncActionsV1<TAction> : IJsonOnDeserialized
    {
        [JsonRequired, JsonPropertyName("match_id")]
        public string MatchId { get; set; } = null!;

        [JsonRequired, JsonPropertyName("epoch")]
        public ulong Epoch { get; set; }

        [JsonRequired, JsonPropertyName("target_tick")]
        public ulong TargetTick { get; set; }

        [JsonRequired, JsonPropertyName("actions")]
        public NetworkSyncAction<TAction>[] Actions { get; set; } = null!;

        public void OnDeserialized()
        {
            if (Actions is not { Length: > 0 })
                throw new JsonException("actions must contain at least one action.");
        }
    }

    internal sealed class NetworkSyncPingV1
    {
        [JsonRequired, JsonPropertyName("match_id")]
        public string MatchId { get; set; } = null!;

        [JsonRequired, JsonPropertyName("probe_id")]
        public ulong ProbeId { get; set; }

        [JsonRequired, JsonPropertyName("t1_us")]
        public ulong T1Us { get; set; }
    }

    internal sealed class NetworkSyncSnapshotV1<TState> : IJsonOnDeserialized
    {
        private TState? _state;
        private JsonElement _delta;
        private ulong? _baseTick;

        [JsonRequired, JsonPropertyName("anchor")]
        public MatchTimelineAnchor Anchor { get; set; } = null!;

        /// <summary>Full state. Absent when the snapshot carries a delta.</summary>
        [JsonPropertyName("state"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public TState? State
        {
            get => _state;
            set
            {
                _state = value;
                HasState = true;
            }
        }

        [JsonIgnore]
        public bool HasState { get; private set; }

        /// <summary>Tick of the baseline the delta applies to. Present only with <see cref="Delta"/>.</summary>
        [JsonPropertyName("base_tick"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public ulong? BaseTick
        {
            get => _baseTick;
            set => _baseTick = value ?? throw new JsonException("base_tick must not be null.");
        }

        [JsonPropertyName("delta"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public JsonElement Delta
        {
            get => _delta;
            set
            {
                _delta = value;
                HasDelta = true;
            }
        }

        [JsonIgnore]
        public bool HasDelta { get; private set; }

        [JsonRequired, JsonPropertyName("last_action_id")]
        public ulong? LastActionId { get; set; }

        [JsonRequired, JsonPropertyName("last_applied_input_tick")]
        public ulong? LastAppliedInputTick { get; set; }

        [JsonRequired, JsonPropertyName("used_fallback_input")]
        public bool UsedFallbackInput { get; set; }

        [JsonRequired, JsonPropertyName("input_feedback")]
        public InputFeedback? InputFeedback { get; set; }

        public void OnDeserialized()
        {
            if (HasState)
            {
                if (HasDelta || BaseTick is not null)
                    throw new JsonException("A snapshot carries either state or base_tick with delta.");
            }
            else if (!HasDelta || BaseTick is null)
            {
                throw new JsonException("A snapshot without state needs both base_tick and delta.");
            }
        }
    }

    internal sealed class NetworkSyncPongV1
    {
        [JsonRequired, JsonPropertyName("anchor")]
        public MatchTimelineAnchor Anchor { get; set; } = null!;

        [JsonRequired, JsonPropertyName("probe_id")]
        public ulong ProbeId { get; set; }

        [JsonRequired, JsonPropertyName("t1_us")]
        public ulong T1Us { get; set; }

        [JsonRequired, JsonPropertyName("hold_us")]
        public ulong HoldUs { get; set; }
    }

    internal sealed class NetworkSyncAction<TAction> : IJsonOnDeserialized
    {
        [JsonRequired, JsonPropertyName("action_id")]
        public ulong ActionId { get; set; }

        [JsonRequired, JsonPropertyName("payload")]
        public TAction? Payload { get; set; }

        [JsonRequired, JsonPropertyName("view")]
        public NetworkSyncView? View { get; set; }

        public void OnDeserialized()
        {
            if (View is { } view && view.FromTick >= view.ToTick)
                throw new JsonException("view.from_tick must be less than view.to_tick.");
        }
    }

    internal sealed class NetworkSyncView
    {
        [JsonRequired, JsonPropertyName("from_tick")]
        public ulong FromTick { get; set; }

        [JsonRequired, JsonPropertyName("to_tick")]
        public ulong ToTick { get; set; }

        [JsonRequired, JsonPropertyName("fraction_q16"), JsonNumberHandling(JsonNumberHandling.AllowReadingFromString | JsonNumberHandling.WriteAsString)]
        public ushort FractionQ16 { get; set; }

    }

    internal sealed class MatchTimelineAnchor
    {
        private ulong _tickUs;
        private ulong? _snapshotUs;

        [JsonRequired, JsonPropertyName("match_id")]
        public string MatchId { get; set; } = null!;

        [JsonRequired, JsonPropertyName("epoch")]
        public ulong Epoch { get; set; }

        [JsonRequired, JsonPropertyName("tick")]
        public ulong Tick { get; set; }

        [JsonRequired, JsonPropertyName("tick_us")]
        public ulong TickUs
        {
            get => _tickUs;
            set => _tickUs = value > 0 ? value : throw new JsonException("tick_us must be positive.");
        }

        [JsonRequired, JsonPropertyName("since_tick_us")]
        public ulong SinceTickUs { get; set; }

        /// <summary>Optional snapshot period announced by the server.</summary>
        [JsonPropertyName("snapshot_us"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public ulong? SnapshotUs
        {
            get => _snapshotUs;
            set => _snapshotUs = value switch
            {
                null => throw new JsonException("snapshot_us must not be null."),
                0 => throw new JsonException("snapshot_us must be positive."),
                _ => value,
            };
        }
    }

    internal sealed class InputFeedback
    {
        [JsonRequired, JsonPropertyName("target_tick")]
        public ulong TargetTick { get; set; }

        [JsonRequired, JsonPropertyName("t1_us")]
        public ulong T1Us { get; set; }

        [JsonRequired, JsonPropertyName("hold_us")]
        public ulong HoldUs { get; set; }

        [JsonRequired, JsonPropertyName("arrival_margin_us")]
        public long ArrivalMarginUs { get; set; }

        [JsonRequired, JsonPropertyName("disposition")]
        public InputDisposition Disposition { get; set; }
    }
}
