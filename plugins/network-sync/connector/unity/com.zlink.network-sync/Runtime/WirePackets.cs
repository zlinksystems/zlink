// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Text.Json;
using System.Text.Json.Serialization;
using Systems.Zlink.Stream.Connector.Contracts;

namespace Zlink.NetworkSync
{
    internal static class NetworkSyncPackets
    {
        internal const string Input = "NetworkSyncInputV1";
        internal const string Ping = "NetworkSyncPingV1";
        internal const string Snapshot = Wire.ObjectWire.PacketName;
        internal const string Pong = "NetworkSyncPongV1";
    }

    internal enum InputDisposition
    {
        Accepted,
        Late,
        Duplicate,
        Rejected,
    }

    internal interface INetworkSyncInputPacket
    {
        ZlinkStreamEncodedPayload EncodeAt(string matchId, ulong epoch, ulong targetTick, ulong sentAt);
    }

    internal sealed class NetworkSyncInputV1<TInput, TAction> : INetworkSyncInputPacket
    {
        [JsonRequired, JsonPropertyName("match_id")]
        public string MatchId { get; set; } = null!;

        [JsonRequired, JsonPropertyName("epoch")]
        public ulong Epoch { get; set; }

        [JsonRequired, JsonPropertyName("target_tick")]
        public ulong TargetTick { get; set; }

        [JsonRequired, JsonPropertyName("t1_us")]
        public ulong T1Us { get; set; }

        [JsonRequired, JsonPropertyName("input")]
        public TInput? Input { get; set; }

        [JsonRequired, JsonPropertyName("actions")]
        public NetworkSyncAction<TAction>[] Actions { get; set; } = null!;

        [JsonPropertyName("payload_codec"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? PayloadCodec { get; set; }

        public ZlinkStreamEncodedPayload EncodeAt(string matchId, ulong epoch, ulong targetTick, ulong sentAt)
        {
            MatchId = matchId;
            Epoch = epoch;
            TargetTick = targetTick;
            T1Us = sentAt;
            return this.ToJson();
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
