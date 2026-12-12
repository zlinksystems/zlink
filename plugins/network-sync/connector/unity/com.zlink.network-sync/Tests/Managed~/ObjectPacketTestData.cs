using System.Text;
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.NetworkSync.Wire;

namespace Zlink.NetworkSync.Tests;

internal static class ObjectPacketTestData
{
    internal static JsonNode Snapshot(bool feedback = false)
    {
        var data = JsonNode.Parse("""
            {"anchor":{"match_id":"match-1","epoch":"1","tick":"42","tick_us":"16667","since_tick_us":"2000"},
            "state":{"players":[]},"last_action_id":null,"last_applied_input_tick":null,"used_fallback_input":false}
            """)!;
        if (feedback)
            data["input_feedback"] = JsonNode.Parse("""
                {"target_tick":"43","t1_us":"123456","hold_us":"20","arrival_margin_us":"-1","disposition":"Late"}
                """);
        return data;
    }

    internal static ValueTask ReceiveObjects(this TestConnector transport, string description) =>
        transport.ReceiveObjects(JsonNode.Parse(description)!);

    internal static ValueTask ReceiveObjects(this TestConnector transport, JsonNode description)
    {
        var anchor = description["anchor"]!;
        var codec = (string?)description["payload_codec"] ?? ObjectWire.Json;
        var value = description["state"];
        var data = codec == ObjectWire.Json ? Encoding.UTF8.GetBytes(value?.ToJsonString() ?? "null")
            : value is null ? new byte[] { 0xc0 } : Convert.FromBase64String(value.GetValue<string>());
        var packet = new ObjectPacket
        {
            MatchId = (string)anchor["match_id"]!,
            Epoch = Parse(anchor["epoch"]!)!.Value,
            Tick = Parse(anchor["tick"]!)!.Value,
            TickUs = Parse(anchor["tick_us"]!)!.Value,
            SinceTickUs = Parse(anchor["since_tick_us"]!)!.Value,
            SnapshotUs = Parse(anchor["snapshot_us"]),
            ContentType = codec,
            Records = new[] { new SnapshotRecord(0, data) },
            Feedback = new ObjectFeedback
            {
                LastActionId = Parse(description["last_action_id"]),
                LastAppliedInputTick = Parse(description["last_applied_input_tick"]),
                UsedFallbackInput = (bool?)description["used_fallback_input"] ?? false,
            },
        };
        if (description["input_feedback"] is { } feedback)
            packet.Feedback.Input = new InputTiming
            {
                TargetTick = Parse(feedback["target_tick"])!.Value,
                T1Us = Parse(feedback["t1_us"])!.Value,
                HoldUs = Parse(feedback["hold_us"])!.Value,
                ArrivalMarginUs = long.Parse(feedback["arrival_margin_us"]!.GetValue<string>()),
                Disposition = (byte)Enum.Parse<InputDisposition>(feedback["disposition"]!.GetValue<string>()),
            };
        return transport.ReceiveObjects(packet);
    }

    internal static ValueTask ReceiveObjects(this TestConnector transport, ObjectPacket packet) =>
        transport.Receive(new ZlinkStreamMessage<ZlinkStreamEncodedPayload>(NetworkSyncPackets.Snapshot, default!,
            new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, ObjectWire.Encode(packet))));

    private static ulong? Parse(JsonNode? value) => value is null ? null : ulong.Parse(value.GetValue<string>());
}
