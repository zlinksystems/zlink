using System.Text.Json;
using Zlink.Framework.Contracts.Codecs;
using Zlink.NetworkSync.Wire;
using Xunit;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class ObjectWireFixturesTests
{
    [Fact]
    public void RegisteredServerEncoderMatchesGoldenBytes()
    {
        var registrar = FakeProxy.Make<IZLinkCodecRegistrar>();
        // The fixture invokes the same serializer that the extension puts into the host registry.
        var registrarProxy = (FakeProxy)(object)registrar;
        new NetworkSyncWireCodec().Register(registrar);
        var serializer = Assert.IsAssignableFrom<IZLinkMessageSerializer>(registrarProxy.Serializer);

        using var document = JsonDocument.Parse(File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "fixtures-v2.json")));
        foreach (var row in document.RootElement.EnumerateArray())
        {
            var fields = row.GetProperty("fields");
            var packet = new ObjectPacket
            {
                MatchId = fields.GetProperty("match_id").GetString()!,
                Epoch = fields.GetProperty("epoch").GetUInt64(),
                Tick = fields.GetProperty("tick").GetUInt64(),
                TickUs = fields.GetProperty("tick_us").GetUInt64(),
                SinceTickUs = fields.GetProperty("since_tick_us").GetUInt64(),
                Index = fields.GetProperty("index").GetUInt16(),
                Reliable = fields.GetProperty("reliable").GetBoolean(),
                ContentType = fields.GetProperty("codec").GetString()!,
                SnapshotUs = OptionalInteger(fields, "snapshot_us"),
                Records = fields.GetProperty("records").EnumerateArray().Select(record =>
                    new SnapshotRecord(record.GetProperty("id").GetUInt32(),
                        Convert.FromHexString(record.GetProperty("value").GetString()!))).ToArray(),
                Removed = fields.GetProperty("removed").EnumerateArray().Select(id => id.GetUInt32()).ToArray(),
            };
            if (packet.Index == 0)
            {
                packet.Feedback = new ObjectFeedback
                {
                    LastActionId = OptionalInteger(fields, "last_action_id"),
                    LastAppliedInputTick = OptionalInteger(fields, "last_applied_input_tick"),
                    UsedFallbackInput = (fields.GetProperty("flags").GetInt32() & 8) != 0,
                };
                if (fields.TryGetProperty("input_feedback", out var feedback))
                    packet.Feedback.Input = new InputTiming
                    {
                        TargetTick = feedback.GetProperty("target_tick").GetUInt64(),
                        T1Us = feedback.GetProperty("t1_us").GetUInt64(),
                        HoldUs = feedback.GetProperty("hold_us").GetUInt64(),
                        ArrivalMarginUs = feedback.GetProperty("arrival_margin_us").GetInt64(),
                        Disposition = (byte)Enum.Parse<Simulation.WireInputDisposition>(
                            feedback.GetProperty("disposition").GetString()!),
                    };
            }
            var payload = serializer.Serialize(new NetworkSyncObjectsV2(packet), typeof(NetworkSyncObjectsV2));
            Assert.Equal(row.GetProperty("hex").GetString(), Convert.ToHexString(payload.Bytes.Span).ToLowerInvariant());
        }
    }

    private static ulong? OptionalInteger(JsonElement fields, string name) =>
        fields.TryGetProperty(name, out var value) ? value.GetUInt64() : null;
}
