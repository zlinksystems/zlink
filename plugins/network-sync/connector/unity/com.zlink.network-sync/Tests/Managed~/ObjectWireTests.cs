using System.Text;
using System.Text.Json;
using Zlink.NetworkSync.Wire;
using Xunit;

namespace Zlink.NetworkSync.Tests;

public sealed class ObjectWireTests
{
    [Fact]
    public void UnityDecoderReadsTheServerGoldenBytes()
    {
        using var vectors = JsonDocument.Parse(File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "fixtures-v2.json")));
        foreach (var row in vectors.RootElement.EnumerateArray())
        {
            var bytes = Convert.FromHexString(row.GetProperty("hex").GetString()!);
            var fields = row.GetProperty("fields");
            var packet = ObjectWire.Decode(bytes);
            Assert.Equal(fields.GetProperty("match_id").GetString(), packet.MatchId);
            Assert.Equal(fields.GetProperty("epoch").GetUInt64(), packet.Epoch);
            Assert.Equal(fields.GetProperty("tick").GetUInt64(), packet.Tick);
            Assert.Equal(fields.GetProperty("tick_us").GetUInt64(), packet.TickUs);
            Assert.Equal(fields.GetProperty("since_tick_us").GetUInt64(), packet.SinceTickUs);
            Assert.Equal(fields.GetProperty("index").GetUInt16(), packet.Index);
            Assert.Equal(fields.GetProperty("codec").GetString(), packet.ContentType);
            Assert.Equal(fields.GetProperty("reliable").GetBoolean(), packet.Reliable);
            Assert.Equal(OptionalInteger(fields, "snapshot_us"), packet.SnapshotUs);
            Assert.Equal(fields.GetProperty("removed").EnumerateArray().Select(value => value.GetUInt32()),
                packet.Removed.AsEnumerable());
            var records = fields.GetProperty("records");
            Assert.Equal(records.GetArrayLength(), packet.Records.Count);
            for (var i = 0; i < packet.Records.Count; i++)
            {
                Assert.Equal(records[i].GetProperty("id").GetUInt32(), packet.Records[i].Id);
                Assert.Equal(Convert.FromHexString(records[i].GetProperty("value").GetString()!), packet.Records[i].Value);
            }
            if (packet.Index == 0)
            {
                var feedback = Assert.IsType<ObjectFeedback>(packet.Feedback);
                Assert.Equal(OptionalInteger(fields, "last_action_id"), feedback.LastActionId);
                Assert.Equal(OptionalInteger(fields, "last_applied_input_tick"), feedback.LastAppliedInputTick);
                Assert.Equal((fields.GetProperty("flags").GetByte() & 8) != 0, feedback.UsedFallbackInput);
                var input = fields.GetProperty("input_feedback");
                Assert.NotNull(feedback.Input);
                Assert.Equal(input.GetProperty("target_tick").GetUInt64(), feedback.Input.TargetTick);
                Assert.Equal(input.GetProperty("t1_us").GetUInt64(), feedback.Input.T1Us);
                Assert.Equal(input.GetProperty("hold_us").GetUInt64(), feedback.Input.HoldUs);
                Assert.Equal(input.GetProperty("arrival_margin_us").GetInt64(), feedback.Input.ArrivalMarginUs);
                Assert.Equal(input.GetProperty("disposition").GetString(), ((InputDisposition)feedback.Input.Disposition).ToString());
            }
            else
            {
                Assert.Null(packet.Feedback);
            }
            var codecOffset = sizeof(ushort) + Encoding.UTF8.GetByteCount(packet.MatchId)
                + 4 * sizeof(ulong) + sizeof(ushort);
            var withUnknownCodec = bytes.ToArray();
            withUnknownCodec[codecOffset] = byte.MaxValue;
            Assert.Throws<InvalidDataException>(() => ObjectWire.Decode(withUnknownCodec));
            if (packet.Index != 0)
            {
                var withUnexpectedFeedback = bytes.ToArray();
                withUnexpectedFeedback[codecOffset + 1] |= 8;
                Assert.Throws<InvalidDataException>(() => ObjectWire.Decode(withUnexpectedFeedback));
            }

            var truncated = Record.Exception(() => ObjectWire.Decode(bytes.AsMemory(0, bytes.Length - 1)));
            Assert.True(truncated is EndOfStreamException or InvalidDataException);
            Assert.Throws<InvalidDataException>(() => ObjectWire.Decode(bytes.Append((byte)0).ToArray()));
        }
    }

    [Fact]
    public async Task IndependentFragmentsAndLateValuesRespectEachObjectTick()
    {
        var (connector, transport) = TestConnector.Create();
        using var client = new NetworkSyncClient<int, int, int>();
        client.Attach(connector, "match");
        var appeared = new List<uint>();
        var removed = new List<uint>();
        client.Objects.Appeared += id => appeared.Add(id.Value);
        client.Objects.Removed += id => removed.Add(id.Value);

        // Fragment 0 never arrives at tick 3. Fragment 2 still updates a different object.
        await transport.ReceiveObjects(Packet(3, 2, [new SnapshotRecord(7, "11"u8.ToArray())]));
        await transport.ReceiveObjects(Packet(4, 0, [new SnapshotRecord(8, "12"u8.ToArray())], [7]));
        await transport.ReceiveObjects(Packet(3, 1, [new SnapshotRecord(7, "13"u8.ToArray())]));
        Assert.False(client.Objects.TryGet(new NetworkSyncObjectId(7), out _));
        Assert.True(client.Objects.TryGet(new NetworkSyncObjectId(8), out var second));
        Assert.Equal(12, second.To);

        await transport.ReceiveObjects(Packet(5, 1, [new SnapshotRecord(7, "14"u8.ToArray())]));
        Assert.True(client.Objects.TryGet(new NetworkSyncObjectId(7), out var returned));
        Assert.Equal(14, returned.To);
        Assert.Empty(appeared);
        Assert.Empty(removed);
        await client.Advance(TimeSpan.Zero, 0);
        Assert.Equal(new uint[] { 7, 8, 7 }, appeared);
        Assert.Equal(new uint[] { 7 }, removed);
    }

    [Fact]
    public async Task LateReliableInitialStateSurvivesRetentionWindowButUnreliableValueDoesNot()
    {
        var (connector, transport) = TestConnector.Create();
        using var client = new NetworkSyncClient<int, int, int>();
        client.Attach(connector, "match");

        await transport.ReceiveObjects(Packet(10, 0, []));
        await transport.ReceiveObjects(Packet(7, 1, [new SnapshotRecord(1, "7"u8.ToArray())]));
        await transport.ReceiveObjects(Packet(7, 1, [new SnapshotRecord(2, "8"u8.ToArray())], reliable: true));

        Assert.False(client.Objects.TryGet(new NetworkSyncObjectId(1), out _));
        Assert.True(client.Objects.TryGet(new NetworkSyncObjectId(2), out var lateReliable));
        Assert.Equal(8, lateReliable.To);
    }

    [Fact]
    public async Task StoredUnreliableSampleExpiresWhenAnotherObjectAdvancesRetentionBoundary()
    {
        var (connector, transport) = TestConnector.Create();
        using var client = new NetworkSyncClient<int, int, int>(() => 0);
        client.Attach(connector, "match");
        var first = new NetworkSyncObjectId(7);
        var second = new NetworkSyncObjectId(8);

        await transport.ReceiveObjects(Packet(3, 0, [new SnapshotRecord(7, "11"u8.ToArray())]));
        Assert.True(client.Objects.TryGet(first, out var initial));
        Assert.Equal(11, initial.To);

        // The default 100 ms interpolation delay is two 50 ms ticks.
        await transport.ReceiveObjects(Packet(5, 0, [new SnapshotRecord(8, "12"u8.ToArray())]));
        Assert.True(client.Objects.TryGet(first, out _));
        await transport.ReceiveObjects(Packet(6, 0, [new SnapshotRecord(8, "13"u8.ToArray())]));
        Assert.True(client.Objects.TryGet(second, out var latest));
        Assert.Equal(13, latest.To);
        Assert.False(client.Objects.TryGet(first, out _));

        await transport.ReceiveObjects(Packet(6, 1, [new SnapshotRecord(7, "14"u8.ToArray())]));
        Assert.True(client.Objects.TryGet(first, out var refreshed));
        Assert.True(refreshed.IsHolding);
        Assert.Equal(14, refreshed.From);
        Assert.Equal(14, refreshed.To);
    }

    [Fact]
    public async Task RemovedObjectHistoryStaysWithinInterpolationWindow()
    {
        var (connector, transport) = TestConnector.Create();
        using var client = new NetworkSyncClient<int, int, int>();
        client.Attach(connector, "match");
        var ids = Enumerable.Range(0, 1000).Select(id => (uint)id).ToArray();
        await transport.ReceiveObjects(Packet(1, 0, [], ids, reliable: true));
        Assert.Equal(1000, client.Objects.RemovedCount);

        await transport.ReceiveObjects(Packet(10, 0, []));
        Assert.Equal(0, client.Objects.RemovedCount);
    }

    [Fact]
    public async Task IncreasedInterpolationDelayDoesNotResurrectAnExpiredRemoval()
    {
        var (connector, transport) = TestConnector.Create();
        ulong now = 0;
        using var client = new NetworkSyncClient<int, int, int>(() => now);
        client.Attach(connector, "match");

        await client.Advance(TimeSpan.Zero, 0);
        now = 1_000;
        await transport.Receive("NetworkSyncPongV1",
            Pong(tick: 100, probe: 0, t1: 0));

        await transport.ReceiveObjects(Packet(100, 0, [new SnapshotRecord(7, "1"u8.ToArray())], tickUs: 10_000));
        await transport.ReceiveObjects(Packet(110, 0, [], [7], reliable: true, tickUs: 10_000));
        await transport.ReceiveObjects(Packet(120, 0, [], tickUs: 10_000));
        await transport.ReceiveObjects(Packet(121, 0, [], tickUs: 10_000));
        await transport.ReceiveObjects(Packet(122, 0, [], tickUs: 10_000));
        Assert.Equal(0, client.Objects.RemovedCount);

        now = 1_000_000;
        await client.Advance(TimeSpan.Zero, 1);
        now = 1_501_000;
        await transport.Receive("NetworkSyncPongV1",
            Pong(tick: 122, probe: 1, t1: 1_000_000));

        await transport.ReceiveObjects(Packet(110, 1, [new SnapshotRecord(7, "2"u8.ToArray())], tickUs: 10_000));

        Assert.False(client.Objects.TryGet(new NetworkSyncObjectId(7), out _));
    }

    private static ObjectPacket Packet(ulong tick, ushort index, SnapshotRecord[] records, uint[]? removed = null,
        bool reliable = false, ulong tickUs = 50_000) =>
        new()
        {
            MatchId = "match", Epoch = 1, Tick = tick, TickUs = tickUs, Index = index,
            Reliable = reliable, Records = records, Removed = removed ?? Array.Empty<uint>(),
        };

    private static string Pong(ulong tick, ulong probe, ulong t1) =>
        $$"""{"anchor":{"match_id":"match","epoch":"1","tick":"{{tick}}","tick_us":"10000","since_tick_us":"0"},"probe_id":"{{probe}}","t1_us":"{{t1}}","hold_us":"0"}""";

    private static ulong? OptionalInteger(JsonElement fields, string name) =>
        fields.TryGetProperty(name, out var value) ? value.GetUInt64() : null;
}
