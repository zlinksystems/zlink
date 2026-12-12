// SPDX-License-Identifier: LicenseRef-Zlink
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

namespace Zlink.NetworkSync.Tests;

public sealed class TimelineTests : IDisposable
{
    private readonly TestConnector _transport;
    private readonly NetworkSyncClient<int, int, JsonNode> _client;
    private ulong _now;

    public TimelineTests()
    {
        var (connector, transport) = TestConnector.Create();
        _transport = transport;
        _client = new(() => _now);
        _client.Attach(connector, "match-1");
    }

    [Fact]
    public async Task InterpolatesThenHoldsUntilDeadline()
    {
        await PrepareAsync();
        _now = 124_000;
        var pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.Equal((42UL, 47UL), (pair.FromTick, pair.ToTick));
        Assert.Equal(0.5, pair.Ratio, 8);
        Assert.False(pair.IsHolding);

        _now = 248_999;
        pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.True(pair.IsHolding);
        Assert.Equal(47UL, pair.FromTick);
        _now++;
        Assert.Null(await DrawAsync());
    }

    [Fact]
    public async Task WrongMatchAndExpiredEchoCannotSeedClock()
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 1000;
        await SnapshotAsync(42);
        await SnapshotAsync(47);
        await PongAsync(match: "another");
        Assert.Null(await DrawAsync());
        await PongAsync(t1: 1);
        Assert.Null(await DrawAsync());

        _now = 2_000_000;
        await PongAsync();
        Assert.Null(await DrawAsync());
        await _client.Advance(TimeSpan.Zero, 0);
        _now += 1000;
        await PongAsync(t1: 2_000_000, probe: 1);
        _now = 2_124_000;
        var pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.Equal(0.5, pair.Ratio, 8);
    }

    [Fact]
    public async Task NonPositiveRttCannotBeReplayedLater()
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 1000;
        await PongAsync(hold: 1000);
        await SnapshotAsync(42);
        await SnapshotAsync(47);
        _now = 124_000;
        await PongAsync(hold: 1000);
        Assert.Null(await DrawAsync());
    }

    [Fact]
    public async Task PendingOlderProbeCannotMoveClockAfterNewerEcho()
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 250_000;
        await _client.Advance(TimeSpan.Zero, 0);
        _now += 1000;
        await PongAsync(t1: 250_000, probe: 1);
        await PongAsync(tick: 87);
        await SnapshotAsync(42);
        await SnapshotAsync(47);
        _now += 123_000;
        var pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.Equal(0.5, pair.Ratio, 8);
    }

    [Fact]
    public async Task ACurrentProbeFromALowerEpochCannotSeedClock()
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 1000;
        await SnapshotAsync(42, epoch: 2);
        await SnapshotAsync(47, epoch: 2);
        await PongAsync(epoch: 1);
        Assert.Null(await DrawAsync());

        await PongAsync(epoch: 2);
        _now += 123_000;
        var pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.Equal(0.5, pair.Ratio, 8);
    }

    [Fact]
    public async Task DuplicateEchoAndStaleSnapshotsCannotMoveTimeline()
    {
        await PrepareAsync(epoch: 2);
        _now = 124_000;
        await PongAsync(epoch: 2, tick: 90);
        await SnapshotAsync(90, epoch: 1);
        await SnapshotAsync(91, epoch: 3, match: "another");
        await PongAsync(epoch: 3, tick: 92);
        var pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.Equal((42UL, 47UL), (pair.FromTick, pair.ToTick));
        Assert.Equal(0.5, pair.Ratio, 8);
    }

    [Fact]
    public async Task WaitsForTwoDistinctSnapshotsInTheCurrentEpoch()
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 1000;
        await PongAsync();
        await SnapshotAsync(42);
        await SnapshotAsync(42);
        _now = 124_000;
        Assert.Null(await DrawAsync());
        await SnapshotAsync(47);
        Assert.NotNull(await DrawAsync());

        await SnapshotAsync(0, epoch: 2);
        await SnapshotAsync(51, epoch: 1);
        Assert.Null(await DrawAsync());
        Assert.False(await AdvanceInputAsync(5, TimeSpan.Zero));

        await _client.Advance(TimeSpan.Zero, 0);
        _now += 1000;
        await PongAsync(epoch: 2, tick: 0, probe: 1, t1: 124_000);
        await SnapshotAsync(5, epoch: 2);
        _now += 123_000;
        var pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.Equal((0UL, 5UL), (pair.FromTick, pair.ToTick));
    }

    [Fact]
    public async Task SendUsesEchoAdjustedRttAndEpochLocalActionIds()
    {
        await PrepareAsync(hold: 800);
        _now = 58_700;
        Assert.True(await AdvanceInputAsync(5, TimeSpan.Zero, 20, 21));
        var first = Assert.IsType<JsonObject>(DecodeLastInput());
        Assert.Equal("49", (string?)first["target_tick"]);

        Assert.True(first["actions"]![0]!.AsObject().ContainsKey("view"));
        Assert.Null(first["actions"]![0]!["view"]);
        Assert.Equal("0", (string?)first["actions"]![0]!["action_id"]);
        Assert.Equal("1", (string?)first["actions"]![1]!["action_id"]);
        Assert.False(await AdvanceInputAsync(5, TimeSpan.Zero));

        _now += 10_000;
        Assert.True(await AdvanceInputAsync(6, TimeSpan.FromMilliseconds(10.5), 22));
        Assert.Equal("2", (string?)DecodeLastInput()["actions"]![0]!["action_id"]);
        var sentCount = _transport.Sent.Count;
        await _client.Advance(TimeSpan.Zero, 0);
        Assert.Equal(sentCount, _transport.Sent.Count);

        await SnapshotAsync(0, epoch: 2);
        await _client.Advance(TimeSpan.Zero, 0);
        _now += 1000;
        await PongAsync(epoch: 2, tick: 0, probe: 1, t1: 68_700);
        await SnapshotAsync(5, epoch: 2);
        Assert.True(await AdvanceInputAsync(7, TimeSpan.Zero, 23));
        Assert.Equal("0", (string?)DecodeLastInput()["actions"]![0]!["action_id"]);
    }

    [Fact]
    public async Task ReconnectedClientContinuesActionIdsFromTheFirstSnapshot()
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 1000;
        await PongAsync();
        await SnapshotAsync(42, lastActionId: 5);
        await SnapshotAsync(47, lastActionId: 5);
        _now = 58_700;

        Assert.True(await AdvanceInputAsync(5, TimeSpan.Zero, 20));
        Assert.Equal("6", (string?)DecodeLastInput()["actions"]![0]!["action_id"]);
    }

    [Fact]
    public async Task ReconnectedClientDoesNotMoveActionIdsBackForALowerSnapshotValue()
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 1000;
        await PongAsync();
        await SnapshotAsync(42, lastActionId: 5);
        await SnapshotAsync(47, lastActionId: 5);
        _now = 58_700;
        Assert.True(await AdvanceInputAsync(5, TimeSpan.Zero, 20));

        _now += 10_000;
        await SnapshotAsync(48, lastActionId: 2);
        Assert.True(await AdvanceInputAsync(6, TimeSpan.FromMilliseconds(10.5), 21));
        Assert.Equal("7", (string?)DecodeLastInput()["actions"]![0]!["action_id"]);
    }

    [Fact]
    public async Task SendAttachesTheCurrentInterpolatedViewAsQ16()
    {
        await PrepareAsync();
        _now = 124_000;
        var pair = Assert.IsType<NetworkSyncObjectSample<JsonNode>>(await DrawAsync());
        Assert.Equal((42UL, 47UL), (pair.FromTick, pair.ToTick));
        Assert.True(await AdvanceInputAsync(5, TimeSpan.Zero, 20));

        var action = DecodeLastInput()["actions"]![0]!;
        Assert.Equal("42", (string?)action["view"]!["from_tick"]);
        Assert.Equal("47", (string?)action["view"]!["to_tick"]);
        Assert.Equal("32768", (string?)action["view"]!["fraction_q16"]);
    }

    [Fact]
    public async Task SendOmitsViewWhenInterpolationHasExpired()
    {
        await PrepareAsync();
        _now = 250_000;
        Assert.Null(await DrawAsync());
        Assert.True(await AdvanceInputAsync(5, TimeSpan.Zero, 20));
        var lastAction = DecodeLastInput()["actions"]![0]!.AsObject();
        Assert.True(lastAction.ContainsKey("view"));
        Assert.Null(lastAction["view"]);
    }

    [Theory]
    [InlineData(-1000, "51")]
    [InlineData(100000, "50")]
    public async Task AdjustsInputLeadUsingArrivalMargin(long margin, string expectedTarget)
    {
        await PrepareAsync(hold: 800);
        _now = 58_700;
        Assert.True(await AdvanceInputAsync(5, TimeSpan.Zero));

        _now = 59_700;
        await SnapshotAsync(48);
        var snapshot = ObjectPacketTestData.Snapshot(feedback: true);
        SetAnchor(snapshot, 1, 48, "match-1");
        var feedback = snapshot["input_feedback"]!;
        feedback["target_tick"] = "49";
        feedback["t1_us"] = "58700";
        feedback["hold_us"] = "1";
        feedback["arrival_margin_us"] = margin.ToString();
        feedback["disposition"] = margin < 0 ? "Late" : "Accepted";
        await _transport.ReceiveObjects(snapshot.ToJsonString());

        _now = 66_500;
        Assert.True(await AdvanceInputAsync(6, TimeSpan.FromMilliseconds(10.5)));
        Assert.Equal(expectedTarget, (string?)DecodeLastInput()["target_tick"]);
    }

    [Fact]
    public async Task DisposeUnregistersClientHandlers()
    {
        await PrepareAsync();
        Assert.Equal(2, _transport.Subscriptions);
        _client.Dispose();
        Assert.Equal(0, _transport.Subscriptions);
        Assert.Empty(_client.Objects);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => _client.Advance(TimeSpan.Zero, 0).AsTask());
    }

    public void Dispose() => _client.Dispose();

    private async ValueTask<NetworkSyncObjectSample<JsonNode>?> DrawAsync()
    {
        // Draw while the test transport is unable to submit input.
        _transport.State = ZlinkStreamConnectionState.Reconnecting;
        try
        {
            var frame = await _client.Advance(TimeSpan.Zero, 0);
            return frame.HasState && _client.Objects.TryGet(new NetworkSyncObjectId(0), out var sample)
                ? sample : null;
        }
        finally
        {
            _transport.State = ZlinkStreamConnectionState.Connected;
        }
    }

    private async ValueTask<bool> AdvanceInputAsync(int input, TimeSpan elapsed, params int[] actions)
    {
        var before = _transport.Sent.Count(item => item.Name == NetworkSyncPackets.Input);
        foreach (var action in actions)
            _client.Fire(action);
        await _client.Advance(elapsed, input);
        return _transport.Sent.Count(item => item.Name == NetworkSyncPackets.Input) > before;
    }

    private async Task PrepareAsync(ulong epoch = 1, ulong hold = 5)
    {
        await _client.Advance(TimeSpan.Zero, 0);
        _now = 1000;
        await PongAsync(epoch: epoch, hold: hold);
        await SnapshotAsync(42, epoch);
        await SnapshotAsync(47, epoch);
    }

    private JsonNode DecodeLastInput()
    {
        var sent = _transport.Sent[^1];
        Assert.Equal("NetworkSyncInputV1", sent.Name);
        return sent.Payload.FromJson<JsonNode>();
    }

    private ValueTask PongAsync(
        ulong epoch = 1, ulong tick = 42, ulong probe = 0, ulong t1 = 0, ulong hold = 5, string match = "match-1")
    {
        var pong = Fixture("pong");
        SetAnchor(pong, epoch, tick, match);
        pong["probe_id"] = probe.ToString();
        pong["t1_us"] = t1.ToString();
        pong["hold_us"] = hold.ToString();
        return _transport.Receive("NetworkSyncPongV1", pong.ToJsonString());
    }

    private ValueTask SnapshotAsync(ulong tick, ulong epoch = 1, string match = "match-1", ulong? lastActionId = null)
    {
        var snapshot = ObjectPacketTestData.Snapshot();
        SetAnchor(snapshot, epoch, tick, match);
        snapshot["last_action_id"] = lastActionId?.ToString();
        return _transport.ReceiveObjects(snapshot.ToJsonString());
    }

    private static void SetAnchor(JsonNode packet, ulong epoch, ulong tick, string match)
    {
        var anchor = packet["anchor"]!;
        anchor["epoch"] = epoch.ToString();
        anchor["tick"] = tick.ToString();
        anchor["tick_us"] = "10000";
        anchor["match_id"] = match;
    }

    private static JsonNode Fixture(string name) => JsonNode.Parse(
        JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "fixtures.json")))!
            .AsArray().Single(row => (string?)row!["name"] == name)!["payload"]!.GetValue<string>())!;
}
