// SPDX-License-Identifier: LicenseRef-Zlink
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

namespace Zlink.NetworkSync.Tests;

public sealed class ClientApiTests : IDisposable
{
    private readonly TestConnector _transport;
    private readonly NetworkSyncClient<int, int, JsonNode> _client;
    private ulong _now;

    public ClientApiTests()
    {
        var (connector, transport) = TestConnector.Create();
        _transport = transport;
        _client = new(() => _now);
        _client.Attach(connector, "match-1");
    }

    public void Dispose() => _client.Dispose();

    [Fact]
    public async Task PublicConstructorTakesNoSnapshotInterval()
    {
        Assert.Empty(typeof(NetworkSyncClient<int, int, int>).GetConstructors()
            .Where(c => !c.IsDefined(typeof(ObsoleteAttribute), false) && c.GetParameters().Length != 0));
        await Task.CompletedTask;
    }

    [Fact]
    public async Task AdvanceBeforeReadyDoesNotSendInputAndHasNoState()
    {
        var frame = await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.False(frame.HasState);
        Assert.False(frame.RequiresResynchronization);
        Assert.DoesNotContain(_transport.Sent, sent => sent.Name == "NetworkSyncInputV1");

        // A snapshot alone is not ready: a time sample and two snapshots are needed.
        await SnapshotAsync(42);
        await SnapshotAsync(47);
        frame = await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.False(frame.HasState);
        Assert.DoesNotContain(_transport.Sent, sent => sent.Name == "NetworkSyncInputV1");
    }

    [Fact]
    public async Task AdvanceWithoutAttachReturnsEmptyFrame()
    {
        using var client = new NetworkSyncClient<int, int, int>(() => 0);
        var frame = await client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.False(frame.HasState);
    }

    [Fact]
    public async Task AdvanceRejectsCanceledTokenAndNegativeDelta()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await _client.Advance(TimeSpan.Zero, 1, cts.Token));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await _client.Advance(TimeSpan.FromMilliseconds(-1), 1));
    }

    [Fact]
    public async Task AdvancePingsThenInterpolatesAndSendsInputAtTheTickInterval()
    {
        await PrepareAsync();
        Assert.Equal("NetworkSyncPingV1", _transport.Sent[0].Name);

        _now = 124_000;
        var frame = await _client.Advance(TimeSpan.FromMilliseconds(16), 7);
        Assert.True(frame.HasState);
        Assert.Equal((42UL, 47UL), (frame.FromTick, frame.ToTick));
        Assert.Equal(0.5, frame.Ratio, 8);
        Assert.False(frame.IsHolding);
        var inputs = SentInputs();
        Assert.Single(inputs);
        Assert.Equal(7, (int)inputs[0]["input"]!);

        // Too little time has passed for the next tick, so no second input goes out.
        _now = 125_000;
        await _client.Advance(TimeSpan.FromMilliseconds(1), 7);
        Assert.Single(SentInputs());

        _now = 140_000;
        await _client.Advance(TimeSpan.FromMilliseconds(20), 8);
        var after = SentInputs();
        Assert.Equal(2, after.Count);
        Assert.True(ulong.Parse((string)after[1]["target_tick"]!) > ulong.Parse((string)after[0]["target_tick"]!));
    }

    [Fact]
    public async Task AdvanceHoldsThenReturnsNoStateAfterHoldDeadline()
    {
        await PrepareAsync();
        _now = 248_999;
        var frame = await _client.Advance(TimeSpan.Zero, 0);
        Assert.True(frame.HasState);
        Assert.True(frame.IsHolding);
        Assert.Equal(47UL, frame.FromTick);
        Assert.Equal(0, frame.Ratio);
        _now = 249_000;
        Assert.False((await _client.Advance(TimeSpan.Zero, 0)).HasState);
    }

    [Fact]
    public async Task AnchorSnapshotUsReplacesTheFiftyMillisecondDefault()
    {
        await PrepareAsync(snapshotUs: 100_000);
        // Hold doubles with a 100 ms snapshot period, so the default's deadline (249_000) no longer ends it.
        _now = 249_000;
        Assert.True((await _client.Advance(TimeSpan.Zero, 0)).HasState);
        _now = 449_000;
        Assert.False((await _client.Advance(TimeSpan.Zero, 0)).HasState);
    }

    [Fact]
    public async Task SnapshotWithoutSnapshotUsUsesFiftyMilliseconds()
    {
        await PrepareAsync();
        _now = 248_999;
        Assert.True((await _client.Advance(TimeSpan.Zero, 0)).HasState);
        _now = 249_000;
        Assert.False((await _client.Advance(TimeSpan.Zero, 0)).HasState);
    }

    [Fact]
    public async Task FireIsKeptUntilReadyAndRidesOnTheNextInput()
    {
        _client.Fire(11);
        _client.Fire(12);
        await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.Equal(2, _client.PendingActionCount);
        Assert.Empty(SentInputs());

        await PrepareAsync();
        _now = 124_000;
        await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        var input = Assert.Single(SentInputs());
        var actions = input["actions"]!.AsArray();
        Assert.Equal(new[] { 11, 12 }, actions.Select(a => (int)a!["payload"]!).ToArray());
        Assert.Equal(new[] { "0", "1" }, actions.Select(a => (string)a!["action_id"]!).ToArray());
        Assert.NotNull(actions[0]!["view"]);
        Assert.Equal(0, _client.PendingActionCount);

        _now = 140_000;
        await _client.Advance(TimeSpan.FromMilliseconds(20), 1);
        Assert.Empty(SentInputs()[1]["actions"]!.AsArray());
    }

    [Fact]
    public async Task FireIsResentAfterFailedSend()
    {
        await PrepareAsync();
        _now = 124_000;
        _client.Fire(5);
        _transport.FailNextInputSend = new IOException("down");
        await Assert.ThrowsAsync<IOException>(async () => await _client.Advance(TimeSpan.FromMilliseconds(16), 1));
        Assert.Equal(1, _client.PendingActionCount);
        Assert.Empty(SentInputs());

        _now = 160_000;
        await _client.Advance(TimeSpan.FromMilliseconds(40), 1);
        var input = Assert.Single(SentInputs());
        Assert.Equal(5, (int)input["actions"]![0]!["payload"]!);
        Assert.Equal(0, _client.PendingActionCount);
    }

    [Fact]
    public async Task DeltaSnapshotIsAppliedToTheBaselineTick()
    {
        _client.UseDeltaDecoder(new MergeDecoder());
        await PrepareAsync();
        await StateSnapshotAsync(50, """{"hp":10,"x":1}""");
        await DeltaSnapshotAsync(55, baseTick: 50, delta: """{"x":9}""");

        _now = 1000 + 300_000;
        var frame = await _client.Advance(TimeSpan.Zero, 0);
        Assert.False(_client.FullSnapshotRequired);
        // The newest retained snapshot (tick 55) is the delta applied on tick 50's state.
        _now = 1000 + 1_000;
        var state = LatestState();
        Assert.Equal(10, (int)state!["hp"]!);
        Assert.Equal(9, (int)state["x"]!);
        _ = frame;
    }

    [Fact]
    public async Task DeltaWithoutBaselineIsDroppedAndSignaled()
    {
        _client.UseDeltaDecoder(new MergeDecoder());
        var missing = new List<ulong>();
        _client.BaselineMissing += missing.Add;
        await PrepareAsync();
        await DeltaSnapshotAsync(55, baseTick: 49, delta: """{"x":9}""");

        Assert.Equal(new[] { 49UL }, missing);
        Assert.True(_client.FullSnapshotRequired);
        Assert.Equal(47UL, LatestTick());   // the dropped delta was not stored

        await StateSnapshotAsync(60, """{"hp":1}""");
        Assert.False(_client.FullSnapshotRequired);
        Assert.Equal(60UL, LatestTick());
    }

    [Fact]
    public async Task DeltaWithoutRegisteredDecoderIsDroppedAndSignaled()
    {
        await PrepareAsync();
        await StateSnapshotAsync(50, """{"hp":10}""");
        await DeltaSnapshotAsync(55, baseTick: 50, delta: """{"x":9}""");
        Assert.True(_client.FullSnapshotRequired);
        Assert.Equal(50UL, LatestTick());
    }

    [Fact]
    public void UseDeltaDecoderRejectsNullAndSecondRegistration()
    {
        Assert.Throws<ArgumentNullException>(() => _client.UseDeltaDecoder<JsonNode>(null!));
        _client.UseDeltaDecoder(new MergeDecoder());
        Assert.Throws<InvalidOperationException>(() => _client.UseDeltaDecoder(new MergeDecoder()));
    }

    [Fact]
    public void EnablePredictionValidatesArguments()
    {
        var sim = new NoopPredictor();
        Assert.Throws<ArgumentNullException>(() => _client.EnablePrediction(null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => _client.EnablePrediction(sim, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => _client.EnablePrediction(sim, -1));
        _client.EnablePrediction(sim);
        Assert.Throws<InvalidOperationException>(() => _client.EnablePrediction(sim, 1024));
    }

    [Fact]
    public async Task AdvanceRunsPredictionTickBeforeSendingTheInput()
    {
        var sim = new NoopPredictor();
        _client.EnablePrediction(sim, 4096);
        await PrepareAsync();
        Assert.Equal(1, sim.Restores);   // prediction starts at the first snapshot

        _now = 124_000;
        await _client.Advance(TimeSpan.FromMilliseconds(16), 3);
        var input = Assert.Single(SentInputs());
        Assert.Equal(new[] { ulong.Parse((string)input["target_tick"]!) }, sim.Ticks);
        Assert.Equal(3, sim.LastInput);
    }

    [Fact]
    public async Task FarOffTargetSetsRequiresResynchronizationOnTheFrame()
    {
        _client.EnablePrediction(new NoopPredictor());
        await PrepareAsync();
        _now = 124_000;
        Assert.False((await _client.Advance(TimeSpan.FromMilliseconds(16), 1)).RequiresResynchronization);
        _now = 10_000_000;
        var frame = await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.True(frame.RequiresResynchronization);
    }

    private List<JsonNode> SentInputs() => _transport.Sent
        .Where(sent => sent.Name == "NetworkSyncInputV1")
        .Select(sent => sent.Payload.FromJson<JsonNode>()!)
        .ToList();

    private ulong LatestTick() => ulong.Parse(
        (string)Peek()["anchor"]!["tick"]!);

    private JsonNode? LatestState() => Peek()["state"];

    // Reads the newest retained snapshot through a throwaway interpolation at a late target.
    private JsonNode Peek()
    {
        var field = typeof(NetworkSyncClient<int, int, JsonNode>).GetField(
            "_snapshots", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var list = (List<NetworkSyncSnapshotV1<JsonNode>>)field.GetValue(_client)!;
        var latest = list[^1];
        return new JsonObject
        {
            ["anchor"] = new JsonObject { ["tick"] = latest.Anchor.Tick.ToString() },
            ["state"] = latest.State?.DeepClone(),
        };
    }

    private async Task PrepareAsync(ulong? snapshotUs = null)
    {
        await _client.Advance(TimeSpan.Zero, 0);   // first ping
        _now = 1000;
        await PongAsync();
        await SnapshotAsync(42, snapshotUs);
        await SnapshotAsync(47, snapshotUs);
    }

    private ValueTask PongAsync()
    {
        var pong = Fixture("pong");
        SetAnchor(pong, 42, null);
        pong["probe_id"] = "0";
        pong["t1_us"] = "0";
        pong["hold_us"] = "5";
        return _transport.Receive("NetworkSyncPongV1", pong.ToJsonString());
    }

    private ValueTask SnapshotAsync(ulong tick, ulong? snapshotUs = null)
    {
        var snapshot = Fixture("snapshot-null");
        SetAnchor(snapshot, tick, snapshotUs);
        return _transport.Receive("NetworkSyncSnapshotV1", snapshot.ToJsonString());
    }

    private ValueTask StateSnapshotAsync(ulong tick, string state)
    {
        var snapshot = Fixture("snapshot-null");
        SetAnchor(snapshot, tick, null);
        snapshot["state"] = JsonNode.Parse(state);
        return _transport.Receive("NetworkSyncSnapshotV1", snapshot.ToJsonString());
    }

    private ValueTask DeltaSnapshotAsync(ulong tick, ulong baseTick, string delta)
    {
        var snapshot = Fixture("snapshot-null");
        SetAnchor(snapshot, tick, null);
        snapshot.AsObject().Remove("state");
        snapshot["base_tick"] = baseTick.ToString();
        snapshot["delta"] = JsonNode.Parse(delta);
        return _transport.Receive("NetworkSyncSnapshotV1", snapshot.ToJsonString());
    }

    private static void SetAnchor(JsonNode packet, ulong tick, ulong? snapshotUs)
    {
        var anchor = packet["anchor"]!;
        anchor["epoch"] = "1";
        anchor["tick"] = tick.ToString();
        anchor["tick_us"] = "10000";
        anchor["match_id"] = "match-1";
        anchor.AsObject().Remove("snapshot_us");
        if (snapshotUs is { } us)
            anchor["snapshot_us"] = us.ToString();
    }

    private static JsonNode Fixture(string name) => JsonNode.Parse(
        JsonNode.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "fixtures.json")))!
            .AsArray().Single(row => (string?)row!["name"] == name)!["payload"]!.GetValue<string>())!;

    private sealed class MergeDecoder : INetworkSyncDeltaDecoder<JsonNode, JsonNode>
    {
        public JsonNode Apply(JsonNode baseline, JsonNode delta)
        {
            var result = baseline.DeepClone().AsObject();
            foreach (var (key, value) in delta.AsObject())
                result[key] = value?.DeepClone();
            return result;
        }
    }

    private sealed class NoopPredictor : INetworkSyncPredictor<int, JsonNode>
    {
        public int Restores;
        public int LastInput;
        public List<ulong> Ticks { get; } = new();
        public byte[] Save() => new byte[] { 1 };
        public void Restore(JsonNode? server) => Restores++;
        public void RunTick(ulong tick, int input, bool replay)
        {
            Ticks.Add(tick);
            LastInput = input;
        }
        public bool Matches(JsonNode? server, byte[] predicted) => true;
    }
}
