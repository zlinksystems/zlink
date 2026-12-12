// SPDX-License-Identifier: LicenseRef-Zlink
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector;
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AttachRejectsUnregisteredOrMismatchedCodec(bool registered)
    {
        IZlinkStreamPayloadCodec codec = registered
            ? new RegisteredCodec("application/x-msgpack")
            : new UnregisteredCodec();
        var (connector, transport) = TestConnector.Create(codec);
        using var client = new NetworkSyncClient<int, int, int>();
        Assert.Throws<ArgumentException>(() => client.Attach(connector, "match-1"));
        Assert.Equal(0, transport.Subscriptions);
    }

    [Fact]
    public void AttachRejectsNonProtobufGameTypesBeforeSubscribing()
    {
        var (connector, transport) = TestConnector.Create(new RegisteredCodec("application/x-protobuf"));
        using var client = new NetworkSyncClient<int, int, int>();
        var error = Assert.Throws<ArgumentException>(() => client.Attach(connector, "match-1"));
        Assert.Contains("Google.Protobuf.IMessage", error.Message);
        Assert.Equal(0, transport.Subscriptions);
    }

    [Theory]
    [InlineData("application/x-protobuf", "Bw==")]
    [InlineData("application/x-msgpack", "/w==")]
    [InlineData("application/x-msgpack", null)]
    public async Task InvalidBinaryObjectIsDroppedAndTheNextObjectIsAccepted(string contentType, string? gameValue)
    {
        var codec = new RegisteredCodec("application/x-msgpack", ZlinkStreamCodec.MessagePack);
        var (connector, transport) = TestConnector.Create(codec);
        using var client = new NetworkSyncClient<int, int, int>(() => _now);
        client.Attach(connector, "match-1");
        var errors = new List<Exception>();
        client.SnapshotRejected += errors.Add;
        var snapshot = ObjectPacketTestData.Snapshot();
        SetAnchor(snapshot, 50, null);
        snapshot["anchor"]!["epoch"] = "2";
        snapshot["state"] = gameValue;
        snapshot["payload_codec"] = contentType;
        await transport.ReceiveObjects(snapshot);
        Assert.Single(errors);
        Assert.Equal(ZlinkStreamConnectionState.Connected, transport.State);

        snapshot["anchor"]!["epoch"] = "1";
        snapshot["payload_codec"] = "application/x-msgpack";
        snapshot["state"] = "Bw==";
        await transport.ReceiveObjects(snapshot);
        Assert.Single(errors);
        Assert.True(client.Objects.TryGet(new NetworkSyncObjectId(0), out var sample));
        Assert.Equal(7, sample.To);
    }

    [Theory]
    [InlineData("{")]
    [InlineData("{}")]
    public async Task MalformedSnapshotEnvelopeIsDroppedAndTheNextSnapshotIsAccepted(string json)
    {
        await PrepareAsync();
        var errors = new List<Exception>();
        _client.SnapshotRejected += errors.Add;

        await _transport.Receive(NetworkSyncPackets.Snapshot, json);
        Assert.Single(errors);
        Assert.Equal(ZlinkStreamConnectionState.Connected, _transport.State);

        await StateSnapshotAsync(50, """{"hp":10}""");
        Assert.Equal(50UL, (await HoldingFrameAsync(50)).ToTick);
    }

    [Fact]
    public async Task JsonObjectValueIsDecodedOnceFromTheRawEnvelope()
    {
        var snapshot = ObjectPacketTestData.Snapshot();
        SetAnchor(snapshot, 50, null);
        snapshot["state"] = new string('x', 1024);
        var (connector, transport) = TestConnector.Create();
        using var client = new NetworkSyncClient<int, int, MeasuredState>(() => 0);
        client.Attach(connector, "match-1");

        MeasuredStateConverter.LastMeasurement = (0, -1);
        await transport.ReceiveObjects(snapshot);
        Assert.Equal((1, 0), MeasuredStateConverter.LastMeasurement);
        Assert.True(client.Objects.TryGet(new NetworkSyncObjectId(0), out var sample));
        Assert.Equal(1024, sample.To.Value.Length);
    }

    [JsonConverter(typeof(MeasuredStateConverter))]
    public sealed record MeasuredState(string Value);

    public sealed class MeasuredStateConverter : JsonConverter<MeasuredState>
    {
        [ThreadStatic]
        private static (int Reads, int Depth) _lastMeasurement;

        public static (int Reads, int Depth) LastMeasurement
        {
            get => _lastMeasurement;
            set => _lastMeasurement = value;
        }

        public override MeasuredState Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        {
            LastMeasurement = (LastMeasurement.Reads + 1, reader.CurrentDepth);
            return new(reader.GetString()!);
        }

        public override void Write(Utf8JsonWriter writer, MeasuredState value, JsonSerializerOptions options) =>
            writer.WriteStringValue(value.Value);
    }

    [Theory]
    [InlineData(0UL)]
    [InlineData(9_000_000_000_000_000_000UL)]
    [InlineData(9_223_372_036_852_275_807UL)]
    [InlineData(18_000_000_000_000_000_000UL)]
    public void WarningLimiterReportsFirstRejectionAndCountsTheSuppressedRejections(ulong start)
    {
        var warnings = new PayloadRejectionWarnings();
        Assert.True(Report(0, out var first));
        Assert.Equal(1, first);

        Assert.False(Report(0, out _));
        Assert.False(Report(4_999_999, out _));
        Assert.True(Report(5_000_000, out var accumulated));
        Assert.Equal(3, accumulated);

        Assert.False(Report(5_000_000, out _));
        Assert.True(Report(10_000_000, out var next));
        Assert.Equal(2, next);

        bool Report(ulong offset, out long count) =>
            warnings.TryReport(unchecked((long)(start + offset)), 1_000_000, out count);
    }

    private class UnregisteredCodec : IZlinkStreamPayloadCodec
    {
        public virtual ZlinkStreamEncodedPayload Encode<T>(T payload) => throw new NotSupportedException();
        public int Decoded { get; private set; }
        public T Decode<T>(ZlinkStreamEncodedPayload payload)
        {
            if (payload.Payload.Span is not [7])
                throw new FormatException("Invalid test payload.");
            Decoded++;
            return (T)(object)7;
        }
    }

    private sealed class RegisteredCodec(string contentType, ZlinkStreamCodec codec = ZlinkStreamCodec.Protobuf)
        : UnregisteredCodec, IZlinkStreamCodecRegistration
    {
        public string ContentType => contentType;
        public ZlinkStreamCodec Codec => codec;

        public override ZlinkStreamEncodedPayload Encode<T>(T payload) =>
            new(codec, new[] { (byte)(int)(object)payload! });
    }

    [Fact]
    public async Task PublicConstructorTakesNoSnapshotInterval()
    {
        Assert.Empty(typeof(NetworkSyncClient<int, int, int>).GetConstructors()
            .Where(c => c.GetParameters().Length != 0));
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
        Assert.True(_client.Objects.TryGet(new NetworkSyncObjectId(0), out var sample));
        Assert.Equal((42UL, 47UL), (sample.FromTick, sample.ToTick));
        Assert.Equal(0.5, sample.Ratio, 8);
        Assert.False(sample.IsHolding);
        var inputs = SentInputs();
        Assert.Single(inputs);
        Assert.Equal(7, (int)inputs[0]["input"]!);

        // Too little time has passed for the next tick, so no second input goes out.
        _now = 125_000;
        await _client.Advance(TimeSpan.FromMilliseconds(1), 7);
        Assert.Single(SentInputs());

        _now = 140_000;
        await _client.Advance(TimeSpan.FromMilliseconds(11), 8);
        var after = SentInputs();
        Assert.Equal(2, after.Count);
        Assert.True(ulong.Parse((string)after[1]["target_tick"]!) > ulong.Parse((string)after[0]["target_tick"]!));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AdvanceCatchesUpAtMostFourTicksAndCarriesTheRemainingTime(bool firstInputAlreadySent)
    {
        await PrepareAsync();
        _now = 124_000;
        if (firstInputAlreadySent)
            await _client.Advance(TimeSpan.Zero, 6);
        var before = SentInputs().Count;

        await _client.Advance(TimeSpan.FromMilliseconds(100), 7);
        Assert.Equal(before + 4, SentInputs().Count);

        await _client.Advance(TimeSpan.Zero, 8);
        Assert.Equal(before + 8, SentInputs().Count);

        await _client.Advance(TimeSpan.Zero, 9);
        var inputs = SentInputs();
        Assert.Equal(before + 9, inputs.Count);
        var ticks = inputs.Select(packet => ulong.Parse((string)packet["target_tick"]!)).ToArray();
        Assert.Equal(Enumerable.Range(0, ticks.Length).Select(offset => ticks[0] + (ulong)offset), ticks);
        Assert.Equal(new[] { 7, 7, 7, 7, 8, 8, 8, 8, 9 }, inputs.Skip(before).Select(packet => (int)packet["input"]!));
    }

    [Fact]
    public async Task AdvanceHoldsThenReturnsNoStateAfterHoldDeadline()
    {
        await PrepareAsync();
        _now = 248_999;
        var frame = await _client.Advance(TimeSpan.Zero, 0);
        Assert.True(frame.HasState);
        Assert.True(_client.Objects.TryGet(new NetworkSyncObjectId(0), out var sample));
        Assert.True(sample.IsHolding);
        Assert.Equal(47UL, sample.FromTick);
        Assert.Equal(0, sample.Ratio);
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
        // Fired before ready: there was nothing drawn, so no view.
        Assert.Null(actions[0]!["view"]);
        Assert.Equal(0, _client.PendingActionCount);

        _now = 140_000;
        await _client.Advance(TimeSpan.FromMilliseconds(20), 1);
        Assert.Empty(SentInputs()[1]["actions"]!.AsArray());
    }

    [Fact]
    public async Task FireKeepsTheViewOfTheMomentItWasFired()
    {
        await PrepareAsync();
        _now = 124_000;
        _client.Fire(5);                       // drawn between ticks 42 and 47 at ratio 0.5
        _now = 150_000;                        // later, the draw point has moved on
        await _client.Advance(TimeSpan.FromMilliseconds(40), 1);
        var view = Assert.Single(SentInputs().SelectMany(input => input["actions"]!.AsArray()))!["view"]!;
        Assert.Equal("42", (string)view["from_tick"]!);
        Assert.Equal("47", (string)view["to_tick"]!);
        Assert.Equal("32768", (string)view["fraction_q16"]!);
    }

    [Fact]
    public async Task FireIsResentAfterFailedSend()
    {
        await PrepareAsync();
        _now = 124_000;
        _client.Fire(5);
        Assert.Equal(0UL, FiredIds().Single());
        _transport.FailNextInputSend = new IOException("down");
        await Assert.ThrowsAsync<IOException>(async () => await _client.Advance(TimeSpan.FromMilliseconds(16), 1));
        Assert.Equal(1, _client.PendingActionCount);
        Assert.Empty(SentInputs());

        _now = 160_000;
        await _client.Advance(TimeSpan.FromMilliseconds(40), 1);
        var action = Assert.Single(SentInputs().SelectMany(input => input["actions"]!.AsArray()))!;
        Assert.Equal(5, (int)action["payload"]!);
        Assert.Equal("0", (string)action["action_id"]!);
        Assert.Equal(0, _client.PendingActionCount);
    }

    [Fact]
    public async Task ResettingTheTimelineDropsKeptActions()
    {
        await PrepareAsync();
        _client.Fire(5);
        Assert.Equal(1, _client.PendingActionCount);
        await _transport.ChangeConnectionState(
            ZlinkStreamConnectionState.Reconnecting, ZlinkStreamConnectionState.Connected);
        Assert.Equal(0, _client.PendingActionCount);
    }

    [Fact]
    public async Task EpochChangeDropsKeptActions()
    {
        await PrepareAsync();
        _client.Fire(5);
        var snapshot = ObjectPacketTestData.Snapshot();
        SetAnchor(snapshot, 50, null);
        snapshot["anchor"]!["epoch"] = "2";
        await _transport.ReceiveObjects(snapshot.ToJsonString());
        Assert.Equal(0, _client.PendingActionCount);
    }

    [Fact]
    public async Task UnsentActionTakesIdsAfterTheServerLastActionId()
    {
        await PrepareAsync();
        _client.Fire(5);   // got id 0 before the server said it had accepted up to 9
        var snapshot = ObjectPacketTestData.Snapshot();
        SetAnchor(snapshot, 50, null);
        snapshot["last_action_id"] = "9";
        await _transport.ReceiveObjects(snapshot.ToJsonString());
        _now = 124_000;
        await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.Equal("10", (string)Assert.Single(SentInputs())["actions"]![0]!["action_id"]!);
    }

    [Fact]
    public async Task AdvanceToTheSameTargetTickDoesNotSendAnInput()
    {
        await PrepareAsync();
        _now = 124_000;
        await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.Single(SentInputs());

        // One tick is due, but the clock still selects the submitted target.
        await _client.Advance(TimeSpan.FromMilliseconds(10), 2);
        Assert.Single(SentInputs());
    }

    [Fact]
    public async Task AdvanceOnADisconnectedConnectorSendsNothingAndHasNoState()
    {
        _transport.State = ZlinkStreamConnectionState.Disconnected;
        var frame = await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.False(frame.HasState);
        Assert.Empty(_transport.Sent);

        // Ready, then the connection drops: no ping and no input, and kept actions stay.
        _transport.State = ZlinkStreamConnectionState.Connected;
        await PrepareAsync();
        _client.Fire(7);
        _transport.State = ZlinkStreamConnectionState.Reconnecting;
        var sent = _transport.Sent.Count;
        _now = 700_000;
        await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.Equal(sent, _transport.Sent.Count);
        Assert.Equal(1, _client.PendingActionCount);
    }

    [Fact]
    public void SetupCallsChainAndReturnTheSameClient()
    {
        var chained = _client.WithPrediction(new NoopPredictor(), 2048);
        Assert.Same(_client, chained);
    }

    [Fact]
    public void WithPredictionValidatesArguments()
    {
        var sim = new NoopPredictor();
        Assert.Throws<ArgumentNullException>(() => _client.WithPrediction(null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => _client.WithPrediction(sim, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => _client.WithPrediction(sim, -1));
        _client.WithPrediction(sim);
        Assert.Throws<InvalidOperationException>(() => _client.WithPrediction(sim, 1024));
    }

    [Fact]
    public async Task AdvanceRunsPredictionTickBeforeSendingTheInput()
    {
        var sim = new NoopPredictor { OnTick = () => Assert.Empty(SentInputs()) };
        _client.WithPrediction(sim, 4096);
        await PrepareAsync();
        Assert.Equal(1, sim.Restores);   // prediction starts at the first snapshot

        _now = 124_000;
        await _client.Advance(TimeSpan.FromMilliseconds(16), 3);
        var input = Assert.Single(SentInputs());
        Assert.Equal(new[] { ulong.Parse((string)input["target_tick"]!) }, sim.Ticks);
        Assert.Equal(3, sim.LastInput);
    }

    [Fact]
    public async Task AdvancePredictsFiredActionsAtTheirInputTickAndReplaysTheSameTickData()
    {
        var sim = new NoopPredictor { MatchState = false };
        _client.WithPrediction(sim);
        await PrepareAsync();
        _now = 124_000;
        await _client.Advance(TimeSpan.Zero, 2);

        _client.Fire(5);
        _client.Fire(9);
        _now += 100_000;
        await _client.Advance(TimeSpan.FromMilliseconds(100), 3);

        var inputs = SentInputs();
        Assert.Equal(5, inputs.Count);
        Assert.Equal(inputs.Select(packet => ulong.Parse((string)packet["target_tick"]!)), sim.Ticks);
        var live = sim.TickData.ToArray();
        var actions = inputs[1]["actions"]!.AsArray().Select(action => (int)action!["payload"]!).ToArray();
        Assert.Equal(new[] { 5, 9 }, actions);
        Assert.Equal(actions, live[1].Actions);
        Assert.All(live.Skip(2), tick => Assert.Empty(tick.Actions));
        Assert.All(live.Skip(1), tick => Assert.Equal(3, tick.Input));
        Assert.All(live, tick =>
        {
            Assert.Equal(TimeSpan.FromMilliseconds(10), tick.DeltaTime);
            Assert.False(tick.IsReplay);
        });

        await StateSnapshotAsync(sim.Ticks[0], "{}");
        _transport.State = ZlinkStreamConnectionState.Reconnecting;
        await _client.Advance(TimeSpan.Zero, 0);
        _transport.State = ZlinkStreamConnectionState.Connected;

        var replay = sim.TickData.Skip(live.Length).ToArray();
        Assert.Equal(4, replay.Length);
        for (var i = 0; i < replay.Length; i++)
        {
            Assert.True(replay[i].IsReplay);
            Assert.Equal(live[i + 1].Tick, replay[i].Tick);
            Assert.Equal(live[i + 1].Input, replay[i].Input);
            Assert.Equal(live[i + 1].Actions, replay[i].Actions);
            Assert.Equal(live[i + 1].DeltaTime, replay[i].DeltaTime);
        }
        Assert.Equal(inputs.Count, SentInputs().Count);
    }

    [Fact]
    public async Task FarOffTargetSetsRequiresResynchronizationOnTheFrame()
    {
        _client.WithPrediction(new NoopPredictor());
        await PrepareAsync();
        _now = 124_000;
        Assert.False((await _client.Advance(TimeSpan.FromMilliseconds(16), 1)).RequiresResynchronization);
        _now = 10_000_000;
        var frame = await _client.Advance(TimeSpan.FromMilliseconds(16), 1);
        Assert.True(frame.RequiresResynchronization);
        Assert.False(frame.HasState);
    }

    [Fact]
    public async Task AdvanceRejectsOverlapAndCallsAfterDispose()
    {
        var started = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _transport.BlockNextSendStarted = started;
        _transport.ReleaseBlockedSend = release;
        var first = _client.Advance(TimeSpan.Zero, 1);
        await started.Task;
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await _client.Advance(TimeSpan.Zero, 2));
        _client.Dispose();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await _client.Advance(TimeSpan.Zero, 3));
        release.SetResult(true);
        await first;
    }

    private List<JsonNode> SentInputs() => _transport.Sent
        .Where(sent => sent.Name == "NetworkSyncInputV1")
        .Select(sent => sent.Payload.FromJson<JsonNode>()!)
        .ToList();

    private IReadOnlyList<ulong> FiredIds() => _client.PendingActionIds;

    // Moves the clock so the render target is just past the newest snapshot: Advance then holds on it,
    // and the object sample holds the newest value.
    // The render target is TickAt(now) minus the 100 ms hold delay (about 10 ticks), clock anchored at tick 42 at 1000 us.
    private async Task<NetworkSyncObjectSample<JsonNode>> HoldingFrameAsync(ulong latestTick)
    {
        _now = 1000 + (latestTick + 15 - 42) * 10_000;
        var frame = await _client.Advance(TimeSpan.Zero, 0);
        Assert.True(frame.HasState);
        Assert.True(_client.Objects.TryGet(new NetworkSyncObjectId(0), out var sample));
        Assert.True(sample.IsHolding);
        return sample;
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
        var snapshot = ObjectPacketTestData.Snapshot();
        SetAnchor(snapshot, tick, snapshotUs);
        return _transport.ReceiveObjects(snapshot.ToJsonString());
    }

    private ValueTask StateSnapshotAsync(ulong tick, string state)
    {
        var snapshot = ObjectPacketTestData.Snapshot();
        SetAnchor(snapshot, tick, null);
        snapshot["state"] = JsonNode.Parse(state);
        return _transport.ReceiveObjects(snapshot.ToJsonString());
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

    private sealed class NoopPredictor : INetworkSyncPredictor<int, int, JsonNode>
    {
        public int Restores;
        public int LastInput;
        public List<ulong> Ticks { get; } = new();
        public List<(ulong Tick, int Input, int[] Actions, TimeSpan DeltaTime, bool IsReplay)> TickData { get; } = new();
        public bool MatchState { get; init; } = true;
        public Action? OnTick { get; init; }
        public byte[] Save() => new byte[] { 1 };
        public void Restore(NetworkSyncObjectId id, JsonNode? server) => Restores++;
        public void RunTick(in NetworkSyncPredictionTick<int, int> tick)
        {
            OnTick?.Invoke();
            Ticks.Add(tick.Tick);
            LastInput = tick.Input;
            TickData.Add((tick.Tick, tick.Input, tick.Actions.ToArray(), tick.DeltaTime, tick.IsReplay));
        }
        public bool Matches(NetworkSyncObjectId id, JsonNode? server, byte[] predicted) => MatchState;
    }
}
