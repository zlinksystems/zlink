// SPDX-License-Identifier: LicenseRef-Zlink
using System.Text.Json.Nodes;
using System.Text.Json;
using Zlink.NetworkSync.Wire;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

namespace Zlink.NetworkSync.Tests;

public sealed class PredictionTests
{
    [Fact]
    public void ByteLimitCountsTheJsonLengthOfEveryAction()
    {
        const int input = 1;
        int[] actions = { 23, -456 };
        var recordBytes = input.ToJson().Payload.Length + actions.Sum(action => action.ToJson().Payload.Length)
            + sizeof(int);
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0, maxBytes: recordBytes);
        prediction.Run(1, input, actions);
        Assert.Equal(1, prediction.BufferedTickCount);
        Assert.Equal(recordBytes, prediction.BufferedBytes);

        var smaller = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0, maxBytes: recordBytes - 1);
        smaller.Run(1, input);
        smaller.Run(2, input, actions);
        Assert.Equal(2UL, smaller.CurrentTick);
        Assert.Equal(0, smaller.BufferedTickCount);
        Assert.Equal(0, smaller.BufferedBytes);
    }

    [Fact]
    public void MatchingSnapshotDoesNotRestoreOrReplay()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 200_000, interpolationUs: 100_000);
        prediction.Run(1, 1);
        prediction.Run(2, 1);
        Assert.Equal(PredictionReconcileResult.Matched, prediction.Reconcile(2, [(new NetworkSyncObjectId(0), sim.State)]));
        Assert.Equal(0, sim.Restores);
        Assert.Equal(0, sim.Replays);
    }

    [Fact]
    public void MismatchRestoresSnapshotAndReplaysThroughCurrentTick()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 200_000, interpolationUs: 100_000);
        prediction.Run(1, 1);
        prediction.Run(2, 1);
        prediction.Run(3, 1);
        Assert.Equal(PredictionReconcileResult.Replayed, prediction.Reconcile(2, [(new NetworkSyncObjectId(0), 100)]));
        Assert.Equal(100, sim.RestoredServerState);
        Assert.Equal(new[] { (3UL, true) }, sim.Ticks.FindAll(tick => tick.Item2));
        Assert.Equal(101, sim.State);
    }

    [Fact]
    public void SnapshotBeforePredictionStartIsIgnoredWithoutClearingRecords()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 200_000, interpolationUs: 100_000);
        prediction.BeginPrediction(5, [(new NetworkSyncObjectId(0), 50)]);
        prediction.Run(8, 1);
        prediction.Run(9, 1);
        var restores = sim.Restores;

        Assert.Equal(PredictionReconcileResult.Ignored, prediction.Reconcile(6, [(new NetworkSyncObjectId(0), 100)]));
        Assert.Equal(2, prediction.BufferedTickCount);
        Assert.Equal(restores, sim.Restores);
    }

    [Fact]
    public void MissingRetainedRecordResetsToServerAndCanRestartFromTheNewLeadTarget()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 200_000, interpolationUs: 100_000, maxBytes: 5);
        prediction.BeginPrediction(5, [(new NetworkSyncObjectId(0), 50)]);
        prediction.Run(8, 1);
        prediction.Run(9, 2);

        Assert.Equal(PredictionReconcileResult.Reset, prediction.Reconcile(8, [(new NetworkSyncObjectId(0), 50)]));
        Assert.Equal(50, sim.State);
        Assert.Equal(0, prediction.BufferedTickCount);

        prediction.Run(9, 2);
        Assert.Equal(9UL, prediction.CurrentTick);
        Assert.Equal(9UL, sim.Ticks[^1].Item1);
    }

    [Fact]
    public void ReplayBudgetOverflowResetsToServer()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 2_000_000, interpolationUs: 0);
        prediction.BeginPrediction(0, [(new NetworkSyncObjectId(0), 0)]);
        for (var i = 1; i <= 12; i++) prediction.Run((ulong)i, 1);
        Assert.Equal(PredictionReconcileResult.Reset, prediction.Reconcile(1, [(new NetworkSyncObjectId(0), 50)]));
        Assert.Equal(50, sim.State);
        Assert.Equal(0, prediction.BufferedTickCount);
    }

    [Theory]
    [InlineData(10, true)]
    [InlineData(11, false)]
    public void ReplayBudgetBoundaryIsInclusive(int replayTicks, bool expectedReplayed)
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 2_000_000, interpolationUs: 0);
        prediction.BeginPrediction(0, [(new NetworkSyncObjectId(0), 0)]);
        for (var tick = 1UL; tick <= (ulong)replayTicks + 1; tick++) prediction.Run(tick, 1);

        Assert.Equal(expectedReplayed ? PredictionReconcileResult.Replayed : PredictionReconcileResult.Reset,
            prediction.Reconcile(1, [(new NetworkSyncObjectId(0), 50)]));
    }

    [Fact]
    public void RetentionWindowDropsRecordsOutsideItsTickRange()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0);
        prediction.BeginPrediction(0, [(new NetworkSyncObjectId(0), 0)]);
        for (var i = 1; i <= 40; i++) prediction.Run((ulong)i, 1);
        Assert.Equal(10, prediction.BufferedTickCount);
        Assert.Equal(PredictionReconcileResult.Reset, prediction.Reconcile(1, [(new NetworkSyncObjectId(0), 50)]));
    }

    [Fact]
    public void RetentionUpdatesReuseRecordArrayAndTrimWhenWindowShrinks()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 1_000_000, interpolationUs: 0);
        prediction.BeginPrediction(0, [(new NetworkSyncObjectId(0), 0)]);
        for (var tick = 1UL; tick <= 15; tick++) prediction.Run(tick, 1);

        prediction.UpdateRetention(1_000_000, 0);
        var recordBuffer = prediction.RecordBufferIdentity;
        for (var snapshot = 0; snapshot < 100; snapshot++)
            prediction.UpdateRetention((ulong)(snapshot % 10) * 10_000, 0);

        Assert.Same(recordBuffer, prediction.RecordBufferIdentity);
        Assert.Equal(10, prediction.BufferedTickCount);
        Assert.Equal(PredictionReconcileResult.Reset, prediction.Reconcile(5, [(new NetworkSyncObjectId(0), 5)]));
        Assert.Equal(0, prediction.BufferedTickCount);
    }

    [Fact]
    public void RetentionCapacityGrowsByTicksAndNeverShrinks()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0, maxBytes: 5);
        var initialBuffer = prediction.RecordBufferIdentity;
        prediction.UpdateRetention(5_000_000, 0);
        var grownBuffer = prediction.RecordBufferIdentity;
        Assert.NotSame(initialBuffer, grownBuffer);
        prediction.UpdateRetention(0, 0);
        Assert.Same(grownBuffer, prediction.RecordBufferIdentity);
    }

    [Fact]
    public void ByteLimitTrimsOldestRecordsAndTracksAddedAndRemovedBytes()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0, maxBytes: 15);
        prediction.BeginPrediction(0, [(new NetworkSyncObjectId(0), 0)]);
        for (var i = 1; i <= 5; i++)
        {
            prediction.Run((ulong)i, 1);
            Assert.Equal(prediction.BufferedTickCount * 5, prediction.BufferedBytes);
        }
        Assert.Equal(3, prediction.BufferedTickCount);
        Assert.Equal(15, prediction.BufferedBytes);

        Assert.Equal(PredictionReconcileResult.Replayed, prediction.Reconcile(3, [(new NetworkSyncObjectId(0), 100)]));
        Assert.Equal(prediction.BufferedTickCount * 5, prediction.BufferedBytes);
        prediction.Run(6, 1);
        Assert.Equal(prediction.BufferedTickCount * 5, prediction.BufferedBytes);
    }

    [Fact]
    public void TickNumbersAreContinuous()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0);
        for (var tick = 1UL; tick <= 5; tick++) prediction.Run(tick, 1);
        Assert.Equal(new[] { 1UL, 2UL, 3UL, 4UL, 5UL }, sim.Ticks.ConvertAll(tick => tick.Item1));
    }

    [Fact]
    public void RetainedTicksRejectAGap()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0);
        for (var tick = 1UL; tick <= 5; tick++) prediction.Run(tick, 1);
        Assert.Throws<InvalidOperationException>(() => prediction.Run(7, 1));
        Assert.Equal(5UL, prediction.CurrentTick);
    }

    [Fact]
    public void PredictionContinuesFromSnapshotTick()
    {
        var sim = new FakeSimulation();
        var prediction = sim.Create(tickUs: 100_000, leadUs: 0, interpolationUs: 0);
        prediction.BeginPrediction(5, [(new NetworkSyncObjectId(0), 0)]);
        prediction.Run(6, 2);
        prediction.Run(7, 3);
        Assert.Equal(new[] { 6UL, 7UL }, sim.Ticks.ConvertAll(tick => tick.Item1));
        Assert.Equal(5, sim.State);
    }

    [Fact]
    public void WithPredictionRejectsNullPredictorBadBytesAndSecondCall()
    {
        var (connector, _) = TestConnector.Create();
        using var client = new NetworkSyncClient<int, int, int>();
        client.Attach(connector, "match-1");
        Assert.Throws<ArgumentNullException>(() => client.WithPrediction(null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => client.WithPrediction(new FakeSimulation(), 0));

        client.WithPrediction(new FakeSimulation(), 128);
        Assert.Throws<InvalidOperationException>(() => client.WithPrediction(new FakeSimulation()));
    }

    [Fact]
    public async Task SendAndPredictionShareOneContinuousTargetTick()
    {
        var (connector, transport) = TestConnector.Create();
        ulong now = 0;
        using var client = new NetworkSyncClient<int, int, int>(() => now);
        client.Attach(connector, "match-1");
        var sim = new FakeSimulation();
        client.WithPrediction(sim);
        await client.Advance(TimeSpan.Zero, 0);
        now = 1000;
        await transport.Receive("NetworkSyncPongV1", Pong(5));
        await transport.ReceiveObjects(Snapshot(5, 10));
        await transport.ReceiveObjects(Snapshot(6, 10));
        Assert.True((await client.Advance(TimeSpan.Zero, 2)).HasState);
        now += 10_000;
        await client.Advance(TimeSpan.FromMilliseconds(10.5), 3);
        var sent = transport.Sent
            .Where(item => item.Name == "NetworkSyncInputV1")
            .Select(item => item.Payload.FromJson<JsonNode>()!["target_tick"]!.GetValue<string>())
            .ToArray();
        Assert.Equal(new[] { sim.Ticks[^2].Item1.ToString(), sim.Ticks[^1].Item1.ToString() }, sent);
        Assert.Equal(sim.Ticks[^2].Item1 + 1, sim.Ticks[^1].Item1);
        Assert.Equal(15, sim.State);
        Assert.False(client.RequiresResynchronization);
        now = 1_000_000;
        Assert.True((await client.Advance(TimeSpan.FromMilliseconds(10.5), 4)).RequiresResynchronization);

        await transport.ReceiveObjects(Snapshot(20, 40));
        await client.Advance(TimeSpan.FromMilliseconds(10.5), 4);
        var restartTick = sim.Ticks[^1].Item1;
        Assert.True(restartTick > 20);
        Assert.Equal(restartTick.ToString(),
            transport.Sent[^1].Payload.FromJson<JsonNode>()!["target_tick"]!.GetValue<string>());
    }

    [Fact]
    public async Task ReconcilesAnOpportunityOnceAndRestoresOnlyMismatchedObjects()
    {
        var (connector, transport) = TestConnector.Create();
        ulong now = 0;
        var sim = new TwoObjectPrediction();
        using var client = new NetworkSyncClient<int, int, string>(() => now).WithPrediction(sim);
        client.Attach(connector, "match-1");
        await client.Advance(TimeSpan.Zero, 0);
        now = 1000;
        await transport.Receive("NetworkSyncPongV1", Pong(5));
        await Fragment(5, 0, 1, "initial");
        await Fragment(5, 1, 2, "steady");
        await Fragment(6, 0, 1, "initial");
        await client.Advance(TimeSpan.Zero, 0);
        var target = Assert.Single(sim.Ticks).Tick;
        now += 10_000;
        await client.Advance(TimeSpan.FromMilliseconds(10.5), 0);
        sim.Restored.Clear();

        await Fragment(target, 1, 2, "steady");
        await Fragment(target, 0, 1, "corrected");
        await transport.ReceiveObjects(new ObjectPacket
        {
            MatchId = "match-1", Epoch = 1, Tick = target, TickUs = 10_000, Index = 2,
            Removed = new uint[] { 99 },
        });
        await client.Advance(TimeSpan.Zero, 0);
        Assert.Equal(new (uint, string?)[] { (1u, "corrected") }, sim.Restored);
        Assert.Equal(new uint[] { 2, 1 }, sim.Compared);
        Assert.Single(sim.Ticks, tick => tick.IsReplay);

        // Same-tick records arriving after Advance remain usable for interpolation.
        await Fragment(target, 3, 3, "late");
        await client.Advance(TimeSpan.Zero, 0);
        Assert.True(client.Objects.TryGet(new NetworkSyncObjectId(3), out var sample));
        Assert.Equal("late", sample.To);
        Assert.Single(sim.Restored);
        Assert.Single(sim.Ticks, tick => tick.IsReplay);

        ValueTask Fragment(ulong tick, ushort index, uint id, string value) =>
            transport.ReceiveObjects(new ObjectPacket
            {
                MatchId = "match-1", Epoch = 1, Tick = tick, TickUs = 10_000, Index = index,
                Records = new[] { new SnapshotRecord(id, JsonSerializer.SerializeToUtf8Bytes(value)) },
            });
    }

    private sealed class TwoObjectPrediction : INetworkSyncPredictor<int, int, string>
    {
        public List<(ulong Tick, bool IsReplay)> Ticks { get; } = new();
        public List<(uint Id, string? Value)> Restored { get; } = new();
        public List<uint> Compared { get; } = new();
        public byte[] Save() => [];
        public void Restore(NetworkSyncObjectId id, string? value) => Restored.Add((id.Value, value));
        public void RunTick(in NetworkSyncPredictionTick<int, int> tick) => Ticks.Add((tick.Tick, tick.IsReplay));
        public bool Matches(NetworkSyncObjectId id, string? value, byte[] predicted)
        {
            Compared.Add(id.Value);
            return id.Value == 2 && value == "steady";
        }
    }

    private static string Pong(ulong tick) => $$"""{"anchor":{"match_id":"match-1","epoch":"1","tick":"{{tick}}","tick_us":"10000","since_tick_us":"0"},"probe_id":"0","t1_us":"0","hold_us":"5"}""";
    private static string Snapshot(ulong tick, int state) => $$"""{"anchor":{"match_id":"match-1","epoch":"1","tick":"{{tick}}","tick_us":"10000","since_tick_us":"0"},"state":{{state}},"last_action_id":null,"last_applied_input_tick":null,"used_fallback_input":false,"input_feedback":null}""";

    private sealed class FakeSimulation : INetworkSyncPredictor<int, int, int>
    {
        public int State;
        public int RestoredServerState;
        public int Restores;
        public int Replays;
        public List<(ulong, bool)> Ticks { get; } = new();

        public byte[] Save() => BitConverter.GetBytes(State);
        public void Restore(NetworkSyncObjectId id, int server)
        {
            Restores++;
            State = server;
            RestoredServerState = State;
        }
        public void RunTick(in NetworkSyncPredictionTick<int, int> tick)
        {
            Ticks.Add((tick.Tick, tick.IsReplay));
            if (tick.IsReplay) Replays++;
            State += tick.Input;
        }
        public bool Matches(NetworkSyncObjectId id, int server, byte[] predicted) => server == BitConverter.ToInt32(predicted);

        public NetworkSyncPrediction<int, int, int> Create(ulong tickUs, ulong leadUs, ulong interpolationUs, int maxBytes = 1024 * 1024)
        {
            return new NetworkSyncPrediction<int, int, int>(tickUs, leadUs, interpolationUs, maxBytes, this);
        }
    }
}
