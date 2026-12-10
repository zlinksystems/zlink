using Xunit;
using Xunit.Abstractions;

namespace Zlink.NetworkSync.Interop;

public sealed class PredictionConvergenceTests(ITestOutputHelper output)
{
    [Fact]
    public async Task VirtualClockKeepsDeterministicPredictionRecordsWithinBudget()
    {
        // The real server Spot and the Unity client runtime share the VirtualMatch clock;
        // fixed event ordering makes each transition reproducible without wall-clock waits.
        var match = new VirtualMatch(20, NetworkProfile.All[0]);
        await match.StartAsync();
        var peer = await match.JoinAsync("predicting-player");
        var predictor = new TestPredictor();
        using var client = new NetworkSyncClient<int, int, int>(() => match.Now);
        client.Attach(peer.Connector(), MatchSettings.MatchId);
        client.WithPrediction(predictor, 256);
        await client.Advance(TimeSpan.Zero, 0);
        var submitted = 0;

        for (ulong tick = 1; tick <= 12; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick) + 50_000);
            var sentBefore = peer.LastInput?.TargetTick;
            await client.Advance(TimeSpan.FromMilliseconds(50), 0);
            if (peer.LastInput is { } input && input.TargetTick != sentBefore) submitted++;
        }

        Assert.NotEmpty(peer.Snapshots);
        Assert.True(submitted > 0);
        Assert.True(predictor.Ticks > 0);
        Assert.Equal(BitConverter.GetBytes(peer.Snapshots[^1].State), predictor.LastSavedState);
        output.WriteLine($"deterministic: snapshots={peer.Snapshots.Count} state={peer.Snapshots[^1].State} " +
                         $"replayTicks={predictor.TotalReplayTicks} " +
                         $"payloadBytes={match.PayloadBytes}");
        // A deterministic game never mismatches, so reconciliation never replays.
        Assert.Equal(0, predictor.TotalReplayTicks);
        Assert.True(predictor.Restores > 0);
        Assert.True(predictor.LastSavedState.Length <= 256);
    }

    [Fact]
    public async Task DelayedSnapshotRestoresAndReplaysPredictionInOrder()
    {
        var match = new VirtualMatch(20, NetworkProfile.All[1]);
        await match.StartAsync();
        var peer = await match.JoinAsync("noisy-player");
        var predictor = new TestPredictor { InjectOneLocalError = true };
        using var client = new NetworkSyncClient<int, int, int>(() => match.Now);
        client.Attach(peer.Connector(), MatchSettings.MatchId);
        client.WithPrediction(predictor);
        await client.Advance(TimeSpan.Zero, 0);

        ulong convergedAt = 0;
        var submitted = 0;
        for (ulong tick = 1; tick <= 20; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick));
            var sentBefore = peer.LastInput?.TargetTick;
            await client.Advance(TimeSpan.FromMilliseconds(50), 0);
            if (peer.LastInput is { } input && input.TargetTick != sentBefore) submitted++;
            if (tick < 20)
            {
                await match.AdvanceAsync(match.TickDeadline(tick) + 20_000);
                sentBefore = peer.LastInput?.TargetTick;
                await client.Advance(TimeSpan.FromMilliseconds(20), 0);
                if (peer.LastInput is { } secondInput && secondInput.TargetTick != sentBefore) submitted++;
            }
            if (peer.Snapshots.Count != 0 && peer.Snapshots[^1].State == predictor.State && convergedAt == 0)
                convergedAt = tick;
        }

        Assert.True(predictor.InjectedError);
        Assert.True(submitted > 0);
        Assert.True(predictor.Ticks > 0);
        Assert.True(predictor.Corrections > 0);
        Assert.Equal(peer.Snapshots[^1].State, predictor.State);
        Assert.True(predictor.TotalReplayTicks > 0);
        Assert.Contains("restore", predictor.Events);
        var restore = predictor.Events.LastIndexOf("restore");
        Assert.True(restore + 2 < predictor.Events.Count);
        Assert.Equal("run:replay", predictor.Events[restore + 1]);
        Assert.Equal("save", predictor.Events[restore + 2]);
        output.WriteLine($"replay: convergedAtTick={convergedAt} corrections={predictor.Corrections} " +
                         $"replayTicks={predictor.TotalReplayTicks} restores={predictor.Restores} " +
                         $"snapshots={peer.Snapshots.Count} " +
                         $"state={predictor.State} payloadBytes={match.PayloadBytes}");
    }

    [Fact]
    public async Task ReplayBudgetOverflowRestoresServerThroughClientAdvance()
    {
        // The 600 ms round trip spans more than the client's ten tick replay budget at 20 Hz.
        var match = new VirtualMatch(20, new NetworkProfile("replay-budget", 300_000, 300_000, 0, 0));
        await match.StartAsync();
        var peer = await match.JoinAsync("overflow-player");
        var predictor = new TestPredictor { InjectOneLocalError = true };
        using var client = new NetworkSyncClient<int, int, int>(() => match.Now);
        client.Attach(peer.Connector(), MatchSettings.MatchId);
        client.WithPrediction(predictor);
        await client.Advance(TimeSpan.Zero, 0);

        for (ulong tick = 1; tick <= 80; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick) + 50_000);
            await client.Advance(TimeSpan.FromMilliseconds(50), 0);
        }

        Assert.True(predictor.InjectedError);
        Assert.True(predictor.Corrections > 0);
        Assert.True(predictor.Restores > 1);
        Assert.NotEmpty(peer.Snapshots);
        Assert.Equal(peer.Snapshots[^1].State, predictor.State);
        Assert.Equal(0, predictor.TotalReplayTicks);
    }

    private sealed class TestPredictor : INetworkSyncPredictor<int, int, int>
    {
        public int State;
        public int Restores;
        public int Corrections;
        public int TotalReplayTicks;
        public int Ticks;
        public bool InjectOneLocalError;
        public bool InjectedError;
        public byte[] LastSavedState = [];
        public List<string> Events { get; } = [];

        public byte[] Save()
        {
            Events.Add("save");
            var bytes = BitConverter.GetBytes(State);
            LastSavedState = bytes;
            return bytes;
        }

        public void Restore(NetworkSyncObjectId id, int server)
        {
            Events.Add("restore");
            State = server;
            Restores++;
            Corrections++;
        }

        public void RunTick(in NetworkSyncPredictionTick<int, int> tick)
        {
            Events.Add(tick.IsReplay ? "run:replay" : "run:live");
            Ticks++;
            if (tick.IsReplay)
            {
                TotalReplayTicks++;
            }
            State += tick.Input;
            if (InjectOneLocalError && !InjectedError && !tick.IsReplay)
            {
                State++;
                InjectedError = true;
            }
        }

        public bool Matches(NetworkSyncObjectId id, int server, byte[] predicted) =>
            server == BitConverter.ToInt32(predicted);
    }
}
