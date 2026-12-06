using System.Reflection;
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
        client.EnablePrediction(predictor, 256);
        await client.Update();
        var predictionField = typeof(NetworkSyncClient<int, int, int>)
            .GetField("_prediction", BindingFlags.Instance | BindingFlags.NonPublic)!;
        object? recordBuffer = null;
        long recordBytes = 0;
        var submitted = 0;

        for (ulong tick = 1; tick <= 12; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick) + 50_000);
            await client.Update();
            if (await client.SendInputAsync(0)) submitted++;
            var prediction = predictionField.GetValue(client);
            if (prediction is not null)
            {
                var buffer = prediction.GetType().GetProperty("RecordBufferIdentity", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(prediction);
                recordBuffer ??= buffer;
                Assert.Same(recordBuffer, buffer);
                recordBytes = (long)prediction.GetType().GetProperty("BufferedBytes", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(prediction)!;
                Assert.InRange(recordBytes, 0, 256);
            }
        }

        Assert.NotEmpty(peer.Snapshots);
        Assert.True(submitted > 0);
        Assert.True(predictor.Ticks > 0);
        Assert.Equal(BitConverter.GetBytes(peer.Snapshots[^1].State), predictor.LastSavedState);
        output.WriteLine($"deterministic: snapshots={peer.Snapshots.Count} state={peer.Snapshots[^1].State} " +
                         $"replayTicks={predictor.TotalReplayTicks} recordBytes={recordBytes} " +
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
        client.EnablePrediction(predictor);
        await client.Update();

        ulong convergedAt = 0;
        var submitted = 0;
        for (ulong tick = 1; tick <= 20; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick));
            await client.Update();
            if (await client.SendInputAsync(0)) submitted++;
            if (tick < 20)
            {
                await match.AdvanceAsync(match.TickDeadline(tick) + 20_000);
                await client.Update();
                if (await client.SendInputAsync(0)) submitted++;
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
        var prediction = typeof(NetworkSyncClient<int, int, int>)
            .GetField("_prediction", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        var replayRecordBytes = (long)prediction.GetType()
            .GetProperty("BufferedBytes", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(prediction)!;
        Assert.True(replayRecordBytes > 0);
        Assert.Contains("restore", predictor.Events);
        var restore = predictor.Events.LastIndexOf("restore");
        Assert.True(restore + 2 < predictor.Events.Count);
        Assert.Equal("run:replay", predictor.Events[restore + 1]);
        Assert.Equal("save", predictor.Events[restore + 2]);
        output.WriteLine($"replay: convergedAtTick={convergedAt} corrections={predictor.Corrections} " +
                         $"replayTicks={predictor.TotalReplayTicks} restores={predictor.Restores} " +
                         $"recordBytes={replayRecordBytes} snapshots={peer.Snapshots.Count} " +
                         $"state={predictor.State} payloadBytes={match.PayloadBytes}");
    }

    [Fact]
    public void ReplayBudgetOverflowRestoresServerAndClearsPredictionRecords()
    {
        var predictor = new TestPredictor();
        var prediction = new NetworkSyncPrediction<int, int>(100_000, 2_000_000, 0, 1_048_576, predictor);
        prediction.BeginPrediction(0, 0);
        for (ulong tick = 1; tick <= 12; tick++) prediction.Run(tick, 1);
        var restoresBefore = predictor.Restores;

        var result = prediction.Reconcile(1, 50);

        Assert.Equal(PredictionReconcileResult.Reset, result);
        Assert.Equal(50, predictor.State);
        Assert.Equal(restoresBefore + 1, predictor.Restores);
        Assert.Equal(0, prediction.BufferedTickCount);
        Assert.Equal(0, predictor.TotalReplayTicks);
    }

    private sealed class TestPredictor : INetworkSyncPredictor<int, int>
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

        public void Restore(int server)
        {
            Events.Add("restore");
            State = server;
            Restores++;
            Corrections++;
        }

        public void RunTick(ulong tick, int input, bool replay)
        {
            Events.Add(replay ? "run:replay" : "run:live");
            Ticks++;
            if (replay)
            {
                TotalReplayTicks++;
            }
            State += input;
            if (InjectOneLocalError && !InjectedError && !replay)
            {
                State++;
                InjectedError = true;
            }
        }

        public bool Matches(int server, byte[] predicted) =>
            server == BitConverter.ToInt32(predicted);
    }
}
