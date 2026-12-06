using Xunit;
using Zlink.NetworkSync.FpsDemo;

namespace Zlink.NetworkSync.Interop;

public sealed class DemoPredictionTests
{
    [Fact]
    public async Task VirtualMatchClientRunsInputBeforeSnapshotAndConvergesAfterServerCorrection()
    {
        var match = new VirtualMatch(20, NetworkProfile.All[0]);
        await match.StartAsync();
        var peer = await match.JoinAsync("virtual-player");
        var predictor = new IntegerPredictor();
        using var client = new NetworkSyncClient<int, int, int>(() => match.Now);
        client.Attach(peer.Connector(), MatchSettings.MatchId);
        client.EnablePrediction(predictor);
        await client.Update();

        var submitted = 0;
        var converged = false;
        for (ulong tick = 1; tick <= 24; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick) + 50_000);
            await client.Update();
            if (await client.SendInputAsync(1)) submitted++;
            if (peer.Snapshots.Count != 0 && peer.Snapshots[^1].State == predictor.State)
                converged = true;
        }

        Assert.True(submitted > 0);
        Assert.NotEmpty(peer.Snapshots);
        Assert.True(converged);
        Assert.True(predictor.Restores > 0);
    }

    [Fact]
    public void DemoMovementRunsImmediatelyAndMismatchedSnapshotRestoresServerPosition()
    {
        var predictor = new DemoPredictor("local");
        var server = new RoomView([new PlayerView("local", new Point(0, 0, 0), 100)], MatchPhase.Playing, null);
        var prediction = new NetworkSyncPrediction<Point, RoomView>(50_000, 0, 0, 1024, predictor);
        prediction.BeginPrediction(0, server);

        prediction.Run(1, new Point(1, 0, 0));
        Assert.Equal(DemoPredictor.UnitsPerTick, predictor.Position.X, 6);

        var blocked = new RoomView([new PlayerView("local", new Point(0, 0, 0), 100)], MatchPhase.Playing, null);
        var result = prediction.Reconcile(1, blocked);

        Assert.Equal(PredictionReconcileResult.Replayed, result);
        Assert.Equal(0, predictor.Position.X, 6);
    }

    private sealed class IntegerPredictor : INetworkSyncPredictor<int, int>
    {
        public int State;
        public int Restores;

        public byte[] Save() => BitConverter.GetBytes(State);
        public void Restore(int server)
        {
            State = server;
            Restores++;
        }
        public void RunTick(ulong tick, int input, bool replay) => State += input;
        public bool Matches(int server, byte[] predicted) =>
            server == BitConverter.ToInt32(predicted);
    }
}
