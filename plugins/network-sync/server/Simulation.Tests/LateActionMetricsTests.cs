using System.Diagnostics.Metrics;
using Xunit;

namespace Zlink.NetworkSync.Simulation.Tests;

public sealed class LateActionMetricsTests
{
    private static readonly AsyncLocal<bool> CaptureMeasurement = new();

    [Fact]
    public void CountsOnlyNewActionsDroppedByLateDropPolicy()
    {
        long measured = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == "zlink.network_sync")
                meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) =>
        {
            if (CaptureMeasurement.Value)
                measured += value;
        });
        listener.Start();

        var clock = new FakeClock();
        var dropMatch = new NetworkSyncMatch<int, int>("drop", clock, new FakeSimulation(clock));
        var dropEpoch = dropMatch.LatestTick.Epoch;
        dropMatch.AddPlayer("actor");
        clock.Advance(33_334);
        CaptureMeasurement.Value = true;
        try
        {
            Assert.Equal(InputDisposition.Late,
                dropMatch.SubmitInput("drop", dropEpoch, "actor", 1, 20, 3, [new(1, 1), new(2, 2)]).Disposition);

            Assert.Equal(InputDisposition.Accepted,
                dropMatch.SubmitInput("drop", dropEpoch, "actor", 2, 20, 2, [new(3, 3)]).Disposition);
            clock.Advance(33_334);
            dropMatch.Wakeup();
            Assert.Equal(InputDisposition.Late,
                dropMatch.SubmitInput("drop", dropEpoch, "actor", 1, 20, 2, [new(3, 3)]).Disposition);

            var onTime = new NetworkSyncMatch<int, int>("on-time", clock, new FakeSimulation(clock));
            var onTimeEpoch = onTime.LatestTick.Epoch;
            onTime.AddPlayer("actor");
            Assert.Equal(InputDisposition.Accepted,
                onTime.SubmitInput("on-time", onTimeEpoch, "actor", 1, 20, 2, [new(1, 1)]).Disposition);

            var nextClock = new FakeClock();
            var nextTick = new NetworkSyncMatch<int, int>("next", nextClock, new FakeSimulation(nextClock),
                new() { LateActionPolicy = NetworkSyncLateActionPolicy.NextTick });
            var nextEpoch = nextTick.LatestTick.Epoch;
            nextTick.AddPlayer("actor");
            nextClock.Advance(33_334);
            Assert.Equal(InputDisposition.Late,
                nextTick.SubmitInput("next", nextEpoch, "actor", 1, 20, 2, [new(1, 1)]).Disposition);

            var emptyClock = new FakeClock();
            var empty = new NetworkSyncMatch<int, int>("empty", emptyClock, new FakeSimulation(emptyClock));
            var emptyEpoch = empty.LatestTick.Epoch;
            empty.AddPlayer("actor");
            emptyClock.Advance(33_334);
            Assert.Equal(InputDisposition.Late,
                empty.SubmitInput("empty", emptyEpoch, "actor", 1, 20, 1).Disposition);
        }
        finally
        {
            CaptureMeasurement.Value = false;
        }

        Assert.Equal(2, measured);
    }
}
