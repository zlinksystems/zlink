using System.Numerics;
using System.Reflection;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Spots;
using Zlink.NetworkSync.Simulation;
using Xunit;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class NetworkSyncCellsTests
{
    [Fact]
    public async Task CellsShareGridBySizeAndDelegateReferenceAcrossRecipients()
    {
        var calls = 0;
        Vector3 Position(int value)
        {
            calls++;
            return new(value, 0, 0);
        }

        var position = new Func<int, Vector3>(Position);
        var equalDelegate = new Func<int, Vector3>(Position);
        Assert.Equal(position, equalDelegate);
        Assert.NotSame(position, equalDelegate);

        var spot = new CellSpot
        {
            Values = [1, 2],
            SelectObjects = (actorId, objects, _) =>
            {
                objects.Cells(1, position);
                objects.Cells(1, actorId == "a" ? position : equalDelegate);
                objects.Cells(2, position);
            },
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        Assert.Equal(2, spot.Selections);
        Assert.Equal(6, calls);
    }

    [Fact]
    public async Task CellsBuildSeparateGridsForFreshCapturingLambdas()
    {
        var calls = 0;
        var destination = new List<NetworkSyncObjectId>();
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (actorId, objects, _) =>
            {
                var offset = actorId == "a" ? -10 : 10;
                var cells = objects.Cells(1, value =>
                {
                    calls++;
                    return new(value + offset, 0, 0);
                });
                cells.Near(new(offset, 0, 0), 0, destination);
                Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(destination));
            },
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        Assert.Equal(2, spot.Selections);
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task CellsNearReturnsCapturedCandidatesAtInclusiveBoundsInThreeAxes()
    {
        Vector3[] positions =
        [
            new(-1.01f, 0, 0), new(-1, 0, 0), new(-0.01f, 0, 0), new(0, 0, 0),
            new(1, 0, 0), new(1.99f, 0, 0), new(0, 0, -1.01f), new(0, 1, 1),
            new(0, 2, 0),
        ];
        var destination = new List<NetworkSyncObjectId> { new(99) };
        var spot = new CellSpot
        {
            Values = Enumerable.Range(0, positions.Length).ToArray(),
            SelectObjects = (actorId, objects, interest) =>
            {
                var cells = objects.Cells(1, value => positions[value]);
                cells.Near(Vector3.Zero, 1, destination);
                Assert.Equal(new uint[] { 1, 2, 3, 4, 5, 7 }, destination.Select(id => id.Value).Order());
                foreach (var id in destination)
                {
                    Assert.True(objects.TryGet(id, out _));
                    interest.Show(id);
                }

                cells.Near(new(-0.5f, 0, 0), 0, destination);
                Assert.Equal(new uint[] { 1, 2 }, destination.Select(id => id.Value).Order());
                cells.Near(new(100, 0, 0), 0, destination);
                Assert.Empty(destination);
            },
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");
        run.Tick(1);

        var snapshot = Assert.IsType<NetworkSyncObjectsV2>(Assert.Single(run.Sent("a")));
        Assert.Equal(new uint[] { 1, 2, 3, 4, 5, 7 }, snapshot.Packet.Records.Select(record => record.Id).Order());
    }

    [Fact]
    public async Task CellsNearAcceptsIntegerLimitsAndWideFiniteBounds()
    {
        Vector3[] positions = [new(int.MinValue, 0, 0), new(0, 0, 0), new(2_147_483_520f, 0, 0)];
        var destination = new List<NetworkSyncObjectId>();
        var spot = new CellSpot
        {
            Values = [0, 1, 2],
            SelectObjects = (_, objects, _) =>
            {
                var cells = objects.Cells(1, value => positions[value]);
                cells.Near(positions[0], 0, destination);
                Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(destination));
                cells.Near(new(float.MaxValue, 0, 0), 0, destination);
                Assert.Empty(destination);
                cells.Near(Vector3.Zero, float.MaxValue, destination);
                Assert.Equal(new uint[] { 0, 1, 2 }, destination.Select(id => id.Value).Order());

                var edge = objects.Cells(float.Epsilon, static _ => Vector3.Zero);
                edge.Near(Vector3.Zero, 0, destination);
                Assert.Equal(new uint[] { 0, 1, 2 }, destination.Select(id => id.Value).Order());
            },
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");
        run.Tick(1);

        Assert.Equal(1, spot.Selections);
    }

    [Fact]
    public async Task CellsRebuildForMovedObjectsAtNextOpportunity()
    {
        var calls = 0;
        Func<int, Vector3> position = value =>
        {
            calls++;
            return new(value, 0, 0);
        };
        var destination = new List<NetworkSyncObjectId>();
        var nearOldPosition = new List<NetworkSyncObjectId[]>();
        var nearNewPosition = new List<NetworkSyncObjectId[]>();
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (_, objects, _) =>
            {
                var cells = objects.Cells(1, position);
                cells.Near(Vector3.Zero, 0, destination);
                nearOldPosition.Add(destination.ToArray());
                cells.Near(new(2, 0, 0), 0, destination);
                nearNewPosition.Add(destination.ToArray());
            },
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");
        run.Tick(1);
        spot.Values[0] = 2;
        run.Tick(1);

        Assert.Equal(2, calls);
        Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(nearOldPosition[0]));
        Assert.Empty(nearOldPosition[1]);
        Assert.Empty(nearNewPosition[0]);
        Assert.Equal(new NetworkSyncObjectId(0), Assert.Single(nearNewPosition[1]));
    }

    [Theory]
    [InlineData("cell-size", 0, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", -1, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("cell-size", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("position-null", 0, typeof(ArgumentNullException))]
    [InlineData("position", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", 2_147_483_648f, typeof(ArgumentOutOfRangeException))]
    [InlineData("position", -2_147_483_904f, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", -1, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("radius", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("center", float.NaN, typeof(ArgumentOutOfRangeException))]
    [InlineData("center", float.PositiveInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("center", float.NegativeInfinity, typeof(ArgumentOutOfRangeException))]
    [InlineData("destination-null", 0, typeof(ArgumentNullException))]
    public async Task CellsInvalidArgumentsPropagateAndCloseSpot(string input, float value, Type exception)
    {
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (_, objects, _) =>
            {
                var cells = objects.Cells(input == "cell-size" ? value : 1,
                    input == "position-null" ? null! : _ => new(0, 0, input == "position" ? value : 0));
                cells.Near(new(0, input == "center" ? value : 0, 0), input == "radius" ? value : 0,
                    input == "destination-null" ? null! : []);
            },
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");

        var thrown = Assert.Throws<TargetInvocationException>(() => run.Tick(1));
        Assert.IsType(exception, thrown.InnerException);
        Assert.Contains("CloseAsync", FakeProxy.CallsOf(spot.Rig.Context));
    }

    [Fact]
    public async Task CellsPositionExceptionPropagatesUnchangedAndClosesSpot()
    {
        var expected = new InvalidOperationException("Position unavailable.");
        var spot = new CellSpot
        {
            Values = [0],
            SelectObjects = (_, objects, _) => objects.Cells(1, _ => throw expected),
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");

        var thrown = Assert.Throws<TargetInvocationException>(() => run.Tick(1));
        Assert.Same(expected, thrown.InnerException);
        Assert.Contains("CloseAsync", FakeProxy.CallsOf(spot.Rig.Context));
    }

    [Fact]
    public async Task CellsRetryBuildAfterPositionExceptionWithinSameOpportunity()
    {
        var expected = new InvalidOperationException("Position unavailable.");
        var calls = 0;
        Func<int, Vector3> position = value =>
        {
            if (++calls == 2)
                throw expected;
            return new(value, 0, 0);
        };
        var spot = new CellSpot
        {
            Values = [0, 1],
            SelectObjects = (actorId, objects, _) =>
            {
                if (actorId == "a")
                {
                    Exception? failure = null;
                    try
                    {
                        objects.Cells(1, position);
                    }
                    catch (InvalidOperationException error)
                    {
                        failure = error;
                    }
                    Assert.Same(expected, failure);
                }

                var destination = new List<NetworkSyncObjectId>();
                objects.Cells(1, position).Near(Vector3.Zero, 1, destination);
                Assert.Equal(new uint[] { 0, 1 }, destination.Select(id => id.Value).Order());
            },
        };
        var run = NetworkSyncSpotTests.Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(1);

        Assert.Equal(2, spot.Selections);
        Assert.Equal(4, calls);
        Assert.DoesNotContain("CloseAsync", FakeProxy.CallsOf(spot.Rig.Context));
    }

    private delegate void SelectCellObjects(string actorId, NetworkSyncObjectView<int> objects,
        NetworkSyncInterestWriter interest);

    private sealed class CellSpot() : NetworkSyncSpotTests.GameBase(new()), INetworkSyncInterest<int>
    {
        public required int[] Values { get; init; }
        public required SelectCellObjects SelectObjects { get; init; }
        public int Selections { get; private set; }

        protected override NetworkSyncOptions Options => new() { SnapshotRate = 30 };

        public override void CaptureObjects(NetworkSyncObjectWriter<int> writer)
        {
            for (var i = 0; i < Values.Length; i++)
                writer.Put(new((uint)i), Values[i]);
        }

        public void Select(string actorId, NetworkSyncObjectView<int> objects, NetworkSyncInterestWriter interest)
        {
            Selections++;
            SelectObjects(actorId, objects, interest);
        }
    }

}
