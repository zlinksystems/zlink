using System.Numerics;
using System.Runtime.CompilerServices;
using Cell = (int X, int Y, int Z);

namespace Zlink.NetworkSync.Server;

/// <summary>Cell candidates from the current capture, valid within the current Select call.</summary>
public readonly ref struct NetworkSyncCells
{
    private readonly NetworkSyncCellGrid _grid;

    internal NetworkSyncCells(NetworkSyncCellGrid grid) => _grid = grid;

    /// <summary>Replaces the destination with the IDs in cells overlapping the inclusive box.</summary>
    public void Near(Vector3 center, float radius, List<NetworkSyncObjectId> destination) =>
        _grid.Near(center, radius, destination);
}

internal sealed class NetworkSyncCellCache<TObject>
{
    private Dictionary<GridKey, NetworkSyncCellGrid>? _grids;

    internal NetworkSyncCells GetOrBuild(NetworkSyncObjectView<TObject> objects, float cellSize,
        Func<TObject, Vector3> position)
    {
        if (!float.IsFinite(cellSize) || cellSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(cellSize));
        ArgumentNullException.ThrowIfNull(position);

        var key = new GridKey(cellSize, position);
        var grids = _grids ??= [];
        if (!grids.TryGetValue(key, out var grid))
        {
            grid = NetworkSyncCellGrid.Build(objects, cellSize, position);
            grids.Add(key, grid);
        }
        return new(grid);
    }

    internal void Clear() => _grids?.Clear();

    private readonly record struct GridKey(float CellSize, Func<TObject, Vector3> Position)
    {
        public bool Equals(GridKey other) =>
            CellSize == other.CellSize && ReferenceEquals(Position, other.Position);

        public override int GetHashCode() =>
            HashCode.Combine(CellSize, RuntimeHelpers.GetHashCode(Position));
    }
}

internal sealed class NetworkSyncCellGrid(float cellSize)
{
    private readonly Dictionary<Cell, List<NetworkSyncObjectId>> _cells = [];

    internal static NetworkSyncCellGrid Build<TObject>(NetworkSyncObjectView<TObject> objects, float cellSize,
        Func<TObject, Vector3> position)
    {
        var grid = new NetworkSyncCellGrid(cellSize);
        foreach (var (id, value) in objects)
        {
            var point = position(value);
            var cell = (grid.GetCellIndex(point.X), grid.GetCellIndex(point.Y), grid.GetCellIndex(point.Z));
            if (!grid._cells.TryGetValue(cell, out var ids))
                grid._cells.Add(cell, ids = []);
            ids.Add(id);
        }
        return grid;
    }

    internal void Near(Vector3 center, float radius, List<NetworkSyncObjectId> destination)
    {
        if (!float.IsFinite(radius) || radius < 0)
            throw new ArgumentOutOfRangeException(nameof(radius));
        if (!float.IsFinite(center.X) || !float.IsFinite(center.Y) || !float.IsFinite(center.Z))
            throw new ArgumentOutOfRangeException(nameof(center));
        ArgumentNullException.ThrowIfNull(destination);

        destination.Clear();
        if (_cells.Count == 0 ||
            !TryGetRange(center.X, radius, out var x) ||
            !TryGetRange(center.Y, radius, out var y) ||
            !TryGetRange(center.Z, radius, out var z))
            return;

        // A wide box can cover more cells than the grid has occupied cells.
        var volume = ((double)x.Max - x.Min + 1) * ((double)y.Max - y.Min + 1) * ((double)z.Max - z.Min + 1);
        if (volume > _cells.Count)
        {
            foreach (var (cell, ids) in _cells)
            {
                if (cell.X >= x.Min && cell.X <= x.Max &&
                    cell.Y >= y.Min && cell.Y <= y.Max &&
                    cell.Z >= z.Min && cell.Z <= z.Max)
                    destination.AddRange(ids);
            }
            return;
        }

        // Use wider counters so the inclusive loop can advance past int.MaxValue.
        for (long i = x.Min; i <= x.Max; i++)
        for (long j = y.Min; j <= y.Max; j++)
        for (long k = z.Min; k <= z.Max; k++)
        {
            if (_cells.TryGetValue(((int)i, (int)j, (int)k), out var ids))
                destination.AddRange(ids);
        }
    }

    private int GetCellIndex(float coordinate)
    {
        var index = CellIndex(coordinate);
        if (index is not (>= int.MinValue and <= int.MaxValue))
            throw new ArgumentOutOfRangeException("position", coordinate,
                "The position must have finite coordinates with cell indices in the 32-bit integer range.");
        return (int)index;
    }

    private bool TryGetRange(float center, float radius, out (int Min, int Max) range)
    {
        var min = Math.Max(int.MinValue, CellIndex(center, -(double)radius));
        var max = Math.Min(int.MaxValue, CellIndex(center, radius));
        if (min > max)
        {
            range = default;
            return false;
        }
        range = ((int)min, (int)max);
        return true;
    }

    private double CellIndex(double coordinate, double offset = 0)
    {
        var sum = coordinate + offset;
        var quotient = sum / cellSize;
        var index = Math.Floor(quotient);
        if (index is not (>= (double)int.MinValue - 1 and <= (double)int.MaxValue + 1))
            return index;

        // Preserve an offset that rounded away at a boundary, such as a tiny radius at x = 1.
        var residual = Math.Abs(coordinate) >= Math.Abs(offset)
            ? (coordinate - sum) + offset
            : (offset - sum) + coordinate;
        if (residual == 0 && quotient != index)
            return index;

        // Within the int range, rounding can only cross the nearest integer boundary.
        var boundary = Math.Round(quotient);
        var fromBoundary = Math.FusedMultiplyAdd(-boundary, cellSize, sum);
        return fromBoundary < -residual ? boundary - 1 : boundary;
    }
}
