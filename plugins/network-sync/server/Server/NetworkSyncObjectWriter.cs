using System.Numerics;

namespace Zlink.NetworkSync.Server;

public readonly record struct NetworkSyncObjectId(uint Value);

public readonly struct NetworkSyncObjectWriter<TObject>
{
    internal const int MaxObjects = 16_384;
    internal const int ReliableEnvelopeBytes = 4 * 1024;
    internal const int MaxValueBytes = 64 * 1024 - ReliableEnvelopeBytes;

    private readonly Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> _objects;
    private readonly NetworkSyncPayloadCodec _codec;
    private readonly Func<NetworkSyncObjectId, bool> _isDeleting;

    internal NetworkSyncObjectWriter(Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> objects,
        NetworkSyncPayloadCodec codec, Func<NetworkSyncObjectId, bool> isDeleting)
    {
        _objects = objects;
        _codec = codec;
        _isDeleting = isDeleting;
    }

    public void Put(NetworkSyncObjectId id, TObject value) => Put(id, value, 1);

    public void Put(NetworkSyncObjectId id, TObject value, float priority)
    {
        NetworkSyncScoreValidation.Validate(priority, nameof(priority));
        if (_objects.ContainsKey(id) || _isDeleting(id))
            throw new ArgumentException($"Object {id.Value} is already captured or its deletion is still being sent.", nameof(id));
        if (_objects.Count == MaxObjects)
            throw new InvalidOperationException($"A snapshot can contain at most {MaxObjects} objects.");
        var encoded = _codec.Encode(value);
        if (encoded.Length > MaxValueBytes)
            throw new ArgumentException($"An encoded object cannot exceed {MaxValueBytes} bytes.", nameof(value));

        _objects.Add(id, new(value, priority, encoded));
    }
}

internal readonly record struct CapturedObject<TObject>(TObject Value, float Priority, byte[] Encoded);

public readonly ref struct NetworkSyncObjectView<TObject>
{
    private readonly Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> _objects;

    private readonly NetworkSyncCellCache<TObject> _cells;

    internal NetworkSyncObjectView(Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> objects,
        NetworkSyncCellCache<TObject> cells)
    {
        _objects = objects;
        _cells = cells;
    }

    public int Count => _objects.Count;

    public bool TryGet(NetworkSyncObjectId id, out TObject value)
    {
        var found = _objects.TryGetValue(id, out var captured);
        value = captured.Value;
        return found;
    }

    /// <summary>Shares a grid for equal cell sizes and the same position delegate across this capture.</summary>
    public NetworkSyncCells Cells(float cellSize, Func<TObject, Vector3> position) =>
        _cells.GetOrBuild(this, cellSize, position);

    public Enumerator GetEnumerator() => new(_objects.GetEnumerator());

    public ref struct Enumerator
    {
        private Dictionary<NetworkSyncObjectId, CapturedObject<TObject>>.Enumerator _inner;

        internal Enumerator(Dictionary<NetworkSyncObjectId, CapturedObject<TObject>>.Enumerator inner) =>
            _inner = inner;

        public (NetworkSyncObjectId Id, TObject Value) Current => (_inner.Current.Key, _inner.Current.Value.Value);

        public bool MoveNext() => _inner.MoveNext();
    }
}

public readonly ref struct NetworkSyncInterestWriter
{
    private readonly Dictionary<NetworkSyncObjectId, float> _weights;
    private readonly Func<NetworkSyncObjectId, bool> _contains;

    internal NetworkSyncInterestWriter(Dictionary<NetworkSyncObjectId, float> weights,
        Func<NetworkSyncObjectId, bool> contains)
    {
        _weights = weights;
        _contains = contains;
    }

    public void Show(NetworkSyncObjectId id) => Show(id, 1);

    public void Show(NetworkSyncObjectId id, float weight)
    {
        NetworkSyncScoreValidation.Validate(weight, nameof(weight));
        if (!_contains(id))
            throw new ArgumentException($"Object {id.Value} was not captured.", nameof(id));
        _weights[id] = weight;
    }
}

internal static class NetworkSyncScoreValidation
{
    internal static void Validate(float value, string parameterName)
    {
        if (!float.IsFinite(value) || value <= 0)
            throw new ArgumentOutOfRangeException(parameterName, value, "The value must be finite and greater than zero.");
    }
}
