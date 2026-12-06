using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

/// <summary>A pair of adjacent simulation states surrounding a validated action view time.</summary>
public readonly record struct NetworkSyncRewindFrame<TRewind>(
    long FromTick, TRewind From, long ToTick, TRewind To, double Fraction);

internal interface INetworkSyncRewindHistory
{
    bool TryGetFrame<T>(NetworkSyncActionValidation? validation, out NetworkSyncRewindFrame<T> frame);
    void Initialize(int capacity);
    void Capture(long tick);
    void ResetEpoch();
}

/// <summary>Stores game-provided state snapshots for validated action rewind queries.</summary>
internal sealed class NetworkSyncRewindHistory<TRewind> : INetworkSyncRewindHistory
{
    private readonly Func<TRewind> _capture;
    private Entry[] _entries = [];

    internal NetworkSyncRewindHistory(Func<TRewind> capture) => _capture = capture;

    void INetworkSyncRewindHistory.Initialize(int capacity) => Initialize(capacity);
    void INetworkSyncRewindHistory.Capture(long tick) => Capture(tick);
    void INetworkSyncRewindHistory.ResetEpoch() => ResetEpoch();

    internal void Initialize(int capacity)
    {
        if (_entries.Length != 0)
            throw new InvalidOperationException("Rewind history is already initialized.");
        _entries = new Entry[capacity];
    }

    internal void Capture(long tick)
    {
        var state = _capture();
        _entries[Slot(tick)] = new(tick, state, true);
    }

    internal void ResetEpoch() => Array.Clear(_entries);

    bool INetworkSyncRewindHistory.TryGetFrame<T>(NetworkSyncActionValidation? validation,
        out NetworkSyncRewindFrame<T> frame)
    {
        if (typeof(T) != typeof(TRewind))
            throw new InvalidOperationException(
                $"TryGetRewound<{typeof(T)}> does not match the rewind type {typeof(TRewind)} of this Spot.");
        var found = TryGet(validation, out var typed);
        frame = found ? (NetworkSyncRewindFrame<T>)(object)typed : default;
        return found;
    }

    /// <summary>Gets the recorded states surrounding an accepted or clamped action view time.</summary>
    internal bool TryGet(NetworkSyncActionValidation? validation, out NetworkSyncRewindFrame<TRewind> frame)
    {
        if (validation is { Status: NetworkSyncActionValidationStatus.Accepted or NetworkSyncActionValidationStatus.Clamped } value
            && TryRead(value.FromTick, out var from) && TryRead(value.ToTick, out var to))
        {
            frame = new(value.FromTick, from, value.ToTick, to, value.Fraction);
            return true;
        }
        frame = default;
        return false;
    }

    private bool TryRead(long tick, out TRewind state)
    {
        if (_entries.Length != 0 && _entries[Slot(tick)] is { Present: true } entry && entry.Tick == tick)
        {
            state = entry.State;
            return true;
        }
        state = default!;
        return false;
    }

    private int Slot(long tick) => (int)((ulong)tick % (uint)_entries.Length);

    private readonly record struct Entry(long Tick, TRewind State, bool Present);
}
