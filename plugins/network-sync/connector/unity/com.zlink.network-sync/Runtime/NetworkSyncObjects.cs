// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Collections;
using System.Collections.Generic;

namespace Zlink.NetworkSync
{
    public readonly struct NetworkSyncObjectId : IEquatable<NetworkSyncObjectId>
    {
        public NetworkSyncObjectId(uint value) => Value = value;
        public uint Value { get; }
        public bool Equals(NetworkSyncObjectId other) => Value == other.Value;
        public override bool Equals(object? obj) => obj is NetworkSyncObjectId other && Equals(other);
        public override int GetHashCode() => Value.GetHashCode();
        public static bool operator ==(NetworkSyncObjectId left, NetworkSyncObjectId right) => left.Equals(right);
        public static bool operator !=(NetworkSyncObjectId left, NetworkSyncObjectId right) => !left.Equals(right);
    }

    public readonly struct NetworkSyncObjectSample<TObject>
    {
        public ulong FromTick { get; }
        public ulong ToTick { get; }
        public TObject From { get; }
        public TObject To { get; }
        public double Ratio { get; }
        public bool IsHolding => FromTick == ToTick;

        internal NetworkSyncObjectSample(ulong fromTick, ulong toTick, TObject from, TObject to, double ratio)
        {
            FromTick = fromTick;
            ToTick = toTick;
            From = from;
            To = to;
            Ratio = ratio;
        }
    }

    public sealed class NetworkSyncObjects<TObject> : IEnumerable<NetworkSyncObjectId>
    {
        private readonly Dictionary<NetworkSyncObjectId, Samples> _visible = new();
        private readonly Dictionary<NetworkSyncObjectId, ulong> _removed = new();
        private readonly List<NetworkSyncObjectId> _expiredRemovals = new();
        private readonly List<(NetworkSyncObjectId Id, bool Appeared)> _events = new();
        private ulong _retentionBoundary;
        internal double RenderTick { get; set; }
        internal bool Holding { get; set; }

        public int Count => _visible.Count;
        internal int RemovedCount => _removed.Count;
        public event Action<NetworkSyncObjectId>? Appeared;
        public event Action<NetworkSyncObjectId>? Removed;

        public bool TryGet(NetworkSyncObjectId id, out NetworkSyncObjectSample<TObject> sample)
        {
            if (!_visible.TryGetValue(id, out var pair) || !IsRetained(pair.To.RetainedThroughTick))
            {
                sample = default;
                return false;
            }
            var to = pair.To;
            var from = Holding || !IsRetained(pair.From.RetainedThroughTick) ? to : pair.From;
            var ratio = from.Tick == to.Tick ? 0
                : Math.Max(0, Math.Min(1, (RenderTick - from.Tick) / (to.Tick - from.Tick)));
            sample = new NetworkSyncObjectSample<TObject>(from.Tick, to.Tick, from.Value, to.Value, ratio);
            return true;
        }

        public IEnumerator<NetworkSyncObjectId> GetEnumerator() => _visible.Keys.GetEnumerator();
        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        internal void UpdateRetentionBoundary(ulong latestAnchorTick, ulong retentionTicks)
        {
            var boundary = latestAnchorTick > retentionTicks ? latestAnchorTick - retentionTicks : 0;
            _retentionBoundary = Math.Max(_retentionBoundary, boundary);
        }

        private bool IsRetained(ulong retainedThroughTick) => retainedThroughTick >= _retentionBoundary;

        internal bool Apply(ulong tick, NetworkSyncObjectId id, TObject? value, bool removed, bool reliable = false)
        {
            // Reliable values are exempt from the retention boundary.
            var retainedThroughTick = reliable ? ulong.MaxValue : tick;
            if (!removed && !IsRetained(retainedThroughTick))
                return false;

            var exists = _visible.TryGetValue(id, out var previous);
            if (exists ? tick <= previous.To.Tick : _removed.TryGetValue(id, out var removedTick) && tick <= removedTick)
                return false;

            if (removed)
            {
                _removed[id] = tick;
                if (_visible.Remove(id))
                    _events.Add((id, false));
                return exists;
            }

            _removed.Remove(id);
            var current = new Sample(tick, value!, retainedThroughTick);
            _visible[id] = new Samples(exists ? previous.To : current, current);
            if (!exists)
                _events.Add((id, true));
            return true;
        }

        internal void PruneExpiredRemovals()
        {
            _expiredRemovals.Clear();
            foreach (var (id, removedTick) in _removed)
                if (!IsRetained(removedTick))
                    _expiredRemovals.Add(id);
            foreach (var id in _expiredRemovals)
                _removed.Remove(id);
        }

        internal void Reset()
        {
            foreach (var id in _visible.Keys)
                _events.Add((id, false));
            _visible.Clear();
            _removed.Clear();
            _retentionBoundary = 0;
            RenderTick = 0;
            Holding = false;
        }

        internal void PublishEvents()
        {
            var count = _events.Count;
            try
            {
                for (var i = 0; i < count; i++)
                {
                    var (id, appeared) = _events[i];
                    if (appeared)
                        Appeared?.Invoke(id);
                    else
                        Removed?.Invoke(id);
                }
            }
            finally
            {
                _events.RemoveRange(0, count);
            }
        }

        private readonly struct Samples
        {
            public Samples(Sample from, Sample to)
            {
                From = from;
                To = to;
            }

            public Sample From { get; }
            public Sample To { get; }
        }

        private readonly struct Sample
        {
            public Sample(ulong tick, TObject value, ulong retainedThroughTick)
            {
                Tick = tick;
                Value = value;
                RetainedThroughTick = retainedThroughTick;
            }

            public ulong Tick { get; }
            public TObject Value { get; }
            public ulong RetainedThroughTick { get; }
        }
    }
}
