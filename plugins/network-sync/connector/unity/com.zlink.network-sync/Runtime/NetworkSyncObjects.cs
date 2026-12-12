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
        internal double RenderTick { get; set; }
        internal bool Holding { get; set; }

        public int Count => _visible.Count;
        internal int RemovedCount => _removed.Count;
        public event Action<NetworkSyncObjectId>? Appeared;
        public event Action<NetworkSyncObjectId>? Removed;

        public bool TryGet(NetworkSyncObjectId id, out NetworkSyncObjectSample<TObject> sample)
        {
            if (!_visible.TryGetValue(id, out var pair))
            {
                sample = default;
                return false;
            }
            if (Holding)
            {
                sample = new NetworkSyncObjectSample<TObject>(pair.ToTick, pair.ToTick, pair.To, pair.To, 0);
                return true;
            }
            var ratio = pair.FromTick == pair.ToTick ? 0
                : Math.Max(0, Math.Min(1, (RenderTick - pair.FromTick) / (pair.ToTick - pair.FromTick)));
            sample = new NetworkSyncObjectSample<TObject>(pair.FromTick, pair.ToTick, pair.From, pair.To, ratio);
            return true;
        }

        public IEnumerator<NetworkSyncObjectId> GetEnumerator() => _visible.Keys.GetEnumerator();
        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        internal bool Apply(ulong tick, NetworkSyncObjectId id, TObject? value, bool removed)
        {
            var exists = _visible.TryGetValue(id, out var previous);
            if (exists ? tick <= previous.ToTick : _removed.TryGetValue(id, out var removedTick) && tick <= removedTick)
                return false;

            if (removed)
            {
                _removed[id] = tick;
                if (_visible.Remove(id))
                    _events.Add((id, false));
                return exists;
            }

            _removed.Remove(id);
            _visible[id] = exists
                ? new Samples(previous.ToTick, tick, previous.To, value!)
                : new Samples(tick, tick, value!, value!);
            if (!exists)
                _events.Add((id, true));
            return true;
        }

        internal void PruneRemovalsBefore(ulong tick)
        {
            _expiredRemovals.Clear();
            foreach (var id in _removed.Keys)
                if (_removed[id] < tick)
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
            public Samples(ulong fromTick, ulong toTick, TObject from, TObject to)
            {
                FromTick = fromTick;
                ToTick = toTick;
                From = from;
                To = to;
            }

            public ulong FromTick { get; }
            public ulong ToTick { get; }
            public TObject From { get; }
            public TObject To { get; }
        }
    }
}
