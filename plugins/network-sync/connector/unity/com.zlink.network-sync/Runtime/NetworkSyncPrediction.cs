// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;

namespace Zlink.NetworkSync
{
    /// <summary>Data for one simulation tick. Copy any data needed after the callback returns.</summary>
    public readonly ref struct NetworkSyncPredictionTick<TInput, TAction>
    {
        public readonly ulong Tick;
        public readonly TInput Input;
        public readonly ReadOnlySpan<TAction> Actions;
        public readonly TimeSpan DeltaTime;
        public readonly bool IsReplay;

        internal NetworkSyncPredictionTick(
            ulong tick, TInput input, ReadOnlySpan<TAction> actions, TimeSpan deltaTime, bool isReplay)
        {
            Tick = tick;
            Input = input;
            Actions = actions;
            DeltaTime = deltaTime;
            IsReplay = isReplay;
        }
    }

    /// <summary>Callbacks used by client-side prediction and reconciliation.</summary>
    public interface INetworkSyncPredictor<TInput, TAction, TObject>
    {
        /// <summary>Saves the state after a tick. The returned array is retained by the plugin; do not reuse it.</summary>
        byte[] Save();
        /// <summary>Restores the authoritative server state.</summary>
        void Restore(NetworkSyncObjectId id, TObject? server);
        /// <summary>Runs one simulation tick. The tick data is valid only during this callback.</summary>
        void RunTick(in NetworkSyncPredictionTick<TInput, TAction> tick);
        /// <summary>Compares an authoritative state with the saved prediction using the game's tolerance.</summary>
        bool Matches(NetworkSyncObjectId id, TObject? server, byte[] predicted);
    }

    internal enum PredictionReconcileResult
    {
        Matched,
        Replayed,
        Reset,
        Ignored,
    }

    /// <summary>Runs a continuous local simulation and reconciles it with authoritative snapshots.</summary>
    internal sealed class NetworkSyncPrediction<TInput, TAction, TObject>
    {
        internal const ulong RetentionSlackUs = 1_000_000;
        internal const int ReplayBudgetInTicks = 10;

        private ulong _retentionTicks;
        private readonly ulong _tickRateUs;
        private readonly int _maxBytes;
        private readonly JsonSerializerOptions _jsonOptions = ZlinkStreamJsonCodec.SerializerOptions;
        private readonly INetworkSyncPredictor<TInput, TAction, TObject> _predictor;
        private Record?[] _records;
        private readonly ArrayBufferWriter<byte> _payloadBuffer;
        private readonly Utf8JsonWriter _payloadWriter;
        private int _head;
        private int _count;
        private long _bufferedBytes;
        private ulong _tick;
        private ulong? _firstPredictionTick;

        internal NetworkSyncPrediction(
            ulong tickUs,
            ulong leadUs,
            ulong interpolationDelayUs,
            int maxBytes,
            INetworkSyncPredictor<TInput, TAction, TObject> predictor)
        {
            if (tickUs == 0) throw new ArgumentOutOfRangeException(nameof(tickUs));
            if (maxBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxBytes));
            _retentionTicks = DivideRoundUp((decimal)leadUs + interpolationDelayUs + RetentionSlackUs, tickUs);
            _tickRateUs = tickUs;
            _maxBytes = maxBytes;
            _predictor = predictor ?? throw new ArgumentNullException(nameof(predictor));
            _payloadBuffer = new ArrayBufferWriter<byte>(maxBytes);
            var capacity = (int)Math.Min((ulong)int.MaxValue, Math.Max(1UL, _retentionTicks));
            _records = new Record?[capacity];
            for (var i = 0; i < capacity; i++) _records[i] = new Record();
            _payloadWriter = new Utf8JsonWriter(_payloadBuffer, new JsonWriterOptions
            {
                Encoder = _jsonOptions.Encoder,
                Indented = _jsonOptions.WriteIndented,
            });
        }

        internal ulong CurrentTick => _tick;
        internal int BufferedTickCount => _count;
        internal long BufferedBytes => _bufferedBytes;
        internal bool HasRecords => _count != 0;
        internal object RecordBufferIdentity => _records;

        /// <summary>Runs the requested tick and retains its input, actions, and resulting state.</summary>
        internal void Run(ulong tick, TInput input, TAction[]? actions = null, long? encodedPayloadSize = null)
        {
            if (tick <= _tick || (_count != 0 && tick != _tick + 1))
                throw new InvalidOperationException("Prediction ticks must increase continuously while records are retained.");
            var payloadSize = encodedPayloadSize ?? MeasurePayloads(input, actions);

            var state = RunAndSave(tick, input, actions, isReplay: false);
            var totalSize = payloadSize + state.Length;
            if (totalSize > _maxBytes)
            {
                Clear();
                _firstPredictionTick = tick;
                _tick = tick;
                return;
            }

            if (_count == _records.Length) RemoveOldest();
            var record = _records[(_head + _count) % _records.Length]!;
            record.Tick = tick;
            record.Input = input;
            record.Actions = actions;
            record.State = state;
            record.PayloadSize = (int)payloadSize;
            record.Size = (int)totalSize;
            _count++;
            _bufferedBytes += record.Size;
            _firstPredictionTick ??= tick;
            _tick = tick;
            Trim();
        }

        /// <summary>Compares a post-tick server snapshot and replays retained ticks when needed.</summary>
        internal PredictionReconcileResult Reconcile(ulong snapshotTick, IReadOnlyList<(NetworkSyncObjectId Id, TObject? Value)> serverObjects)
        {
            if (!_firstPredictionTick.HasValue || snapshotTick < _firstPredictionTick.Value)
                return PredictionReconcileResult.Ignored;

            var record = Find(snapshotTick);
            if (snapshotTick > _tick || record is null)
            {
                Reset(serverObjects, snapshotTick);
                return PredictionReconcileResult.Reset;
            }

            List<(NetworkSyncObjectId Id, TObject? Value)>? mismatches = null;
            foreach (var (id, value) in serverObjects)
                if (!_predictor.Matches(id, value, record.State!))
                    (mismatches ??= new()).Add((id, value));
            if (mismatches is null)
                return PredictionReconcileResult.Matched;

            var replayCount = _tick - snapshotTick;
            if (replayCount > ReplayBudgetInTicks)
            {
                Reset(serverObjects, snapshotTick);
                return PredictionReconcileResult.Reset;
            }
            for (var tick = snapshotTick + 1; tick <= _tick; tick++)
                if (Find(tick) is null)
                {
                    Reset(serverObjects, snapshotTick);
                    return PredictionReconcileResult.Reset;
                }

            foreach (var (id, value) in mismatches)
                _predictor.Restore(id, value);
            for (var tick = snapshotTick + 1; tick <= _tick; tick++)
            {
                record = Find(tick)!;
                var state = RunAndSave(tick, record.Input!, record.Actions, isReplay: true);
                var newSize = (long)record.PayloadSize + state.Length;
                if (newSize > _maxBytes)
                {
                    Reset(serverObjects, snapshotTick);
                    return PredictionReconcileResult.Reset;
                }
                record.State = state;
                var previousSize = record.Size;
                record.Size = (int)newSize;
                _bufferedBytes += record.Size - previousSize;
            }
            Trim();
            return PredictionReconcileResult.Replayed;
        }

        private byte[] RunAndSave(ulong tick, TInput input, ReadOnlySpan<TAction> actions, bool isReplay)
        {
            var deltaTime = TimeSpan.FromTicks(checked((long)_tickRateUs * 10));
            var context = new NetworkSyncPredictionTick<TInput, TAction>(tick, input, actions, deltaTime, isReplay);
            _predictor.RunTick(in context);
            return _predictor.Save() ?? throw new InvalidOperationException("Predictor.Save returned null.");
        }

        private long MeasurePayloads(TInput input, TAction[]? actions)
        {
            long size = MeasurePayload(input);
            if (actions is not null)
                foreach (var action in actions)
                    size += MeasurePayload(action);
            return size;
        }

        private int MeasurePayload<T>(T value)
        {
            _payloadBuffer.Clear();
            _payloadWriter.Reset(_payloadBuffer);
            JsonSerializer.Serialize(_payloadWriter, value, _jsonOptions);
            _payloadWriter.Flush();
            return _payloadBuffer.WrittenCount;
        }

        internal void BeginPrediction(ulong serverTick, IReadOnlyList<(NetworkSyncObjectId Id, TObject? Value)> serverObjects)
        {
            foreach (var (id, value) in serverObjects)
                _predictor.Restore(id, value);
            Clear();
            _tick = serverTick;
        }

        internal void UpdateRetention(ulong leadUs, ulong interpolationDelayUs)
        {
            _retentionTicks = DivideRoundUp((decimal)leadUs + interpolationDelayUs + RetentionSlackUs, _tickRateUs);
            var requiredCapacity = (int)Math.Min((ulong)int.MaxValue, Math.Max(1UL, _retentionTicks));
            if (requiredCapacity > _records.Length)
            {
                var capacity = _records.Length;
                while (capacity < requiredCapacity)
                    capacity = capacity > int.MaxValue / 2 ? int.MaxValue : capacity * 2;
                ResizeRecords(capacity);
            }
            Trim();
        }

        private void ResizeRecords(int capacity)
        {
            if (capacity == _records.Length) return;
            var records = new Record?[capacity];
            for (var i = 0; i < capacity; i++) records[i] = new Record();
            var retained = Math.Min(_count, capacity);
            var skipped = _count - retained;
            for (var i = 0; i < retained; i++)
            {
                var source = _records[(_head + skipped + i) % _records.Length]!;
                var target = records[i]!;
                target.Tick = source.Tick;
                target.Input = source.Input;
                target.Actions = source.Actions;
                target.State = source.State;
                target.PayloadSize = source.PayloadSize;
                target.Size = source.Size;
            }
            for (var i = 0; i < skipped; i++) _bufferedBytes -= _records[(_head + i) % _records.Length]!.Size;
            _records = records;
            _head = 0;
            _count = retained;
        }

        private void Reset(IReadOnlyList<(NetworkSyncObjectId Id, TObject? Value)> serverObjects, ulong tick)
        {
            foreach (var (id, value) in serverObjects)
                _predictor.Restore(id, value);
            Clear();
            _tick = tick;
        }

        private void Trim()
        {
            while (_count > 0 && _tick - _records[_head]!.Tick >= _retentionTicks)
                RemoveOldest();
            while (_count > 0 && _bufferedBytes > _maxBytes)
                RemoveOldest();
        }

        private Record? Find(ulong tick)
        {
            if (_count == 0) return null;
            var oldestTick = _records[_head]!.Tick;
            if (tick < oldestTick) return null;
            var offset = tick - oldestTick;
            if (offset >= (ulong)_count) return null;
            var record = _records[(_head + (int)offset) % _records.Length]!;
            return record.Tick == tick ? record : null;
        }

        private void RemoveOldest()
        {
            var record = _records[_head]!;
            _bufferedBytes -= record.Size;
            record.State = null;
            record.Input = default;
            record.Actions = null;
            record.Size = 0;
            record.PayloadSize = 0;
            _head = (_head + 1) % _records.Length;
            _count--;
        }

        private void Clear()
        {
            while (_count != 0) RemoveOldest();
            _firstPredictionTick = null;
        }

        private static ulong DivideRoundUp(decimal value, ulong divisor) => decimal.ToUInt64(decimal.Ceiling(value / divisor));

        private sealed class Record
        {
            internal ulong Tick;
            internal TInput? Input;
            internal TAction[]? Actions;
            internal byte[]? State;
            internal int PayloadSize;
            internal int Size;
        }
    }
}
