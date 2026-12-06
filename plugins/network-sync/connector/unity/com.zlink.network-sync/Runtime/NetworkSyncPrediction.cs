// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Buffers;
using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;

namespace Zlink.NetworkSync
{
    /// <summary>Callbacks used by client-side prediction and reconciliation.</summary>
    public interface INetworkSyncPredictor<TInput, TState>
    {
        /// <summary>Saves the state after a tick. The returned array is retained by the plugin; do not reuse it.</summary>
        byte[] Save();
        /// <summary>Restores the authoritative server state.</summary>
        void Restore(TState? server);
        /// <summary>Runs one simulation tick. Replay is true when correcting a server mismatch.</summary>
        void RunTick(ulong tick, TInput input, bool replay);
        /// <summary>Compares an authoritative state with the saved prediction using the game's tolerance.</summary>
        bool Matches(TState? server, byte[] predicted);
    }

    internal enum PredictionReconcileResult
    {
        Matched,
        Replayed,
        Reset,
        Ignored,
    }

    /// <summary>Runs a continuous local simulation and reconciles it with authoritative snapshots.</summary>
    internal sealed class NetworkSyncPrediction<TInput, TState>
    {
        internal const ulong RetentionSlackUs = 1_000_000;
        internal const int ReplayBudgetInTicks = 10;

        private ulong _retentionTicks;
        private readonly ulong _tickRateUs;
        private readonly int _maxBytes;
        private readonly JsonSerializerOptions _jsonOptions = ZlinkStreamJsonCodec.SerializerOptions;
        private readonly INetworkSyncPredictor<TInput, TState> _predictor;
        private Record?[] _records;
        private readonly ArrayBufferWriter<byte> _inputBuffer;
        private readonly Utf8JsonWriter _inputWriter;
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
            INetworkSyncPredictor<TInput, TState> predictor)
        {
            if (tickUs == 0) throw new ArgumentOutOfRangeException(nameof(tickUs));
            if (maxBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxBytes));
            _retentionTicks = DivideRoundUp((decimal)leadUs + interpolationDelayUs + RetentionSlackUs, tickUs);
            _tickRateUs = tickUs;
            _maxBytes = maxBytes;
            _predictor = predictor ?? throw new ArgumentNullException(nameof(predictor));
            _inputBuffer = new ArrayBufferWriter<byte>(maxBytes);
            var capacity = (int)Math.Min((ulong)int.MaxValue, Math.Max(1UL, _retentionTicks));
            _records = new Record?[capacity];
            for (var i = 0; i < capacity; i++) _records[i] = new Record();
            _inputWriter = new Utf8JsonWriter(_inputBuffer);
        }

        internal ulong CurrentTick => _tick;
        internal int BufferedTickCount => _count;
        internal long BufferedBytes => _bufferedBytes;
        internal bool HasRecords => _count != 0;
        internal object RecordBufferIdentity => _records;

        /// <summary>Runs exactly the requested tick and retains its input and resulting state.</summary>
        internal void Run(ulong tick, TInput input)
        {
            if (tick <= _tick || (_count != 0 && tick != _tick + 1))
                throw new InvalidOperationException("Prediction ticks must increase continuously while records are retained.");
            _inputBuffer.Clear();
            _inputWriter.Reset(_inputBuffer);
            JsonSerializer.Serialize(_inputWriter, input, _jsonOptions);
            _inputWriter.Flush();
            var inputSize = _inputBuffer.WrittenCount;

            _predictor.RunTick(tick, input, false);
            var state = _predictor.Save() ?? throw new InvalidOperationException("Predictor.Save returned null.");
            var totalSize = (long)inputSize + state.Length;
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
            record.State = state;
            record.InputSize = inputSize;
            record.Size = (int)totalSize;
            _count++;
            _bufferedBytes += record.Size;
            _firstPredictionTick ??= tick;
            _tick = tick;
            Trim();
        }

        /// <summary>Compares a post-tick server snapshot and replays retained inputs when needed.</summary>
        internal PredictionReconcileResult Reconcile(ulong snapshotTick, TState? serverState)
        {
            if (!_firstPredictionTick.HasValue || snapshotTick < _firstPredictionTick.Value)
                return PredictionReconcileResult.Ignored;

            var record = Find(snapshotTick);
            if (snapshotTick > _tick || record is null)
            {
                Reset(serverState, snapshotTick);
                return PredictionReconcileResult.Reset;
            }

            if (_predictor.Matches(serverState, record.State!))
                return PredictionReconcileResult.Matched;

            var replayCount = _tick - snapshotTick;
            if (replayCount > ReplayBudgetInTicks)
            {
                Reset(serverState, snapshotTick);
                return PredictionReconcileResult.Reset;
            }
            for (var tick = snapshotTick + 1; tick <= _tick; tick++)
                if (Find(tick) is null)
                {
                    Reset(serverState, snapshotTick);
                    return PredictionReconcileResult.Reset;
                }

            _predictor.Restore(serverState);
            for (var tick = snapshotTick + 1; tick <= _tick; tick++)
            {
                record = Find(tick)!;
                _predictor.RunTick(tick, record.Input!, true);
                var state = _predictor.Save() ?? throw new InvalidOperationException("Predictor.Save returned null.");
                var newSize = (long)record.InputSize + state.Length;
                if (newSize > _maxBytes)
                {
                    Reset(serverState, snapshotTick);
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

        internal void BeginPrediction(ulong serverTick, TState? serverState)
        {
            _predictor.Restore(serverState);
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
                target.State = source.State;
                target.InputSize = source.InputSize;
                target.Size = source.Size;
            }
            for (var i = 0; i < skipped; i++) _bufferedBytes -= _records[(_head + i) % _records.Length]!.Size;
            _records = records;
            _head = 0;
            _count = retained;
        }

        private void Reset(TState? serverState, ulong tick)
        {
            _predictor.Restore(serverState);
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
            record.Size = 0;
            record.InputSize = 0;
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
            internal byte[]? State;
            internal int InputSize;
            internal int Size;
        }
    }
}
