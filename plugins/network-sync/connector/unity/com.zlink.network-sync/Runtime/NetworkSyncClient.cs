// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.IO;
using Zlink.NetworkSync.Wire;
using System.Threading;
using System.Threading.Tasks;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;

[assembly: InternalsVisibleTo("Zlink.NetworkSync.Tests")]

namespace Zlink.NetworkSync
{
    /// <summary>One frame to draw, returned by <c>NetworkSyncClient.Advance</c>.</summary>
    public readonly struct NetworkSyncFrame
    {
        public bool HasState { get; }
        public double RenderTick { get; }
        public bool RequiresResynchronization { get; }

        internal NetworkSyncFrame(bool hasState, double renderTick, bool resync)
        {
            HasState = hasState;
            RenderTick = renderTick;
            RequiresResynchronization = resync;
        }
    }

    /// <summary>
    /// Owns the clock and snapshots for one joined Actor on a Manual-dispatch connection.
    /// Call from the same thread that pumps the connector.
    /// </summary>
    public sealed partial class NetworkSyncClient<TInput, TAction, TObject> : IDisposable
    {
        private const ulong SampleLifetimeUs = 2_000_000;
        private const ulong IdleProbeIntervalUs = 500_000;
        private const ulong WarmupProbeIntervalUs = 250_000;
        private const int MaxTicksPerAdvance = 4;
        private const int SnapshotCapacity = 128;
        internal const int DefaultPredictionMaxRecordBytes = 1024 * 1024;

        private readonly Func<ulong> _now;
        private readonly decimal _defaultSnapshotUs;
        private ulong? _announcedSnapshotUs;
        private decimal _tickWaitUs;
        private readonly List<PendingAction> _pendingActions = new();
        private readonly MatchClock _clock = new();
        private NetworkSyncPrediction<TInput, TAction, TObject>? _prediction;
        private INetworkSyncPredictor<TInput, TAction, TObject>? _predictionCallbacks;
        private int _predictionMaxBytes;
        private readonly List<ulong> _snapshots = new(SnapshotCapacity);
        private readonly PendingSamples _samples = new();

        public NetworkSyncObjects<TObject> Objects { get; } = new();

        private IZlinkStreamConnector? _connector;
        private PayloadCodec _payloadCodec = PayloadCodec.Json;
        private PayloadRejectionWarnings _snapshotWarnings;
        private IDisposable? _connectionStateHandler;
        private IDisposable? _pongHandler;
        private IDisposable? _snapshotHandler;
        private string? _matchId;
        private ulong? _epoch;
        private ulong _nextProbeAt;
        private ulong _nextProbeId;
        private ulong? _lastActionId;
        private ulong? _lastTargetTick;
        private ulong? _readyAt;
        private volatile bool _disposed;
        private int _advanceActive;
        private bool _requiresResynchronization;

        /// <summary>True when the client tick lead is too far from the target. Dispose this client and attach a new one to recover.</summary>
        public bool RequiresResynchronization => _requiresResynchronization;

        /// <summary>The server announces its snapshot period in the anchor (<c>snapshot_us</c>); 50 ms when absent.</summary>
        public NetworkSyncClient()
            : this(() => (ulong)((decimal)Stopwatch.GetTimestamp() * 1_000_000 / Stopwatch.Frequency))
        {
        }

        internal NetworkSyncClient(Func<ulong> clock, TimeSpan? snapshotInterval = null)
        {
            _now = clock;
            var period = snapshotInterval ?? TimeSpan.FromMilliseconds(50);
            if (period <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(snapshotInterval));
            _defaultSnapshotUs = period.Ticks / 10m;
        }

        private decimal SnapshotIntervalUs => _announcedSnapshotUs ?? _defaultSnapshotUs;

        /// <summary>Raised when snapshot payload decoding fails. The snapshot is dropped.</summary>
        internal event Action<Exception>? SnapshotRejected;

        /// <summary>Number of actions kept for the next input.</summary>
        internal int PendingActionCount => _pendingActions.Count;

        /// <summary>Test seam: the action IDs of the kept actions, oldest first.</summary>
        internal IReadOnlyList<ulong> PendingActionIds => _pendingActions.ConvertAll(action => action.Id);

        /// <summary>Registers match push handlers and observes connector state changes.</summary>
        public void Attach(IZlinkStreamConnector connector, string matchId)
        {
            if (_disposed)
                throw new ObjectDisposedException(GetType().Name);
            if (_connector != null)
                throw new InvalidOperationException("This client is already attached.");
            if (connector is null)
                throw new ArgumentNullException(nameof(connector));
            if (string.IsNullOrEmpty(matchId))
                throw new ArgumentException("A match ID is required.", nameof(matchId));
            if (connector.Options.DispatchMode != ZlinkStreamDispatchMode.Manual)
                throw new ArgumentException("Use Manual dispatch.", nameof(connector));

            var payloadCodec = PayloadCodec.Resolve(connector.Options.PayloadCodec);
            payloadCodec.ValidateGameType(typeof(TInput), nameof(connector));
            payloadCodec.ValidateGameType(typeof(TAction), nameof(connector));
            payloadCodec.ValidateGameType(typeof(TObject), nameof(connector));

            _connectionStateHandler = connector.OnConnectionStateChanged(OnConnectionStateChanged);
            try
            {
                _pongHandler = connector.On(NetworkSyncPackets.Pong, OnPong);
                _snapshotHandler = connector.On(NetworkSyncPackets.Snapshot, OnSnapshot);
            }
            finally
            {
                if (_snapshotHandler is null)
                {
                    _pongHandler?.Dispose();
                    _pongHandler = null;
                    _connectionStateHandler?.Dispose();
                    _connectionStateHandler = null;
                }
            }

            _matchId = matchId;
            _payloadCodec = payloadCodec;
            _connector = connector;
        }

        /// <summary>
        /// Call once per frame after the connector dispatch. Sends a due ping, paces the tick rate, sends
        /// <paramref name="input"/> for up to four due ticks, and returns the state to draw.
        /// </summary>
        public async ValueTask<NetworkSyncFrame> Advance(
            TimeSpan deltaTime, TInput input, CancellationToken cancellationToken = default)
        {
            if (_disposed) throw new ObjectDisposedException(GetType().Name);
            if (Interlocked.CompareExchange(ref _advanceActive, 1, 0) != 0)
                throw new InvalidOperationException("Advance is already in progress.");
            try
            {
                if (_disposed) throw new ObjectDisposedException(GetType().Name);
                cancellationToken.ThrowIfCancellationRequested();
                if (deltaTime < TimeSpan.Zero)
                    throw new ArgumentOutOfRangeException(nameof(deltaTime));
                if (_connector is null)
                    return default;

                await SendProbe();
                if (_connector is { State: ZlinkStreamConnectionState.Connected } && _readyAt is not null)
                {
                    var carriedUs = _tickWaitUs;
                    _tickWaitUs += deltaTime.Ticks / 10m;
                    for (var submitted = 0; submitted < MaxTicksPerAdvance && _readyAt is not null &&
                        _connector is { State: ZlinkStreamConnectionState.Connected } connector; submitted++)
                    {
                        var now = _now();
                        var target = GetPredictionTarget(now, _tickWaitUs,
                            continueFromLast: submitted > 0 || carriedUs >= _clock.TickUs);
                        if (target > ulong.MaxValue)
                            break;

                        var interval = _clock.ClientTickInterval(now, (ulong)target, out var resync);
                        _requiresResynchronization = resync;
                        if (target <= _lastTargetTick || (_lastTargetTick is not null && _tickWaitUs < interval))
                            break;

                        cancellationToken.ThrowIfCancellationRequested();
                        _tickWaitUs -= Math.Min(_tickWaitUs, interval);
                        var count = _pendingActions.Count;
                        var batch = count == 0 ? null : _pendingActions.ToArray();
                        await SendInputCore(connector, (ulong)target, input, batch, null, cancellationToken);
                        _pendingActions.RemoveRange(0, Math.Min(count, _pendingActions.Count));
                    }
                }

                var hasState = TryGetRenderTick(out var renderTick, out var holding);
                Objects.RenderTick = renderTick;
                Objects.Holding = holding;
                Objects.PublishEvents();
                return new NetworkSyncFrame(hasState, renderTick, _requiresResynchronization);
            }
            finally
            {
                Volatile.Write(ref _advanceActive, 0);
            }
        }

        /// <summary>
        /// Fires a one-shot action. It rides on the next input; an action that could not be sent is kept and resent.
        /// </summary>
        public void Fire(TAction action)
        {
            if (_disposed) throw new ObjectDisposedException(GetType().Name);
            // The action ID and the view (what was drawn at this moment) are fixed now and survive resends.
            _pendingActions.Add(new PendingAction(action, NextActionId(), CaptureView()));
        }

        private ulong NextActionId()
        {
            var id = _lastActionId is { } last ? checked(last + 1) : 0;
            _lastActionId = id;
            return id;
        }

        private NetworkSyncView? CaptureView()
        {
            if (!TryGetRenderTick(out var tick, out var holding) || holding)
                return null;
            var from = _snapshots[_snapshots.Count - 2];
            var to = _snapshots[_snapshots.Count - 1];
            var ratio = Math.Max(0, Math.Min(1, (tick - from) / (to - from)));
            var fractionQ16 = (ushort)Math.Min(ushort.MaxValue, Math.Floor(ratio * 65536d));
            return new NetworkSyncView { FromTick = from, ToTick = to, FractionQ16 = fractionQ16 };
        }

        private sealed class PendingAction
        {
            internal PendingAction(TAction payload, ulong id, NetworkSyncView? view)
            {
                Payload = payload;
                Id = id;
                View = view;
            }

            internal TAction Payload { get; }
            internal ulong Id { get; set; }
            internal NetworkSyncView? View { get; }
            /// <summary>True once a send that carried this action was started; its ID must not change afterwards.</summary>
            internal bool Attempted { get; set; }
        }

        /// <summary>Test seam: sends an idle probe when one is due. <c>Advance</c> does this itself.</summary>
        internal ValueTask Update() => SendProbe();

        private ValueTask SendProbe()
        {
            if (_connector is not { } connector)
                return default;

            // Spec 02 section 5 sends a due ping; a connector that is not connected cannot send, so none is sent.
            if (connector.State != ZlinkStreamConnectionState.Connected)
                return default;

            var now = _now();
            if (now < _nextProbeAt)
                return default;

            var probe = _nextProbeId++;
            var ping = new NetworkSyncPingV1 { MatchId = _matchId!, ProbeId = probe, T1Us = now };
            var send = connector.Send(ping.ToJson()).PacketName(NetworkSyncPackets.Ping);
            _nextProbeAt = now + (_clock.HasSample ? IdleProbeIntervalUs : WarmupProbeIntervalUs);
            _samples.Remember(true, probe, now);
            return send.Async();
        }

        /// <summary>
        /// Gets the real-time interval before the next simulation tick. The simulation duration
        /// represented by each tick remains fixed. Returns false until clock synchronization is ready.
        /// </summary>
        internal bool TryGetClientTickInterval(ulong nextClientTick, out TimeSpan interval)
        {
            interval = default;
            if (!_clock.HasSample || _clock.TickUs == 0)
                return false;
            var intervalUs = _clock.ClientTickInterval(_now(), nextClientTick, out var resync);
            _requiresResynchronization = resync;
            interval = TimeSpan.FromTicks(decimal.ToInt64(decimal.Round(intervalUs * 10m)));
            return true;
        }

        /// <summary>Turns prediction on, registers the predictor callbacks and returns this client for chaining. It can be called once.</summary>
        public NetworkSyncClient<TInput, TAction, TObject> WithPrediction(
            INetworkSyncPredictor<TInput, TAction, TObject> predictor, int maxRecordBytes = DefaultPredictionMaxRecordBytes)
        {
            if (_disposed) throw new ObjectDisposedException(GetType().Name);
            if (predictor is null) throw new ArgumentNullException(nameof(predictor));
            if (maxRecordBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxRecordBytes));
            if (_predictionCallbacks is not null) throw new InvalidOperationException("Prediction is already enabled.");
            _predictionCallbacks = predictor;
            _predictionMaxBytes = maxRecordBytes;
            return this;
        }

        /// <summary>Test seam: the next continuous simulation tick and its real-time interval.</summary>
        internal bool TryGetPredictionTickInterval(out ulong tick, out TimeSpan interval)
        {
            tick = 0;
            interval = default;
            if (_prediction is not { } prediction || !TryGetPredictionTick(out tick) ||
                !TryGetClientTickInterval(tick, out interval))
                return false;
            return true;
        }

        /// <summary>
        /// Test seam: sends one input without pacing. Returns true after connector send completes. Returns false while preparing or when
        /// the target tick has already been submitted. The caller may retain actions on false.
        /// </summary>
        internal async ValueTask<bool> SendInputAsync(
            TInput input, IReadOnlyList<TAction>? actions = null, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_connector is not { } connector || _readyAt is null)
                return false;

            var target = GetPredictionTarget(_now());
            if (target > ulong.MaxValue || target <= _lastTargetTick)
                return false;

            await SendInputCore(connector, (ulong)target, input, null, actions, cancellationToken).ConfigureAwait(false);
            return true;
        }

        private async ValueTask SendInputCore(
            IZlinkStreamConnector connector, ulong targetTick, TInput input,
            IReadOnlyList<PendingAction>? pending, IReadOnlyList<TAction>? rawActions,
            CancellationToken cancellationToken)
        {
            NetworkSyncAction<TAction>[] entries;
            if (pending is { Count: > 0 })
            {
                entries = new NetworkSyncAction<TAction>[pending.Count];
                for (var i = 0; i < entries.Length; i++)
                {
                    entries[i] = new NetworkSyncAction<TAction>
                    {
                        ActionId = pending[i].Id,
                        Payload = pending[i].Payload,
                        View = pending[i].View,
                    };
                }
            }
            else if (rawActions is { Count: > 0 })
            {
                // Test seam path: IDs and the view are taken at send time.
                var view = CaptureView();
                entries = new NetworkSyncAction<TAction>[rawActions.Count];
                for (var i = 0; i < entries.Length; i++)
                    entries[i] = new NetworkSyncAction<TAction>
                    {
                        ActionId = NextActionId(),
                        Payload = rawActions[i],
                        View = view,
                    };
            }
            else
                entries = Array.Empty<NetworkSyncAction<TAction>>();

            var packet = _payloadCodec.PrepareInput(input, entries, out var encodedPayloadSize);

            if (_prediction is { } prediction)
            {
                TAction[]? actions = null;
                if (entries.Length != 0)
                {
                    actions = new TAction[entries.Length];
                    for (var i = 0; i < entries.Length; i++)
                        actions[i] = entries[i].Payload!;
                }
                prediction.Run(targetTick, input, actions, encodedPayloadSize);
            }

            if (pending is not null)
                foreach (var action in pending)
                    action.Attempted = true;

            var sentAt = _now();
            var payload = packet.EncodeAt(_matchId!, _epoch!.Value, targetTick, sentAt);
            var send = connector.Send(payload).PacketName(NetworkSyncPackets.Input);
            _lastTargetTick = targetTick;
            _nextProbeAt = sentAt + IdleProbeIntervalUs;
            _samples.Remember(false, targetTick, sentAt);
            await send.Async(cancellationToken).ConfigureAwait(false);
        }

        internal bool TryGetInterpolation(out NetworkSyncObjectSample<TObject> sample)
        {
            sample = default;
            if (!TryGetRenderTick(out var renderTick, out var holding))
                return false;
            Objects.RenderTick = renderTick;
            Objects.Holding = holding;
            return Objects.TryGet(new NetworkSyncObjectId(0), out sample);
        }

        private bool TryGetRenderTick(out double renderTick, out bool holding)
        {
            renderTick = 0;
            holding = false;
            if (_readyAt is not { } readyAt)
                return false;

            var now = _now();
            var holdUs = 2 * SnapshotIntervalUs;
            var delayUs = holdUs + _clock.DownlinkUs + _clock.JitterUs;
            var tick = _clock.TickAt(now) - delayUs / _clock.TickUs;
            var newest = _snapshots[_snapshots.Count - 1];
            if (tick < _snapshots[0] && now - readyAt >= holdUs
                || tick > newest && (tick - newest) * _clock.TickUs >= holdUs)
                return false;

            holding = tick < _snapshots[0] || tick > newest;
            renderTick = (double)(holding ? newest : tick);
            return true;
        }

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            _connectionStateHandler?.Dispose();
            _pongHandler?.Dispose();
            _snapshotHandler?.Dispose();
            _connectionStateHandler = null;
            _pongHandler = null;
            _snapshotHandler = null;
            _connector = null;
            _payloadCodec = PayloadCodec.Json;
            _predictionCallbacks = null;
            _pendingActions.Clear();
            _prediction = null;
            _matchId = null;
            _readyAt = null;
            _snapshots.Clear();
            Objects.Reset();
            _samples.Clear();
            _clock.Reset();
        }

        private ValueTask OnPong(ZlinkStreamMessage<ZlinkStreamEncodedPayload> message, CancellationToken _)
        {
            var now = _now();
            var pong = message.Payload.FromJson<NetworkSyncPongV1>();
            if (pong != null && Matches(pong.Anchor) &&
                TryEcho(true, pong.ProbeId, pong.T1Us, pong.HoldUs, now, out var rtt))
            {
                EnterEpoch(pong.Anchor);
                AdoptAnchor(pong.Anchor);
                _clock.Observe(pong.Anchor, now, rtt, null);
                MarkReady(now);
            }
            return default;
        }

        private ValueTask OnConnectionStateChanged(
            ZlinkStreamConnectionStateChanged change,
            CancellationToken _
        )
        {
            if (change.Current == ZlinkStreamConnectionState.Connected &&
                change.Previous is ZlinkStreamConnectionState.Reconnecting or ZlinkStreamConnectionState.Disconnected)
            {
                _snapshotWarnings = default;
                if (_epoch is not null)
                    ResetTimeline(_clock.TickUs);
            }
            return default;
        }

        private ValueTask OnSnapshot(ZlinkStreamMessage<ZlinkStreamEncodedPayload> message, CancellationToken _)
        {
            var now = _now();
            ObjectPacket packet;
            MatchTimelineAnchor anchor;
            (NetworkSyncObjectId Id, TObject? Value)[] records;
            try
            {
                if (message.Payload.Codec != ZlinkStreamCodec.Raw)
                    throw new InvalidDataException("Object snapshots must use the STREAM Raw codec.");
                packet = ObjectWire.Decode(message.Payload.Payload);
                anchor = new MatchTimelineAnchor
                {
                    MatchId = packet.MatchId, Epoch = packet.Epoch, Tick = packet.Tick,
                    TickUs = packet.TickUs, SinceTickUs = packet.SinceTickUs,
                };
                if (packet.SnapshotUs is { } snapshotUs)
                    anchor.SnapshotUs = snapshotUs;
                if (!Matches(anchor))
                    return default;
                if (packet.ContentType != (_payloadCodec.WireContentType ?? ObjectWire.Json))
                    throw new InvalidDataException("The snapshot value codec does not match the connector payload codec.");
                records = new (NetworkSyncObjectId, TObject?)[packet.Records.Count];
                for (var i = 0; i < records.Length; i++)
                {
                    var record = packet.Records[i];
                    records[i] = (new NetworkSyncObjectId(record.Id), _payloadCodec.DecodeObject<TObject>(record.Value));
                }
            }
            catch (Exception error)
            {
                DropSnapshot(error, now);
                return default;
            }

            EnterEpoch(anchor);
            AdoptAnchor(anchor);
            var changed = new List<(NetworkSyncObjectId Id, TObject? Value)>();
            foreach (var (id, value) in records)
                if (Objects.Apply(anchor.Tick, id, value, false))
                    changed.Add((id, value));
            foreach (var removed in packet.Removed)
            {
                var id = new NetworkSyncObjectId(removed);
                if (Objects.Apply(anchor.Tick, id, default, true))
                    changed.Add((id, default));
            }
            if (changed.Count != 0)
                UpdatePrediction(anchor, changed);
            if (_snapshots.Count == 0 || anchor.Tick > _snapshots[_snapshots.Count - 1])
            {
                if (_snapshots.Count == SnapshotCapacity)
                    _snapshots.RemoveAt(0);
                _snapshots.Add(anchor.Tick);
            }

            if (packet.Feedback?.LastActionId is { } actionId && (_lastActionId is null || actionId > _lastActionId))
            {
                _lastActionId = actionId;
                RenumberUnsentActions();
            }
            if (packet.Feedback?.Input is { } feedback &&
                TryEcho(false, feedback.TargetTick, feedback.T1Us, feedback.HoldUs, now, out var rtt))
                _clock.Observe(anchor, now, rtt, new InputFeedback
                {
                    TargetTick = feedback.TargetTick, T1Us = feedback.T1Us, HoldUs = feedback.HoldUs,
                    ArrivalMarginUs = feedback.ArrivalMarginUs, Disposition = (InputDisposition)feedback.Disposition,
                });

            MarkReady(now);
            return default;
        }

        private void DropSnapshot(Exception error, ulong now)
        {
            if (_snapshotWarnings.TryReport(unchecked((long)now), 1_000_000, out var rejected))
                SnapshotPayloadWarning.Report(rejected, error);
            SnapshotRejected?.Invoke(error);
        }

        // The server is ahead of the IDs handed out so far (for example after a reconnect). Actions never sent
        // can take new IDs; an action that was already sent keeps its ID so the server's duplicate check applies.
        private void RenumberUnsentActions()
        {
            foreach (var action in _pendingActions)
                if (!action.Attempted)
                    action.Id = NextActionId();
        }

        private void AdoptAnchor(MatchTimelineAnchor anchor)
        {
            if (anchor.SnapshotUs is { } snapshotUs)
                _announcedSnapshotUs = snapshotUs;
        }

        private bool Matches(MatchTimelineAnchor anchor) =>
            _connector != null && string.Equals(anchor.MatchId, _matchId, StringComparison.Ordinal) &&
            (_epoch is null || anchor.Epoch > _epoch ||
                (anchor.Epoch == _epoch && anchor.TickUs == _clock.TickUs));

        private void UpdatePrediction(MatchTimelineAnchor anchor,
            List<(NetworkSyncObjectId Id, TObject? Value)> objects)
        {
            if (_predictionCallbacks is null)
                return;

            if (_prediction is null)
            {
                var interpolationUs = (ulong)decimal.Ceiling(
                    2 * SnapshotIntervalUs + _clock.DownlinkUs + _clock.JitterUs);
                _prediction = new NetworkSyncPrediction<TInput, TAction, TObject>(
                    anchor.TickUs,
                    (ulong)decimal.Ceiling(_clock.LeadUs),
                    interpolationUs,
                    _predictionMaxBytes,
                    _predictionCallbacks);
                _prediction.BeginPrediction(anchor.Tick, objects);
                return;
            }

            var currentInterpolationUs = (ulong)decimal.Ceiling(
                2 * SnapshotIntervalUs + _clock.DownlinkUs + _clock.JitterUs);
            _prediction.UpdateRetention((ulong)decimal.Ceiling(_clock.LeadUs), currentInterpolationUs);
            _prediction.Reconcile(anchor.Tick, objects);
        }

        private bool TryGetPredictionTick(out ulong tick)
        {
            tick = 0;
            if (_connector is null || _readyAt is null || _snapshots.Count == 0)
                return false;
            var target = GetPredictionTarget(_now());
            if (target > ulong.MaxValue) return false;
            tick = (ulong)target;
            return true;
        }

        private decimal GetPredictionTarget(ulong now, decimal waitUs = 0, bool continueFromLast = false)
        {
            if (_prediction is { HasRecords: true } prediction)
                return (decimal)prediction.CurrentTick + 1;
            var latestTick = _snapshots[_snapshots.Count - 1];
            var target = Math.Max(
                (decimal)latestTick + 1,
                decimal.Ceiling(_clock.TickAt(now) + _clock.LeadUs / _clock.TickUs));
            if (_lastTargetTick is { } last &&
                (continueFromLast || (target <= last && waitUs >= 2m * _clock.TickUs)))
                return (decimal)last + 1;
            return target;
        }

        private void EnterEpoch(MatchTimelineAnchor anchor)
        {
            if (_epoch == anchor.Epoch)
                return;
            if (_epoch != null)
                ResetTimeline(anchor.TickUs);
            else
                _clock.Reset(anchor.TickUs);
            _epoch = anchor.Epoch;
        }

        private void ResetTimeline(ulong tickUs)
        {
            _samples.Clear();
            _snapshots.Clear();
            Objects.Reset();
            _prediction = null;
            _nextProbeAt = 0;
            _lastActionId = null;
            _pendingActions.Clear();
            _lastTargetTick = null;
            _readyAt = null;
            _clock.Reset(tickUs);
            _requiresResynchronization = false;
            _announcedSnapshotUs = null;
            _tickWaitUs = 0;
        }

        private void MarkReady(ulong now)
        {
            if (_clock.HasSample && _snapshots.Count >= 2)
                _readyAt ??= now;
        }

        private bool TryEcho(bool ping, ulong id, ulong t1, ulong hold, ulong now, out ulong rtt)
        {
            rtt = 0;
            if (now < t1 || now - t1 >= SampleLifetimeUs ||
                !_samples.Consume(ping, id, t1) || now - t1 <= hold)
                return false;
            rtt = now - t1 - hold;
            return true;
        }

        private sealed class PendingSamples
        {
            private readonly (bool Ping, ulong Id, ulong T1)[] _entries = new (bool, ulong, ulong)[256];
            private ulong _next;
            private ulong _oldest;

            internal void Remember(bool ping, ulong id, ulong t1)
            {
                _entries[_next % (ulong)_entries.Length] = (ping, id, t1);
                _next++;
                _oldest = Math.Max(_oldest, _next > (ulong)_entries.Length ? _next - (ulong)_entries.Length : 0);
            }

            internal bool Consume(bool ping, ulong id, ulong t1)
            {
                for (var index = _next; index > _oldest;)
                {
                    index--;
                    var entry = _entries[index % (ulong)_entries.Length];
                    if (entry.T1 < t1)
                        break;
                    if (entry == (ping, id, t1))
                    {
                        // An echo for any earlier submission can no longer update the clock.
                        _oldest = index + 1;
                        return true;
                    }
                }
                return false;
            }

            internal void Clear() => _oldest = _next;
        }
    }
}
