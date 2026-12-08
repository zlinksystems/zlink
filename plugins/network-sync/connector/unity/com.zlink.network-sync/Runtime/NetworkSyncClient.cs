// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;

[assembly: InternalsVisibleTo("Zlink.NetworkSync.Tests")]

namespace Zlink.NetworkSync
{
    internal readonly struct SnapshotPair<TState>
    {
        public ulong FromTick { get; }
        public ulong ToTick { get; }
        public TState From { get; }
        public TState To { get; }
        public double Ratio { get; }
        public bool IsHolding => FromTick == ToTick;

        internal SnapshotPair(ulong fromTick, TState from, ulong toTick, TState to, double ratio)
        {
            FromTick = fromTick;
            From = from;
            ToTick = toTick;
            To = to;
            Ratio = ratio;
        }
    }

    /// <summary>One frame to draw, returned by <c>NetworkSyncClient.Advance</c>.</summary>
    public readonly struct NetworkSyncFrame<TState>
    {
        /// <summary>False while preparing or after the hold period ended. The other state values are unusable then.</summary>
        public bool HasState { get; }
        public ulong FromTick { get; }
        public ulong ToTick { get; }
        public TState From { get; }
        public TState To { get; }
        public double Ratio { get; }
        /// <summary>True when the last snapshot is shown unchanged (<see cref="FromTick"/> equals <see cref="ToTick"/>).</summary>
        public bool IsHolding { get; }
        /// <summary>True when the client tick lead is too far from the target and the match must restart.</summary>
        /// <summary>True when the client must be disposed and recreated to restart the match.</summary>
        public bool RequiresResynchronization { get; }

        internal NetworkSyncFrame(
            bool hasState, ulong fromTick, TState from, ulong toTick, TState to, double ratio, bool resync)
        {
            HasState = hasState;
            FromTick = fromTick;
            From = from;
            ToTick = toTick;
            To = to;
            Ratio = ratio;
            IsHolding = hasState && fromTick == toTick;
            RequiresResynchronization = resync;
        }
    }

    /// <summary>Applies a game-defined delta to a baseline state (client side of delta snapshots).</summary>
    public interface INetworkSyncDeltaDecoder<TState, TDelta>
    {
        TState Apply(TState baseline, TDelta delta);
    }

    /// <summary>
    /// Owns the clock and snapshots for one joined Actor on a Manual-dispatch connection.
    /// Call from the same thread that pumps the connector.
    /// </summary>
    public sealed class NetworkSyncClient<TInput, TAction, TState> : IDisposable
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
        private Func<TState, JsonElement, TState>? _applyDelta;
        private readonly MatchClock _clock = new();
        private NetworkSyncPrediction<TInput, TAction, TState>? _prediction;
        private INetworkSyncPredictor<TInput, TAction, TState>? _predictionCallbacks;
        private int _predictionMaxBytes;
        private ulong? _lastPredictionSnapshotTick;
        private ulong? _lastRestoredSnapshotTick;
        private readonly List<NetworkSyncSnapshotV1<TState>> _snapshots = new(SnapshotCapacity);
        private readonly PendingSamples _samples = new();

        private IZlinkStreamConnector? _connector;
        private IZlinkStreamCodecRegistration? _payloadCodec;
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

        /// <summary>Raised when a delta snapshot could not be applied (decoder or delta deserialization threw). The snapshot is dropped.</summary>
        internal event Action<Exception>? SnapshotRejected;

        /// <summary>Raised with the missing base tick when a delta snapshot is dropped for lack of a baseline.</summary>
        internal event Action<ulong>? BaselineMissing;

        /// <summary>True from a dropped delta until the next full-state snapshot; inputs omit the snapshot acknowledgement while true.</summary>
        internal bool FullSnapshotRequired { get; private set; }

        /// <summary>Number of actions kept for the next input.</summary>
        internal int PendingActionCount => _pendingActions.Count;

        /// <summary>Test seam: the action IDs of the kept actions, oldest first.</summary>
        internal IReadOnlyList<ulong> PendingActionIds => _pendingActions.ConvertAll(action => action.Id);

        /// <summary>
        /// Registers the game's delta decoder and returns this client so setup calls can be chained.
        /// Snapshots that carry <c>delta</c> and <c>base_tick</c> are applied to the retained baseline.
        /// </summary>
        public NetworkSyncClient<TInput, TAction, TState> WithDeltaDecoder<TDelta>(INetworkSyncDeltaDecoder<TState, TDelta> decoder)
        {
            if (_disposed) throw new ObjectDisposedException(GetType().Name);
            if (decoder is null) throw new ArgumentNullException(nameof(decoder));
            if (_applyDelta is not null) throw new InvalidOperationException("A delta decoder is already registered.");
            _applyDelta = (baseline, element) => decoder.Apply(
                baseline,
                _payloadCodec is null
                    ? JsonSerializer.Deserialize<TDelta>(element.GetRawText(), ZlinkStreamJsonCodec.SerializerOptions)!
                    : DecodeBinary<TDelta>(element.GetBytesFromBase64()));
            return this;
        }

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

            var codec = connector.Options.PayloadCodec;
            var registration = codec as IZlinkStreamCodecRegistration;
            if (codec is not null && registration is not
                ({ Codec: ZlinkStreamCodec.Protobuf, ContentType: "application/x-protobuf" } or
                { Codec: ZlinkStreamCodec.MessagePack, ContentType: "application/x-msgpack" }))
                throw new ArgumentException("Use the default JSON codec or a registered Protobuf or MessagePack payload codec.", nameof(connector));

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
            _payloadCodec = registration;
            _connector = connector;
        }

        /// <summary>
        /// Call once per frame after the connector dispatch. Sends a due ping, paces the tick rate, sends
        /// <paramref name="input"/> for up to four due ticks, and returns the state to draw.
        /// </summary>
        public async ValueTask<NetworkSyncFrame<TState>> Advance(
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

                await SendProbe().ConfigureAwait(false);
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
                        await SendInputCore(connector, (ulong)target, input, batch, null, cancellationToken)
                            .ConfigureAwait(false);
                        _pendingActions.RemoveRange(0, Math.Min(count, _pendingActions.Count));
                    }
                }

                return TryInterpolate(out var pair)
                    ? new NetworkSyncFrame<TState>(
                        true, pair.FromTick, pair.From, pair.ToTick, pair.To, pair.Ratio, _requiresResynchronization)
                    : new NetworkSyncFrame<TState>(
                        false, 0, default!, 0, default!, 0, _requiresResynchronization);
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
            if (!TryInterpolate(out var pair) || pair.FromTick >= pair.ToTick)
                return null;
            var fractionQ16 = (ushort)Math.Min(ushort.MaxValue, Math.Max(0, Math.Floor(pair.Ratio * 65536d)));
            return new NetworkSyncView { FromTick = pair.FromTick, ToTick = pair.ToTick, FractionQ16 = fractionQ16 };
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
        public NetworkSyncClient<TInput, TAction, TState> WithPrediction(
            INetworkSyncPredictor<TInput, TAction, TState> predictor, int maxRecordBytes = DefaultPredictionMaxRecordBytes)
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

            byte[]? binaryInput = null;
            NetworkSyncAction<byte[]>[]? binaryActions = null;
            long? encodedPayloadSize = null;
            if (_payloadCodec is not null)
            {
                binaryInput = EncodeBinary(connector, input);
                long size = binaryInput.Length;
                binaryActions = new NetworkSyncAction<byte[]>[entries.Length];
                for (var i = 0; i < entries.Length; i++)
                {
                    var action = entries[i];
                    var bytes = EncodeBinary(connector, action.Payload!);
                    size += bytes.Length;
                    binaryActions[i] = new NetworkSyncAction<byte[]>
                    {
                        ActionId = action.ActionId,
                        Payload = bytes,
                        View = action.View,
                    };
                }
                encodedPayloadSize = size;
            }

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
            var packet = binaryInput is null
                ? InputPacket(input, entries).ToJson()
                : InputPacket(binaryInput, binaryActions!, _payloadCodec!.ContentType).ToJson();
            var send = connector.Send(packet).PacketName(NetworkSyncPackets.Input);
            _lastTargetTick = targetTick;
            _nextProbeAt = sentAt + IdleProbeIntervalUs;
            _samples.Remember(false, targetTick, sentAt);
            await send.Async(cancellationToken).ConfigureAwait(false);

            NetworkSyncInputV1<TWireInput, TWireAction> InputPacket<TWireInput, TWireAction>(
                TWireInput wireInput, NetworkSyncAction<TWireAction>[] wireActions, string? contentType = null) => new()
                {
                    MatchId = _matchId!,
                    Epoch = _epoch!.Value,
                    TargetTick = targetTick,
                    T1Us = sentAt,
                    LastSnapshotTick = FullSnapshotRequired ? null : _lastRestoredSnapshotTick,
                    Input = wireInput,
                    Actions = wireActions,
                    PayloadCodec = contentType,
                };
        }

        private byte[] EncodeBinary<T>(IZlinkStreamConnector connector, T value)
        {
            var payload = connector.Options.PayloadCodec!.Encode(value);
            if (payload.Codec != _payloadCodec!.Codec)
                throw new InvalidOperationException("The payload codec returned a different STREAM codec.");
            return payload.Payload.ToArray();
        }

        private T DecodeBinary<T>(byte[] bytes) =>
            _connector!.Options.PayloadCodec!.Decode<T>(new ZlinkStreamEncodedPayload(
                _payloadCodec!.Codec, bytes ?? throw new JsonException("A binary game payload must be base64.")));

        /// <summary>Test seam: returns false while preparing or after the hold period expires.</summary>
        internal bool TryGetInterpolation(out SnapshotPair<TState> pair) => TryInterpolate(out pair);

        private bool TryInterpolate(out SnapshotPair<TState> pair)
        {
            pair = default;
            if (_readyAt is not { } readyAt)
                return false;

            var now = _now();
            var holdUs = 2 * SnapshotIntervalUs;
            var delayUs = holdUs + _clock.DownlinkUs + _clock.JitterUs;
            var tick = _clock.TickAt(now) - delayUs / _clock.TickUs;
            var latest = _snapshots[_snapshots.Count - 1];
            if (tick >= _snapshots[0].Anchor.Tick && tick <= latest.Anchor.Tick)
            {
                for (var i = _snapshots.Count - 2; i >= 0; i--)
                {
                    var from = _snapshots[i];
                    if (tick < from.Anchor.Tick)
                        continue;
                    var to = _snapshots[i + 1];
                    var ratio = (double)((tick - from.Anchor.Tick) / (to.Anchor.Tick - from.Anchor.Tick));
                    pair = new SnapshotPair<TState>(from.Anchor.Tick, from.State!, to.Anchor.Tick, to.State!, ratio);
                    return true;
                }
            }

            // For a late render target the hold starts when it crossed the newest snapshot,
            // even if the application skipped rendering that frame.
            var outsideUs = tick > latest.Anchor.Tick ? (tick - latest.Anchor.Tick) * _clock.TickUs : now - readyAt;
            if (outsideUs >= holdUs)
                return false;

            pair = new SnapshotPair<TState>(latest.Anchor.Tick, latest.State!, latest.Anchor.Tick, latest.State!, 0);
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
            _payloadCodec = null;
            _predictionCallbacks = null;
            _applyDelta = null;
            _pendingActions.Clear();
            _prediction = null;
            _matchId = null;
            _readyAt = null;
            _snapshots.Clear();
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
                (change.Previous is ZlinkStreamConnectionState.Reconnecting or ZlinkStreamConnectionState.Disconnected) &&
                _epoch is not null)
                ResetTimeline(_clock.TickUs);
            return default;
        }

        private ValueTask OnSnapshot(ZlinkStreamMessage<ZlinkStreamEncodedPayload> message, CancellationToken _)
        {
            var now = _now();
            NetworkSyncSnapshotV1<TState> snapshot;
            if (_payloadCodec is null)
            {
                snapshot = message.Payload.FromJson<NetworkSyncSnapshotV1<TState>>();
                if (snapshot is null || !Matches(snapshot.Anchor))
                    return default;
                ValidateSnapshotCodec(snapshot.PayloadCodec);
            }
            else
            {
                var encoded = message.Payload.FromJson<NetworkSyncSnapshotV1<byte[]>>();
                if (encoded is null || !Matches(encoded.Anchor))
                    return default;
                ValidateSnapshotCodec(encoded.PayloadCodec);
                snapshot = encoded.DecodeState(DecodeBinary<TState>);
            }

            EnterEpoch(snapshot.Anchor);
            AdoptAnchor(snapshot.Anchor);
            var fullState = snapshot.HasState;
            var usable = fullState || TryApplyDelta(snapshot);
            if (fullState)
                FullSnapshotRequired = false;
            if (snapshot.LastActionId is { } actionId && (_lastActionId is null || actionId > _lastActionId))
            {
                _lastActionId = actionId;
                RenumberUnsentActions();
            }
            if (usable)
            {
                UpdatePrediction(snapshot);
                if (_snapshots.Count == 0 || snapshot.Anchor.Tick > _snapshots[_snapshots.Count - 1].Anchor.Tick)
                {
                    if (_snapshots.Count == SnapshotCapacity)
                        _snapshots.RemoveAt(0);
                    _snapshots.Add(snapshot);
                    _lastRestoredSnapshotTick = snapshot.Anchor.Tick;
                }
            }

            if (snapshot.InputFeedback is { } feedback &&
                TryEcho(false, feedback.TargetTick, feedback.T1Us, feedback.HoldUs, now, out var rtt))
                _clock.Observe(snapshot.Anchor, now, rtt, feedback);

            MarkReady(now);
            return default;
        }

        private void ValidateSnapshotCodec(string? contentType)
        {
            if (contentType != _payloadCodec?.ContentType)
                throw new JsonException("The snapshot payload codec does not match the connector payload codec.");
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

        // Applies the delta to the retained baseline. Without one, the input acknowledgement is omitted so the server sends full state.
        private bool TryApplyDelta(NetworkSyncSnapshotV1<TState> snapshot)
        {
            var baseTick = snapshot.BaseTick!.Value;
            NetworkSyncSnapshotV1<TState>? baseline = null;
            for (var i = _snapshots.Count - 1; i >= 0 && baseline is null; i--)
                if (_snapshots[i].Anchor.Tick == baseTick)
                    baseline = _snapshots[i];

            if (baseline is null || _applyDelta is null)
            {
                FullSnapshotRequired = true;
                BaselineMissing?.Invoke(baseTick);
                return false;
            }

            try
            {
                snapshot.State = _applyDelta(baseline.State!, snapshot.Delta);
            }
            catch (Exception error)
            {
                // A delta the decoder or the DTO cannot handle is dropped like one without a baseline. The error
                // is reported, not swallowed, but it must not travel into the game's dispatch.
                FullSnapshotRequired = true;
                BaselineMissing?.Invoke(baseTick);
                SnapshotRejected?.Invoke(error);
                return false;
            }
            return true;
        }

        private bool Matches(MatchTimelineAnchor anchor) =>
            _connector != null && string.Equals(anchor.MatchId, _matchId, StringComparison.Ordinal) &&
            (_epoch is null || anchor.Epoch > _epoch ||
                (anchor.Epoch == _epoch && anchor.TickUs == _clock.TickUs));

        private void UpdatePrediction(NetworkSyncSnapshotV1<TState> snapshot)
        {
            if (_predictionCallbacks is null)
                return;

            var anchor = snapshot.Anchor;
            if (_prediction is null)
            {
                var interpolationUs = (ulong)decimal.Ceiling(
                    2 * SnapshotIntervalUs + _clock.DownlinkUs + _clock.JitterUs);
                _prediction = new NetworkSyncPrediction<TInput, TAction, TState>(
                    anchor.TickUs,
                    (ulong)decimal.Ceiling(_clock.LeadUs),
                    interpolationUs,
                    _predictionMaxBytes,
                    _predictionCallbacks);
                _prediction.BeginPrediction(anchor.Tick, snapshot.State);
                _lastPredictionSnapshotTick = anchor.Tick;
                return;
            }

            var currentInterpolationUs = (ulong)decimal.Ceiling(
                2 * SnapshotIntervalUs + _clock.DownlinkUs + _clock.JitterUs);
            _prediction.UpdateRetention((ulong)decimal.Ceiling(_clock.LeadUs), currentInterpolationUs);
            if (_lastPredictionSnapshotTick is { } last && anchor.Tick <= last)
                return;
            _lastPredictionSnapshotTick = anchor.Tick;
            _prediction.Reconcile(anchor.Tick, snapshot.State);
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
            var lastSnapshotTick = _snapshots[_snapshots.Count - 1].Anchor.Tick;
            var target = Math.Max(
                (decimal)lastSnapshotTick + 1,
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
            _lastRestoredSnapshotTick = null;
            _prediction = null;
            _lastPredictionSnapshotTick = null;
            _nextProbeAt = 0;
            _lastActionId = null;
            _pendingActions.Clear();
            _lastTargetTick = null;
            _readyAt = null;
            _clock.Reset(tickUs);
            _requiresResynchronization = false;
            _announcedSnapshotUs = null;
            _tickWaitUs = 0;
            FullSnapshotRequired = false;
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
