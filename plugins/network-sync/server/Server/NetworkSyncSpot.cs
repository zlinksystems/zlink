using Google.Protobuf;
using MessagePack;
using Microsoft.Extensions.Logging;
using System.Reflection;
using System.Text.Json;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Contracts.Timers;
using Zlink.NetworkSync.Simulation;
using Zlink.NetworkSync.Wire;

namespace Zlink.NetworkSync.Server;

/// <summary>
/// Hosts one match in a user Spot. Register the concrete Spot with SpotWide execution and
/// relocation disabled. Relay client packets with <see cref="NetworkSyncSession.TryRelayAsync"/>.
/// </summary>
public abstract class NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>
    : IZLinkSpot<TActor>, INetworkSyncGame<TInput, TAction, TObject>
    where TSpot : NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>
    where TActor : class, IZLinkActor
{
    private readonly MatchClock _clock;
    private readonly ILogger _logger;
    private SimulationSettings _settings = null!;
    private TimeSpan _maxInterpolationDelay;
    private NetworkSyncRewindFailurePolicy _rewindFailurePolicy;
    private TimeSpan _deltaTime;
    private ulong _snapshotUs;
    private readonly Func<TActor, IZLinkBoundSession> _boundSession;
    private readonly Dictionary<string, SnapshotRecipient> _recipients = new(StringComparer.Ordinal);
    private NetworkSyncMatch<TInput, TAction> _match = null!;
    private INetworkSyncRewindHistory? _rewindHistory;
    private NetworkSyncPayloadCodec _payloadCodec = null!;
    private int _snapshotFragments;
    private readonly Dictionary<NetworkSyncObjectId, CapturedObject<TObject>> _objects = [];
    private readonly NetworkSyncCellCache<TObject> _cells = new();
    private readonly Dictionary<NetworkSyncObjectId, float> _visibility = [];
    private readonly HashSet<NetworkSyncObjectId> _previousIds = [];
    private readonly List<NetworkSyncObjectId> _deleted = [];
    private readonly Dictionary<NetworkSyncObjectId, List<DeletionSend>> _deletions = [];
    private NetworkSyncObjectWriter<TObject> _writer;
    private Func<NetworkSyncObjectId, bool> _containsObject = null!;
    private NetworkSyncPlayerInput<TInput, TAction>[] _playerBuffer = [];
    private NetworkSyncAction<TAction>[] _actionBuffer = [];

    protected NetworkSyncSpot(IZLinkSpotContext context, ILogger logger)
        : this(context, logger, static actor => actor.Context.BoundSession, TimeProvider.System)
    {
    }

    internal NetworkSyncSpot(IZLinkSpotContext context, ILogger logger,
        Func<TActor, IZLinkBoundSession> boundSession, TimeProvider clock)
    {
        Context = context;
        _logger = logger;
        _boundSession = boundSession;
        _clock = new(clock);
    }

    public IZLinkSpotContext Context { get; }

    /// <summary>The match options. Read once while the Spot is configured (11 spec section 3).</summary>
    protected virtual NetworkSyncOptions Options => new();

    /// <summary>Called after the base class registered its handlers and validated <see cref="Options"/>.</summary>
    protected virtual void Configure()
    {
    }

    protected virtual ValueTask OnInitializeAsync(CancellationToken ct) => ValueTask.CompletedTask;

    /// <summary>Accepts or rejects a join request. A game overrides this.</summary>
    protected abstract ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken ct);

    protected virtual ValueTask OnJoinedActorAsync(TActor actor, CancellationToken ct) => ValueTask.CompletedTask;

    protected virtual ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct) => ValueTask.CompletedTask;

    /// <summary>
    /// Called when the Framework reports that the player's connection closed. The plugin keeps no timer: the
    /// game decides when to pause or remove the player. If a new connection binds first, the old disconnect is
    /// not reported (session-actor binding section 7).
    /// </summary>
    protected virtual ValueTask OnDisconnectActorAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    protected virtual ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct) =>
        ValueTask.CompletedTask;

    /// <summary>
    /// The longest interpolation delay rewind validation accepts. <c>null</c> means three snapshot intervals
    /// (two for interpolation, one for jitter). Not a public option (11 spec section 3); tests override it.
    /// </summary>
    internal virtual TimeSpan? MaxInterpolationDelay => null;

    public abstract void Step(in NetworkSyncStep<TInput, TAction> step);

    public abstract void CaptureObjects(NetworkSyncObjectWriter<TObject> writer);

    public virtual TInput MissingInput(string actorId) => default!;

    void IZLinkSpot.Configure()
    {
        var options = Options ?? throw new ArgumentNullException(nameof(Options));
        _payloadCodec = options.Validate(_clock.TimestampFrequency);
        _payloadCodec.ValidateGameType(typeof(TInput));
        _payloadCodec.ValidateGameType(typeof(TAction));
        _payloadCodec.ValidateGameType(typeof(TObject));
        if (_payloadCodec is NetworkSyncPayloadCodec.Binary)
            Context.Handlers.AddActorPacket<BinaryInputHandler, TActor>(NetworkSyncSession.InputPacket);
        else
            Context.Handlers.AddActorPacket<InputHandler, TActor>(NetworkSyncSession.InputPacket);
        Context.Handlers.AddActorPacket<PingHandler, TActor>(NetworkSyncSession.PingPacket);
        _snapshotFragments = options.SnapshotFragments;
        _writer = new(_objects, _payloadCodec, id =>
            _deletions.TryGetValue(id, out var sends) && sends.Any(static send => send.BlocksReuse));
        _containsObject = _objects.ContainsKey;
        Configure();
        _settings = new SimulationSettings
        {
            TickRate = options.TickRate,
            SnapshotRate = options.SnapshotRate,
            LateActionPolicy = options.LateAction,
            MaxHeldTicks = NetworkSyncOptions.HeldTicks(options.InputHold, options.TickRate),
        };
        _settings.Validate(_clock.TimestampFrequency);
        if (!typeof(TInput).IsValueType
            && GetType().GetMethod(nameof(MissingInput), [typeof(string)]) is { } missingInput
            && missingInput.GetBaseDefinition().DeclaringType
                == typeof(NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>))
            _logger.LogWarning(
                "Spot {SpotType} uses reference input {InputType} without overriding MissingInput; missing inputs default to null.",
                GetType().Name, typeof(TInput).Name);
        _maxInterpolationDelay = MaxInterpolationDelay ?? TimeSpan.FromSeconds(3d / options.SnapshotRate);
        if (_maxInterpolationDelay <= TimeSpan.Zero)
            throw new InvalidOperationException("MaxInterpolationDelay must be positive.");
        _rewindFailurePolicy = options.RewindFailure;
        _rewindHistory = CreateRewindHistory();
        _rewindHistory?.Initialize(RewindValidator.HistoryCapacity(_settings.TickRate, _maxInterpolationDelay));
        _deltaTime = TimeSpan.FromTicks(TimeSpan.TicksPerSecond / _settings.TickRate);
        _snapshotUs = (1_000_000UL + (ulong)_settings.SnapshotRate - 1) / (ulong)_settings.SnapshotRate;
    }

    private Type? SingleInterfaceArgument(Type definition, Func<Type[], bool> match, out Type[] arguments)
    {
        var found = GetType().GetInterfaces()
            .Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == definition && match(i.GetGenericArguments()))
            .ToArray();
        arguments = found.Length == 1 ? found[0].GetGenericArguments() : [];
        if (found.Length > 1)
            throw new InvalidOperationException($"{GetType().Name} implements {definition.Name} more than once.");
        return found.Length == 1 ? found[0] : null;
    }

    private INetworkSyncRewindHistory? CreateRewindHistory()
    {
        if (SingleInterfaceArgument(typeof(INetworkSyncRewindable<>), _ => true, out var arguments) is null)
            return null;
        return (INetworkSyncRewindHistory)typeof(NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>)
            .GetMethod(nameof(NewRewindHistory), BindingFlags.NonPublic | BindingFlags.Instance)!
            .MakeGenericMethod(arguments[0]).Invoke(this, null)!;
    }

    private INetworkSyncRewindHistory NewRewindHistory<TRewind>() =>
        new NetworkSyncRewindHistory<TRewind>(((INetworkSyncRewindable<TRewind>)this).CaptureRewind);

    async ValueTask IZLinkSpot.OnInitializeAsync(CancellationToken cancellationToken)
    {
        await OnInitializeAsync(cancellationToken);
        _match = new(Context.SpotId, _clock, new Simulation(this), _settings);
        await Context.AddTimer<TickHandler>("network-sync-tick",
            TimeSpan.FromSeconds(1d / _settings.TickRate),
            new ZLinkTimerOptions { StopOnUnhandledException = true }, cancellationToken);
    }

    ValueTask<ZLinkSpotActorJoinResult> IZLinkUserSpotActorLifecycle<TActor>.OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken cancellationToken) =>
        OnActorJoinAsync(actorId, request, cancellationToken);

    ValueTask IZLinkSpotActorMembershipLifecycle<TActor>.OnJoinedActorAsync(TActor actor, CancellationToken cancellationToken)
    {
        var actorId = actor.Context.ActorId;
        if (_match.AddPlayer(actorId))
            _recipients.Add(actorId, new(actorId, _boundSession(actor), _logger,
                new(Context.SpotId, _clock.TimestampFrequency, _settings.TickRate, _maxInterpolationDelay),
                _snapshotUs));
        else if (_recipients.TryGetValue(actorId, out var existing))
            BindRecipient(actor, existing, joined: true);

        return OnJoinedActorAsync(actor, cancellationToken);
    }

    ValueTask IZLinkSpotActorMembershipLifecycle<TActor>.OnLeaveActorAsync(TActor actor, CancellationToken cancellationToken)
    {
        var actorId = actor.Context.ActorId;
        _match.RemovePlayer(actorId);
        if (_recipients.Remove(actorId, out var recipient))
            recipient.Retire();

        return OnLeaveActorAsync(actor, cancellationToken);
    }

    ValueTask IZLinkSpotActorMembershipLifecycle<TActor>.OnDisconnectActorAsync(
        TActor actor, CancellationToken cancellationToken)
    {
        if (_recipients.TryGetValue(actor.Context.ActorId, out var recipient))
            recipient.Rebind(null);
        return OnDisconnectActorAsync(actor, cancellationToken);
    }

    ValueTask IZLinkSpot.OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken cleanupCancellationToken)
    {
        foreach (var recipient in _recipients.Values)
            recipient.Retire();
        _recipients.Clear();
        return OnClosingAsync(context, cleanupCancellationToken);
    }

    private ulong TickUs => (1_000_000UL + (ulong)_settings.TickRate - 1) / (ulong)_settings.TickRate;

    private void OnTimer()
    {
        try
        {
            foreach (var recipient in _recipients.Values)
                recipient.Observe();

            var result = _match.Wakeup();
            if (result.SkippedTicks != 0)
            {
                _rewindHistory?.ResetEpoch();
                foreach (var recipient in _recipients.Values)
                    recipient.ResetEpoch(result.LatestTick.Epoch);
            }
            if (result.SnapshotDue && _recipients.Count != 0)
                SendObjects(result.LatestTick);
        }
        catch
        {
            // The Framework completes self-close after the timer turn returns.
            _ = ObserveCloseAsync(Context, _logger);
            throw;
        }
    }

    private void SendObjects(TickContext tick)
    {
        foreach (var (id, sends) in _deletions)
        {
            sends.RemoveAll(static send => send.IsComplete);
            if (sends.Count == 0)
                _deletions.Remove(id);
        }

        try
        {
            CaptureObjects(_writer);
            foreach (var id in _objects.Keys)
            {
                if (!_deletions.TryGetValue(id, out var sends))
                    continue;
                sends.RemoveAll(static send => send.CanRetry);
                if (sends.Count == 0)
                    _deletions.Remove(id);
            }
            foreach (var id in _previousIds)
            {
                if (_objects.ContainsKey(id))
                    continue;
                _deleted.Add(id);
                _deletions.Add(id, []);
            }
            _previousIds.Clear();
            _previousIds.UnionWith(_objects.Keys);

            var interest = this as INetworkSyncInterest<TObject>;
            var interestWriter = new NetworkSyncInterestWriter(_visibility, _containsObject);
            foreach (var (actorId, recipient) in _recipients)
            {
                _visibility.Clear();
                interest?.Select(actorId, new(_objects, _cells), interestWriter);
                recipient.Send(_objects, interest is null ? null : _visibility, _deleted, _deletions,
                    Context.SpotId, tick, TickUs, _clock.Source, _match.GetLastActionId(actorId), _snapshotFragments,
                    _payloadCodec.WireContentType);
            }
        }
        finally
        {
            _cells.Clear();
            _objects.Clear();
            _visibility.Clear();
            _deleted.Clear();
        }
    }

    private static async Task ObserveCloseAsync(IZLinkSpotContext context, ILogger logger)
    {
        try
        {
            await context.CloseAsync().ConfigureAwait(false);
        }
        catch (Exception error)
        {
            logger.LogError(error, "Failed to close network sync Spot {SpotId} after a simulation error.", context.SpotId);
        }
    }

    private void ReceiveInput(TActor actor, NetworkSyncInputV1<TInput, TAction> message)
    {
        var actorId = actor.Context.ActorId;
        if (!_recipients.TryGetValue(actorId, out var recipient))
            return;

        var arrivedAt = _clock.GetTimestamp();
        recipient.RecordAcceptedSnapshots();
        var currentEpoch = _match.LatestTick.Epoch;
        var inputEpoch = unchecked((long)message.Epoch);
        if (recipient.Rewind.Admits(currentEpoch, message.MatchId, inputEpoch))
            BindRecipient(actor, recipient);
        var arrivalTick = _match.LatestTick.Tick;
        var wireActions = message.Actions!;
        var convertedActions = wireActions.Length == 0
            ? Array.Empty<SimulationAction<TAction>>()
            : new SimulationAction<TAction>[wireActions.Length];
        for (var i = 0; i < convertedActions.Length; i++)
        {
            var action = wireActions[i];
            NetworkSyncActionValidation? validation = null;
            if (action.View is { } view)
            {
                // 07 §2: take the RTT sample from the action's view.to_tick.
                recipient.Rewind.Observe(currentEpoch, message.MatchId, inputEpoch,
                    unchecked((long)view.ToTick), arrivedAt);
                var fraction = view.FractionQ16 / 65536d;
                validation = recipient.Rewind.Validate(_match.LatestTick.Epoch, arrivalTick,
                    unchecked((long)view.FromTick), unchecked((long)view.ToTick), fraction, arrivedAt,
                    _rewindFailurePolicy);
            }
            convertedActions[i] = new(action.Id, action.Payload, validation);
        }
        ReadOnlySpan<SimulationAction<TAction>> actions = convertedActions;

        // Session ingress admits the original payload by byte length. Typed Actor
        // dispatch no longer exposes those bytes, so the core sees an admitted size.
        const int admittedSize = 1;
        var result = _match.SubmitInput(message.MatchId, unchecked((long)message.Epoch), actorId,
            unchecked((long)message.TargetTick), admittedSize, message.Input, actions);
        // Use the same timestamp the core used to decide the arrival margin.
        recipient.Feedback = new(message.TargetTick, message.T1Us, _clock.Sample, result);
    }

    private void ReceivePing(TActor actor, NetworkSyncPingV1 message)
    {
        var receivedAt = _clock.GetTimestamp();
        if (message.MatchId == Context.SpotId
            && _recipients.TryGetValue(actor.Context.ActorId, out var recipient))
        {
            BindRecipient(actor, recipient);
            recipient.ReplyToPing(message, _match.LatestTick, TickUs, receivedAt, _clock);
        }
    }

    private void BindRecipient(TActor actor, SnapshotRecipient recipient, bool joined = false)
    {
        if (joined || recipient.NeedsBinding)
            recipient.Rebind(_boundSession(actor));
    }

    private void RunStep(TickContext tick, ReadOnlySpan<PlayerTickInput<TInput, TAction>> inputs)
    {
        var actionCount = 0;
        foreach (ref readonly var input in inputs)
            actionCount += input.Actions.Length;
        if (_playerBuffer.Length < inputs.Length)
            Array.Resize(ref _playerBuffer, inputs.Length);
        if (_actionBuffer.Length < actionCount)
            Array.Resize(ref _actionBuffer, actionCount);

        try
        {
            var next = 0;
            for (var i = 0; i < inputs.Length; i++)
            {
                ref readonly var input = ref inputs[i];
                var first = next;
                foreach (var action in input.Actions.Span)
                    _actionBuffer[next++] = new(action.Id, action.Payload, action.ViewValidation, _rewindHistory);
                _playerBuffer[i] = new(input.ActorId, input.Input, input.LastAppliedInputTick,
                    (NetworkSyncInputSource)(int)input.Source, _actionBuffer.AsMemory(first, next - first));
            }

            var step = new NetworkSyncStep<TInput, TAction>(tick.Epoch, tick.Tick, _deltaTime,
                _playerBuffer.AsSpan(0, inputs.Length));
            Step(in step);
            _rewindHistory?.Capture(tick.Tick);
            foreach (ref readonly var input in inputs)
                _recipients[input.ActorId].RecordAppliedInput(input.LastAppliedInputTick, input.UsedFallbackInput);
        }
        finally
        {
            Array.Clear(_playerBuffer, 0, inputs.Length);
            Array.Clear(_actionBuffer, 0, actionCount);
        }
    }

    private sealed class MatchClock(TimeProvider clock) : TimeProvider
    {
        public TimeProvider Source => clock;
        public long Sample { get; private set; }

        public override long TimestampFrequency => clock.TimestampFrequency;

        public long MonotonicTimestamp => clock.GetTimestamp();

        public override long GetTimestamp() => Sample = clock.GetTimestamp();
    }

    private sealed class Simulation(NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject> spot)
        : INetworkSyncSimulation<TInput, TAction>
    {
        public TInput GetMissingInput(string actorId) => spot.MissingInput(actorId);

        public void Step(TickContext tick, ReadOnlySpan<PlayerTickInput<TInput, TAction>> inputs) =>
            spot.RunStep(tick, inputs);
    }

    private sealed class TickHandler : IZLinkSpotTimerHandler<TSpot>
    {
        public ValueTask HandleAsync(TSpot spot, ZLinkTimerTick tick, CancellationToken cancellationToken)
        {
            spot.OnTimer();
            return ValueTask.CompletedTask;
        }
    }

    private ValueTask DecodeInput<TWireInput, TWireAction>(TActor actor,
        NetworkSyncInputV1<TWireInput, TWireAction> message,
        Func<NetworkSyncPayloadCodec, NetworkSyncInputV1<TWireInput, TWireAction>,
            NetworkSyncInputV1<TInput, TAction>> decode)
    {
        if (message.PayloadCodec != ObjectWire.InputContentType(_payloadCodec.WireContentType))
            return DropInput(actor, new InvalidDataException("The input payload codec does not match the match codec."));
        if (message.Actions is null)
            return DropInput(actor, new JsonException("Input actions must be a JSON array."));

        NetworkSyncInputV1<TInput, TAction> input;
        try
        {
            input = decode(_payloadCodec, message);
        }
        catch (Exception error) when (error is InvalidProtocolBufferException or MessagePackSerializationException or JsonException)
        {
            return DropInput(actor, error);
        }

        ReceiveInput(actor, input);
        return ValueTask.CompletedTask;
    }

    private ValueTask DropInput(TActor actor, Exception error)
    {
        var actorId = actor.Context.ActorId;
        if (_recipients.TryGetValue(actorId, out var recipient) &&
            recipient.ShouldReportInputRejection(_clock.MonotonicTimestamp, _clock.TimestampFrequency, out var rejected))
            _logger.LogWarning(error, "Network Sync input payload decode failed for Actor {ActorId} ({RejectedPackets} rejected).",
                actorId, rejected);
        return ValueTask.CompletedTask;
    }

    private sealed class InputHandler : IZLinkSpotActorSendHandler<TSpot, TActor, NetworkSyncInputV1<TInput, TAction>>
    {
        public ValueTask HandleAsync(TSpot spot, TActor actor, IZLinkMessageContext context,
            NetworkSyncInputV1<TInput, TAction> message, CancellationToken cancellationToken) =>
            spot.DecodeInput(actor, message, static (_, input) => input);
    }

    private sealed class BinaryInputHandler : IZLinkSpotActorSendHandler<TSpot, TActor, NetworkSyncInputV1<JsonElement, JsonElement>>
    {
        public ValueTask HandleAsync(TSpot spot, TActor actor, IZLinkMessageContext context,
            NetworkSyncInputV1<JsonElement, JsonElement> message, CancellationToken cancellationToken) =>
            spot.DecodeInput(actor, message, static (payloadCodec, encoded) =>
            {
                var codec = (NetworkSyncPayloadCodec.Binary)payloadCodec;
                var input = codec.Decode<TInput>(encoded.Input);
                var actions = Array.ConvertAll(encoded.Actions!,
                    action => new ActionV1<TAction>(action.Id, codec.Decode<TAction>(action.Payload), action.View));
                return new(encoded.MatchId, encoded.Epoch, encoded.TargetTick, encoded.T1Us,
                    input, actions);
            });
    }

    private sealed class PingHandler : IZLinkSpotActorSendHandler<TSpot, TActor, NetworkSyncPingV1>
    {
        public ValueTask HandleAsync(TSpot spot, TActor actor, IZLinkMessageContext context,
            NetworkSyncPingV1 message, CancellationToken cancellationToken)
        {
            spot.ReceivePing(actor, message);
            return ValueTask.CompletedTask;
        }
    }
}
