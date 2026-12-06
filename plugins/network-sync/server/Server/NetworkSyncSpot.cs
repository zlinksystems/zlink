using Microsoft.Extensions.Logging;
using System.Reflection;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Contracts.Timers;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

/// <summary>
/// Hosts one match in a user Spot. Register the concrete Spot with SpotWide execution and
/// relocation disabled. Relay client packets with <see cref="NetworkSyncSession.TryRelayAsync"/>.
/// </summary>
public abstract class NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>
    : IZLinkSpot<TActor>, INetworkSyncGame<TInput, TAction, TState>
    where TSpot : NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>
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
    private readonly Dictionary<string, SnapshotRecipient<TState>> _recipients = new(StringComparer.Ordinal);
    private NetworkSyncMatch<TInput, TAction> _match = null!;
    private INetworkSyncRewindHistory? _rewindHistory;
    private ISnapshotDelta<TState>? _delta;
    private bool _perRecipientState;
    private NetworkSyncPlayerInput<TInput, TAction>[] _playerBuffer = [];
    private NetworkSyncAction<TAction>[] _actionBuffer = [];
#pragma warning disable CS0618 // The legacy builder is passed to the obsolete ConfigureMatch.
    private NetworkSyncMatchBuilder? _legacyBuilder;
#pragma warning restore CS0618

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
#pragma warning disable CS0618
        ConfigureMatch(_legacyBuilder!);
#pragma warning restore CS0618
    }

    protected virtual ValueTask OnInitializeAsync(CancellationToken ct) =>
#pragma warning disable CS0618
        OnMatchInitializeAsync(ct);
#pragma warning restore CS0618

    /// <summary>Accepts or rejects a join request. A game overrides this.</summary>
    protected virtual ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken ct) =>
#pragma warning disable CS0618
        AdmitPlayerAsync(actorId, request, ct);
#pragma warning restore CS0618

    protected virtual ValueTask OnJoinedActorAsync(TActor actor, CancellationToken ct) =>
#pragma warning disable CS0618
        OnPlayerJoinedAsync(actor, ct);
#pragma warning restore CS0618

    protected virtual ValueTask OnLeaveActorAsync(TActor actor, CancellationToken ct) =>
#pragma warning disable CS0618
        OnPlayerLeftAsync(actor, ct);
#pragma warning restore CS0618

    /// <summary>
    /// Called when the Framework reports that the player's connection closed. The plugin keeps no timer: the
    /// game decides when to pause or remove the player. If a new connection binds first, the old disconnect is
    /// not reported (session-actor binding section 7).
    /// </summary>
    protected virtual ValueTask OnDisconnectActorAsync(TActor actor, CancellationToken ct) =>
#pragma warning disable CS0618
        OnPlayerDisconnectedAsync(actor, ct);
#pragma warning restore CS0618

    protected virtual ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct) =>
#pragma warning disable CS0618
        OnMatchClosingAsync(context, ct);
#pragma warning restore CS0618

    [Obsolete("Override Configure() and Options. Removed in the next release.")]
    protected virtual void ConfigureMatch(NetworkSyncMatchBuilder match) { }

    [Obsolete("Override OnInitializeAsync. Removed in the next release.")]
    protected virtual ValueTask OnMatchInitializeAsync(CancellationToken ct) => ValueTask.CompletedTask;

    [Obsolete("Override OnActorJoinAsync. Removed in the next release.")]
    protected virtual ValueTask<ZLinkSpotActorJoinResult> AdmitPlayerAsync(
        string actorId, ZLinkMessage request, CancellationToken ct) =>
        throw new InvalidOperationException($"{GetType().Name} must override OnActorJoinAsync.");

    [Obsolete("Override OnJoinedActorAsync. Removed in the next release.")]
    protected virtual ValueTask OnPlayerJoinedAsync(TActor actor, CancellationToken ct) => ValueTask.CompletedTask;

    [Obsolete("Override OnLeaveActorAsync. Removed in the next release.")]
    protected virtual ValueTask OnPlayerLeftAsync(TActor actor, CancellationToken ct) => ValueTask.CompletedTask;

    [Obsolete("Override OnDisconnectActorAsync. Removed in the next release.")]
    protected virtual ValueTask OnPlayerDisconnectedAsync(TActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    [Obsolete("Override OnClosingAsync. Removed in the next release.")]
    protected virtual ValueTask OnMatchClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct) =>
        ValueTask.CompletedTask;

    [Obsolete("Override MissingInput. Removed in the next release.")]
    protected virtual TInput GetMissingInput(string actorId) => default!;

    public abstract void Step(in NetworkSyncStep<TInput, TAction> step);

    /// <summary>
    /// Returns the full state. A Spot that implements <see cref="INetworkSyncInterest{TState}"/> does not need
    /// it; any other Spot must override it or configuration fails.
    /// </summary>
    public virtual TState Capture() =>
        throw new InvalidOperationException("Capture() or INetworkSyncInterest is required.");

    public virtual TInput MissingInput(string actorId) =>
#pragma warning disable CS0618
        GetMissingInput(actorId);
#pragma warning restore CS0618

    void IZLinkSpot.Configure()
    {
        Context.Handlers.AddActorPacket<InputHandler, TActor>(NetworkSyncSession.InputPacket);
        Context.Handlers.AddActorPacket<PingHandler, TActor>(NetworkSyncSession.PingPacket);

        var options = Options ?? throw new ArgumentNullException(nameof(Options));
        options.Validate(_clock.TimestampFrequency);
        ConfigureCapture();
#pragma warning disable CS0618
        var match = new NetworkSyncMatchBuilder(_clock.TimestampFrequency, options);
        _legacyBuilder = match;
        Configure();
        _legacyBuilder = null;
        _settings = match.BuildSettings();
        _settings.Validate(_clock.TimestampFrequency);
        _maxInterpolationDelay = match.BuildMaxInterpolationDelay();
        _rewindFailurePolicy = match.BuildRewindFailurePolicy();
        match.InitializeRewindHistory(_settings.TickRate, _maxInterpolationDelay);
        var legacyHistory = match.BuildRewindHistory() as INetworkSyncRewindHistory;
#pragma warning restore CS0618
        var rewindable = CreateRewindHistory();
        if (legacyHistory is not null && rewindable is not null)
            throw new InvalidOperationException(
                "A Spot cannot use both INetworkSyncRewindable and the legacy RewindHistory builder.");
        rewindable?.Initialize(RewindValidator.HistoryCapacity(_settings.TickRate, _maxInterpolationDelay));
        _rewindHistory = legacyHistory ?? rewindable; // the legacy builder initialized its own history above
        _deltaTime = TimeSpan.FromTicks(TimeSpan.TicksPerSecond / _settings.TickRate);
        _snapshotUs = (1_000_000UL + (ulong)_settings.SnapshotRate - 1) / (ulong)_settings.SnapshotRate;
        _delta = CreateDelta();
    }

    private void ConfigureCapture()
    {
        _perRecipientState = this is INetworkSyncInterest<TState>;
        if (_perRecipientState)
            return;
        var capture = GetType().GetMethod(nameof(Capture), Type.EmptyTypes)!;
        if (capture.GetBaseDefinition().DeclaringType == capture.DeclaringType)
            throw new InvalidOperationException("Capture() or INetworkSyncInterest is required.");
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
        return (INetworkSyncRewindHistory)typeof(NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>)
            .GetMethod(nameof(NewRewindHistory), BindingFlags.NonPublic | BindingFlags.Instance)!
            .MakeGenericMethod(arguments[0]).Invoke(this, null)!;
    }

    private INetworkSyncRewindHistory NewRewindHistory<TRewind>() =>
        new NetworkSyncRewindHistory<TRewind>(((INetworkSyncRewindable<TRewind>)this).CaptureRewind);

    private ISnapshotDelta<TState>? CreateDelta()
    {
        if (SingleInterfaceArgument(typeof(INetworkSyncDeltaEncoder<,>),
                arguments => arguments[0] == typeof(TState), out var arguments) is null)
            return null;
        return (ISnapshotDelta<TState>)typeof(NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>)
            .GetMethod(nameof(NewDelta), BindingFlags.NonPublic | BindingFlags.Instance)!
            .MakeGenericMethod(arguments[1]).Invoke(this, null)!;
    }

    private ISnapshotDelta<TState> NewDelta<TDelta>() =>
        new SnapshotDelta<TState, TDelta>((INetworkSyncDeltaEncoder<TState, TDelta>)this);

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
                _snapshotUs, _delta, RewindValidator.HistoryCapacity(_settings.TickRate, _maxInterpolationDelay)));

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
        TActor actor, CancellationToken cancellationToken) =>
        OnDisconnectActorAsync(actor, cancellationToken);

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
            var result = _match.Wakeup();
            if (result.SkippedTicks != 0)
                _rewindHistory?.ResetEpoch();
            if (result.SnapshotDue && _recipients.Count != 0)
            {
                var shared = _perRecipientState ? default! : Capture();
                foreach (var (actorId, recipient) in _recipients)
                {
                    if (result.SkippedTicks != 0)
                        recipient.ResetEpoch(result.LatestTick.Epoch);
                    var state = _perRecipientState ? ((INetworkSyncInterest<TState>)this).CaptureFor(actorId) : shared;
                    recipient.Replace(result.LatestTick, state, _match.GetLastActionId(actorId));
                }
            }
        }
        catch
        {
            // The Framework completes self-close after the timer turn returns.
            _ = ObserveCloseAsync(Context, _logger);
            throw;
        }

        foreach (var recipient in _recipients.Values)
            recipient.Flush(Context.SpotId, TickUs, _clock);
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
        recipient.Acknowledge(unchecked((long)message.Epoch), message.LastSnapshotTick);
        var arrivalTick = _match.LatestTick.Tick;
        recipient.Rewind.ObserveInput(message, _match.LatestTick.Epoch, arrivedAt);
        var convertedActions = message.Actions.Length == 0
            ? Array.Empty<SimulationAction<TAction>>()
            : new SimulationAction<TAction>[message.Actions.Length];
        for (var i = 0; i < convertedActions.Length; i++)
        {
            var action = message.Actions[i];
            NetworkSyncActionValidation? validation = null;
            if (action.View is { } view)
            {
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
            recipient.ReplyToPing(message, _match.LatestTick, TickUs, receivedAt, _clock);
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
        public long Sample { get; private set; }

        public override long TimestampFrequency => clock.TimestampFrequency;

        public override long GetTimestamp() => Sample = clock.GetTimestamp();
    }

    private sealed class Simulation(NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState> spot)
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

    private sealed class InputHandler : IZLinkSpotActorSendHandler<TSpot, TActor, NetworkSyncInputV1<TInput, TAction>>
    {
        public ValueTask HandleAsync(TSpot spot, TActor actor, IZLinkMessageContext context,
            NetworkSyncInputV1<TInput, TAction> message, CancellationToken cancellationToken)
        {
            spot.ReceiveInput(actor, message);
            return ValueTask.CompletedTask;
        }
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
