using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server;

/// <summary>The time and per-player inputs of one tick. Valid only inside <c>Step</c>.</summary>
public readonly ref struct NetworkSyncStep<TInput, TAction>
{
    internal NetworkSyncStep(long epoch, long tick, TimeSpan deltaTime,
        ReadOnlySpan<NetworkSyncPlayerInput<TInput, TAction>> players)
    {
        Epoch = epoch;
        Tick = tick;
        DeltaTime = deltaTime;
        Players = players;
    }

    public long Epoch { get; }
    public long Tick { get; }

    /// <summary>One tick length, <c>1 / TickRate</c> seconds truncated to the 100 ns resolution of <see cref="TimeSpan"/>.</summary>
    public TimeSpan DeltaTime { get; }

    /// <summary>The player inputs for this tick. The span is valid only during the <c>Step</c> callback.</summary>
    public ReadOnlySpan<NetworkSyncPlayerInput<TInput, TAction>> Players { get; }
}

/// <summary>Where a player's input for the tick came from.</summary>
public enum NetworkSyncInputSource
{
    Received,
    Held,
    Missing
}

public readonly struct NetworkSyncPlayerInput<TInput, TAction>
{
    private readonly ReadOnlyMemory<NetworkSyncAction<TAction>> _actions;

    internal NetworkSyncPlayerInput(string actorId, TInput input, long? lastAppliedInputTick,
        NetworkSyncInputSource source, ReadOnlyMemory<NetworkSyncAction<TAction>> actions)
    {
        ActorId = actorId;
        Input = input;
        LastAppliedInputTick = lastAppliedInputTick;
        Source = source;
        _actions = actions;
    }

    public string ActorId { get; }
    public TInput Input { get; }
    public long? LastAppliedInputTick { get; }
    public NetworkSyncInputSource Source { get; }
    /// <summary>
    /// This player's actions for the tick. The memory is a buffer the server reuses on the next tick: read it
    /// inside <c>Step</c> only and copy what must outlive the call (11 spec section 4.1).
    /// </summary>
    public ReadOnlySpan<NetworkSyncAction<TAction>> Actions => _actions.Span;
}

/// <summary>An action accepted into a tick and its optional view-time validation.</summary>
public readonly struct NetworkSyncAction<TAction>
{
    private readonly INetworkSyncRewindHistory? _history;

    internal NetworkSyncAction(ulong id, TAction payload, NetworkSyncActionValidation? validation,
        INetworkSyncRewindHistory? history)
    {
        Id = id;
        Payload = payload;
        Validation = validation;
        _history = history;
    }

    public ulong Id { get; }
    public TAction Payload { get; }

    /// <summary><c>null</c> when the action carried no view time.</summary>
    public NetworkSyncActionValidation? Validation { get; }

    /// <summary>
    /// True only when the validation is Accepted or Clamped and both recorded ticks remain.
    /// Throws <see cref="InvalidOperationException"/> on invocation when this Spot has rewind history and
    /// <typeparamref name="TRewind"/> differs from its configured rewind type.
    /// </summary>
    public bool TryGetRewound<TRewind>(out NetworkSyncRewindFrame<TRewind> frame)
    {
        if (_history is { } history)
            return history.TryGetFrame(Validation, out frame);
        frame = default;
        return false;
    }
}
