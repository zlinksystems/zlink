using System.Runtime.InteropServices;

namespace Zlink.NetworkSync.Simulation;

internal sealed class MatchInputBuffer<TInput, TAction>(
    string matchId,
    MatchTimeline timeline,
    SimulationSettings settings)
{
    private readonly Dictionary<string, Player> _players = new(StringComparer.Ordinal);
    // Action IDs increase per Actor within an epoch (the action stream delivers one Actor's batches in order),
    // so the last accepted ID is the whole duplicate history.
    private readonly Dictionary<string, ulong> _lastActionIds = new(StringComparer.Ordinal);
    private readonly List<PlayerTickInput<TInput, TAction>> _tickInputs = [];
    private readonly int _futureTicks = settings.MaxFutureTicks ?? settings.TickRate;

    public bool AddPlayer(string actorId)
    {
        ArgumentException.ThrowIfNullOrEmpty(actorId);
        return _players.TryAdd(actorId, new());
    }

    public ulong? GetLastActionId(string actorId) =>
        _lastActionIds.TryGetValue(actorId, out var last) ? last : null;

    // A rejoining Actor starts a new action sequence; its earlier actions were already applied or dropped.
    public bool RemovePlayer(string actorId)
    {
        if (!_players.Remove(actorId))
            return false;
        _lastActionIds.Remove(actorId);
        return true;
    }

    public InputFeedback SubmitInput(
        string inputMatchId, long epoch, string actorId, long targetTick, long receivedAt, int encodedBytes, TInput input)
    {
        var result = CheckSubmission(inputMatchId, epoch, actorId, targetTick, receivedAt, encodedBytes,
            isActionBatch: false, out var player);
        if (result.Disposition != InputDisposition.Accepted)
            return result;

        player!.Pending.TryGetValue(targetTick, out var pending);
        if (pending.HasInput)
            return result with { Disposition = InputDisposition.DuplicateTick };

        player.Pending[targetTick] = pending with { Input = input, HasInput = true };
        return result;
    }

    public InputFeedback SubmitActions(
        string inputMatchId, long epoch, string actorId, long targetTick, long receivedAt, int encodedBytes,
        ReadOnlySpan<SimulationAction<TAction>> actions)
    {
        var result = CheckSubmission(inputMatchId, epoch, actorId, targetTick, receivedAt, encodedBytes,
            isActionBatch: true, out var player);
        if (result.Disposition == InputDisposition.Late)
        {
            switch (settings.LateActionPolicy)
            {
                case NetworkSyncLateActionPolicy.Drop:
                    var hasAcceptedAction = _lastActionIds.TryGetValue(actorId, out var lastActionId);
                    long dropped = 0;
                    foreach (var action in actions)
                    {
                        if (!hasAcceptedAction || action.Id > lastActionId)
                            dropped++;
                    }
                    if (dropped != 0)
                        NetworkSyncMetrics.RecordLateDroppedActions(dropped);
                    return result;

                case NetworkSyncLateActionPolicy.NextTick:
                    targetTick = timeline.LatestTick.Tick + 1;
                    break;

                default:
                    return result;
            }
        }
        else if (result.Disposition != InputDisposition.Accepted)
        {
            return result;
        }

        var accepted = AcceptActions(actorId, actions);
        if (accepted.Length == 0)
            return result with { Disposition = InputDisposition.DuplicateAction };

        player!.Pending.TryGetValue(targetTick, out var pending);
        player.Pending[targetTick] = pending with { Actions = MergeActions(pending.Actions ?? [], accepted) };
        return result;
    }

    private InputFeedback CheckSubmission(
        string inputMatchId, long epoch, string actorId, long targetTick, long receivedAt, int encodedBytes,
        bool isActionBatch, out Player? player)
    {
        player = null;
        if (!string.Equals(matchId, inputMatchId, StringComparison.Ordinal))
            return new(InputDisposition.WrongMatch);
        if (epoch != timeline.LatestTick.Epoch)
            return new(InputDisposition.WrongEpoch);
        if (!_players.TryGetValue(actorId, out player))
            return new(InputDisposition.UnknownActor);
        if (encodedBytes <= 0 || encodedBytes > settings.MaxInputBytes)
            return new(InputDisposition.InvalidSize);
        if (targetTick <= 0)
            return new(InputDisposition.InvalidTick);
        if (!RecordArrival(isActionBatch ? player.ActionArrivals : player.InputArrivals, receivedAt,
                timeline.TimestampFrequency, settings.MaxInputsPerSecond))
            return new(InputDisposition.RateLimited);

        var clockMargin = timeline.ClockTicksUntil(targetTick, receivedAt);
        if (clockMargin <= 0)
            return new(InputDisposition.Late, timeline.Duration(clockMargin));
        // Bound retained input even when the logical clock advances without a wakeup.
        if (targetTick - timeline.LatestTick.Tick > _futureTicks)
            return new(InputDisposition.TooFarAhead);

        return new(InputDisposition.Accepted, timeline.Duration(clockMargin));
    }

    private static SimulationAction<TAction>[] MergeActions(
        SimulationAction<TAction>[] existing,
        SimulationAction<TAction>[] incoming)
    {
        if (existing.Length == 0)
            return incoming;
        if (incoming.Length == 0)
            return existing;

        var merged = new SimulationAction<TAction>[existing.Length + incoming.Length];
        var existingIndex = 0;
        var incomingIndex = 0;
        var mergedIndex = 0;
        while (existingIndex < existing.Length && incomingIndex < incoming.Length)
        {
            if (existing[existingIndex].Id < incoming[incomingIndex].Id)
                merged[mergedIndex++] = existing[existingIndex++];
            else
                merged[mergedIndex++] = incoming[incomingIndex++];
        }

        existing.AsSpan(existingIndex).CopyTo(merged.AsSpan(mergedIndex));
        mergedIndex += existing.Length - existingIndex;
        incoming.AsSpan(incomingIndex).CopyTo(merged.AsSpan(mergedIndex));
        return merged;
    }

    private SimulationAction<TAction>[] AcceptActions(
        string actorId, ReadOnlySpan<SimulationAction<TAction>> actions)
    {
        if (actions.IsEmpty)
            return [];

        var hasAcceptedAction = _lastActionIds.TryGetValue(actorId, out var last);
        ulong? latestNewAction = null;
        var accepted = new SimulationAction<TAction>[actions.Length];
        var acceptedCount = 0;
        foreach (var action in actions)
        {
            if (hasAcceptedAction && action.Id <= last)
                continue;
            if (latestNewAction is { } previous && action.Id <= previous)
            {
                if (ContainsActionId(accepted.AsSpan(0, acceptedCount), action.Id))
                    continue;
                return [];
            }
            accepted[acceptedCount++] = action;
            latestNewAction = action.Id;
        }

        if (acceptedCount == 0)
            return [];

        Array.Resize(ref accepted, acceptedCount);
        _lastActionIds[actorId] = latestNewAction!.Value;
        return accepted;
    }

    private static bool ContainsActionId(ReadOnlySpan<SimulationAction<TAction>> actions, ulong id)
    {
        foreach (var action in actions)
        {
            if (action.Id == id)
                return true;
        }
        return false;
    }

    public void Step(TickContext tick, INetworkSyncSimulation<TInput, TAction> simulation)
    {
        try
        {
            foreach (var (actorId, player) in _players)
            {
                var hasPending = player.Pending.TryGetValue(tick.Tick, out var pending);
                if (hasPending && pending.HasInput)
                {
                    _tickInputs.Add(new(actorId, pending.Input, pending.Actions, tick.Tick, TickInputSource.Received));
                    continue;
                }

                var held = player.LastAppliedTick is { } applied && tick.Tick - applied <= settings.MaxHeldTicks;
                var input = held ? player.LastInput : simulation.GetMissingInput(actorId);
                _tickInputs.Add(new(actorId, input, hasPending ? pending.Actions : default,
                    player.LastAppliedTick, held ? TickInputSource.Held : TickInputSource.Missing));
            }

            simulation.Step(tick, CollectionsMarshal.AsSpan(_tickInputs));

            foreach (var input in _tickInputs)
            {
                var player = _players[input.ActorId];
                player.Pending.Remove(tick.Tick);
                if (input.UsedFallbackInput)
                    continue;
                player.LastInput = input.Input;
                player.LastAppliedTick = tick.Tick;
            }
        }
        finally
        {
            _tickInputs.Clear();
        }
    }

    public void ResetEpoch()
    {
        _lastActionIds.Clear();
        foreach (var player in _players.Values)
        {
            player.Pending.Clear();
            player.LastInput = default!;
            player.LastAppliedTick = null;
        }
    }

    private readonly record struct PendingInput(TInput Input, SimulationAction<TAction>[]? Actions, bool HasInput);

    private static bool RecordArrival(Queue<long> arrivals, long timestamp, long window, int limit)
    {
        while (arrivals.TryPeek(out var oldest) && unchecked(timestamp - oldest) >= window)
            arrivals.Dequeue();

        if (arrivals.Count >= limit)
            return false;

        arrivals.Enqueue(timestamp);
        return true;
    }

    private sealed class Player
    {
        public Queue<long> InputArrivals { get; } = new();
        public Queue<long> ActionArrivals { get; } = new();
        public Dictionary<long, PendingInput> Pending { get; } = [];
        public TInput LastInput { get; set; } = default!;
        public long? LastAppliedTick { get; set; }
    }
}
