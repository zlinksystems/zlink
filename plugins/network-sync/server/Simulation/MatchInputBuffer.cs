using System.Runtime.InteropServices;

namespace Zlink.NetworkSync.Simulation;

internal sealed class MatchInputBuffer<TInput, TAction>(
    string matchId,
    MatchTimeline timeline,
    SimulationSettings settings)
{
    private readonly Dictionary<string, Player> _players = new(StringComparer.Ordinal);
    // Action IDs increase per Actor within an epoch (STREAM delivers one Actor's inputs in order),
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

    public InputFeedback Submit(
        string inputMatchId,
        long epoch,
        string actorId,
        long targetTick,
        long receivedAt,
        int encodedBytes,
        TInput input,
        ReadOnlySpan<SimulationAction<TAction>> actions)
    {
        if (!string.Equals(matchId, inputMatchId, StringComparison.Ordinal))
            return new(InputDisposition.WrongMatch);
        if (epoch != timeline.LatestTick.Epoch)
            return new(InputDisposition.WrongEpoch);
        if (!_players.TryGetValue(actorId, out var player))
            return new(InputDisposition.UnknownActor);
        if (encodedBytes <= 0 || encodedBytes > settings.MaxInputBytes)
            return new(InputDisposition.InvalidSize);
        if (targetTick <= 0)
            return new(InputDisposition.InvalidTick);
        if (!player.RecordArrival(receivedAt, timeline.TimestampFrequency, settings.MaxInputsPerSecond))
            return new(InputDisposition.RateLimited);

        var clockMargin = timeline.ClockTicksUntil(targetTick, receivedAt);
        if (clockMargin <= 0)
        {
            if (settings.LateActionPolicy == NetworkSyncLateActionPolicy.NextTick && !actions.IsEmpty)
            {
                if (!AcceptActions(actorId, actions, out var acceptedActions))
                    return new(InputDisposition.DuplicateAction, timeline.Duration(clockMargin));
                if (acceptedActions.Length == 0)
                    return new(InputDisposition.DuplicateAction, timeline.Duration(clockMargin));

                var nextTick = timeline.LatestTick.Tick + 1;
                if (player.Pending.TryGetValue(nextTick, out var nextPending))
                {
                    player.Pending[nextTick] = nextPending with
                    {
                        Actions = MergeActions(nextPending.Actions, acceptedActions)
                    };
                }
                else
                {
                    player.Pending.Add(nextTick, new(default!, acceptedActions, false));
                }
            }
            else if (settings.LateActionPolicy == NetworkSyncLateActionPolicy.Drop && !actions.IsEmpty)
            {
                var hasAcceptedAction = _lastActionIds.TryGetValue(actorId, out var lastActionId);
                long dropped = 0;
                foreach (var action in actions)
                {
                    if (!hasAcceptedAction || action.Id > lastActionId)
                        dropped++;
                }
                if (dropped != 0)
                    NetworkSyncMetrics.RecordLateDroppedActions(dropped);
            }
            return new(InputDisposition.Late, timeline.Duration(clockMargin));
        }
        // Bound retained input even when the logical clock advances without a wakeup.
        if (targetTick - timeline.LatestTick.Tick > _futureTicks)
            return new(InputDisposition.TooFarAhead);

        var margin = timeline.Duration(clockMargin);
        if (player.Pending.TryGetValue(targetTick, out var pending))
        {
            if (pending.HasInput)
                return new(InputDisposition.DuplicateTick, margin);
            if (!AcceptActions(actorId, actions, out var acceptedActions))
                return new(InputDisposition.DuplicateAction, margin);

            player.Pending[targetTick] = pending with
            {
                Input = input,
                Actions = MergeActions(pending.Actions, acceptedActions),
                HasInput = true
            };
            return new(InputDisposition.Accepted, margin);
        }

        if (!AcceptActions(actorId, actions, out var newActions))
            return new(InputDisposition.DuplicateAction, margin);

        player.Pending.Add(targetTick, new(input, newActions, true));
        return new(InputDisposition.Accepted, margin);
    }

    private static SimulationAction<TAction>[] MergeActions(
        SimulationAction<TAction>[] existing,
        ReadOnlySpan<SimulationAction<TAction>> incoming)
    {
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
        incoming[incomingIndex..].CopyTo(merged.AsSpan(mergedIndex));
        return merged;
    }

    private bool AcceptActions(
        string actorId,
        ReadOnlySpan<SimulationAction<TAction>> actions,
        out SimulationAction<TAction>[] acceptedActions)
    {
        if (actions.IsEmpty)
        {
            acceptedActions = [];
            return true;
        }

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
                acceptedActions = [];
                return false;
            }
            accepted[acceptedCount++] = action;
            latestNewAction = action.Id;
        }

        if (acceptedCount == 0)
        {
            acceptedActions = [];
        }
        else
        {
            Array.Resize(ref accepted, acceptedCount);
            acceptedActions = accepted;
            _lastActionIds[actorId] = latestNewAction!.Value;
        }
        return true;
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

    private readonly record struct PendingInput(TInput Input, SimulationAction<TAction>[] Actions, bool HasInput);

    private sealed class Player
    {
        private readonly Queue<long> _arrivals = new();

        public Dictionary<long, PendingInput> Pending { get; } = [];
        public TInput LastInput { get; set; } = default!;
        public long? LastAppliedTick { get; set; }

        public bool RecordArrival(long timestamp, long window, int limit)
        {
            while (_arrivals.TryPeek(out var oldest) && unchecked(timestamp - oldest) >= window)
                _arrivals.Dequeue();

            if (_arrivals.Count >= limit)
                return false;

            _arrivals.Enqueue(timestamp);
            return true;
        }
    }
}
