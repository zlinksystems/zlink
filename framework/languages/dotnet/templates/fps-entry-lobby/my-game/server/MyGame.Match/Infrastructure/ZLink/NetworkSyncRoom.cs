#if NETWORK_SYNC
using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using MyGame.Match.Domain;
using MyGame.Shared;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.NetworkSync.Server;
using Zlink.NetworkSync.Simulation;

namespace MyGame.Match;

public sealed class NetworkSyncRoom
    : NetworkSyncSpot<NetworkSyncRoom, PlayerActor, Vec3, Vec3, RoomView>
{
    private const int TickRate = 30;
    private readonly RoomState state;
    private readonly string nodeId;
    private NetworkSyncRewindHistory<ImmutableArray<(string Id, Vec3 Position)>> history = null!;
    private long elapsedTicks;

    public NetworkSyncRoom(
        IZLinkSpotContext context, NodeSettings settings, ILogger<NetworkSyncRoom> logger
    ) : base(context, logger)
    {
        nodeId = settings.Id;
        state = new(() => elapsedTicks * 1000.0 / TickRate);
    }

    protected override void ConfigureMatch(NetworkSyncMatchBuilder match)
    {
        match.TickRate(TickRate).WakeupBudget(TimeSpan.FromSeconds(0.5 / TickRate));
        history = match.RewindHistory(CapturePositions);
    }

    private ImmutableArray<(string Id, Vec3 Position)> CapturePositions()
    {
        // Each tick allocates this compact immutable value so retained history cannot observe later mutations.
        var positions = ImmutableArray.CreateBuilder<(string Id, Vec3 Position)>(state.Players.Count);
        foreach (var player in state.Players)
            positions.Add((player.PlayerId, player.Position));
        return positions.MoveToImmutable();
    }

    protected override ValueTask<ZLinkSpotActorJoinResult> AdmitPlayerAsync(
        string actorId, ZLinkMessage request, CancellationToken ct
    ) => ValueTask.FromResult(
        state.Admit(actorId, Context.SpotId, request.Decode<RoomAdmission>())
            ? ZLinkSpotActorJoinResult.Accept()
            : ZLinkSpotActorJoinResult.Reject()
    );

    protected override ValueTask OnPlayerJoinedAsync(PlayerActor actor, CancellationToken ct) =>
        actor.Context.BoundSession.Send(new MatchFound(Context.SpotId)).Async();

    protected override Vec3 GetMissingInput(string actorId) => default;

    protected override void Step(long epoch, long tick, NetworkSyncInputs<Vec3, Vec3> inputs)
    {
        elapsedTicks++;
        if (state.Phase != MatchPhase.Playing)
            return;

        for (var index = 0; index < inputs.Count; index++)
        {
            var input = inputs[index];
            var player = state.Player(input.ActorId);
            if (input.Input.Y == 0 && input.Input.TryNormalize(out var direction))
            {
                // Limit each held input to one tick of movement, allowing for rounding.
                state.Move(input.ActorId, new MoveRequest(direction * 0.25, player.Sequence + 1));
            }
            for (var action = 0; action < input.ActionCount; action++)
            {
                var shot = input.GetAction(action);
                if (shot.ViewValidation is { Status: NetworkSyncActionValidationStatus.Rejected })
                    continue;
                Func<Combatant, Vec3>? targetPosition = null;
                if (history.TryGet(shot.ViewValidation, out var frame))
                    targetPosition = candidate => RewindPosition(frame, candidate);
                state.Shoot(
                    input.ActorId,
                    new ShootRequest(shot.Payload, player.Sequence + 1),
                    targetPosition
                );
            }
        }
    }

    private static Vec3 RewindPosition(
        NetworkSyncRewindFrame<ImmutableArray<(string Id, Vec3 Position)>> frame,
        Combatant candidate
    )
    {
        if (
            !TryGetPosition(frame.From, candidate.PlayerId, out var from)
            || !TryGetPosition(frame.To, candidate.PlayerId, out var to)
        )
            return candidate.Position;
        return InterpolatePosition(from, to, frame.Fraction);
    }

    private static Vec3 InterpolatePosition(Vec3 from, Vec3 to, double fraction) =>
        from + (to - from) * fraction;

    private static bool TryGetPosition(
        ImmutableArray<(string Id, Vec3 Position)> positions,
        string playerId,
        out Vec3 position
    )
    {
        foreach (var entry in positions)
        {
            if (entry.Id == playerId)
            {
                position = entry.Position;
                return true;
            }
        }
        position = default;
        return false;
    }

    protected override RoomView CaptureSnapshot() => state.View(Context.SpotId, nodeId);
}
#endif
