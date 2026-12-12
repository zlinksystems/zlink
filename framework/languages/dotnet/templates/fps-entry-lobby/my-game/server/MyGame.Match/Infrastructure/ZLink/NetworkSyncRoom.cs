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
    : NetworkSyncSpot<NetworkSyncRoom, PlayerActor, Vec3, Vec3, RoomSyncObject>,
        INetworkSyncRewindable<ImmutableArray<(string Id, Vec3 Position)>>
{
    private const int TickRate = 30;
    private readonly RoomState state;
    private long elapsedTicks;

    public NetworkSyncRoom(
        IZLinkSpotContext context, ILogger<NetworkSyncRoom> logger
    ) : base(context, logger)
    {
        state = new(() => elapsedTicks * 1000.0 / TickRate);
    }

    protected override NetworkSyncOptions Options => new() { TickRate = TickRate };

    public ImmutableArray<(string Id, Vec3 Position)> CaptureRewind()
    {
        // Each tick allocates this compact immutable value so retained history cannot observe later mutations.
        var positions = ImmutableArray.CreateBuilder<(string Id, Vec3 Position)>(state.Players.Count);
        foreach (var player in state.Players)
            positions.Add((player.PlayerId, player.Position));
        return positions.MoveToImmutable();
    }

    protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId, ZLinkMessage request, CancellationToken ct
    ) => ValueTask.FromResult(
        state.Admit(actorId, Context.SpotId, request.Decode<RoomAdmission>())
            ? ZLinkSpotActorJoinResult.Accept()
            : ZLinkSpotActorJoinResult.Reject()
    );

    protected override ValueTask OnJoinedActorAsync(PlayerActor actor, CancellationToken ct) =>
        actor.Context.BoundSession.Send(new MatchFound(Context.SpotId)).Async();

    public override void Step(in NetworkSyncStep<Vec3, Vec3> step)
    {
        elapsedTicks++;
        if (state.Phase != MatchPhase.Playing)
            return;

        foreach (ref readonly var input in step.Players)
        {
            var player = state.Player(input.ActorId);
            if (input.Input.Y == 0 && input.Input.TryNormalize(out var direction))
            {
                // Limit each held input to one tick of movement, allowing for rounding.
                state.Move(input.ActorId, new MoveRequest(direction * 0.25, player.Sequence + 1));
            }
            foreach (ref readonly var shot in input.Actions)
            {
                if (shot.Validation is { Status: NetworkSyncActionValidationStatus.Rejected })
                    continue;
                Func<Combatant, Vec3>? targetPosition = null;
                if (shot.TryGetRewound<ImmutableArray<(string Id, Vec3 Position)>>(out var frame))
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

    public override void CaptureObjects(NetworkSyncObjectWriter<RoomSyncObject> writer)
    {
        writer.Put(new(GameNames.RoomObjectId), new(Room: new(state.Phase, state.Winner)));
        // RoomState keeps admission order and never reuses an occupied slot within a match.
        for (var slot = 0; slot < state.Players.Count; slot++)
        {
            var player = state.Players[slot];
            writer.Put(new(GameNames.RoomObjectId + 1 + (uint)slot), new(Player: new(player.PlayerId, player.Position, player.Hp, player.Sequence)));
        }
    }
}
#endif
