using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.Runtime.Actors;

internal sealed partial class ZLinkActorSessionManager
{
    public async ValueTask<ZLinkSpotActivation?> JoinActorToSpotAsync(
        ZLinkSpotActivation activation,
        IZLinkActor actor,
        CancellationToken cancellationToken = default
    )
    {
        var state = _actorSessions.GetOrCreate(
            ZLinkActorId.FromBoundary(actor.Context.ActorId, nameof(actor))
        );
        BindActorContext(actor, state);

        var previousActivation = await state
            .ExecuteLockedAsync(() => state.Activation, cancellationToken)
            .ConfigureAwait(false);

        if (ReferenceEquals(previousActivation, activation))
            return previousActivation;

        await state
            .ExecuteLockedAsync(() => state.JoinSpot(activation), cancellationToken)
            .ConfigureAwait(false);
        return previousActivation;
    }

    public async ValueTask<ZLinkSpotActivation?> CommitActorToSpotAsync(
        ZLinkSpotActivation activation,
        IZLinkActor actor,
        Func<CancellationToken, ValueTask> commitAuthority,
        Action publishTargetMembership,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(commitAuthority);
        ArgumentNullException.ThrowIfNull(publishTargetMembership);
        var state = _actorSessions.GetOrCreate(
            ZLinkActorId.FromBoundary(actor.Context.ActorId, nameof(actor))
        );
        BindActorContext(actor, state);

        return await state
            .CommitSpotMembershipAsync(
                activation,
                commitAuthority,
                publishTargetMembership,
                cancellationToken
            )
            .ConfigureAwait(false);
    }
}
