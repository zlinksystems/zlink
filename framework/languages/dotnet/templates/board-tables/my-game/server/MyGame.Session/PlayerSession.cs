using MyGame.Shared;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;

namespace MyGame.Session;

public sealed class PlayerSession(IZLinkSessionContext context, IZLinkActorManager actors)
    : IZLinkSession
{
    public IZLinkSessionContext Context { get; } = context;

    private static bool IsClientPacket(string packetName) =>
        packetName
            is nameof(JoinTableRequest)
                or nameof(FindMatch)
                or nameof(CancelMatch)
                or nameof(TableViewRequest)
                or nameof(StartHandRequest)
                or nameof(BetRequest)
                or nameof(SessionInfoRequest);

    public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken cancellationToken)
    {
        Console.Error.WriteLine($"Session error: {error.Error}: {error.Message}");
        return ValueTask.CompletedTask;
    }

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage payload,
        CancellationToken cancellationToken
    )
    {
        if (!IsClientPacket(dispatch.PacketName))
        {
            await Context.Client.Send(new ActionRejected(Rejection.PacketNotAllowed, 0)).Async();
            return;
        }

        try
        {
            if (Context.Actors.Bound.Count == 0)
            {
                var playerId = dispatch.PacketName switch
                {
                    nameof(JoinTableRequest) => payload.Decode<JoinTableRequest>().PlayerId,
                    nameof(FindMatch) => $"player-{Guid.NewGuid():N}",
                    _ => throw new InvalidOperationException(
                        "JoinTableRequest or FindMatch must be the first player packet."
                    ),
                };
                var result = await actors
                    .GetOrCreate(playerId, GameNames.PlayerType)
                    .InMesh(GameNames.WorldMesh)
                    .Request(ZLinkMessage.Empty)
                    .Async(cancellationToken);
                var actor = result switch
                {
                    ZLinkActorCreateResult.Created created => created.Actor,
                    ZLinkActorCreateResult.Existing existing => existing.Actor,
                    _ => throw new InvalidOperationException("Player creation was rejected."),
                };
                await Context.Actors.BindOrGetAsync(actor, cancellationToken);
            }

            if (dispatch.PacketName == nameof(SessionInfoRequest))
            {
                var actor = Context.Actors.Bound.Single().Ref;
                await Context
                    .Client.Reply(
                        new SessionInfo(Context.SessionId, actor.ActorId, actor.ObjectGeneration)
                    )
                    .Async();
                return;
            }

            // Relaying the original packet establishes the authoritative actor's session route.
            await Context.Actors.Bound.Single().RelayAsync(payload);
        }
        catch (ZLinkFrameworkException error)
            when (error.Kind == ZLinkFrameworkErrorKind.Unavailable)
        {
            Console.Error.WriteLine(
                $"Player Actor is unavailable for {dispatch.PacketName}: {error.Message}"
            );
            var rejection = new ActionRejected(Rejection.ActorUnavailable, 0);
            if (dispatch.CanReply)
                await Context.Client.Reply(rejection).Async();
            else
                await Context.Client.Send(rejection).Async();
        }
    }
}
