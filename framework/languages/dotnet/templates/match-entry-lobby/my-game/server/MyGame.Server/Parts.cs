using MyGame.Match;
using MyGame.Shared;
using Zlink.Framework.Contracts.Configuration;

namespace MyGame.Server;

internal static class Parts
{
    public static void Match(
        IZLinkFrameworkOptions options,
        StartupSummary startup,
        string host,
        int port,
        int roomCapacity
    )
    {
        if (roomCapacity <= 0)
            throw new ArgumentOutOfRangeException(
                nameof(roomCapacity),
                "Room capacity must be positive."
            );
        startup.AddRole("match", ZLinkListenerKind.RouteMesh, GameNames.WorldMesh);
        options.AddHandlersFromAssemblyOf(typeof(RoomSpot));
        options
            .AddRouteMesh(GameNames.WorldMesh)
            .SetRoutingIdPrefix(startup.NodeId)
            .Listen($"tcp://{host}:{port}")
            .Objects()
            .Server()
            .AddEntrySpot<MatchEntry>()
            .AddActorFactory<PlayerActor, PlayerFactory>(
                GameNames.PlayerType,
                f => f.PreserveStateWith<PlayerRelocation>()
            )
            .AddSpotFactory<MatchmakingSpot>(
                GameNames.MatchmakingType,
                f =>
                    f.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                        .PreserveStateWith<MatchmakingRelocation>()
            )
            .AddSpotFactory<RoomSpot>(
                GameNames.RoomType,
                f =>
                    f.StableTypeLimit(roomCapacity)
                        .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                        .PreserveStateWith<RoomRelocation>()
            );
    }

    public static void MatchCalls(
        IZLinkFrameworkOptions options,
        StartupSummary startup,
        string host,
        int port
    )
    {
        startup.AddRole("match-calls", ZLinkListenerKind.RouteMesh, GameNames.WorldMesh);
        options
            .AddRouteMesh(GameNames.WorldMesh)
            .SetRoutingIdPrefix(startup.NodeId)
            .Listen($"tcp://{host}:{port}")
            .Objects()
            .Client();
    }

    public static void Players(IZLinkFrameworkOptions options, StartupSummary startup, string bind)
    {
        startup.AddRole("players", ZLinkListenerKind.Stream, GameNames.SessionStream);
        options
            .AddStreamNode(GameNames.SessionStream)
            .Bind(bind)
            .EnableActorDispatch()
            .AddSession<PlayerSession>();
    }
}
