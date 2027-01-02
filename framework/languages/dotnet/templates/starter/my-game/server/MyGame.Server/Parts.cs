using MyGame.Shared;
using Zlink.Framework.Contracts.Configuration;

namespace MyGame.Server;

internal static class Parts
{
    public static void Rooms(
        IZLinkFrameworkOptions options,
        StartupSummary startup,
        string host,
        int port
    )
    {
        startup.AddRole("rooms", ZLinkListenerKind.RouteMesh, GameNames.GameMesh);
        options.AddRouteMesh(GameNames.GameMesh).Listen($"tcp://{host}:{port}").Objects().Server();
    }

    public static void RoomCalls(
        IZLinkFrameworkOptions options,
        StartupSummary startup,
        string host,
        int port
    )
    {
        startup.AddRole("room-calls", ZLinkListenerKind.RouteMesh, GameNames.GameMesh);
        options.AddRouteMesh(GameNames.GameMesh).Listen($"tcp://{host}:{port}").Objects().Client();
    }

    public static void Players(IZLinkFrameworkOptions options, StartupSummary startup, string bind)
    {
        startup.AddRole("players", ZLinkListenerKind.Stream, GameNames.PlayersStream);
        options
            .AddStreamNode(GameNames.PlayersStream)
            .Bind(bind)
            .EnableActorDispatch()
            .AddSession<PlayerSession>();
    }

    public static void Api(
        IZLinkFrameworkOptions options,
        StartupSummary startup,
        string host,
        int port
    )
    {
        startup.AddRole("api", ZLinkListenerKind.ClientServer, GameNames.ApiChannel);
        options
            .AddClientServerChannel(GameNames.ApiChannel)
            .Server()
            .Listen(port)
            .SetBindHost(host)
            .SetAdvertiseHost(host)
            .AddRequestHandler<PingHandler, PingRequest, PingResponse>();
    }

    public static void ApiCalls(IZLinkFrameworkOptions options, StartupSummary startup)
    {
        startup.AddRole("api-calls");
        options.AddClientServerChannel(GameNames.ApiChannel).Client();
    }
}
