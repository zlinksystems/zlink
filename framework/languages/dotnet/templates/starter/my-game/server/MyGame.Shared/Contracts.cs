namespace MyGame.Shared;

public static class GameNames
{
    public const string GameMesh = "game";
    public const string PlayersStream = "players";
    public const string ApiChannel = "api";
}

public sealed record PingRequest(string Message);

public sealed record PingResponse(string Message);

public sealed record NodeReady(
    string Id,
    string? MeshEndpoint,
    string? ApiEndpoint,
    string? StreamEndpoint
);

public static class NodeProtocol
{
    // Marker declarations register themselves; commands remain compile-time constants.
    private static readonly List<(string Text, bool Prefix)> Markers = [];

    private static string Marker(string text, bool prefix = false)
    {
        Markers.Add((text, prefix));
        return text;
    }

    public static bool IsMarker(string line)
    {
        foreach (var marker in Markers)
            if (
                marker.Prefix
                    ? line.StartsWith(marker.Text, StringComparison.Ordinal)
                    : line == marker.Text
            )
                return true;
        return false;
    }

    public static readonly string ReadyPrefix = Marker("READY ", prefix: true);
    public static readonly string PongPrefix = Marker("PONG ", prefix: true);
    public const string Ping = "ping";
    public const string Drain = "drain";
    public const string Shutdown = "shutdown";
    public static readonly string RelocationRequested = Marker("RELOCATION_REQUESTED");
    public static readonly string Relocated = Marker("RELOCATED");
    public static readonly string SafeToShutdown = Marker("SAFE_TO_SHUTDOWN");
}
