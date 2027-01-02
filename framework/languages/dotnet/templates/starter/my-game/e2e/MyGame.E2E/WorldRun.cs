using System.Text.Json;
using MyGame.Shared;

namespace MyGame.E2E;

internal sealed class WorldRun(
    string root,
    RunOutcome outcome,
    string runDirectory,
    bool foreground = false
) : IAsyncDisposable
{
    public static readonly TimeSpan RunDeadline = TimeSpan.FromMinutes(3);
    public RunOutcome Outcome { get; } = outcome;
    public bool IsAttached { get; private set; }
    private readonly List<ManagedProcess> nodes = [];
    public ManagedProcess Server { get; private set; } = null!;
    public string Endpoint { get; private set; } = "";

    public ServerEndpoints PublishedEndpoints => new([Endpoint], null);

    public void Attach(ServerEndpoints endpoints)
    {
        IsAttached = true;
        Endpoint = endpoints.Streams.Single();
    }

    public async Task WaitForExitAsync(CancellationToken ct)
    {
        var exit = await Task.WhenAny(nodes.Select(node => node.WaitForExitAsync(ct)));
        throw new InvalidOperationException($"{await exit} exited while the server was running.");
    }

    public async Task StartAsync(CancellationToken ct)
    {
        Directory.CreateDirectory(runDirectory);
        var server = await StartSingleAsync(ct);
        Server = server.Process;
        Endpoint =
            server.Ready.StreamEndpoint
            ?? throw new InvalidOperationException("Server stream endpoint was not published.");
    }

    private async Task<(ManagedProcess Process, NodeReady Ready)> StartSingleAsync(
        CancellationToken ct
    )
    {
        var dll = Path.Combine(
            root,
            "server",
            "MyGame.Server",
            "bin",
            "Debug",
            "net8.0",
            "MyGame.Server.dll"
        );
        var command = new[] { "dotnet", dll };
        // Handle terminal interrupts in the runner and stop the server through stdin.
        if (foreground && !OperatingSystem.IsWindows())
            command = ["sh", "-c", "trap '' INT; exec \"$@\"", "node", .. command];
        var environment = foreground
            ? null
            : new Dictionary<string, string> { ["STREAM_BIND"] = "ws://127.0.0.1:0" };
        var node = new ManagedProcess(
            Outcome,
            command[0],
            command[1..],
            runDirectory,
            "single",
            foreground,
            environment
        );
        nodes.Add(node);
        var ready =
            JsonSerializer.Deserialize<NodeReady>(
                await node.WaitLineAsync(NodeProtocol.ReadyPrefix, ct)
            ) ?? throw new InvalidOperationException("Invalid readiness for single server.");
        if (
            ready.Id != "single"
            || string.IsNullOrWhiteSpace(ready.MeshEndpoint)
            || ready.MeshEndpoint.EndsWith(":0", StringComparison.Ordinal)
            || string.IsNullOrWhiteSpace(ready.ApiEndpoint)
            || ready.ApiEndpoint.EndsWith(":0", StringComparison.Ordinal)
            || string.IsNullOrWhiteSpace(ready.StreamEndpoint)
            || ready.StreamEndpoint.EndsWith(":0", StringComparison.Ordinal)
        )
            throw new InvalidOperationException("Incorrect listener readiness for single server.");
        node.Ready();
        return (node, ready);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in Enumerable.Reverse(nodes))
            await node.DisposeAsync();
    }
}
