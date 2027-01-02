using System.Text.Json;
using MyGame.Shared;

namespace MyGame.E2E;

internal sealed class MatchRun(
    string root,
    RunOutcome outcome,
    string runDirectory,
    bool foreground = false,
    bool multi = false
) : IAsyncDisposable
{
    public RunOutcome Outcome { get; } = outcome;
    private readonly List<ManagedProcess> nodes = [];
    private readonly string project = "my-game-e2e-" + Guid.NewGuid().ToString("N");
    private readonly string? dockerProject = Environment.GetEnvironmentVariable(
        "MY_GAME_DOCKER_PROJECT"
    );
    private readonly List<string> containers = [];
    private bool composeStarted;
    private string etcdEndpoint = "";
    private readonly Dictionary<
        string,
        (bool BootstrapMatchmaking, ManagedProcess Process)
    > matches = [];
    public string Endpoint { get; private set; } = "";

    public ServerEndpoints PublishedEndpoints => new([Endpoint], null);

    public void Attach(ServerEndpoints endpoints)
    {
        Endpoint = endpoints.Streams.Single();
    }

    public async Task WaitForExitAsync(CancellationToken ct)
    {
        var exit = await Task.WhenAny(nodes.Select(node => node.WaitForExitAsync(ct)));
        throw new InvalidOperationException($"{await exit} exited while the server was running.");
    }

    private string[] Compose(params string[] arguments) =>
        ["compose", "-f", Path.Combine(root, "docker-compose.yml"), "-p", project, .. arguments];

    private async Task<string> StartLocationAsync(string networkProject, CancellationToken ct)
    {
        var image =
            Environment.GetEnvironmentVariable("MY_GAME_LOCATION_IMAGE")
            ?? throw new InvalidOperationException("Missing Location image.");
        var name = project + "-location";
        await Commands.RunAsync(
            "docker",
            [
                "run",
                "-d",
                "--name",
                name,
                "--label",
                "my-game.e2e=" + networkProject,
                "--network",
                networkProject + "_default",
                image,
            ],
            Path.Combine(runDirectory, "location-start.log"),
            ct
        );
        containers.Add(name);
        while (true)
        {
            var state = await Commands.RunAsync(
                "docker",
                ["inspect", "-f", "{{.State.Status}} {{.State.Health.Status}}", name],
                Path.Combine(runDirectory, "location-health.log"),
                ct
            );
            if (state == "running healthy")
                return "http://" + name + ":2379";
            if (state != "running starting")
                throw new InvalidOperationException("Location server failed to start: " + state);
            await Task.Delay(100, ct);
        }
    }

    public async Task StartAsync(CancellationToken ct)
    {
        Directory.CreateDirectory(runDirectory);
        if (!multi)
        {
            var single = await StartServerAsync(
                layout: "single",
                nodeId: "single",
                suffix: "single",
                environment: new Dictionary<string, string>
                {
                    ["STREAM_BIND"] = "ws://127.0.0.1:0",
                },
                ct: ct
            );
            Endpoint =
                single.Ready.StreamEndpoint
                ?? throw new InvalidOperationException(
                    "Single server stream endpoint was not published."
                );
            return;
        }

        if (dockerProject is null)
        {
            Console.WriteLine("[location] Starting");
            composeStarted = true;
            await Commands.RunAsync(
                "docker",
                Compose("up", "-d", "--wait", "--wait-timeout", "30", "location"),
                Path.Combine(runDirectory, "location-start.log"),
                ct
            );
            etcdEndpoint =
                "http://"
                + await Commands.RunAsync(
                    "docker",
                    Compose("port", "location", "2379"),
                    Path.Combine(runDirectory, "location-port.log"),
                    ct
                );
            Console.WriteLine("[location] Ready");
        }
        else
            etcdEndpoint = await StartLocationAsync(dockerProject, ct);

        foreach (var (nodeId, bootstrap) in new[] { ("matchA", true), ("matchB", false) })
        {
            var match = await StartMatchNodeAsync(nodeId, bootstrap, replacement: false, ct);
            matches.Add(match.Ready.Id, (bootstrap, match.Process));
        }
        var session = await StartServerAsync(
            layout: "session",
            nodeId: "session",
            suffix: "session",
            environment: new Dictionary<string, string>
            {
                ["HOST_IP"] = "127.0.0.1",
                ["ETCD_ENDPOINT"] = etcdEndpoint,
                ["MESH_PORT"] = "0",
                ["STREAM_BIND"] = "ws://127.0.0.1:0",
                ["NODE_ID"] = "session",
            },
            ct: ct
        );
        Endpoint =
            session.Ready.StreamEndpoint
            ?? throw new InvalidOperationException("Session stream endpoint was not published.");
    }

    private Task<(ManagedProcess Process, NodeReady Ready)> StartMatchNodeAsync(
        string nodeId,
        bool bootstrapMatchmaking,
        bool replacement,
        CancellationToken ct
    )
    {
        var env = new Dictionary<string, string>
        {
            ["HOST_IP"] = "127.0.0.1",
            ["ETCD_ENDPOINT"] = etcdEndpoint,
            ["MESH_PORT"] = "0",
            ["NODE_ID"] = nodeId,
            ["BOOTSTRAP_MATCHMAKING"] = bootstrapMatchmaking ? "true" : "false",
        };
        if (!foreground)
            env["ROOM_CAPACITY"] = "1";
        return StartServerAsync(
            layout: "match",
            nodeId: nodeId,
            suffix: nodeId + (replacement ? "-replacement" : ""),
            environment: env,
            ct: ct
        );
    }

    private async Task<(ManagedProcess Process, NodeReady Ready)> StartServerAsync(
        string layout,
        string nodeId,
        string suffix,
        Dictionary<string, string> environment,
        CancellationToken ct
    )
    {
        ManagedProcess node;
        if (dockerProject is not null)
        {
            var name = dockerProject + "-" + suffix;
            var image =
                Environment.GetEnvironmentVariable("MY_GAME_NODE_IMAGE")
                ?? throw new InvalidOperationException("Missing node image.");
            var runner =
                Environment.GetEnvironmentVariable("MY_GAME_RUNNER_CONTAINER")
                ?? throw new InvalidOperationException("Missing runner container name.");
            var dockerArgs = new List<string>
            {
                "create",
                "-i",
                "--name",
                name,
                "--label",
                "my-game.e2e=" + dockerProject,
                "--network",
                "container:" + runner,
            };
            foreach (var pair in environment)
            {
                dockerArgs.Add("-e");
                dockerArgs.Add($"{pair.Key}={pair.Value}");
            }
            dockerArgs.Add(image);
            dockerArgs.Add("/app/server/MyGame.Server.dll");
            if (layout != "single")
                dockerArgs.Add(layout);
            await Commands.RunAsync(
                "docker",
                dockerArgs,
                Path.Combine(runDirectory, suffix + "-create.log"),
                ct
            );
            containers.Add(name);
            node = new ManagedProcess(
                Outcome,
                "docker",
                ["start", "-a", "-i", name],
                runDirectory,
                suffix
            );
        }
        else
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
            var command =
                layout == "single" ? new[] { "dotnet", dll } : new[] { "dotnet", dll, layout };
            // Handle terminal interrupts in the runner and stop the node through stdin.
            if (foreground && !OperatingSystem.IsWindows())
                command = ["sh", "-c", "trap '' INT; exec \"$@\"", "node", .. command];
            node = new ManagedProcess(
                Outcome,
                command[0],
                command[1..],
                runDirectory,
                suffix,
                foreground,
                environment
            );
        }
        nodes.Add(node);
        var ready =
            JsonSerializer.Deserialize<NodeReady>(
                await node.WaitLineAsync(NodeProtocol.ReadyPrefix, ct),
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true }
            ) ?? throw new InvalidOperationException($"Invalid readiness for {suffix}.");
        if (ready.Id != nodeId || ready.MeshEndpoint.EndsWith(":0", StringComparison.Ordinal))
            throw new InvalidOperationException($"Incorrect listener readiness for {suffix}.");
        node.Ready();
        return (node, ready);
    }

    public async Task DrainAsync(string nodeId, CancellationToken ct)
    {
        var node = matches[nodeId].Process;
        await node.CommandAsync(NodeProtocol.Drain);
        await node.WaitLineAsync(NodeProtocol.RelocationRequested, ct);
        await node.WaitLineAsync(NodeProtocol.Relocated, ct);
        await node.WaitLineAsync(NodeProtocol.SafeToShutdown, ct);
    }

    public async Task ReplaceAsync(string nodeId, CancellationToken ct)
    {
        await matches[nodeId].Process.StopAsync();
        var replacement = await StartMatchNodeAsync(
            nodeId,
            matches[nodeId].BootstrapMatchmaking,
            replacement: true,
            ct
        );
        matches[nodeId] = (matches[nodeId].BootstrapMatchmaking, replacement.Process);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in Enumerable.Reverse(nodes))
        {
            await node.DisposeAsync();
        }
        foreach (var container in containers)
        {
            try
            {
                await Commands.RunAsync(
                    "docker",
                    ["rm", "-f", container],
                    Path.Combine(runDirectory, "cleanup.log"),
                    CancellationToken.None
                );
            }
            catch (Exception error)
            {
                Outcome.Record(error);
            }
        }
        if (composeStarted)
        {
            try
            {
                await Commands.RunAsync(
                    "docker",
                    Compose("down", "--volumes"),
                    Path.Combine(runDirectory, "cleanup.log"),
                    CancellationToken.None
                );
            }
            catch (Exception error)
            {
                Outcome.Record(error);
            }
        }
    }
}
