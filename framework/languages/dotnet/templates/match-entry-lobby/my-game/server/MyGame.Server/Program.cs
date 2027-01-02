using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MyGame.Server;
using MyGame.Shared;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Locations.Etcd;

// Run: MyGame.Server               (single server, no Docker)
//      MyGame.Server session|match (multi-server with etcd)
var layout = args.FirstOrDefault() ?? "single";
if (args.Length > 1)
    throw new ArgumentException("Usage: MyGame.Server [single|session|match]");

var startup = new StartupSummary(layout, EnvOr("NODE_ID", layout));
var bootstrapMatchmaking = false;
var builder = Host.CreateApplicationBuilder();
GameHosting.Configure(
    builder,
    startup,
    options =>
    {
        switch (layout)
        {
            case "single":
                startup.UseStore(options, new ZLinkInMemoryLocationStore());
                Parts.Match(
                    options,
                    startup,
                    host: "127.0.0.1",
                    port: 0,
                    roomCapacity: EnvIntOr("ROOM_CAPACITY", int.MaxValue)
                );
                Parts.Players(options, startup, bind: EnvOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                bootstrapMatchmaking = true;
                break;

            case "session":
                startup.UseStore(options, SharedStore());
                Parts.MatchCalls(
                    options,
                    startup,
                    host: Env("HOST_IP"),
                    port: EnvIntOr("MESH_PORT", 7102)
                );
                Parts.Players(options, startup, bind: EnvOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                break;

            case "match":
                startup.UseStore(options, SharedStore());
                Parts.Match(
                    options,
                    startup,
                    host: Env("HOST_IP"),
                    port: EnvIntOr("MESH_PORT", 7101),
                    roomCapacity: EnvIntOr("ROOM_CAPACITY", int.MaxValue)
                );
                bootstrapMatchmaking = !string.Equals(
                    Environment.GetEnvironmentVariable("BOOTSTRAP_MATCHMAKING"),
                    "false",
                    StringComparison.OrdinalIgnoreCase
                );
                break;

            default:
                throw new ArgumentException(
                    $"Unknown layout: {layout}. Expected: single, session, match."
                );
        }
    }
);

using var host = builder.Build();
await NodeControl.RunAsync(
    host,
    startup,
    async ct =>
    {
        if (!bootstrapMatchmaking)
            return;
        var result = await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(GameNames.MatchmakingId, GameNames.MatchmakingType)
            .InMesh(GameNames.WorldMesh)
            .Async(ct);
        if (result.State == ZLinkSpotCreateState.Rejected)
            throw new InvalidOperationException("Matchmaking bootstrap rejected.");
    }
);

static ZLinkEtcdLocationStore SharedStore() =>
    new(etcd =>
    {
        // STREAM_BIND and ETCD_ENDPOINT have defaults here and may be overridden by tests.
        etcd.Endpoints.Add(EnvOr("ETCD_ENDPOINT", "http://127.0.0.1:2379"));
        etcd.Namespace = "zlink";
    });

static string Env(string name) =>
    Environment.GetEnvironmentVariable(name)
    ?? throw new InvalidOperationException($"{name} is required.");

static string EnvOr(string name, string fallback) =>
    Environment.GetEnvironmentVariable(name) is { Length: > 0 } value ? value : fallback;

static int EnvIntOr(string name, int fallback) =>
    Environment.GetEnvironmentVariable(name) is { Length: > 0 } value ? int.Parse(value) : fallback;
