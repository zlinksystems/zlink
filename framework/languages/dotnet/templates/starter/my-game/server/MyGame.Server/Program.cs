using Microsoft.Extensions.Hosting;
using MyGame.Server;
using MyGame.Shared;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Locations.Etcd;

// Run: MyGame.Server                   (single server, no Docker)
//      MyGame.Server session|room|api  (multi-server with etcd)
var layout = args.FirstOrDefault() ?? "single";
if (args.Length > 1)
    throw new ArgumentException("Usage: MyGame.Server [single|session|room|api]");

var startup = new StartupSummary(layout);
var builder = Host.CreateApplicationBuilder();
GameHosting.Configure(
    builder,
    options =>
    {
        switch (layout)
        {
            case "single":
                startup.UseStore(options, new ZLinkInMemoryLocationStore());
                Parts.Rooms(options, startup, host: "127.0.0.1", port: 0);
                Parts.Api(options, startup, host: "127.0.0.1", port: 0);
                Parts.ApiCalls(options, startup);
                Parts.Players(options, startup, bind: EnvOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                break;

            case "session":
                startup.UseStore(options, SharedStore());
                Parts.RoomCalls(options, startup, host: Env("HOST_IP"), port: 7102);
                Parts.ApiCalls(options, startup);
                Parts.Players(options, startup, bind: EnvOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                break;

            case "room":
                startup.UseStore(options, SharedStore());
                Parts.Rooms(options, startup, host: Env("HOST_IP"), port: 7101);
                Parts.ApiCalls(options, startup);
                break;

            case "api":
                startup.UseStore(options, SharedStore());
                Parts.Api(options, startup, host: Env("HOST_IP"), port: 7201);
                break;

            default:
                throw new ArgumentException(
                    $"Unknown layout: {layout}. Expected: single, session, room, api."
                );
        }
    }
);

using var host = builder.Build();
await NodeControl.RunAsync(host, startup);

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
