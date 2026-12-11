using Zlink.Framework.Codecs;
using Systems.Zlink;
using WithGrpcBench.Shared;
using Zlink.Framework.AspNetCore;
using Zlink.Framework;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Dispatch;

var endpoint = ArgValue(args, "--endpoint") ?? "tcp://127.0.0.1:5214";
var metricsUrl = ArgValue(args, "--metrics-url") ?? "http://127.0.0.1:5215";
var gameJson = args.Contains("--game-json", StringComparer.Ordinal);

var builder = WebApplication.CreateBuilder(args);
ConfigureQuietLogging(builder);
builder.WebHost.UseUrls(metricsUrl);
builder.Services.AddSingleton<BenchServerMetrics>();
builder.Services.AddZLinkFramework(framework =>
{
    framework.Codecs.Use(ZLinkProtobufCodec.Default);
    if (BenchDiagnostics.FlowTraceEnabled)
        framework.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
    var mesh = framework
        .AddRouteMesh("bench")
        .Listen(endpoint)
        .SetRoutingId(RoutingId.From("bench-server"));
    if (gameJson)
        mesh.AddRouteRequestHandler<GameEchoHandler, BenchGameMessage, BenchGameMessage>(
                "BenchGameMessage"
            )
            .AddRouteSendHandler<GameCommandHandler, BenchGameMessage>("BenchGameMessage");
    else
        mesh.AddRouteRequestHandler<EchoHandler, BenchPayload, BenchPayload>("BenchPayload")
            .AddRouteSendHandler<CommandHandler, BenchPayload>("BenchPayload");
});

var app = builder.Build();
var metrics = app.Services.GetRequiredService<BenchServerMetrics>();
app.MapGet("/ready", () => Results.Ok("ready"));
app.MapPost(
    "/bench/reset",
    () =>
    {
        metrics.Reset();
        return Results.Ok();
    }
);
app.MapGet("/bench/stats", () => Results.Ok(metrics.Snapshot()));
await app.RunAsync();

static void ConfigureQuietLogging(WebApplicationBuilder builder)
{
    builder.Logging.ClearProviders();
    builder.Logging.AddConsole();
    builder.Logging.SetMinimumLevel(
        BenchDiagnostics.FlowTraceEnabled ? LogLevel.Information : LogLevel.Warning
    );
}

static string? ArgValue(string[] args, string name)
{
    for (var i = 0; i < args.Length - 1; i++)
    {
        if (args[i] == name)
            return args[i + 1];
    }

    return null;
}

internal sealed class EchoHandler(BenchServerMetrics metrics)
    : IZLinkRouteRequestHandler<BenchPayload, BenchPayload>
{
    public ValueTask<BenchPayload> HandleAsync(
        BenchPayload request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        metrics.RecordReceived(request);
        return ValueTask.FromResult(request);
    }
}

internal sealed class CommandHandler(BenchServerMetrics metrics)
    : IZLinkRouteSendHandler<BenchPayload>
{
    public ValueTask HandleAsync(
        BenchPayload message,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        metrics.Record(message);
        return ValueTask.CompletedTask;
    }
}

internal sealed class GameEchoHandler(BenchServerMetrics metrics)
    : IZLinkRouteRequestHandler<BenchGameMessage, BenchGameMessage>
{
    public ValueTask<BenchGameMessage> HandleAsync(
        BenchGameMessage request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        metrics.RecordReceived(request);
        return ValueTask.FromResult(request);
    }
}

internal sealed class GameCommandHandler(BenchServerMetrics metrics)
    : IZLinkRouteSendHandler<BenchGameMessage>
{
    public ValueTask HandleAsync(
        BenchGameMessage message,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        metrics.Record(message);
        return ValueTask.CompletedTask;
    }
}
