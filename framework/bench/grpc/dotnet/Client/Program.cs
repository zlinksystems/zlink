using System.Diagnostics;
using System.Net;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using WithGrpcBench.Client;
using WithGrpcBench.Shared;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Codecs.Protobuf;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Dispatch;
#if ZLINK_DOTNET_LADDER_L1 || ZLINK_DOTNET_LADDER_L2 || ZLINK_DOTNET_LADDER_L3 || ZLINK_DOTNET_LADDER_L4
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Systems.Zlink.Framework.Runtime.Protocol;
#endif

AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);

if (args.Length == 2 && args[0] == "--local-request-backpressure")
{
    await BackpressureLocalProbe.RunAsync(args[1]);
    return;
}

var options = BenchOptions.Parse(args);
options.Validate();
BenchMeasurement.ConfigureThreadPool(options.SubmitConcurrency);
Directory.CreateDirectory(options.Output);

await using var transport = await BenchTransport.CreateAsync(options);
var metrics = new SourceMetrics(options.LatencySampleLimit);
long warmupAbandoned = 0;
BenchPhaseController? controller = null;
controller = new BenchPhaseController(
    () => transport.Ready,
    () => metrics.Snapshot(),
    async (request, cancellationToken) =>
    {
        options.Validate(request);
        metrics = new SourceMetrics(options.LatencySampleLimit);
        var result = await BenchMeasurement.RunActiveAsync(
            transport,
            metrics,
            options,
            request,
            cancellationToken
        );
        if (request.phase == "warmup")
        {
            warmupAbandoned = result.Abandoned;
            return;
        }

        await WriteResultAsync(
            options,
            controller!.LastTrigger!,
            result with
            {
                WarmupAbandoned = warmupAbandoned,
            }
        );
    }
);

var builder = BenchHttpApplication.Builder(options.TriggerUrl, options.StatsUrl);
var app = builder.Build();
BenchHttpApplication.MapSource(app, options.TriggerUrl, options.StatsUrl, controller);
await app.RunAsync();

static async Task WriteResultAsync(
    BenchOptions options,
    BenchTriggerObservation trigger,
    BenchResult result
)
{
    var streams = StreamDescription.For(
        trigger.pattern,
        trigger.requestWindow,
        trigger.submitConcurrency
    );
    var metadata = await BenchMetadata.CreateAsync(options, trigger);
    var cellTrigger = new BenchCellTrigger(
        trigger.runId,
        trigger.cellId,
        trigger.pattern,
        trigger.payloadBytes,
        trigger.durationMs,
        options.Warmup,
        options.TriggerUrl,
        trigger.receivedAtUnixMs
    );
    var report = new BenchReport(
        "with-grpc-cell-v1",
        metadata,
        [BenchCell.From(result, cellTrigger, streams)]
    );
    var json = JsonSerializer.Serialize(report, BenchJson.Options);
    await File.WriteAllTextAsync(Path.Combine(options.Output, "results.json"), json);
    var text = FormatText(result, metadata);
    await File.WriteAllTextAsync(options.ReportPath, text);
    Console.Write(text);
}

static string FormatText(BenchResult result, BenchMetadata metadata)
{
    var lines = new StringBuilder();
    lines.AppendLine(".NET messaging local bench (server-driven source A)");
    lines.AppendLine($"implementation: {metadata.Implementation}");
    lines.AppendLine($"pattern: {result.Pattern}");
    lines.AppendLine($"payload_size: {result.PayloadSize}");
    lines.AppendLine($"warmup: {metadata.Warmup}");
    lines.AppendLine($"duration_seconds: {result.DurationSeconds:F3}");
    foreach (var error in result.ErrorSummary)
    {
        lines.AppendLine($"client_error: {error.Type}: {error.Message} ({error.Count})");
    }
    if (result.OtherErrors != 0)
        lines.AppendLine($"client_error_other: {result.OtherErrors}");
    foreach (var line in result.PerfLines)
        lines.AppendLine(line);
    return lines.ToString();
}

internal static class BenchPolling
{
    // Maximum wait before the completion poll returns to recheck completion or its deadline.
    public const int CompletionPollIntervalMs = 50;
}

internal interface IBenchTransport : IAsyncDisposable
{
    bool Ready { get; }
    ValueTask ProbeAsync(CancellationToken cancellationToken);
    ValueTask<BenchPayload> RequestAsync(
        int stream,
        BenchPayload payload,
        CancellationToken cancellationToken
    );
    ValueTask SendAsync(int stream, BenchPayload payload, CancellationToken cancellationToken);

    /// <summary>
    /// Returns <paramref name="pending"/> once the transport has made it complete. A transport
    /// whose completions arrive on their own threads returns it as is; the raw transport drives
    /// its socket completion poller before the phase starts and on its completion thread during it.
    /// </summary>
    Task DriveAsync(Task pending) => pending;
}

internal interface IBenchGameJsonTransport
{
    BenchGameMessage CreateGamePayload(
        int payloadSize,
        uint runId,
        BenchPhase phase,
        ulong sequence
    );
    ValueTask<BenchGameMessage> RequestGameAsync(
        int stream,
        BenchGameMessage payload,
        CancellationToken cancellationToken
    );
    ValueTask SendGameAsync(
        int stream,
        BenchGameMessage payload,
        CancellationToken cancellationToken
    );
}

internal static class BenchTransport
{
    public static async Task<IBenchTransport> CreateAsync(BenchOptions options)
    {
        IBenchTransport transport = options.Implementation switch
        {
            "grpc-dotnet" => new GrpcBenchTransport(
                options.TargetEndpoint,
                options.Scenario == "send-saturation" ? options.SubmitConcurrency : 1
            ),
            "zlink-dotnet" => new RawBenchTransport(
                options,
                frameworkTarget: Environment.GetEnvironmentVariable("ZLINK_DOTNET_RAW_TARGET")
                    == "framework"
            ),
#if ZLINK_DOTNET_LADDER_L0 || ZLINK_DOTNET_LADDER_L1 || ZLINK_DOTNET_LADDER_L2 || ZLINK_DOTNET_LADDER_L3 || ZLINK_DOTNET_LADDER_L4
            "zlink-framework-dotnet"
                when Environment.GetEnvironmentVariable("ZLINK_DOTNET_LADDER_LEVEL") is "L4" or "L5" or "L6" or "L7"
                    || (Environment.GetEnvironmentVariable("ZLINK_DOTNET_LADDER_CLIENT") == "raw"
                        && Environment.GetEnvironmentVariable("ZLINK_DOTNET_LADDER_LEVEL") is not "L5_7") =>
                new RawBenchTransport(options, frameworkTarget: true),
#endif
            "zlink-dotnet-json" => new RawBenchTransport(options),
            "zlink-framework-dotnet" => await FrameworkBenchTransport.CreateAsync(options),
            "zlink-framework-dotnet-json" => await FrameworkBenchTransport.CreateAsync(options),
            _ => throw new InvalidOperationException(
                $"Unknown implementation {options.Implementation}."
            ),
        };
        await WaitForRouteAsync(transport, options.Timeout);
        return transport;
    }

    private static async Task WaitForRouteAsync(IBenchTransport transport, TimeSpan timeout)
    {
        using var cancellation = new CancellationTokenSource(timeout);
        Exception? last = null;
        while (!cancellation.IsCancellationRequested)
        {
            try
            {
                await transport.ProbeAsync(cancellation.Token);
                TransportReady.Set(transport);
                return;
            }
            catch (Exception error) when (!cancellation.IsCancellationRequested)
            {
                last = error;
                await Task.Delay(20, cancellation.Token);
            }
        }
        throw new InvalidOperationException(
            "Target route did not become ready before the timeout.",
            last
        );
    }
}

internal static class TransportReady
{
    public static void Set(IBenchTransport transport)
    {
        switch (transport)
        {
            case GrpcBenchTransport grpc:
                grpc.MarkReady();
                break;
            case RawBenchTransport raw:
                raw.MarkReady();
                break;
            case FrameworkBenchTransport framework:
                framework.MarkReady();
                break;
        }
    }
}

internal sealed class GrpcBenchTransport : IBenchTransport
{
    private readonly SocketsHttpHandler handler = new()
    {
        EnableMultipleHttp2Connections = false,
        MaxConnectionsPerServer = 1,
    };
    private readonly GrpcChannel channel;
    private readonly BenchService.BenchServiceClient[] clients;

    public GrpcBenchTransport(string endpoint, int streams)
    {
        channel = GrpcChannel.ForAddress(
            endpoint,
            new GrpcChannelOptions { HttpHandler = handler }
        );
        clients = Enumerable
            .Range(0, Math.Max(1, streams))
            .Select(_ => new BenchService.BenchServiceClient(channel))
            .ToArray();
    }

    public bool Ready { get; private set; }

    public void MarkReady() => Ready = true;

    public async ValueTask ProbeAsync(CancellationToken cancellationToken)
    {
        var payload = BenchMetricHeaders.CreatePayload(1024, 1, BenchPhase.Warmup, 0);
        var reply = await RequestAsync(0, payload, cancellationToken);
        if (
            !BenchMetricHeaders.TryDecode(reply, out var header)
            || !BenchMetricHeaders.IsExpected(header, 1, BenchPhase.Warmup, 1024, 0)
        )
            throw new InvalidOperationException("gRPC target probe returned an invalid payload.");
    }

    public async ValueTask<BenchPayload> RequestAsync(
        int stream,
        BenchPayload payload,
        CancellationToken cancellationToken
    ) =>
        await clients[stream % clients.Length]
            .EchoAsync(payload, cancellationToken: cancellationToken);

    public async ValueTask SendAsync(
        int stream,
        BenchPayload payload,
        CancellationToken cancellationToken
    ) =>
        await clients[stream % clients.Length]
            .CommandAsync(payload, cancellationToken: cancellationToken);

    public ValueTask DisposeAsync()
    {
        channel.Dispose();
        handler.Dispose();
        return ValueTask.CompletedTask;
    }
}

internal sealed class FrameworkBenchTransport : IBenchTransport, IBenchGameJsonTransport
{
    private static readonly RoutingId Target = RoutingId.From("bench-server");
    private readonly IHost host;
    private readonly IZLinkRouteClient client;
    private readonly bool typedJson;
    private readonly bool gameJson;

    private FrameworkBenchTransport(IHost host, IZLinkRouteClient client, bool typedJson, bool gameJson)
    {
        this.host = host;
        this.client = client;
        this.typedJson = typedJson;
        this.gameJson = gameJson;
    }

    public bool Ready { get; private set; }

    public void MarkReady() => Ready = true;

    public async ValueTask ProbeAsync(CancellationToken cancellationToken)
    {
        if (gameJson)
        {
            var game = BenchGamePayloads.Create(1, BenchPhase.Warmup, 0, 1024);
            var reply = await RequestGameAsync(0, game, cancellationToken);
            if (!BenchGamePayloads.HasExpectedStamp(reply, 1, BenchPhase.Warmup, 0))
                throw new InvalidOperationException(
                    "Framework JSON target probe returned an invalid payload."
                );
            return;
        }
        var payload = BenchMetricHeaders.CreatePayload(1024, 1, BenchPhase.Warmup, 0);
        var protobufReply = await RequestAsync(0, payload, cancellationToken);
        if (
            !BenchMetricHeaders.TryDecode(protobufReply, out var header)
            || !BenchMetricHeaders.IsExpected(header, 1, BenchPhase.Warmup, 1024, 0)
        )
            throw new InvalidOperationException(
                "Framework target probe returned an invalid payload."
            );
    }

    public static async Task<FrameworkBenchTransport> CreateAsync(BenchOptions options)
    {
        var typedJson = Environment.GetEnvironmentVariable("ZLINK_DOTNET_LADDER_LEVEL") == "L5_7";
        var builder = Host.CreateApplicationBuilder(Array.Empty<string>());
        builder.Logging.ClearProviders();
        builder.Logging.AddConsole();
        builder.Logging.SetMinimumLevel(
            BenchDiagnostics.FlowTraceEnabled ? LogLevel.Information : LogLevel.Warning
        );
        builder.Services.AddZLinkFramework(framework =>
        {
            if (!typedJson)
                framework.Codecs.Use(ZLinkProtobufCodec.Default);
            if (BenchDiagnostics.FlowTraceEnabled)
                framework.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            var mesh = framework
                .AddRouteMesh("bench")
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingId(RoutingId.From($"bench-source-{Environment.ProcessId}"));
            mesh.PeerConnections.Connect(Target, options.TargetEndpoint);
            if (typedJson)
            {
                mesh.AddRouteRequestHandler<
                    FrameworkTypedEchoHandler,
                    BenchTypedPayload,
                    BenchTypedPayload
                >(
                        "BenchTypedPayload"
                    )
                    .AddRouteSendHandler<FrameworkTypedCommandHandler, BenchTypedPayload>(
                        "BenchTypedPayload"
                    );
            }
            else
            {
                mesh.AddRouteRequestHandler<FrameworkEchoHandler, BenchPayload, BenchPayload>(
                        "BenchPayload"
                    )
                    .AddRouteSendHandler<FrameworkCommandHandler, BenchPayload>("BenchPayload");
            }
        });
        var host = builder.Build();
        await host.StartAsync();
        return new FrameworkBenchTransport(
            host,
            host.Services.GetRequiredService<IZLinkRouteClient>(),
            typedJson,
            options.Implementation == "zlink-framework-dotnet-json"
        );
    }

    internal async Task WaitForPeerAsync(CancellationToken cancellationToken)
    {
        var topology =
            host.Services.GetRequiredService<Zlink.Framework.Contracts.Configuration.IZLinkRouteMeshRuntime>();
        await foreach (var observed in topology.ObserveAsync("bench", cancellationToken))
            if (observed.Status.ReadyPeerCount > 0)
                return;
    }

    public FrameworkRequestSubmission SubmitRequest(
        BenchPayload payload,
        CancellationToken cancellationToken
    )
    {
        if (!typedJson)
        {
            var request = client.RequestToNode("bench", Target, payload)
                .Async<BenchPayload>(cancellationToken);
            return new FrameworkRequestSubmission(request.AsTask(), request.Admitted.AsTask());
        }

        var typedRequest = client
            .RequestToNode("bench", Target, new BenchTypedPayload(payload.Body.ToByteArray()))
            .Async<BenchTypedPayload>(cancellationToken);
        return new FrameworkRequestSubmission(
            ConvertTypedReplyAsync(typedRequest),
            typedRequest.Admitted.AsTask()
        );
    }

    private static async Task<BenchPayload> ConvertTypedReplyAsync(
        Zlink.Framework.Contracts.Channels.ZLinkRequest<BenchTypedPayload> request
    )
    {
        var reply = await request;
        return new BenchPayload { Body = ByteString.CopyFrom(reply.Body) };
    }

    public Zlink.Framework.Contracts.Channels.ZLinkRequest<BenchGameMessage> SubmitGameRequest(
        BenchGameMessage payload,
        CancellationToken cancellationToken
    ) => client.RequestToNode("bench", Target, payload).Async<BenchGameMessage>(cancellationToken);

    public async ValueTask<BenchPayload> RequestAsync(
        int stream,
        BenchPayload payload,
        CancellationToken cancellationToken
    ) => await SubmitRequest(payload, cancellationToken).Reply;

    public async ValueTask SendAsync(
        int stream,
        BenchPayload payload,
        CancellationToken cancellationToken
    )
    {
        if (typedJson)
            await client
                .SendToNode("bench", Target, new BenchTypedPayload(payload.Body.ToByteArray()))
                .Async();
        else
            await client.SendToNode("bench", Target, payload).Async();
    }

    public BenchGameMessage CreateGamePayload(
        int payloadSize,
        uint runId,
        BenchPhase phase,
        ulong sequence
    ) => BenchGamePayloads.Create(runId, phase, sequence, payloadSize);

    public async ValueTask<BenchGameMessage> RequestGameAsync(
        int stream,
        BenchGameMessage payload,
        CancellationToken cancellationToken
    ) => await SubmitGameRequest(payload, cancellationToken);

    public async ValueTask SendGameAsync(
        int stream,
        BenchGameMessage payload,
        CancellationToken cancellationToken
    )
    {
        await client.SendToNode("bench", Target, payload).Async();
    }

    public async ValueTask DisposeAsync()
    {
        await host.StopAsync();
        host.Dispose();
    }
}

internal sealed record FrameworkRequestSubmission(Task<BenchPayload> Reply, Task Admitted);

internal sealed class FrameworkEchoHandler
    : IZLinkRouteRequestHandler<BenchPayload, BenchPayload>
{
    public ValueTask<BenchPayload> HandleAsync(
        BenchPayload request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        return ValueTask.FromResult(request);
    }
}

internal sealed class FrameworkCommandHandler
    : IZLinkRouteSendHandler<BenchPayload>
{
    public ValueTask HandleAsync(
        BenchPayload message,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        return ValueTask.CompletedTask;
    }
}

internal sealed class FrameworkTypedEchoHandler
    : IZLinkRouteRequestHandler<BenchTypedPayload, BenchTypedPayload>
{
    public ValueTask<BenchTypedPayload> HandleAsync(
        BenchTypedPayload request,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        return ValueTask.FromResult(request);
    }
}

internal sealed class FrameworkTypedCommandHandler
    : IZLinkRouteSendHandler<BenchTypedPayload>
{
    public ValueTask HandleAsync(
        BenchTypedPayload message,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        return ValueTask.CompletedTask;
    }
}

internal sealed class RawBenchTransport : IBenchTransport, IBenchGameJsonTransport
{
    private readonly IContext context;
    private readonly bool gameJson;
    private readonly RawBenchSocket? request;
    private readonly RawBenchSocket[] commands;
    private readonly bool frameworkTarget;
    private readonly bool encodeEnvelopeHeaders;
    private readonly bool encodeServiceWire;
    private readonly bool encodeTypedPayload;
    private long nextServiceCorrelation;
    private readonly TimeSpan requestTimeout;
    private readonly CancellationTokenSource completionStopping = new();
    private Thread? completionThread;
#if ZLINK_DOTNET_LADDER_L5
    private readonly Zlink.Framework.Runtime.Execution.ZLinkStateLane? submissionLane;
#endif

#if ZLINK_DOTNET_LADDER_L7
    private readonly LadderOperations? operations;
#endif

    public RawBenchTransport(BenchOptions options, bool frameworkTarget = false)
    {
        gameJson = options.Implementation == "zlink-dotnet-json";
        context = Systems.Zlink.Zlink.CreateContext();
        this.frameworkTarget = frameworkTarget;
        var ladderLevel = Environment.GetEnvironmentVariable("ZLINK_DOTNET_LADDER_LEVEL");
        encodeEnvelopeHeaders =
            frameworkTarget
            && ladderLevel is "L2" or "L3" or "L4" or "L5" or "L6" or "L7";
        encodeServiceWire =
            frameworkTarget
            && ladderLevel is "L3" or "L4" or "L5" or "L6" or "L7";
        encodeTypedPayload =
            frameworkTarget
            && ladderLevel is "L4" or "L5" or "L6" or "L7";
#if ZLINK_DOTNET_LADDER_L5
        if (frameworkTarget && ladderLevel is "L5" or "L6" or "L7")
            submissionLane = new();
#endif
#if ZLINK_DOTNET_LADDER_L7
        if (submissionLane is not null && ladderLevel == "L7")
            operations = new(submissionLane);
#endif
        requestTimeout = options.Timeout;
        if (options.Scenario == "send-saturation")
        {
            // 서버 간 연결은 하나다. `SubmitConcurrency`는 stream 수이지 연결 수가 아니다.
            // gRPC 행은 채널 하나를 stub 8개가 공유하고(`GrpcBenchTransport`), framework 행은
            // RouteMesh node의 socket 하나를 쓴다. raw만 stream마다 ROUTER를 만들면
            // `zlink-framework-<lang> / zlink-<lang>`이 계층 비용이 아니라 연결 수 차이를
            // 재게 된다 (#317).
            commands =
            [
                RawBenchSocket.Create(
                    context,
                    options.RawSocket,
                    RoutingId.From($"bench-send-{Environment.ProcessId}"),
                    RoutingId.From(
                        frameworkTarget ? "bench-server" : BenchRoutingIds.RawCommandServer
                    ),
                    frameworkTarget ? options.TargetEndpoint : options.TargetCommandEndpoint!
                ),
            ];
        }
        else
        {
            request = RawBenchSocket.Create(
                context,
                options.RawSocket,
                RoutingId.From($"bench-request-{Environment.ProcessId}"),
                RoutingId.From(
                    frameworkTarget ? "bench-server" : BenchRoutingIds.RawRequestServer
                ),
                options.TargetEndpoint
            );
            commands = [];
        }
    }

    public bool Ready { get; private set; }

    public void MarkReady() => Ready = true;

    private Message CreateSendHeader(bool isRequest, TimeSpan? timeout = null)
    {
#if ZLINK_DOTNET_LADDER_L1 || ZLINK_DOTNET_LADDER_L2 || ZLINK_DOTNET_LADDER_L3 || ZLINK_DOTNET_LADDER_L4
        if (
            encodeEnvelopeHeaders
        )
        {
            var header = ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                isRequest ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                "bench",
                "BenchPayload",
                timeout
            );
            return ZLinkEnvelopeCodec.EncodeHeader(header, "application/x-protobuf");
        }
#endif
        return Message.From(isRequest ? RawEnvelopeHeaders.Request : RawEnvelopeHeaders.Command);
    }

    public void StartCompletionPump()
    {
        if (completionThread is not null)
            return;
        completionThread = new Thread(DriveCompletions)
        {
            IsBackground = true,
            Name = "zlink-raw-completions",
        };
        completionThread.Start();
    }

    public async ValueTask ProbeAsync(CancellationToken cancellationToken)
    {
        if (gameJson)
        {
            var game = BenchGamePayloads.Create(1, BenchPhase.Warmup, 0, 1024);
            if (commands.Length > 0)
            {
                await DriveAsync(SendGameAsync(0, game, cancellationToken).AsTask());
                return;
            }
            var gameRequest = RequestGameAsync(0, game, cancellationToken).AsTask();
            await DriveAsync(gameRequest);
            if (!BenchGamePayloads.HasExpectedStamp(await gameRequest, 1, BenchPhase.Warmup, 0))
                throw new InvalidOperationException(
                    "Raw JSON target probe returned an invalid payload."
                );
            return;
        }
        var payload = BenchMetricHeaders.CreatePayload(1024, 1, BenchPhase.Warmup, 0);
        if (commands.Length > 0)
        {
            await DriveAsync(SendAsync(0, payload, cancellationToken).AsTask());
            return;
        }
        var request = RequestAsync(0, payload, cancellationToken).AsTask();
        await DriveAsync(request);
        var reply = await request;
        if (
            !BenchMetricHeaders.TryDecode(reply, out var header)
            || !BenchMetricHeaders.IsExpected(header, 1, BenchPhase.Warmup, 1024, 0)
        )
            throw new InvalidOperationException("Raw target probe returned an invalid payload.");
    }

    public async ValueTask<BenchPayload> RequestAsync(
        int stream,
        BenchPayload payload,
        CancellationToken cancellationToken
    ) => await SubmitRequest(payload, cancellationToken).Reply;

    public BenchGameMessage CreateGamePayload(
        int payloadSize,
        uint runId,
        BenchPhase phase,
        ulong sequence
    ) => BenchGamePayloads.Create(runId, phase, sequence, payloadSize);

    public async ValueTask<BenchGameMessage> RequestGameAsync(
        int stream,
        BenchGameMessage payload,
        CancellationToken cancellationToken
    ) => await SubmitGameRequest(payload, cancellationToken).Reply;

    public RawGameRequestSubmission SubmitGameRequest(
        BenchGameMessage payload,
        CancellationToken cancellationToken
    )
    {
        Message? header = null;
        Message? body = null;
        try
        {
            header = Message.From(RawEnvelopeHeaders.JsonRequest);
            body = EncodeGamePayload(payload);
            var submission = request!.SubmitRequest(header, body, cancellationToken);
            return new RawGameRequestSubmission(
                submission.Result,
                submission.Admitted,
                DecodeGameReplyAsync(submission.Reply, header, body)
            );
        }
        catch
        {
            body?.Dispose();
            header?.Dispose();
            throw;
        }
    }

    public RawRequestSubmission SubmitRequest(
        BenchPayload payload,
        CancellationToken cancellationToken
    )
    {
        Message? header = null;
        Message? body = null;
        try
        {
            var payloadParts = CreatePayloadParts(payload, isRequest: true);
            header = payloadParts[0];
            body = payloadParts[1];
            ulong serviceCorrelation = 0;
#if ZLINK_DOTNET_LADDER_L3 || ZLINK_DOTNET_LADDER_L4
            if (encodeServiceWire)
            {
                serviceCorrelation = NextServiceCorrelation();
                var serviceHeader = ZLinkServiceWireCodec.EncodeApplicationMessage(
                    ServiceWireConstants.Command.ChannelRequest,
                    serviceCorrelation,
                    "bench",
                    hasMetadata: false
                );
                Message servicePayload;
                try
                {
                    servicePayload = ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipartMessage(
                        payloadParts
                    );
                }
                catch
                {
                    serviceHeader.Dispose();
                    throw;
                }
                header.Dispose();
                body.Dispose();
                header = serviceHeader;
                body = servicePayload;
            }
#endif
#if ZLINK_DOTNET_LADDER_L7
            if (operations is not null)
            {
                var registered = operations.SubmitRequest(
                    serviceCorrelation, requestTimeout, request!, header, body, cancellationToken
                );
                return new RawRequestSubmission(
                    registered.Submission.Result,
                    registered.Submission.Admitted,
                    DecodeRawReplyAsync(
                        registered.Reply, header, body, encodeEnvelopeHeaders, serviceCorrelation,
                        encodeTypedPayload
                    )
                );
            }
#endif
            RequestSubmission submission =
#if ZLINK_DOTNET_LADDER_L5
                submissionLane is not null
                    ? Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait.AwaitStateLane(
                        submissionLane.RunAsync(() => request!.SubmitRequest(header, body, cancellationToken)))
                    :
#endif
                request!.SubmitRequest(header, body, cancellationToken);
            return new RawRequestSubmission(
                submission.Result,
                submission.Admitted,
                DecodeRawReplyAsync(
                    submission.Reply,
                    header,
                    body,
                    encodeEnvelopeHeaders,
                    serviceCorrelation,
                    encodeTypedPayload
                )
            );
        }
        catch
        {
            body?.Dispose();
            header?.Dispose();
            throw;
        }
    }

    public void WaitRequestCompletion(int timeoutMs) => request!.WaitCompletion(timeoutMs);

    public Task DriveAsync(Task pending)
    {
        if (completionThread is null)
        {
            var socket = request ?? commands[0];
            while (!pending.IsCompleted)
                socket.WaitCompletion(BenchPolling.CompletionPollIntervalMs);
        }
        return pending;
    }

    public async ValueTask SendAsync(
        int stream,
        BenchPayload payload,
        CancellationToken cancellationToken
    )
    {
        Message? header = null;
        Message? body = null;
        try
        {
            var payloadParts = CreatePayloadParts(payload, isRequest: false);
            header = payloadParts[0];
            body = payloadParts[1];
#if ZLINK_DOTNET_LADDER_L3 || ZLINK_DOTNET_LADDER_L4
            if (encodeServiceWire)
            {
                var serviceHeader = ZLinkServiceWireCodec.EncodeApplicationMessage(
                    ServiceWireConstants.Command.ChannelSend,
                    0,
                    "bench",
                    hasMetadata: false
                );
                Message servicePayload;
                try
                {
                    servicePayload = ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipartMessage(
                        payloadParts
                    );
                }
                catch
                {
                    serviceHeader.Dispose();
                    throw;
                }
                header.Dispose();
                body.Dispose();
                header = serviceHeader;
                body = servicePayload;
            }
#endif
#if ZLINK_DOTNET_LADDER_L7
            if (operations is not null)
            {
                await operations.SubmitSendAsync(
                    commands[stream % commands.Length], header, body, cancellationToken
                );
                return;
            }
#endif
#if ZLINK_DOTNET_LADDER_L5
            if (submissionLane is not null)
            {
                var submission = await submissionLane.RunAsync<ValueTask>(() => commands[stream % commands.Length]
                    .SubmitSendAsync(header, body, cancellationToken));
                await submission;
                return;
            }
#endif
            await commands[stream % commands.Length]
                .SubmitSendAsync(header, body, cancellationToken);
        }
        finally
        {
            body?.Dispose();
            header?.Dispose();
        }
    }

    public async ValueTask SendGameAsync(
        int stream,
        BenchGameMessage payload,
        CancellationToken cancellationToken
    )
    {
        Message? header = null;
        Message? body = null;
        try
        {
            header = Message.From(RawEnvelopeHeaders.JsonRequest);
            body = EncodeGamePayload(payload);
            await commands[stream % commands.Length]
                .SubmitSendAsync(header, body, cancellationToken);
        }
        finally
        {
            body?.Dispose();
            header?.Dispose();
        }
    }

    public ValueTask DisposeAsync()
    {
#if ZLINK_DOTNET_LADDER_L7
        if (operations is not null)
            Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait.AwaitStateLane(operations.DisposeAsync());
#endif
#if ZLINK_DOTNET_LADDER_L5
        if (submissionLane is not null)
            Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait.AwaitStateLane(submissionLane.DisposeAsync());
#endif
        completionStopping.Cancel();
        completionThread?.Join(TimeSpan.FromSeconds(1));
        request?.Dispose();
        foreach (var command in commands)
            command.Dispose();
        context.Dispose();
        completionStopping.Dispose();
        return ValueTask.CompletedTask;
    }

    private void DriveCompletions()
    {
        while (!completionStopping.IsCancellationRequested)
        {
            request?.WaitCompletion(1);
            foreach (var command in commands)
                command.WaitCompletion(1);
        }
    }

    private IReadOnlyList<Message> CreatePayloadParts(BenchPayload payload, bool isRequest)
    {
#if ZLINK_DOTNET_LADDER_L4
        if (encodeTypedPayload)
        {
            var envelope = ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                isRequest ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                "bench",
                "BenchTypedPayload",
                isRequest ? requestTimeout : null
            );
            return ZLinkClientCallCodec.EncodeEnvelopeParts(
                envelope,
                new BenchTypedPayload(payload.Body.ToByteArray()),
                null
            );
        }
#endif
        return
        [
            CreateSendHeader(isRequest, isRequest ? requestTimeout : null),
            EncodeRawPayload(payload),
        ];
    }

    private static Message EncodeRawPayload(BenchPayload payload)
    {
        var body = Message.Allocate(payload.CalculateSize());
        try
        {
            RawWire.Encode(payload, body.AsSpan());
            return body;
        }
        catch (Exception)
        {
            body.Dispose();
            throw;
        }
    }

    private static Message EncodeGamePayload(BenchGameMessage payload)
    {
        var bytes = BenchGamePayloads.EncodeStandard(payload);
        var body = Message.Allocate(bytes.Length);
        bytes.CopyTo(body.AsSpan());
        return body;
    }

    private static async Task<BenchPayload> DecodeRawReplyAsync(
        Task<IReadOnlyList<Message>> replyTask,
        Message header,
        Message body,
        bool decodeEnvelopeHeader,
        ulong serviceCorrelation,
        bool typedPayload
    )
    {
        IReadOnlyList<Message>? parts = null;
        try
        {
            parts = await replyTask;
            if (parts.Count == 0)
                throw new InvalidOperationException("Raw request returned no reply parts.");
#if ZLINK_DOTNET_LADDER_L2
            if (decodeEnvelopeHeader && serviceCorrelation == 0)
                _ = ZLinkEnvelopeCodec.DecodeHeader(parts[0]);
#endif
#if ZLINK_DOTNET_LADDER_L3 || ZLINK_DOTNET_LADDER_L4
            if (serviceCorrelation != 0)
            {
                if (
                    parts.Count != 2
                    || !ZLinkServiceWireCodec.TryDecodeReply(
                        parts[0].AsReadOnlySpan(),
                        out var serviceReply,
                        out _
                    )
                    || serviceReply.Correlation != serviceCorrelation
                    || serviceReply.TerminalResult != 0
                    || serviceReply.FailureCode != 0
                    || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipartView(
                        parts[1],
                        out var replyParts
                    )
                )
                    throw new InvalidOperationException("Service wire reply was invalid.");
                if (replyParts.Count != 2)
                    throw new InvalidOperationException("Service wire reply payload was invalid.");
                var replyHeader = ZLinkEnvelopeCodec.DecodeHeader(replyParts);
#if ZLINK_DOTNET_LADDER_L4
                if (typedPayload)
                {
                    if (
                        replyHeader.Kind != ZLinkMessageKind.Response
                        || replyHeader.ContentType != ZLinkEnvelopeCodec.DefaultContentType
                    )
                        throw new InvalidOperationException("Typed JSON reply envelope was invalid.");
                    var typedReply = (BenchTypedPayload)ZLinkEnvelopeCodec.DecodeBody(
                            replyParts,
                            typeof(BenchTypedPayload),
                            replyHeader.ContentType,
                            null
                        )!;
                    return new BenchPayload { Body = ByteString.CopyFrom(typedReply.Body) };
                }
#endif
                return RawWire.Decode(replyParts.GetSpan(1));
            }
#endif
            return RawWire.Decode(
                parts.Count == 1 ? parts[0].AsReadOnlySpan() : parts[^1].AsReadOnlySpan()
            );
        }
        finally
        {
            if (parts is not null)
                foreach (var part in parts)
                    part.Dispose();
            body.Dispose();
            header.Dispose();
        }
    }

    private static async Task<BenchGameMessage> DecodeGameReplyAsync(
        Task<IReadOnlyList<Message>> replyTask,
        Message header,
        Message body
    )
    {
        IReadOnlyList<Message>? parts = null;
        try
        {
            parts = await replyTask;
            if (parts.Count == 0)
                throw new InvalidOperationException("Raw JSON request returned no reply parts.");
            return BenchGamePayloads.DecodeStandard(parts[^1].AsReadOnlySpan());
        }
        finally
        {
            if (parts is not null)
                foreach (var part in parts)
                    part.Dispose();
            body.Dispose();
            header.Dispose();
        }
    }

#if ZLINK_DOTNET_LADDER_L3 || ZLINK_DOTNET_LADDER_L4
    private ulong NextServiceCorrelation() => checked((ulong)Interlocked.Increment(ref nextServiceCorrelation));
#endif
}

internal readonly record struct RawRequestSubmission(
    SubmitResult Result,
    Task Admitted,
    Task<BenchPayload> Reply
);

internal readonly record struct RawGameRequestSubmission(
    SubmitResult Result,
    Task Admitted,
    Task<BenchGameMessage> Reply
);

internal sealed class RawBenchSocket : IDisposable
{
    private readonly IDealerSocket? dealer;
    private readonly IRouterSocket? router;
    private readonly RoutingId peer;
    private readonly IPoller completionPoller;
    private readonly PollEvent[] completionEvents = new PollEvent[1];

    private RawBenchSocket(IDealerSocket? dealer, IRouterSocket? router, RoutingId peer)
    {
        this.dealer = dealer;
        this.router = router;
        this.peer = peer;
        completionPoller = Systems.Zlink.Zlink.CreatePoller();
        try
        {
            completionPoller.Add(Socket, PollEventFlags.PollCompletion, 0);
        }
        catch
        {
            completionPoller.Dispose();
            throw;
        }
    }

    public static RawBenchSocket Create(
        IContext context,
        string mode,
        RoutingId self,
        RoutingId peer,
        string endpoint
    )
    {
        if (mode == "dealer")
        {
            var dealer = context.CreateDealerSocket();
            try
            {
                dealer.SetRoutingId(self);
                dealer.Connect(endpoint);
                return new RawBenchSocket(dealer, null, peer);
            }
            catch
            {
                dealer.Dispose();
                throw;
            }
        }
        var router = context.CreateRouterSocket();
        try
        {
            router.SetRoutingId(self);
            router.Connect(endpoint);
            return new RawBenchSocket(null, router, peer);
        }
        catch
        {
            router.Dispose();
            throw;
        }
    }

    public RequestOperation Request() => router is null ? dealer!.Request() : router.Request(peer);

    public SendOperation Send() => router is null ? dealer!.Send() : router.Send(peer);

    public IZlinkSocket Socket => router is not null ? (IZlinkSocket)router : dealer!;

    public void WaitCompletion(int timeoutMs)
    {
        _ = completionPoller.Wait(completionEvents, TimeSpan.FromMilliseconds(timeoutMs));
    }

    public RequestSubmission SubmitRequest(
        Message header,
        Message body,
        CancellationToken cancellationToken
    )
    {
        return Request().Message(header).Message(body).Async(cancellationToken);
    }

    public ValueTask SubmitSendAsync(
        Message header,
        Message body,
        CancellationToken cancellationToken
    )
    {
        SendSubmission submission = Send().Message(header).Message(body).Async(cancellationToken);
        if (submission.Result == SubmitResult.Backpressured)
            return new ValueTask(submission.Admitted);
        if (submission.Result != SubmitResult.Ok)
            throw new InvalidOperationException($"Raw send submit returned {submission.Result}.");
        return ValueTask.CompletedTask;
    }

    public void Dispose()
    {
        completionPoller.Dispose();
        dealer?.Dispose();
        router?.Dispose();
    }
}

internal sealed class SourceMetrics(int sampleLimit)
{
    private static readonly bool TraceErrors =
        Environment.GetEnvironmentVariable("ZLINK_BENCH_TRACE_ERRORS") == "1";
    private const int ErrorKindLimit = 8;
    private const int ErrorMessageLimit = 200;
    private readonly object gate = new();
    private readonly List<long> samples = new(sampleLimit);
    private readonly Dictionary<(string Type, string Message), long> errorSummary = [];
    private long submitted;
    private long completed;
    private long completedAtClose;
    private long activeDeadline;
    private long errors;
    private long inFlight;
    private long peakInFlight;
    private SourceResultSnapshot? terminalSnapshot;
    private long sampleCount;
    private long sampleSum;
    private long otherErrors;

    public BenchPhase Phase { get; private set; }
    public int SampleLimit => sampleLimit;

    public void Reset(long deadline, BenchPhase phase = BenchPhase.Active)
    {
        lock (gate)
        {
            submitted = completed = errors = inFlight = peakInFlight = 0;
            terminalSnapshot = null;
            completedAtClose = 0;
            activeDeadline = deadline;
            Phase = phase;
            sampleCount = sampleSum = 0;
            samples.Clear();
            errorSummary.Clear();
            otherErrors = 0;
        }
    }

    public long Begin()
    {
        var started = Stopwatch.GetTimestamp();
        lock (gate)
        {
            submitted++;
            inFlight++;
            peakInFlight = Math.Max(peakInFlight, inFlight);
        }
        return started;
    }

    public void Complete(long started, bool success, Exception? error = null)
    {
        Complete(started, success, error, Stopwatch.GetTimestamp());
    }

    internal void Complete(long started, bool success, Exception? error, long now, ulong? sequence = null)
    {
        var elapsed = (long)((now - started) * 1_000_000.0 / Stopwatch.Frequency);
        lock (gate)
        {
            if (terminalSnapshot is not null)
                return;
            inFlight--;
            if (success)
            {
                completed++;
            }
            else
            {
                errors++;
                if (error is not null)
                {
                    RecordError(error);
                    if (TraceErrors)
                        Console.Error.WriteLine(JsonSerializer.Serialize(new
                        {
                            diagnostic = "bench-request-error",
                            sequence,
                            phase = Phase.ToString(),
                            boundary = now < activeDeadline ? "window" : "drain",
                            timestamp = now,
                            deadline = activeDeadline,
                            utc = DateTimeOffset.UtcNow,
                            type = error.GetType().FullName,
                            statusCode = (error as RpcException)?.StatusCode.ToString(),
                            message = error.Message,
                            detail = (error as RpcException)?.Status.Detail,
                            inner = error.InnerException?.ToString(),
                        }));
                }
            }
            if (now < activeDeadline)
            {
                if (success)
                    completedAtClose++;
                sampleSum += elapsed;
                sampleCount++;
                if (samples.Count < sampleLimit)
                    samples.Add(elapsed);
            }
        }
    }

    public void Cancel()
    {
        lock (gate)
        {
            inFlight--;
        }
    }

    public void MergeFrom(SourceMetrics other)
    {
        var value = other.Result();
        lock (gate)
        {
            submitted += value.Submitted;
            completed += value.Completed;
            completedAtClose += value.CompletedAtClose;
            errors += value.Errors;
            inFlight += value.CurrentInFlight;
            peakInFlight += value.PeakInFlight;
            sampleCount += other.sampleCount;
            sampleSum += other.sampleSum;
            if (samples.Count < sampleLimit)
                samples.AddRange(other.samples.Take(sampleLimit - samples.Count));
            foreach (var entry in value.ErrorSummary)
            {
                var key = (entry.Type, entry.Message);
                if (errorSummary.TryGetValue(key, out var count))
                    errorSummary[key] = count + entry.Count;
                else if (errorSummary.Count < ErrorKindLimit)
                    errorSummary.Add(key, entry.Count);
                else
                    otherErrors += entry.Count;
            }
            otherErrors += value.OtherErrors;
        }
    }

    private void RecordError(Exception error)
    {
        var type = error.GetType().FullName ?? error.GetType().Name;
        var message = error.Message.Replace('\r', ' ').Replace('\n', ' ');
        if (message.Length > ErrorMessageLimit)
            message = message[..ErrorMessageLimit];
        var key = (type, message);
        if (errorSummary.TryGetValue(key, out var count))
        {
            errorSummary[key] = count + 1;
        }
        else if (errorSummary.Count < ErrorKindLimit)
        {
            errorSummary.Add(key, 1);
        }
        else
        {
            otherErrors++;
        }
    }

    public void FreezeTerminal()
    {
        lock (gate)
            terminalSnapshot ??= Result() with { Abandoned = inFlight };
    }

    public BenchCounterSnapshot Snapshot()
    {
        lock (gate)
        {
            if (terminalSnapshot is { } terminal)
                return new(
                    terminal.Submitted,
                    terminal.Completed,
                    terminal.Errors,
                    0,
                    terminal.CurrentInFlight,
                    terminal.PeakInFlight
                );
            return new(submitted, completed, errors, 0, inFlight, peakInFlight);
        }
    }

    public SourceResultSnapshot Result()
    {
        lock (gate)
        {
            if (terminalSnapshot is { } terminal)
                return terminal;
            var sorted = samples.ToArray();
            Array.Sort(sorted);
            return new SourceResultSnapshot(
                submitted,
                completed,
                completedAtClose,
                errors,
                inFlight,
                peakInFlight,
                0,
                errorSummary
                    .Select(static entry => new ClientErrorSummary(
                        entry.Key.Type,
                        entry.Key.Message,
                        entry.Value
                    ))
                    .ToArray(),
                otherErrors,
                sampleCount == 0 ? 0 : (double)sampleSum / sampleCount,
                Percentile(sorted, 0.95),
                Percentile(sorted, 0.99)
            );
        }
    }

    private static long Percentile(long[] sorted, double percentile)
    {
        if (sorted.Length == 0)
            return 0;
        return sorted[
            Math.Clamp((int)Math.Ceiling(percentile * sorted.Length) - 1, 0, sorted.Length - 1)
        ];
    }
}

internal sealed class Sequence
{
    private long value = -1;

    public ulong Next() => (ulong)Interlocked.Increment(ref value);
}

internal readonly record struct SourceResultSnapshot(
    long Submitted,
    long Completed,
    long CompletedAtClose,
    long Errors,
    long CurrentInFlight,
    long PeakInFlight,
    long Abandoned,
    IReadOnlyList<ClientErrorSummary> ErrorSummary,
    long OtherErrors,
    double MeanMicros,
    long P95Micros,
    long P99Micros
);

internal sealed record ClientErrorSummary(string Type, string Message, long Count);

internal readonly record struct ResourceSample(
    TimeSpan CpuStart,
    long AllocatedStart,
    long ThreadPoolStart
)
{
    public static ResourceSample Start() =>
        new(
            Process.GetCurrentProcess().TotalProcessorTime,
            GC.GetTotalAllocatedBytes(precise: true),
            ThreadPool.CompletedWorkItemCount
        );

    public ResourceResult Finish()
    {
        var process = Process.GetCurrentProcess();
        return new ResourceResult(
            Math.Max(0, (process.TotalProcessorTime - CpuStart).TotalSeconds),
            process.WorkingSet64 / 1024.0 / 1024.0,
            GC.GetTotalAllocatedBytes(precise: true) - AllocatedStart,
            ThreadPool.CompletedWorkItemCount - ThreadPoolStart
        );
    }
}

internal readonly record struct ResourceResult(
    double CpuSeconds,
    double WorkingSetMb,
    long AllocatedBytes,
    long ThreadPoolWorkItems
);

internal sealed record ActiveSnapshot(ResourceResult Source, BenchServerSnapshot Target);

internal sealed record StreamDescription(int count, int? inFlightPerStream, string implementation)
{
    public static StreamDescription For(string pattern, int requestWindow, int submitConcurrency) =>
        pattern switch
        {
            "request-serial" => new(1, 1, ".NET dedicated thread; one sequential loop"),
            "request-window" => new(
                1,
                requestWindow,
                ".NET Tasks sharing one logical-stream window"
            ),
            "request-backpressure" => new(
                submitConcurrency,
                null,
                ".NET dedicated thread per logical stream; no application in-flight cap"
            ),
            "send-saturation" => new(
                submitConcurrency,
                1,
                ".NET dedicated thread per logical stream"
            ),
            _ => throw new InvalidOperationException($"Unknown pattern {pattern}."),
        };
}

internal sealed record BenchReport(
    string schema,
    BenchMetadata metadata,
    IReadOnlyList<BenchCell> cells
);

internal sealed record BenchCellTrigger(
    string runId,
    string cellId,
    string pattern,
    int payloadBytes,
    int durationMs,
    int warmup,
    string endpoint,
    long receivedAtUnixMs
);

internal sealed record BenchCell(
    string implementation,
    string pattern,
    int payload_size,
    string role,
    BenchCellTrigger trigger,
    StreamDescription streams,
    object? target_stats,
    long submitted,
    long completed,
    long errors,
    long server_errors,
    double throughput_per_second,
    double bandwidth_mb_s,
    double latency_mean_ms,
    double latency_p95_ms,
    double latency_p99_ms,
    double client_cpu_percent,
    double client_memory_mb,
    double server_cpu_percent,
    double server_memory_mb,
    double client_cores,
    int client_parallelism_ceiling,
    string client_saturation_metric,
    long peak_in_flight,
    int? request_window,
    long abandoned,
    long? server_received_at_close,
    long completed_at_close,
    IReadOnlyList<ClientErrorSummary> client_error_summary,
    long client_error_other_count,
    long warmup_abandoned,
    long client_allocated_bytes,
    long server_allocated_bytes,
    long client_threadpool_work_items,
    long server_threadpool_work_items
)
{
    public double active_elapsed_ms => trigger.durationMs;

    public static BenchCell From(
        BenchResult result,
        BenchCellTrigger trigger,
        StreamDescription streams
    ) =>
        new(
            result.Implementation,
            result.Pattern,
            result.PayloadSize,
            "source",
            trigger,
            streams,
            null,
            result.Submitted,
            result.Completed,
            result.Errors,
            result.ServerErrors,
            result.Throughput,
            result.Throughput * result.PayloadSize / 1_000_000.0,
            result.EffectiveMeanMicros / 1000.0,
            result.EffectiveP95Micros / 1000.0,
            result.EffectiveP99Micros / 1000.0,
            result.CpuPercent(result.ClientCpuSeconds),
            result.ClientWorkingSetMb,
            result.CpuPercent(result.ServerCpuSeconds),
            result.ServerWorkingSetMb,
            result.ClientCores,
            result.ClientParallelismCeiling,
            "client_cores",
            result.PeakInFlight,
            result.RequestWindow,
            result.Abandoned,
            result.ServerReceivedAtClose,
            result.CompletedAtClose,
            result.ErrorSummary,
            result.OtherErrors,
            result.WarmupAbandoned,
            result.ClientAllocatedBytes,
            result.ServerAllocatedBytes,
            result.ClientThreadPoolWorkItems,
            result.ServerThreadPoolWorkItems
        );
}

internal sealed record BenchMetadata(
    DateTimeOffset GeneratedUtc,
    string Cpu,
    string Os,
    string DotNetSdk,
    string DotNetRuntime,
    string GrpcVersion,
    string ZLinkVersion,
    string Commit,
    string Configuration,
    string Implementation,
    int Warmup,
    int RequestWindow,
    int SubmitConcurrency,
    int LatencySampleLimit,
    int DrainBoundMs,
    string TriggerUrl,
    string StatsUrl,
    string TargetEndpoint,
    string? TargetCommandEndpoint,
    string TargetStatsUrl,
    string GrpcServerConfiguration,
    string RawSocket,
    string ResultJson,
    string ReportText
)
{
    public int LogicalCores => Environment.ProcessorCount;
    public int ClientParallelismCeiling => Environment.ProcessorCount;

    public static async Task<BenchMetadata> CreateAsync(
        BenchOptions options,
        BenchTriggerObservation trigger
    ) =>
        new(
            DateTimeOffset.UtcNow,
            CpuName(),
            RuntimeInformation.OSDescription,
            await RunCommandAsync("dotnet", "--version"),
            Environment.Version.ToString(),
            InformationalVersion(typeof(GrpcChannel).Assembly),
            typeof(Systems.Zlink.Zlink).Assembly.GetName().Version?.ToString() ?? "unknown",
            await RunCommandAsync("git", "rev-parse", "--short", "HEAD"),
            options.Configuration,
            options.Implementation,
            options.Warmup,
            trigger.requestWindow,
            trigger.submitConcurrency,
            options.LatencySampleLimit,
            options.DrainBoundMs,
            options.TriggerUrl,
            options.StatsUrl,
            options.TargetEndpoint,
            options.TargetCommandEndpoint,
            options.TargetStatsUrl,
            "ASP.NET Core gRPC on Kestrel HTTP/2 with language defaults; one channel/connection",
            options.RawSocket,
            Path.Combine(options.Output, "results.json"),
            options.ReportPath
        );

    private static async Task<string> RunCommandAsync(string fileName, params string[] args)
    {
        try
        {
            var info = new ProcessStartInfo(fileName)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            foreach (var arg in args)
                info.ArgumentList.Add(arg);
            using var process = Process.Start(info);
            if (process is null)
                return "unknown";
            var output = await process.StandardOutput.ReadToEndAsync();
            await process.WaitForExitAsync();
            return process.ExitCode == 0 ? output.Trim() : "unknown";
        }
        catch (Exception)
        {
            return "unknown";
        }
    }

    private static string InformationalVersion(Assembly assembly) =>
        assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
        ?? assembly.GetName().Version?.ToString()
        ?? "unknown";

    private static string CpuName()
    {
        const string cpuInfo = "/proc/cpuinfo";
        if (!File.Exists(cpuInfo))
            return RuntimeInformation.ProcessArchitecture.ToString();
        var line = File.ReadLines(cpuInfo)
            .FirstOrDefault(static value =>
                value.StartsWith("model name", StringComparison.OrdinalIgnoreCase)
            );
        var separator = line?.IndexOf(':') ?? -1;
        return separator >= 0
            ? line![(separator + 1)..].Trim()
            : RuntimeInformation.ProcessArchitecture.ToString();
    }
}

internal sealed record BenchResult(
    string Scenario,
    string Unit,
    int PayloadSize,
    double DurationSeconds,
    long Submitted,
    long Completed,
    long Errors,
    long ServerErrors,
    int Warmup,
    double Throughput,
    double MeanMicros,
    long P95Micros,
    long P99Micros,
    double? ServerMeanMicros,
    double? ServerP95Micros,
    double? ServerP99Micros,
    double ClientCpuSeconds,
    double ClientWorkingSetMb,
    double ServerCpuSeconds,
    double ServerWorkingSetMb,
    long PeakInFlight,
    int? RequestWindow,
    long Abandoned,
    long? ServerReceivedAtClose,
    long CompletedAtClose,
    IReadOnlyList<ClientErrorSummary> ErrorSummary,
    long OtherErrors,
    long ClientAllocatedBytes,
    long ServerAllocatedBytes,
    long ClientThreadPoolWorkItems,
    long ServerThreadPoolWorkItems
)
{
    public string Pattern => Scenario[(Implementation.Length + 1)..];
    public string Implementation =>
        Scenario.StartsWith("zlink-framework-dotnet-json-", StringComparison.Ordinal)
            ? "zlink-framework-dotnet-json"
        : Scenario.StartsWith("zlink-dotnet-json-", StringComparison.Ordinal) ? "zlink-dotnet-json"
        : Scenario.StartsWith("zlink-framework-dotnet-", StringComparison.Ordinal)
            ? "zlink-framework-dotnet"
        : Scenario.StartsWith("zlink-dotnet-", StringComparison.Ordinal) ? "zlink-dotnet"
        : "grpc-dotnet";
    public double EffectiveMeanMicros => ServerMeanMicros ?? MeanMicros;
    public double EffectiveP95Micros => ServerP95Micros ?? P95Micros;
    public double EffectiveP99Micros => ServerP99Micros ?? P99Micros;
    public double ClientCores => ClientCpuSeconds / Math.Max(0.001, DurationSeconds);
    public long WarmupAbandoned { get; init; }
    public int ClientParallelismCeiling => Environment.ProcessorCount;

    public IEnumerable<string> PerfLines
    {
        get
        {
            yield return Line("throughput", Throughput);
            yield return Line("bandwidth", Throughput * PayloadSize / 1_000_000.0);
            yield return Line("latency", EffectiveMeanMicros / 1000.0);
            yield return Line("latency_p95", EffectiveP95Micros / 1000.0);
            yield return Line("latency_p99", EffectiveP99Micros / 1000.0);
            yield return Line("client_cpu_percent", CpuPercent(ClientCpuSeconds));
            yield return Line("client_memory_mb", ClientWorkingSetMb);
            yield return Line("server_cpu_percent", CpuPercent(ServerCpuSeconds));
            yield return Line("server_memory_mb", ServerWorkingSetMb);
        }
    }

    public double CpuPercent(double seconds) =>
        seconds / Math.Max(0.001, DurationSeconds) / Environment.ProcessorCount * 100.0;

    private string Line(string metric, double value) =>
        $"RESULT,current,{Scenario},local,{PayloadSize},{metric},{value:F3}";
}

internal sealed record BenchOptions(
    string Implementation,
    string Scenario,
    int PayloadSize,
    int RequestWindow,
    int SubmitConcurrency,
    int LatencySampleLimit,
    int Warmup,
    int DrainBoundMs,
    string TriggerUrl,
    string StatsUrl,
    string TargetEndpoint,
    string? TargetCommandEndpoint,
    string TargetStatsUrl,
    string RawSocket,
    string Output,
    string ReportFile,
    string Configuration,
    TimeSpan Timeout
)
{
    public string ReportPath =>
        Path.IsPathRooted(ReportFile) ? ReportFile : Path.Combine(Output, ReportFile);

    public static BenchOptions Parse(string[] args) =>
        new(
            Value(args, "--implementation")
                ?? throw new ArgumentException("--implementation is required."),
            Value(args, "--scenario") ?? throw new ArgumentException("--scenario is required."),
            ParseInt(Value(args, "--payload-size"), 1024),
            ParseInt(Value(args, "--request-window"), 100),
            ParseInt(Value(args, "--submit-concurrency"), 8),
            ParseInt(Value(args, "--latency-sample-limit"), 200_000),
            ParseInt(Value(args, "--warmup-seconds"), 30),
            ParseInt(Value(args, "--drain-bound-ms"), 30_000),
            Value(args, "--trigger-url")
                ?? throw new ArgumentException("--trigger-url is required."),
            Value(args, "--stats-url") ?? throw new ArgumentException("--stats-url is required."),
            Value(args, "--target-endpoint")
                ?? throw new ArgumentException("--target-endpoint is required."),
            Value(args, "--target-command-endpoint"),
            Value(args, "--target-stats-url")
                ?? throw new ArgumentException("--target-stats-url is required."),
            Value(args, "--raw-socket")
                ?? Environment.GetEnvironmentVariable("RAW_SOCKET")
                ?? "router",
            Value(args, "--output") ?? "log/latest",
            Value(args, "--report-file") ?? "report.txt",
            Value(args, "--configuration")
                ?? Environment.GetEnvironmentVariable("CONFIGURATION")
                ?? "Release",
            TimeSpan.FromSeconds(ParseInt(Value(args, "--timeout-seconds"), 300))
        );

    public void Validate()
    {
        if (
            Implementation
            is not (
                "grpc-dotnet"
                or "zlink-dotnet"
                or "zlink-framework-dotnet"
                or "zlink-dotnet-json"
                or "zlink-framework-dotnet-json"
            )
        )
            throw new InvalidOperationException("Unknown implementation.");
        if (
            (Implementation is "zlink-dotnet-json" or "zlink-framework-dotnet-json")
            && PayloadSize is not (1024 or 4096)
        )
            throw new InvalidOperationException(
                $"{Implementation} supports payload sizes 1024 and 4096 only; received {PayloadSize}."
            );
        if (
            Scenario
            is not (
                "request-serial"
                or "request-window"
                or "request-backpressure"
                or "send-saturation"
            )
        )
            throw new InvalidOperationException("Unknown scenario.");
        if (
            PayloadSize < BenchMetricHeaders.HeaderSize
            || RequestWindow <= 0
            || SubmitConcurrency <= 0
            || LatencySampleLimit <= 0
            || Warmup < 0
            || DrainBoundMs <= 0
            || Timeout <= TimeSpan.Zero
        )
            throw new InvalidOperationException("Numeric benchmark options are invalid.");
        if (RawSocket is not ("router" or "dealer"))
            throw new InvalidOperationException("RAW_SOCKET must be router or dealer.");
        ValidateHttp(TriggerUrl, nameof(TriggerUrl));
        ValidateHttp(StatsUrl, nameof(StatsUrl));
        ValidateHttp(TargetStatsUrl, nameof(TargetStatsUrl));
        if (Implementation == "grpc-dotnet")
            ValidateHttp(TargetEndpoint, nameof(TargetEndpoint));
        else
            ValidateTcp(TargetEndpoint, nameof(TargetEndpoint));
        if (Implementation is "zlink-dotnet" or "zlink-dotnet-json")
        {
            if (TargetCommandEndpoint is null)
                throw new InvalidOperationException("Raw target command endpoint is required.");
            ValidateTcp(TargetCommandEndpoint, nameof(TargetCommandEndpoint));
        }
    }

    public void Validate(BenchTriggerRequest request)
    {
        if (
            request.pattern != Scenario
            || request.payloadBytes != PayloadSize
            || request.requestWindow != RequestWindow
            || request.submitConcurrency != SubmitConcurrency
        )
            throw new InvalidOperationException(
                "Trigger values do not match the runner-owned cell configuration."
            );
    }

    private static string? Value(string[] args, string name)
    {
        for (var index = 0; index < args.Length - 1; index++)
            if (args[index] == name)
                return args[index + 1];
        return null;
    }

    private static int ParseInt(string? value, int fallback) =>
        int.TryParse(value, out var parsed) ? parsed : fallback;

    private static void ValidateHttp(string value, string name)
    {
        if (
            !Uri.TryCreate(value, UriKind.Absolute, out var uri)
            || uri.Scheme != "http"
            || !IsLoopback(uri.Host)
        )
            throw new InvalidOperationException($"{name} must be an HTTP loopback URL.");
    }

    private static void ValidateTcp(string value, string name)
    {
        if (
            !Uri.TryCreate(value, UriKind.Absolute, out var uri)
            || uri.Scheme != "tcp"
            || !IsLoopback(uri.Host)
        )
            throw new InvalidOperationException($"{name} must be a TCP loopback endpoint.");
    }

    private static bool IsLoopback(string host) =>
        host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
        || IPAddress.TryParse(host, out var address) && IPAddress.IsLoopback(address);
}

internal static class BenchJson
{
    public static JsonSerializerOptions Options { get; } =
        new(JsonSerializerDefaults.Web)
        {
            WriteIndented = true,
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        };
}
