using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Locations.Etcd;

namespace ZLink.Framework.Perf;

public static class ServerApplication
{
    private static readonly JsonSerializerOptions ServerJson = CreateServerJson();

    private static JsonSerializerOptions CreateServerJson()
    {
        var options = new JsonSerializerOptions(PerfJson.Options);
        options.Converters.Add(new RoutingIdObservationConverter());
        return options;
    }

    public static RoleConfig ReadConfig(string[] args)
    {
        if (args.Length != 2 || args[0] != "--config")
            throw new ArgumentException("Server requires --config <file> only.");
        var config = PerfJson.Read<RoleConfig>(File.ReadAllText(args[1]));
        return config;
    }

    public static WebApplicationBuilder Builder(
        RoleConfig config,
        Action<IZLinkFrameworkOptions> configure
    )
    {
        var builder = WebApplication.CreateBuilder(["--hostBuilder:reloadConfigOnChange=false"]);
        builder.Logging.ClearProviders();
        builder.Logging.AddConsole();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.ConfigureKestrel(server =>
        {
            server.Listen(System.Net.IPAddress.Loopback, new Uri(config.metricsUrl).Port);
            server.Listen(
                System.Net.IPAddress.Loopback,
                new Uri(config.applicationTriggerUrl).Port
            );
        });
        builder.Services.AddSingleton(config);
        builder.Services.AddSingleton(new Measurement(config, config.source));
        builder.Services.AddSingleton<PublicMetricCollector>();
        if (config.diagnostics is not null)
        {
            if (config.diagnostics.level != "Normal")
                throw new ArgumentException("Diagnostic runs use Normal message-flow tracing.");
            builder.Services.AddSingleton(_ => new MessageFlowFileListener(
                config.diagnostics.flowFile
            ));
        }
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.DefaultRequestTimeout = TimeSpan.FromMilliseconds(
                config.workload.setupTimeoutMs
            );
            options
                .ConfigureDispatch()
                .Diagnostics.SetLevel(
                    config.diagnostics is null
                        ? ZLinkDiagnosticsLevel.Off
                        : ZLinkDiagnosticsLevel.Normal
                );
            options.ConfigureNetwork().BindHost = "127.0.0.1";
            options.ConfigureNetwork().AdvertiseHost = "127.0.0.1";
            // Perf spec §20: each Store cell uses the namespace initialized by its own Location server.
            if (config.store is not null)
                options.AddLocationStore(
                    new ZLinkEtcdLocationStore(etcd =>
                    {
                        etcd.Endpoints.Add(config.store.endpoint);
                        etcd.Namespace = config.store.@namespace;
                    })
                );
            configure(options);
        });
        return builder;
    }

    public static void Map(WebApplication app, Func<Task>? workload = null)
    {
        var config = app.Services.GetRequiredService<RoleConfig>();
        var measurement = app.Services.GetRequiredService<Measurement>();
        var coreVersion = global::Systems.Zlink.Zlink.Version();
        measurement.CoreVersion = $"{coreVersion.Major}.{coreVersion.Minor}.{coreVersion.Patch}";
        var runtime = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var provider = app.Services.GetRequiredService<PublicMetricCollector>();
        app.Lifetime.ApplicationStarted.Register(() =>
        {
            if (app.Urls.Count != 2)
                throw new InvalidOperationException(
                    "Admin and trigger require two bound HTTP listeners."
                );
            var path = config.provenance["startupFile"]!.ToString()!;
            File.WriteAllText(
                path + ".tmp",
                PerfJson.Write(
                    new
                    {
                        config.role,
                        config.roleInstance,
                        metricsUrl = app.Urls.First(),
                        applicationTriggerUrl = app.Urls.Last() + "/app/perf/start",
                    }
                )
            );
            File.Move(path + ".tmp", path);
        });
        if (config.diagnostics is not null)
            _ = app.Services.GetRequiredService<MessageFlowFileListener>();
        measurement.SamplePublicState = () =>
        {
            var status = runtime.Status;
            return new
            {
                observedTicks = DecimalText.Of(PerfClock.Now),
                status.State,
                status.IsReady,
                status.AcceptingWork,
                status.Capacity.ApplicationJobQueue.PressureState,
            };
        };
        app.Use(
            async (context, next) =>
            {
                var correctPort = context.Request.Path.StartsWithSegments("/perf")
                    ? new Uri(app.Urls.First()).Port
                    : new Uri(app.Urls.Last()).Port;
                if (context.Connection.LocalPort != correctPort)
                {
                    context.Response.StatusCode = 404;
                    return;
                }
                await next(context);
            }
        );
        app.MapGet("/perf/ready", () => Json(Ready(app.Services)));
        app.MapGet(
            "/perf/stats",
            (HttpContext context) =>
            {
                // The runner's last read of a phase (?final=1) collects its final snapshot.
                measurement.FinalSnapshot = context.Request.Query.ContainsKey("final");
                return Json(
                    measurement.Snapshot(PublicStatus(app.Services)) with
                    {
                        publicMetrics = provider.Snapshot(),
                    }
                );
            }
        );
        app.MapPost(
            "/perf/reset",
            async (HttpContext context) =>
            {
                try
                {
                    var request = await Read<ResetRequest>(context);
                    var reply = measurement.Reset(
                        request,
                        () =>
                        {
                            runtime.ResetCapacityMetrics();
                            return runtime.Status.Capacity.MeasurementEpoch;
                        }
                    );
                    return Json(reply, reply.ok ? 200 : 409);
                }
                catch (JsonException error)
                {
                    return Json(new { reason = error.Message }, 400);
                }
            }
        );
        app.MapPost(
            "/app/perf/start",
            async (HttpContext context) =>
            {
                try
                {
                    var request = await Read<PerfTriggerRequest>(context);
                    DecimalText.U64(request.resetSeq);
                    var ready = Ready(app.Services);
                    // §16.1: warmup starts after infrastructure and objects; only the measured barrier needs consumersReady (PS marker).
                    if (
                        !(
                            request.phase == "warmup"
                                ? ready.infrastructureReady && ready.objectsReady
                                : ready.ready
                        )
                    )
                        return Json(
                            new { reason = "Readiness evidence is incomplete.", ready },
                            409
                        );
                    var reply = measurement.Start(request, workload);
                    return Json(reply, reply.accepted ? 200 : 409);
                }
                catch (JsonException error)
                {
                    return Json(new { reason = error.Message }, 400);
                }
            }
        );
    }

    private static async Task<T> Read<T>(HttpContext context)
    {
        using var reader = new StreamReader(context.Request.Body);
        var value = PerfJson.Read<T>(await reader.ReadToEndAsync(context.RequestAborted));
        if (
            value is ResetRequest reset && (reset.runId is null || reset.cellId is null)
            || value is Identity identity
                && (identity.runId is null || identity.cellId is null || identity.phase is null)
        )
            throw new JsonException("Identity text fields must be non-null JSON strings.");
        return value;
    }

    public static IResult Json<T>(T value, int status = 200) =>
        Results.Json(value, ServerJson, statusCode: status);

    public static object PublicStatus(IServiceProvider services)
    {
        var config = services.GetRequiredService<RoleConfig>();
        var host = services.GetRequiredService<IZLinkFrameworkRuntime>().Status;
        var topology = ObservedTopology(services);
        if (topology == "routemesh")
            return new
            {
                host,
                routeMesh = services
                    .GetRequiredService<IZLinkRouteMeshRuntime>()
                    .GetStatus(config.meshName!),
            };
        if (topology == "clientserver")
            return new
            {
                host,
                clientServer = services
                    .GetRequiredService<IZLinkClientServerRuntime>()
                    .GetStatus(config.channelName!),
            };
        return new { host };
    }

    private static string? ObservedTopology(IServiceProvider services) =>
        services.GetRequiredService<RoleConfig>().topology;

    private static Dictionary<string, string> BoundTransportEndpoints(
        RoleConfig config,
        IZLinkFrameworkRuntime runtime
    )
    {
        Dictionary<string, string> endpoints = new(StringComparer.Ordinal);
        foreach (var key in config.transportEndpoints.Keys)
        {
            var (kind, name) = key switch
            {
                "stream" => (ZLinkListenerKind.Stream, "perf-session"),
                "mesh" => (ZLinkListenerKind.RouteMesh, config.meshName!),
                "clientserver" => (ZLinkListenerKind.ClientServer, config.channelName!),
                "fanout" => (ZLinkListenerKind.Fanout, config.channelName!),
                _ => throw new InvalidOperationException($"Unknown perf listener key '{key}'."),
            };
            endpoints.Add(key, runtime.GetListenerStatus(kind, name).Endpoint);
        }
        return endpoints;
    }

    public static PerfReady Ready(IServiceProvider services)
    {
        var config = services.GetRequiredService<RoleConfig>();
        var measurement = services.GetRequiredService<Measurement>();
        var frameworkRuntime = services.GetRequiredService<IZLinkFrameworkRuntime>();
        var host = frameworkRuntime.Status;
        var infrastructure = host.IsReady;
        var topology = ObservedTopology(services);
        if (topology == "routemesh")
        {
            var mesh = services
                .GetRequiredService<IZLinkRouteMeshRuntime>()
                .GetStatus(config.meshName!);
            // Channel messaging §3: RouteMesh excludes the sending node itself from candidates.
            // Only the source needs a selectable remote target; the receiver proves dispatch by echo. A source that is
            // itself the only Server of its return ChannelName (send/send, §10.4) has no remote target by design;
            // the coordinator states that in the role config (awaitRemoteTargets=false).
            infrastructure &=
                mesh.IsReady
                && (
                    !config.source
                    || !config.awaitRemoteTargets
                    || mesh.Channels.Any(c =>
                        c.ChannelName == config.channelName && c.IsReady && c.ReadyTargetCount > 0
                    )
                );
        }
        else if (topology == "clientserver")
        {
            var channel = services
                .GetRequiredService<IZLinkClientServerRuntime>()
                .GetStatus(config.channelName!);
            infrastructure &= channel.IsReady && channel.ReadyTargetCount > 0;
        }
        if (config.objectRole == "ObjectClient" && config.meshName is not null)
            infrastructure &=
                services
                    .GetRequiredService<IZLinkRouteMeshRuntime>()
                    .GetStatus(config.meshName)
                    .ReadyPeerCount > 0;
        var transportEndpoints = infrastructure
            ? BoundTransportEndpoints(config, frameworkRuntime)
            : new Dictionary<string, string>(StringComparer.Ordinal);
        var probe = measurement.SetupEvidence.Length > 0;
        // A role without this cell's public create/bind result registers ObjectsReadiness; baselines have none.
        var objects = services.GetService<ObjectsReadiness>();
        var objectsReady = objects?.Ready ?? true;
        List<object> evidence =
        [
            new
            {
                kind = "publicStatus",
                source = "public Framework runtime status",
                observedValue = PublicStatus(services),
            },
        ];
        if (transportEndpoints.Count > 0)
            evidence.Add(
                new
                {
                    kind = "boundTransportEndpoints",
                    source = "public Framework listener status",
                    observedValue = transportEndpoints,
                }
            );
        if (objects is not null)
            evidence.AddRange(objects.Evidence);
        evidence.AddRange(measurement.SetupEvidence);
        evidence.AddRange(measurement.ErrorEvidence);
        List<string> reasons = [];
        if (!infrastructure)
            reasons.Add("Public host/channel/listener infrastructure is not ready.");
        if (!objectsReady)
            reasons.Add(objects!.Reason);
        if (!probe)
            reasons.Add("No successful typed probe echo has been observed.");
        if (measurement.HasErrors)
            reasons.Add("Application preparation or phase failed.");
        return new(
            config.runId,
            config.cellId,
            config.role,
            config.roleInstance,
            infrastructure,
            objectsReady,
            probe,
            infrastructure && objectsReady && probe && !measurement.HasErrors,
            PerfClock.UnixMs,
            evidence.ToArray(),
            reasons.ToArray()
        );
    }
}

public sealed class RoutingIdObservationConverter : JsonConverter<RoutingId>
{
    public override RoutingId Read(
        ref Utf8JsonReader reader,
        Type typeToConvert,
        JsonSerializerOptions options
    ) => throw new NotSupportedException("RoutingId observation is output-only.");

    public override void Write(
        Utf8JsonWriter writer,
        RoutingId value,
        JsonSerializerOptions options
    ) => writer.WriteStringValue(value.ToHex());
}
