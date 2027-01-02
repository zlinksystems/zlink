using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Contracts.Configuration;

namespace MyGame.Shared;

public static class NodeControl
{
    private static async Task WaitForServingAsync(
        IZLinkFrameworkRuntime runtime,
        CancellationToken cancellationToken
    )
    {
        await foreach (var observed in runtime.ObserveAsync(cancellationToken))
        {
            if (observed.Loss.DiscardedTerminalCount != 0)
                throw new InvalidOperationException("Startup observation lost.");
            if (observed.Status.State == ZLinkFrameworkRuntimeState.Serving)
                return;
            if (observed.Status.State != ZLinkFrameworkRuntimeState.Preparing)
                throw new InvalidOperationException(
                    $"Runtime startup failed: {observed.Status.State}"
                );
        }
        throw new InvalidOperationException("Runtime observation ended before Serving.");
    }

    public static async Task RunAsync(
        IHost host,
        StartupSummary startup,
        Func<CancellationToken, Task>? initialize = null
    )
    {
        using var lifetime = new CancellationTokenSource();
        await host.StartAsync(lifetime.Token);
        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        await WaitForServingAsync(runtime, lifetime.Token);
        if (initialize is not null)
            await initialize(lifetime.Token);

        string mesh = "";
        string? stream = null;
        var listenerEntries = new List<string>();
        foreach (var (kind, name) in startup.Listeners)
        {
            var endpoint = runtime.GetListenerStatus(kind, name).Endpoint;
            listenerEntries.Add($"{name}={endpoint}");
            switch (kind)
            {
                case ZLinkListenerKind.RouteMesh:
                    mesh = endpoint;
                    break;
                case ZLinkListenerKind.Stream:
                    stream = endpoint;
                    break;
            }
        }

        var logger = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("MyGame");
        logger.LogInformation(
            "Started layout={Layout} store={Store} roles={Roles} listeners={Listeners}",
            startup.Layout,
            startup.StoreKind,
            string.Join(",", startup.Roles),
            string.Join(",", listenerEntries)
        );

        Console.WriteLine(
            NodeProtocol.ReadyPrefix
                + JsonSerializer.Serialize(
                    new NodeReady(startup.NodeId, mesh, stream),
                    new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase }
                )
        );

        while (await Console.In.ReadLineAsync(lifetime.Token) is { } command)
        {
            switch (command.Trim())
            {
                case NodeProtocol.Drain:
                    Console.WriteLine(NodeProtocol.RelocationRequested);
                    var relocation = runtime
                        .RelocateAsync(
                            new ZLinkFrameworkRelocationOptions
                            {
                                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            },
                            lifetime.Token
                        )
                        .AsTask();
                    var result = await relocation;
                    if (result.Outcome != ZLinkFrameworkRelocationOutcome.Relocated)
                        throw new InvalidOperationException(
                            $"Host relocation blocked: {result.Reason}."
                        );
                    Console.WriteLine(NodeProtocol.Relocated);
                    await foreach (var observed in runtime.ObserveAsync(lifetime.Token))
                    {
                        if (!observed.Status.SafeToShutdown)
                            continue;
                        Console.WriteLine(NodeProtocol.SafeToShutdown);
                        break;
                    }
                    break;
                case NodeProtocol.Shutdown:
                    var stopped = await runtime.ShutdownAsync(cancellationToken: lifetime.Token);
                    if (stopped.Outcome != ZLinkFrameworkTerminationOutcome.Stopped)
                        throw new InvalidOperationException(
                            $"Host shutdown failed: {stopped.Reason}."
                        );
                    await host.StopAsync(lifetime.Token);
                    return;
                default:
                    throw new InvalidDataException($"Unknown node command '{command}'.");
            }
        }
        await host.WaitForShutdownAsync(lifetime.Token);
    }
}
