using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Zlink.Framework.AspNetCore;

internal static class ZLinkFrameworkServiceRegistrar
{
    public static IServiceCollection AddFrameworkRuntime(
        IServiceCollection services,
        ZLinkFrameworkRegistration registration
    )
    {
        return services
            .AddScannedHandlers(registration)
            .AddCoreRuntime(registration)
            .AddPublicClients(registration)
            .AddApplicationServices(registration)
            .AddLocationRuntime(registration);
    }

    private static IServiceCollection AddScannedHandlers(
        this IServiceCollection services,
        ZLinkFrameworkRegistration registration
    )
    {
        foreach (var endpoint in registration.ScannedHandlerCatalog.ChannelEndpoints)
        {
            services.TryAddTransient(endpoint.DeclaringType);
            services.AddSingleton(endpoint);
        }

        foreach (var channel in registration.Channels.Values)
            AddExplicitChannelHandlers(services, channel);

        return services;
    }

    private static void AddExplicitChannelHandlers(
        IServiceCollection services,
        ZLinkChannelRegistration channel
    )
    {
        foreach (var handler in channel.SendHandlers)
            AddExplicitChannelHandler(
                services,
                channel.ChannelName,
                handler,
                typeof(IZLinkSendHandler<>).MakeGenericType(handler.MessageType),
                ZLinkMessageKind.Command
            );

        foreach (var handler in channel.RequestHandlers)
            AddExplicitChannelHandler(
                services,
                channel.ChannelName,
                handler,
                typeof(IZLinkRequestHandler<,>).MakeGenericType(
                    handler.MessageType,
                    handler.ReplyType!
                ),
                ZLinkMessageKind.Request
            );

        foreach (var handler in channel.PublishHandlers)
            AddExplicitChannelHandler(
                services,
                channel.ChannelName,
                handler,
                typeof(IZLinkFanoutHandler<>).MakeGenericType(handler.MessageType),
                ZLinkMessageKind.Publish
            );
    }

    private static void AddExplicitChannelHandler(
        IServiceCollection services,
        string channelName,
        ZLinkChannelHandlerRegistration handler,
        Type handlerInterface,
        ZLinkMessageKind kind
    )
    {
        services.TryAddTransient(handler.HandlerType);
        services.AddSingleton(
            ZLinkHandlerScanner.CreateExplicitInterfaceDescriptor(
                handler.HandlerType,
                handlerInterface,
                kind,
                channelName,
                handler.PacketName
            )
        );
    }

    private static IServiceCollection AddCoreRuntime(
        this IServiceCollection services,
        ZLinkFrameworkRegistration registration
    )
    {
        services.AddSingleton(_ => registration.CreateHostRegistration());
        services.TryAddSingleton<ZLinkDrainAdmissionGate>();
        services.TryAddSingleton<IZLinkBackendAdapterFactory>(
            provider => new ZLinkDotNetBackendAdapterFactory(
                provider.GetService<ILoggerFactory>(),
                provider.GetService<ZLinkTelemetrySubmission>(),
                provider.GetRequiredService<ZLinkDrainAdmissionGate>()
            )
        );
        services.TryAddSingleton<ZLinkMessageFlowLogger>(provider =>
        {
            var factoryDescriptor = services.LastOrDefault(static descriptor =>
                descriptor.ServiceType == typeof(ILoggerFactory) && !descriptor.IsKeyedService
            );
            if (factoryDescriptor is null)
                return new ZLinkMessageFlowLogger(NullLogger.Instance);

            if (
                factoryDescriptor.ImplementationType == typeof(LoggerFactory)
                && !services.Any(static descriptor =>
                    descriptor.ServiceType == typeof(ILoggerProvider) && !descriptor.IsKeyedService
                )
            )
                return new ZLinkMessageFlowLogger(NullLogger.Instance);

            return new ZLinkMessageFlowLogger(
                provider
                    .GetRequiredService<ILoggerFactory>()
                    .CreateLogger(ZLinkMessageFlowTracer.LoggerCategory)
            );
        });

        services.TryAddScoped<ZLinkRemoteActorReplyRelayHandler>();
        registration.DispatchOptions.Diagnostics.LiveLevel ??= new ZLinkDiagnosticsLevelCell(
            registration.DispatchOptions.Diagnostics.ConfiguredLevel
        );
        ZLinkTelemetry.SetDiagnosticsLevel(registration.DispatchOptions.Diagnostics.EffectiveLevel);
        services.TryAddSingleton(static provider => new ZLinkHandlerRegistry(
            provider.GetServices<ZLinkHandlerEndpointDescriptor>()
        ));
        services.TryAddSingleton<ZLinkTelemetrySubmission>();
        services.TryAddSingleton(provider => new ZLinkHandlerDispatcher(
            provider.GetRequiredService<IServiceScopeFactory>(),
            registration,
            new ZLinkDispatchErrorReporter(
                registration.DispatchOptions,
                ZLinkMessageFlowTracer.GetLogger(provider),
                submission: provider.GetRequiredService<ZLinkTelemetrySubmission>()
            )
        ));
        services.TryAddSingleton<ZLinkFrameworkHostLifecycleState>();
        services.AddSingleton(static provider => new ZLinkAutoConnectLifecycleCoordinator(
            provider.GetService<ZLinkLocationAutoConnectHost>()
        ));
        services.AddSingleton(static provider => new ZLinkFrameworkRuntime(
            provider,
            provider.GetRequiredService<IZLinkBackendAdapterFactory>(),
            provider.GetRequiredService<ZLinkFrameworkRegistration>(),
            provider.GetRequiredService<ZLinkHandlerRegistry>(),
            provider.GetRequiredService<ZLinkHandlerDispatcher>()
        ));
        services.TryAddSingleton<ZLinkSpotRetireTargetRuntime>();
        services.TryAddSingleton<IZLinkSpotRetireTarget>(static provider =>
            provider.GetRequiredService<ZLinkSpotRetireTargetRuntime>()
        );
        services.AddSingleton<IZLinkMessageMetadataPolicy, ZLinkMessageMetadataPolicy>();
        services.TryAddSingleton<IZLinkDrainExecutor>(provider => new ZLinkFrameworkDrainExecutor(
            provider.GetRequiredService<ZLinkFrameworkRuntime>(),
            provider.GetRequiredService<ZLinkRouteMeshRuntimeService>(),
            registration.Locations.Options,
            provider.GetService<ZLinkLocationAutoConnectHost>(),
            provider.GetService<ZLinkLocationRuntime>(),
            provider.GetService<ILogger<ZLinkFrameworkDrainExecutor>>()
        ));
        services.TryAddSingleton<ZLinkDrainCoordinator>(
            static provider => new ZLinkDrainCoordinator(
                provider.GetRequiredService<ZLinkDrainAdmissionGate>(),
                provider.GetRequiredService<IZLinkDrainExecutor>(),
                flowCaptureEnabled: () =>
                    provider.GetRequiredService<ZLinkFrameworkRuntime>().Flow.CaptureEnabled,
                logger: provider.GetService<ILogger<ZLinkDrainCoordinator>>(),
                snapshotUnfinished: provider
                    .GetRequiredService<ZLinkFrameworkRuntime>()
                    .SnapshotUnfinishedOperationsAsync,
                traceUnfinished: provider
                    .GetRequiredService<ZLinkFrameworkRuntime>()
                    .TraceUnfinishedDrain,
                telemetrySubmission: provider.GetRequiredService<ZLinkTelemetrySubmission>()
            )
        );
        services.TryAddSingleton<ZLinkFrameworkMaintenanceRuntime>(
            provider => new ZLinkFrameworkMaintenanceRuntime(
                provider.GetRequiredService<ZLinkFrameworkRuntime>().ErrorSink,
                provider.GetRequiredService<ZLinkDrainCoordinator>(),
                provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>(),
                provider.GetRequiredService<ZLinkFrameworkRuntime>().PreflightRetireAsync,
                provider.GetRequiredService<ZLinkFrameworkRuntime>().PublishRetiringAsync,
                (kind, name) =>
                    provider
                        .GetRequiredService<ZLinkFrameworkRuntime>()
                        .GetListenerStatus(kind, name),
                registration.ApplicationVersion,
                acceptingWorkSnapshot: () =>
                    provider.GetRequiredService<ZLinkFrameworkRuntime>().IsAcceptingApplicationWork,
                capacitySnapshot: () =>
                    provider.GetRequiredService<ZLinkFrameworkRuntime>().GetHostCapacityStatus(),
                resetCapacityMetrics: () =>
                    provider.GetRequiredService<ZLinkFrameworkRuntime>().ResetCapacityMetrics(),
                logger: provider.GetService<ILogger<ZLinkFrameworkMaintenanceRuntime>>(),
                safeToShutdownSnapshot: () =>
                    provider.GetRequiredService<ZLinkFrameworkRuntime>().SafeToShutdown,
                subscribeSafeToShutdownChanged: handler =>
                    provider.GetRequiredService<ZLinkFrameworkRuntime>().SafeToShutdownChanged +=
                        handler,
                flowCaptureEnabled: () =>
                    provider.GetRequiredService<ZLinkFrameworkRuntime>().Flow.CaptureEnabled,
                telemetrySubmission: provider.GetRequiredService<ZLinkTelemetrySubmission>()
            )
        );
        services.TryAddSingleton<IZLinkFrameworkRuntime>(static provider =>
            provider.GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
        );
        services.TryAddSingleton<IZLinkRuntimeTerminalFailureSink>(static provider =>
            provider.GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
        );
        services.TryAddSingleton<ZLinkFrameworkHostRuntimeCoordinator>(
            static provider => new ZLinkFrameworkHostRuntimeCoordinator(
                provider.GetRequiredService<ZLinkFrameworkRuntime>(),
                provider.GetRequiredService<ZLinkRouteMeshRuntimeService>(),
                provider.GetService<ZLinkLocationRuntime>(),
                provider.GetRequiredService<ZLinkAutoConnectLifecycleCoordinator>(),
                provider.GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
            )
        );
        services.AddSingleton<IHostedService>(static provider => new ZLinkFrameworkHostedService(
            provider.GetRequiredService<ZLinkFrameworkHostRuntimeCoordinator>()
        ));

        return services;
    }

    private static IServiceCollection AddPublicClients(
        this IServiceCollection services,
        ZLinkFrameworkRegistration registration
    )
    {
        services.AddSingleton<IZLinkRouteMeshRuntimeOptions>(
            static provider => new ZLinkRouteMeshRuntimeOptionsService(
                provider.GetRequiredService<ZLinkFrameworkRuntime>()
            )
        );
        services.AddSingleton(static provider => new ZLinkRouteMeshRuntimeService(
            provider.GetRequiredService<ZLinkFrameworkRuntime>(),
            provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>(),
            provider.GetService<ZLinkLocationStoreHealth>(),
            provider.GetService<IZLinkLocationDescriptorQuery>()
        ));
        services.AddSingleton<IZLinkRouteMeshRuntime>(static provider =>
            provider.GetRequiredService<ZLinkRouteMeshRuntimeService>()
        );
        services.AddSingleton(static provider => new ZLinkClientServerRuntimeService(
            provider.GetRequiredService<ZLinkFrameworkRuntime>(),
            provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>(),
            provider.GetService<ZLinkLocationStoreHealth>()
        ));
        services.AddSingleton<IZLinkClientServerRuntime>(static provider =>
            provider.GetRequiredService<ZLinkClientServerRuntimeService>()
        );
        services.AddSingleton(static provider => new ZLinkDiagnosticsRuntimeService(
            provider.GetRequiredService<ZLinkFrameworkRegistration>().DispatchOptions.Diagnostics
        ));
        services.AddSingleton<IZLinkDiagnosticsRuntime>(static provider =>
            provider.GetRequiredService<ZLinkDiagnosticsRuntimeService>()
        );
        services.AddSingleton<ZLinkRouteClient>();
        services.AddSingleton<IZLinkRouteClient>(static provider =>
            provider.GetRequiredService<ZLinkRouteClient>()
        );
        services.AddSingleton<IZLinkSpotClient, ZLinkSpotClient>();
        services.AddSingleton<ZLinkFanoutClient>();
        services.AddSingleton<IZLinkFanoutClient>(static provider =>
            provider.GetRequiredService<ZLinkFanoutClient>()
        );
        services.AddSingleton(static provider => new ZLinkFanoutRuntimeService(
            provider.GetRequiredService<ZLinkFrameworkRegistration>(),
            provider.GetRequiredService<ZLinkFrameworkHostLifecycleState>()
        ));
        services.AddSingleton<IZLinkFanoutRuntime>(static provider =>
            provider.GetRequiredService<ZLinkFanoutRuntimeService>()
        );

        if (HasObjectRole(registration))
        {
            services.AddSingleton<IZLinkSpotManager>(static provider =>
                provider.GetRequiredService<ZLinkFrameworkRuntime>()
            );
            services.AddSingleton<IZLinkSpotOutbound, ZLinkSpotOutboundService>();
        }

        if (HasSpotNode(registration))
        {
            services.AddSingleton<ZLinkSpotPublisherClientService>();
            services.AddSingleton<IZLinkSpotPublisherClient>(static provider =>
                provider.GetRequiredService<ZLinkSpotPublisherClientService>()
            );
        }

        if (HasActorCapableSpotNode(registration))
        {
            services.AddSingleton<ZLinkActorManagerService>();
            services.AddSingleton<IZLinkActorManager>(static provider =>
                provider.GetRequiredService<ZLinkActorManagerService>()
            );
        }

        if (HasActorCapableSpotNode(registration) || registration.Locations.Enabled)
        {
            services.AddSingleton(static provider => new ZLinkActorDirectory(
                provider.GetRequiredService<ZLinkFrameworkRuntime>(),
                provider.GetRequiredService<ZLinkFrameworkRegistration>(),
                provider.GetService<ZLinkStoreLocationResolvers>()
            ));
            services.AddSingleton<IZLinkActorResolver>(static provider =>
                provider.GetRequiredService<ZLinkActorDirectory>()
            );
        }

        if (HasRouterSpotNode(registration) && registration.Locations.Enabled)
        {
            services.AddSingleton<ZLinkActorClient>();
            services.AddSingleton<IZLinkActorClient>(static provider =>
                provider.GetRequiredService<ZLinkActorClient>()
            );
        }

        return services;
    }

    private static IServiceCollection AddApplicationServices(
        this IServiceCollection services,
        ZLinkFrameworkRegistration registration
    )
    {
        foreach (var filterType in registration.Filters)
            services.AddTransient(filterType);

        foreach (var actorFactoryType in registration.ActorCatalog.Factories.Values)
            services.TryAddScoped(actorFactoryType);

        foreach (
            var adapterType in registration
                .SpotNodes.Values.SelectMany(static node =>
                    node.SpotRelocations.Values.Concat(node.InstanceSpotRelocations.Values)
                        .Concat(node.ActorRelocations.Values)
                )
                .Select(static relocation => relocation.AdapterType)
                .OfType<Type>()
                .Distinct()
        )
            services.TryAddScoped(adapterType);

        foreach (
            var spotType in registration.SpotNodes.Values.SelectMany(static spotNode =>
                spotNode.SpotFactories
            )
        )
            services.TryAddScoped(spotType);

        foreach (
            var entrySpotType in registration
                .SpotNodes.Values.Select(static spotNode => spotNode.EntrySpotType)
                .OfType<Type>()
        )
            services.TryAddScoped(entrySpotType);

        foreach (
            var membership in registration.SpotNodes.Values.SelectMany(static spotNode =>
                spotNode.ChannelMemberships
            )
        )
        {
            foreach (var handler in membership.SendHandlers)
                services.TryAddScoped(handler.HandlerType);

            foreach (var handler in membership.RequestHandlers)
                services.TryAddScoped(handler.HandlerType);
        }

        foreach (var meshNode in registration.SpotNodes.Values)
        {
            foreach (var handler in meshNode.RouteSendHandlers)
                services.TryAddScoped(handler.HandlerType);

            foreach (var handler in meshNode.RouteRequestHandlers)
                services.TryAddScoped(handler.HandlerType);
        }

        return services;
    }

    private static bool HasSpotNode(ZLinkFrameworkRegistration registration)
    {
        return registration.SpotNodes.Count > 0;
    }

    private static bool HasObjectRole(ZLinkFrameworkRegistration registration)
    {
        return registration.SpotNodes.Values.Any(static node => node.ObjectRoleSelected);
    }

    private static bool HasRouterSpotNode(ZLinkFrameworkRegistration registration)
    {
        return registration.SpotNodes.Values.Any(static spotNode => spotNode.Router is not null);
    }

    private static bool HasActorCapableSpotNode(ZLinkFrameworkRegistration registration)
    {
        return registration.SpotNodes.Values.Any(static spotNode =>
            spotNode.Router is not null
            && spotNode.ObjectRole
                is ZLinkMeshNodeObjectRole.Client
                    or ZLinkMeshNodeObjectRole.Server
        );
    }

    private static IServiceCollection AddLocationRuntime(
        this IServiceCollection services,
        ZLinkFrameworkRegistration registration
    )
    {
        var locations = registration.Locations;
        if (!locations.Enabled)
            return services;

        services.AddSingleton(locations.Options);
        if (locations.StoreInstance is { } store)
        {
            services.AddSingleton(static provider => new ZLinkLocationStoreInstanceOwner(
                provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations
            ));
            services.AddSingleton<IHostedService>(static provider =>
                provider.GetRequiredService<ZLinkLocationStoreInstanceOwner>()
            );
            services.AddSingleton<IZLinkLocationStore>(store);
            if (locations.RelocationStoreInstance is { } relocationStore)
                services.AddSingleton<IZLinkRelocationStore>(relocationStore);
        }

        services.AddSingleton(static provider =>
            provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations.ResolveStore()!
        );
        services.AddSingleton(static provider => new ZLinkLocationStoreHealth(
            provider.GetRequiredService<ZLinkFrameworkRegistration>().TimeProvider
        ));
        services.AddSingleton(provider => new ZLinkOwnerLeaseTracker(
            provider.GetRequiredService<IZLinkLocationRepository>(),
            provider.GetRequiredService<ZLinkLocationOptions>(),
            registration.TimeProvider,
            provider.GetRequiredService<ZLinkLocationStoreHealth>()
        ));
        services.AddSingleton(static provider =>
        {
            var repository = provider.GetRequiredService<IZLinkLocationRepository>();
            var resolvers = new ZLinkStoreLocationResolvers(
                repository,
                provider.GetRequiredService<ZLinkOwnerLeaseTracker>(),
                health: provider.GetRequiredService<ZLinkLocationStoreHealth>(),
                options: provider.GetRequiredService<ZLinkLocationOptions>(),
                runtime: provider.GetRequiredService<ZLinkLocationRuntime>()
            );
            repository.AuthorityObservedAsync = resolvers.ObserveAuthorityAsync;
            repository.AuthorityInvalidatedAsync = resolvers.InvalidateAuthorityAsync;
            return resolvers;
        });
        services.AddSingleton<IZLinkMeshNodeLocationResolver>(static provider =>
            provider.GetRequiredService<ZLinkStoreLocationResolvers>()
        );
        services.AddSingleton(provider => new ZLinkSpotMeshLocationResolver(
            registration,
            provider.GetRequiredService<ZLinkStoreLocationResolvers>()
        ));
        services.AddSingleton(static provider => new ZLinkLocationAddressResolvers(
            provider.GetRequiredService<ZLinkStoreLocationResolvers>()
        ));
        services.AddSingleton(static provider => new ZLinkSpotHandleWatchHost(
            provider.GetService<IZLinkLocationWatchStore>(),
            provider.GetRequiredService<ZLinkStoreLocationResolvers>(),
            handles: null,
            options: provider.GetRequiredService<ZLinkLocationOptions>(),
            errorSink: provider.GetRequiredService<ZLinkFrameworkRuntime>().ErrorSink
        ));
        services.AddSingleton<IHostedService>(static provider =>
            provider.GetRequiredService<ZLinkSpotHandleWatchHost>()
        );
        services.AddSingleton(provider => new ZLinkLocationRuntime(
            provider.GetRequiredService<ZLinkLocationOptions>(),
            provider.GetRequiredService<IZLinkLocationRepository>(),
            registration.TimeProvider,
            metricScopes: registration
                .SpotNodes.Keys.Select(static name => new KeyValuePair<string, string>(
                    "mesh",
                    name
                ))
                .Concat(
                    registration.Channels.Keys.Select(static name => new KeyValuePair<
                        string,
                        string
                    >("channel", name))
                )
                .Distinct()
                .ToArray(),
            hostsObjects: registration.SpotNodes.Values.Any(static spot =>
                spot.ObjectRole == ZLinkMeshNodeObjectRole.Server
            )
        ));
        // Every mesh namespace this host can advertise or dial under; the
        // operational query enumerates these when no mesh filter is given.
        var registeredMeshNames = registration
            .Channels.Values.Select(static channel => channel.ChannelName)
            .Concat(
                registration.SpotNodes.Values.Select(static spot =>
                    spot.SpotMeshChannelName ?? spot.SpotNodeName
                )
            )
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        services.AddSingleton(provider => new ZLinkLocationRuntimeQueryService(
            provider.GetRequiredService<ZLinkLocationOptions>(),
            provider.GetRequiredService<IZLinkLocationRepository>(),
            registeredMeshNames,
            provider.GetRequiredService<ZLinkOwnerLeaseTracker>(),
            provider.GetRequiredService<ZLinkLocationRuntime>(),
            provider.GetRequiredService<ZLinkLocationStoreHealth>()
        ));
        services.AddSingleton<IZLinkLocationRuntimeQuery>(static provider =>
            provider.GetRequiredService<ZLinkLocationRuntimeQueryService>()
        );
        services.AddSingleton<IZLinkLocationDescriptorQuery>(static provider =>
            provider.GetRequiredService<ZLinkLocationRuntimeQueryService>()
        );
        services.AddSingleton<IZLinkLocationReadiness>(
            static provider => new ZLinkLocationReadiness(
                provider.GetRequiredService<IZLinkLocationRuntimeQuery>()
            )
        );
        services.AddSingleton(static provider => new ZLinkLocationLifecycle(
            provider.GetRequiredService<ZLinkLocationRuntime>(),
            provider.GetRequiredService<ZLinkStoreLocationResolvers>()
        ));
        services.AddSingleton<IZLinkActorLocationLifecycle>(static provider =>
            provider.GetRequiredService<ZLinkLocationLifecycle>().ActorOwnership
        );
        services.AddSingleton(static provider =>
        {
            var owner = provider.GetService<ZLinkLocationStoreInstanceOwner>();
            var host = new ZLinkLocationAutoConnectHost(
                provider.GetRequiredService<ZLinkLocationRuntime>(),
                provider.GetRequiredService<IZLinkMeshNodeLocationResolver>(),
                provider.GetRequiredService<ZLinkLocationOptions>(),
                provider.GetService<IZLinkLocationWatchStore>(),
                leaseTracker: provider.GetRequiredService<ZLinkOwnerLeaseTracker>(),
                store: provider.GetRequiredService<IZLinkLocationRepository>(),
                discoveryAdmission: provider.GetRequiredService<ZLinkDrainAdmissionGate>(),
                discoveryDeadline: provider
                    .GetRequiredService<ZLinkFrameworkRegistration>()
                    .Locations.ShutdownDeadline.Token
            );
            // The store owner enforces this dependency even when host startup
            // fails and the DI container starts disposing services concurrently.
            owner?.RegisterBeforeStoreDispose(host);
            return host;
        });
        services.AddSingleton<IZLinkAutoConnectTopologyQuery>(static provider =>
            provider.GetRequiredService<ZLinkLocationAutoConnectHost>()
        );
        return services;
    }
}

internal sealed class ZLinkLocationStoreInstanceOwner(ZLinkLocationRegistration registration)
    : IHostedService,
        IAsyncDisposable
{
    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private readonly object _disposeGate = new();
    private readonly List<IAsyncDisposable> _beforeStoreDispose = [];
    private Task? _disposeTask;

    internal void RegisterBeforeStoreDispose(IAsyncDisposable dependent)
    {
        ArgumentNullException.ThrowIfNull(dependent);
        lock (_disposeGate)
        {
            ObjectDisposedException.ThrowIf(_disposeTask is not null, this);
            _beforeStoreDispose.Add(dependent);
        }
    }

    public ValueTask DisposeAsync()
    {
        Task task;
        TaskCompletionSource? start = null;
        lock (_disposeGate)
        {
            if (_disposeTask is null)
            {
                start = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _disposeTask = DisposeCoreAsync(start.Task);
            }
            task = _disposeTask;
        }
        start?.TrySetResult();
        return new ValueTask(task);
    }

    private async Task DisposeCoreAsync(Task started)
    {
        await started.ConfigureAwait(false);
        List<Exception>? failures = null;
        foreach (var dependent in _beforeStoreDispose)
        {
            try
            {
                await dependent.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }

        try
        {
            await registration.CloseStoresAsync().ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            (failures ??= []).Add(exception);
        }

        if (failures is { Count: 1 })
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures is { Count: > 1 })
            throw new AggregateException(failures);
    }
}
