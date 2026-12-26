using DeliveryDispatch.Server.Configuration;
using DeliveryDispatch.Shared.Contracts;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Locations.Etcd;
using Zlink.Samples.Logging;

namespace DeliveryDispatch.Server.Dispatch;

public static class DispatchServerHostFactory
{
    public static WebApplication Build(SampleConfiguration configuration)
    {
        var topology = configuration.Topology;
        var builder = WebApplication.CreateBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection();
        SampleLogging.Configure(builder.Logging, configuration.Role.LogDir, "dispatch");
        builder.WebHost.UseUrls(topology.DispatchHttpUrl);
        builder.Services.AddSingleton(configuration);
        builder.Services.AddSingleton(topology);
        builder.Services.AddSingleton<DispatchWorkQueue>();
        builder.Services.AddSingleton<DeliveryOfferStore>();
        builder.Services.AddSingleton<CourierSelectionPolicy>();
        builder.Services.AddSingleton<CourierOfferPort>();
        builder.Services.AddSingleton<DeliveryStatusPublisher>();
        builder.Services.AddSingleton<DispatchWorker>();
        builder.Services.AddHostedService<DispatchQueuePump>();
        builder.Services.AddHostedService<OfferDeadlineSweeper>();
        builder.Services.AddSingleton(
            new DeliveryDispatchReadiness(
                DeliveryDispatchReadyKind.Route,
                SampleNames.DispatchNode,
                SampleNames.CourierMeshName,
                RequiredReadyPeers: 2
            )
        );
        builder.Services.AddSingleton(
            new DeliveryDispatchReadiness(
                DeliveryDispatchReadyKind.ActorRoute,
                SampleNames.DispatchNode,
                SampleNames.CourierMeshName,
                RequiredReadyPeers: 2,
                TargetNodeId: SampleNames.CourierNode1
            )
        );
        builder.Services.AddSingleton(
            new DeliveryDispatchReadiness(
                DeliveryDispatchReadyKind.ActorRoute,
                SampleNames.DispatchNode,
                SampleNames.CourierMeshName,
                RequiredReadyPeers: 2,
                TargetNodeId: SampleNames.CourierNode2
            )
        );
        builder.Services.AddHostedService<DeliveryDispatchReadinessReporter>();
        builder.Services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(
                new ZLinkEtcdLocationStore(etcd =>
                {
                    etcd.Endpoints.Add(topology.LocationEndpoint);
                    etcd.Namespace = topology.LocationNamespace;
                })
            );
            options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options.AddHandlersFromAssemblyOf(typeof(DispatchServerHostFactory));
            // --8<-- [start:doc-dd-dispatch-register]
            var mesh = options
                .AddRouteMesh(SampleNames.CourierMeshName)
                .Listen(topology.MeshEndpoint)
                .SetRoutingIdPrefix("delivery-dispatch");
            mesh.Objects().Client();
            var dispatchChannel = options.AddClientServerChannel(SampleNames.DispatchChannel);
            dispatchChannel.Client();
            dispatchChannel.Server().Listen().AddHandlerGroup(SampleNames.DispatchChannel);
            options.AddClientServerChannel(SampleNames.TrackingRouteChannel).Client();
            // --8<-- [end:doc-dd-dispatch-register]
        });

        var app = builder.Build();
        app.MapGet(
            "/health",
            async (IZLinkLocationReadiness readiness, CancellationToken cancellationToken) =>
            {
                var courierOwnerReady = await readiness.IsPeerReadyAsync(
                    SampleNames.CourierMeshName,
                    ZLinkLocationRole.Spot,
                    nodeRid: null,
                    cancellationToken
                );

                return courierOwnerReady
                    ? Results.Ok(new { ready = true, role = "dispatch" })
                    : Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            }
        );
        // --8<-- [start:doc-dd-http-create]
        app.MapPost(
            "/deliveries",
            async (
                CreateDeliveryReq request,
                Zlink.Framework.Contracts.Channels.IZLinkRouteClient channels,
                ILoggerFactory loggerFactory,
                CancellationToken cancellationToken
            ) =>
            {
                var assign = new AssignDeliveryMsg(
                    request.DeliveryId,
                    request.CustomerId,
                    request.PickupAddress,
                    request.DropoffAddress
                );
                await channels.SendToChannel(SampleNames.DispatchChannel, assign).Async();
                loggerFactory
                    .CreateLogger("DeliveryDispatch.Server.Dispatch")
                    .LogInformation(
                        "deliverydispatch api: created delivery={DeliveryId}",
                        request.DeliveryId
                    );
                return Results.Ok(new CreateDeliveryRes(request.DeliveryId));
            }
        );
        // --8<-- [end:doc-dd-http-create]
        return app;
    }
}
