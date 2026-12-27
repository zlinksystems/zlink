using DeliveryDispatch.Server.Configuration;
using DeliveryDispatch.Server.CourierActorNode.Spots.EntrySpot;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Locations.Etcd;
using Zlink.Samples.Logging;

namespace DeliveryDispatch.Server.CourierActorNode;

public static class NodeHostFactory
{
    public static IHost Build(SampleConfiguration configuration)
    {
        var topology = configuration.Topology;
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection();
        SampleLogging.Configure(
            builder.Logging,
            configuration.Role.LogDir,
            configuration.Role.Name
        );
        builder.Services.AddSingleton(configuration);
        builder.Services.AddSingleton(topology);
        builder.Services.AddSingleton<ActorDirectory>();
        var nodeId = configuration.Role.Name;
        builder.Services.AddSingleton(
            new DeliveryDispatchReadiness(
                DeliveryDispatchReadyKind.Route,
                nodeId,
                SampleNames.CourierMeshName,
                RequiredReadyPeers: 0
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
            options.AddHandlersFromAssemblyOf(typeof(NodeHostFactory));
            // --8<-- [start:doc-dd-node-register]
            var mesh = options
                .AddRouteMesh(SampleNames.CourierMeshName)
                .Listen(topology.MeshEndpoint)
                .SetRoutingIdPrefix("courier-actor");
            mesh.Objects()
                .Server()
                .AddEntrySpot<CourierEntrySpot>()
                .AddActorFactory<CourierActor, CourierActorFactory>(
                    SampleNames.CourierActorType,
                    factory => factory.DisableRelocation()
                );
            // The courier's decision goes back to dispatch as its own one-way message, so this
            // node needs a way to speak to the dispatch channel (common sample spec §7.4).
            options.AddClientServerChannel(SampleNames.DispatchChannel).Client();
            // --8<-- [end:doc-dd-node-register]
        });

        return builder.Build();
    }
}
