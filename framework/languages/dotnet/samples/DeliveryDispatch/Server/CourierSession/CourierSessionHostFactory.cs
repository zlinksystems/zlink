using DeliveryDispatch.Server.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Locations.Etcd;
using Zlink.Samples.Logging;

namespace DeliveryDispatch.Server.CourierSession;

public static class CourierSessionHostFactory
{
    public static IHost Build(SampleConfiguration configuration)
    {
        var topology = configuration.Topology;
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection();
        SampleLogging.Configure(builder.Logging, configuration.Role.LogDir, "courier-session");
        builder.Services.AddSingleton(configuration);
        builder.Services.AddSingleton(topology);
        builder.Services.AddSingleton<CourierSessionBinder>();
        builder.Services.AddSingleton(
            new DeliveryDispatchReadiness(
                DeliveryDispatchReadyKind.Route,
                SampleNames.CourierSessionNode,
                SampleNames.CourierMeshName,
                RequiredReadyPeers: 1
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
            options.AddHandlersFromAssemblyOf(typeof(CourierSessionHostFactory));
            var mesh = options
                .AddRouteMesh(SampleNames.CourierMeshName)
                .Listen(topology.MeshEndpoint)
                .SetRoutingIdPrefix("courier-session");
            mesh.Objects().Client();
            options
                .AddStreamNode(SampleNames.CourierStreamNode)
                .Bind(topology.CourierStreamEndpoint)
                .EnableActorDispatch()
                .AddSession<CourierSession>();
        });

        return builder.Build();
    }
}
