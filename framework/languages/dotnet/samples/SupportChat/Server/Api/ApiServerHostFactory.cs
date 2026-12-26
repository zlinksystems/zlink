using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using SupportChat.Server.Api.Handlers;
using SupportChat.Server.Configuration;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Locations.Etcd;
using Zlink.Samples.Logging;

namespace SupportChat.Server.Api;

public static class ApiServerHostFactory
{
    public static IHost Build(SampleTopology topology, string logDirectory)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection();
        SampleLogging.Configure(builder.Logging, logDirectory, "api");
        builder.Services.AddSingleton(new SupportChatReadiness(SupportChatReadyKind.Public, "api"));
        builder.Services.AddSingleton(
            new SupportChatReadiness(SupportChatReadyKind.SpotRoute, "api", SampleNames.MeshName)
        );
        builder.Services.AddHostedService<SupportChatReadinessReporter>();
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
            options.AddHandlersFromAssemblyOf(typeof(ApiServerHostFactory));
            var mesh = options
                .AddRouteMesh(SampleNames.MeshName)
                .Listen(topology.MeshEndpoint)
                .SetRoutingIdPrefix("support-api");
            mesh.Objects().Client();
            options
                .AddClientServerChannel(SampleNames.ApiChannel)
                .Server()
                .Listen()
                .AddHandlerGroup("api");
        });

        return builder.Build();
    }
}
