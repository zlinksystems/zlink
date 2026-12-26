using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using SupportChat.Server.Configuration;
using SupportChat.Server.Session.Sessions;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Locations.Etcd;
using Zlink.Samples.Logging;

namespace SupportChat.Server.Session;

public static class SessionServerHostFactory
{
    public static IHost Build(
        SampleTopology topology,
        SampleSessionNode session,
        string logDirectory
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection();
        SampleLogging.Configure(builder.Logging, logDirectory, "session");
        builder.Services.AddSingleton(topology);
        builder.Services.AddSingleton(
            new SupportChatReadiness(SupportChatReadyKind.Stream, "session")
        );
        builder.Services.AddSingleton(
            new SupportChatReadiness(
                SupportChatReadyKind.SpotRoute,
                "session",
                SampleNames.MeshName
            )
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
            options.AddHandlersFromAssemblyOf(typeof(SessionServerHostFactory));
            // --8<-- [start:doc-sc-session-register]
            var mesh = options
                .AddRouteMesh(SampleNames.MeshName)
                .Listen(session.MeshEndpoint)
                .SetRoutingIdPrefix("support-session");
            mesh.Objects().Client();
            options.AddClientServerChannel(SampleNames.ApiChannel).Client();
            options
                .AddStreamNode(SampleNames.StreamNode)
                .Bind(session.StreamEndpoint)
                .EnableActorDispatch()
                .AddSession<SupportChatSession>();
            // --8<-- [end:doc-sc-session-register]
        });

        return builder.Build();
    }
}
