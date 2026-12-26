using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Locations.Etcd;

namespace MyGame.Shared;

public static class GameHosting
{
    public static void Configure(
        HostApplicationBuilder builder,
        NodeSettings settings,
        Action<IZLinkFrameworkOptions> configure
    )
    {
        builder.Logging.ClearProviders();
        builder.Logging.AddConsole(options => options.LogToStandardErrorThreshold = LogLevel.Trace);
        builder.Logging.AddSimpleConsole(options => options.SingleLine = true);
        builder.Services.AddSingleton(settings);
        builder.Services.AddZLinkFramework(options =>
        {
            options.ConfigureLocations().MessageFollowDuration = LifecycleLimits.MessageFollow;
            options.AddLocationStore(
                new ZLinkEtcdLocationStore(etcd =>
                {
                    etcd.Endpoints.Add(settings.EtcdEndpoint);
                    etcd.Namespace = settings.LocationNamespace;
                })
            );
            options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options.AddHandlersFromAssemblyOf<TownEntry>();
            configure(options);
        });
    }
}
