using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Xunit;
using Zlink.Framework.Contracts;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class MultiMeshNodeSelectionTests
{
    [Fact]
    public async Task SpotNodeLookup_DistinguishesTwoMeshNodesWithSameFixedRoutingId()
    {
        var sharedRid = RoutingId.From("shared-node-rid");
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(5),
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.SpotNodes["mesh-alpha"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh-alpha",
            RoutingId = sharedRid,
            Router = new ZLinkSpotRouterCapabilityRegistration
            {
                BindEndpoint = "tcp://127.0.0.1:0",
            },
        };
        registration.SpotNodes["mesh-beta"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh-beta",
            RoutingId = sharedRid,
            Router = new ZLinkSpotRouterCapabilityRegistration
            {
                BindEndpoint = "tcp://127.0.0.1:0",
            },
        };

        await using var services = new ServiceCollection()
            .AddSingleton(registration)
            .BuildServiceProvider();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ZLinkDotNetBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );

        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var alpha = runtime.GetSpotNodeRuntime("mesh-alpha", sharedRid);
            var beta = runtime.GetSpotNodeRuntime("mesh-beta", sharedRid);

            Assert.Equal("mesh-alpha", alpha.Registration.SpotNodeName);
            Assert.Equal("mesh-beta", beta.Registration.SpotNodeName);
            Assert.NotSame(alpha, beta);
            Assert.NotSame(alpha.Node, beta.Node);

            Assert.Null(runtime.TryGetSpotNodeRuntime("mesh-missing", sharedRid));
            Assert.Throws<ZLinkFrameworkException>(() =>
                runtime.GetSpotNodeRuntime("mesh-missing", sharedRid)
            );
            Assert.Null(runtime.TryGetSpotNodeRuntime("mesh-alpha", RoutingId.From("other-rid")));

            var notification = new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
                new("actor-1", 1, sharedRid, 1, 1, 1),
                new(sharedRid, 1, "owner-1", 1, RoutingId.From("session-1"), 1)
            );
            Assert.False(
                runtime.TryHandleBoundSessionReplacedNotification(
                    "mesh-missing",
                    sharedRid,
                    sharedRid,
                    notification
                )
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
