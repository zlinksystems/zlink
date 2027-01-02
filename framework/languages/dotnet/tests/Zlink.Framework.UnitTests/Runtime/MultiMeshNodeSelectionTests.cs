using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Xunit;
using Zlink.Framework.Contracts;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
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

    [Fact]
    public async Task RelocatingActorDisconnect_SelectsReceivingRouteMeshWhenTwoRouteMeshesShareRoutingId()
    {
        var sharedRid = RoutingId.From("shared-node-rid");
        var time = TimeProvider.System;
        var store = new ZLinkInMemoryLocationRepository(time);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var locationRuntime = new ZLinkLocationRuntime(options, store, time);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            new ZLinkOwnerLeaseTracker(store, options, time)
        );
        await using var lifecycle = new ZLinkLocationLifecycle(locationRuntime, resolvers);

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
            .AddSingleton(lifecycle)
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
            beta.RefreshOwnerFence(new ZLinkLocationOwnerToken("beta-owner", 22));
            Assert.NotEqual(alpha.LocalRequestSource, beta.LocalRequestSource);

            var actorRef = new ZLinkBackendActorRef(sharedRid, "actor-1", 1);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            state.Handoff.BeginCapture();

            var frame = new ZLinkSpotActorFrame(
                ZLinkApplicationJobOrigin.Remote,
                actorRef,
                actorRef,
                RoutingId.From("session-owner"),
                RoutingId.From("session-1"),
                7,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                new ZLinkBackendActorRouteContext(
                    new MeshOperationId(3, 7),
                    1,
                    1,
                    1,
                    1,
                    ReplyRequestId: 7
                )
                {
                    IsDisconnectNotification = true,
                },
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Request,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.HasRequestSeq,
                    new ZlinkStreamRequestSeq(1),
                    ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                    ZlinkStreamMetadata.Empty
                ),
                Message.From(
                    ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                        RoutingId.From("session-owner"),
                        1,
                        7
                    )
                ),
                requestSource: null,
                directReply: static _ => SubmitResult.Ok
            );

            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "mesh-beta"
            );
            await pipeline.DispatchAsync(new([frame]), CancellationToken.None);

            var captured = Assert.Single(state.Handoff.SnapshotFrames());
            Assert.Equal(beta.LocalRequestSource, captured.RequestSource);
            Assert.Equal(beta.LocalRequestSource.NodeGeneration, captured.SourceNodeGeneration);
            Assert.NotEqual(alpha.LocalRequestSource, captured.RequestSource);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
