using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class ListenerIdentityAndNodeDirectTests
{
    [Theory]
    [InlineData("0.0.0.0", "tcp://127.0.0.1:7101")]
    [InlineData("::", "tcp://[::1]:7101")]
    [InlineData("0:0:0:0:0:0:0:0", "tcp://[::1]:7101")]
    public void Wildcard_bind_without_advertise_host_uses_same_family_loopback(
        string bindHost,
        string expected
    )
    {
        var network = new ZLinkNetworkOptionsModel();
        var boundEndpoint = ZLinkNetworkEndpointResolver.Bind(
            explicitEndpoint: null,
            port: 7101,
            listenerBindHost: bindHost,
            network
        );
        var advertised = ZLinkNetworkEndpointResolver.Advertise(
            boundEndpoint,
            listenerAdvertiseHost: null,
            listenerBindHost: bindHost,
            network
        );

        Assert.Equal(expected, advertised);
    }

    [Theory]
    [InlineData("0.0.0.0")]
    [InlineData("::")]
    [InlineData("0:0:0:0:0:0:0:0")]
    public async Task Explicit_wildcard_advertise_host_fails_startup(string advertiseHost)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddZLinkFramework(options =>
        {
            options
                .AddRouteMesh("invalid-advertise-mesh")
                .Listen()
                .SetAdvertiseHost(advertiseHost)
                .SetRoutingId(RoutingId.From("invalid-advertise-node"))
                .AddRouteRequestHandler<ProbeHandler, ProbeRequest, ProbeReply>();
        });
        using var host = builder.Build();

        var exception = await Assert.ThrowsAsync<ZLinkConfigurationException>(() =>
            host.StartAsync()
        );
        Assert.Contains("AdvertiseHost must not be a wildcard", exception.Message);
    }

    [Fact]
    public async Task All_listener_kinds_start_with_wildcard_bind_and_default_advertise_host()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddZLinkFramework(options =>
        {
            options.ConfigureNetwork().BindHost = "0.0.0.0";
            options
                .AddRouteMesh("listener-mesh")
                .Listen()
                .SetRoutingId(RoutingId.From("listener-mesh-node"))
                .AddRouteRequestHandler<ProbeHandler, ProbeRequest, ProbeReply>();
            options
                .AddClientServerChannel("listener-client-server")
                .Server()
                .Listen()
                .AddRequestHandler<ProbeHandler, ProbeRequest, ProbeReply>();
            options.AddFanoutChannel("listener-fanout").EnablePublisher();
            options.AddStreamNode("listener-stream").Bind().AddSession<TestSession>();
        });
        using var host = builder.Build();

        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var listeners = new (ZLinkListenerKind Kind, string Name)[]
        {
            (ZLinkListenerKind.RouteMesh, "listener-mesh"),
            (ZLinkListenerKind.ClientServer, "listener-client-server"),
            (ZLinkListenerKind.Fanout, "listener-fanout"),
            (ZLinkListenerKind.Stream, "listener-stream"),
        };
        foreach (var (kind, name) in listeners)
            Assert.Equal(
                ZLinkFrameworkErrorKind.NotConfigured,
                Assert
                    .Throws<ZLinkFrameworkException>(() => runtime.GetListenerStatus(kind, name))
                    .Kind
            );

        await host.StartAsync();
        foreach (var (kind, name) in listeners)
        {
            var status = runtime.GetListenerStatus(kind, name);
            Assert.Equal(kind, status.Kind);
            Assert.Equal(name, status.Name);
            Assert.Equal("127.0.0.1", new Uri(status.Endpoint).Host);
            Assert.InRange(new Uri(status.Endpoint).Port, 1, 65535);
            Assert.InRange(
                status.ObservedAt,
                DateTimeOffset.UtcNow.AddMinutes(-1),
                DateTimeOffset.UtcNow
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.NotConfigured,
                Assert
                    .Throws<ZLinkFrameworkException>(() =>
                        runtime.GetListenerStatus(kind, "unknown-listener")
                    )
                    .Kind
            );
        }
        Assert.Equal(
            ZLinkFrameworkErrorKind.NotConfigured,
            Assert
                .Throws<ZLinkFrameworkException>(() =>
                    runtime.GetListenerStatus((ZLinkListenerKind)int.MaxValue, "listener-mesh")
                )
                .Kind
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.NotConfigured,
            Assert
                .Throws<ZLinkFrameworkException>(() =>
                    runtime.GetListenerStatus(ZLinkListenerKind.RouteMesh, "")
                )
                .Kind
        );
        await host.StopAsync();
        foreach (var (kind, name) in listeners)
            Assert.Equal(
                ZLinkFrameworkErrorKind.NotConfigured,
                Assert
                    .Throws<ZLinkFrameworkException>(() => runtime.GetListenerStatus(kind, name))
                    .Kind
            );
    }

    [Fact]
    public async Task Wildcard_listener_advertises_loopback_to_expected_route_and_node_direct_succeeds()
    {
        var targetRid = RoutingId.From("wildcard-target");
        using var target = BuildMeshHost(RoutingId.From("wildcard-target"), 0, bindHost: "0.0.0.0");
        await target.StartAsync();
        var targetEndpoint = Assert.IsType<string>(
            target
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime("listener-node-direct")
                .Node.MeshStatus()
                .LocalEndpoint
        );
        var port = new Uri(targetEndpoint).Port;
        using var source = BuildMeshHost(
            RoutingId.From("wildcard-source"),
            0,
            expectedPeerRid: targetRid,
            peerEndpoint: $"tcp://127.0.0.1:{port}"
        );
        await source.StartAsync();
        try
        {
            await WaitForPeerAsync(source, targetRid);
            var reply = await source
                .Services.GetRequiredService<IZLinkRouteClient>()
                .RequestToNode("listener-node-direct", targetRid, new ProbeRequest("ping"))
                .Async<ProbeReply>();

            Assert.Equal("ping-reply", reply.Value);
        }
        finally
        {
            await source.StopAsync();
            await target.StopAsync();
        }
    }

    [Fact]
    public async Task Endpoint_only_admitted_peer_is_a_node_direct_target()
    {
        var targetRid = RoutingId.From("endpoint-only-target");
        using var target = BuildMeshHost(targetRid, 0);
        await target.StartAsync();
        var targetEndpoint = Assert.IsType<string>(
            target
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime("listener-node-direct")
                .Node.MeshStatus()
                .LocalEndpoint
        );
        using var source = BuildMeshHost(
            RoutingId.From("endpoint-only-source"),
            0,
            peerEndpoint: targetEndpoint
        );
        await source.StartAsync();
        try
        {
            await WaitForPeerAsync(source, targetRid);
            var reply = await source
                .Services.GetRequiredService<IZLinkRouteClient>()
                .RequestToNode("listener-node-direct", targetRid, new ProbeRequest("endpoint"))
                .Async<ProbeReply>();

            Assert.Equal("endpoint-reply", reply.Value);
        }
        finally
        {
            await source.StopAsync();
            await target.StopAsync();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Node_direct_request_waits_for_peer_within_its_deadline(
        bool connectBeforeDeadline
    )
    {
        const string mesh = "listener-node-direct";
        var timeout = TimeSpan.FromSeconds(5);
        // Without a peer nothing has to finish before the deadline.
        var requestTimeout = connectBeforeDeadline ? timeout : TimeSpan.FromMilliseconds(500);
        var targetRid = RoutingId.From("waiting-target");
        using var target = BuildMeshHost(targetRid, 0);
        using var source = BuildMeshHost(RoutingId.From("waiting-source"), 0);
        await target.StartAsync();
        await source.StartAsync();
        try
        {
            var targetStatus = target
                .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                .GetMeshNodeRuntime(mesh)
                .Node.MeshStatus();
            var endpoint = Assert.IsType<string>(targetStatus.LocalEndpoint);
            var sourceNode = (ZLinkBackendSpotNodeWrapper)
                source
                    .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                    .GetMeshNodeRuntime(mesh)
                    .Node;
            var requester = sourceNode.NativeNode;
            requester.SetPeerExpectation(
                targetRid,
                endpoint,
                ZLinkServiceSecurityIdentity.Plaintext,
                targetStatus.LifecycleGeneration
            );
            Assert.Equal(0UL, requester.ObservePeerRoute(targetRid).ReadyGeneration);
            Assert.Equal(0, requester.PendingOperationCount);

            var completion = source
                .Services.GetRequiredService<IZLinkRouteClient>()
                .RequestToNode(mesh, targetRid, new ProbeRequest("waiting"))
                .Timeout(requestTimeout)
                .Async<ProbeReply>()
                .AsTask();

            if (connectBeforeDeadline)
            {
                await WaitUntilAsync(() =>
                    requester.PendingOperationCount != 0 || completion.IsCompleted
                );
                requester.ConnectPeer(endpoint, targetRid);
                Assert.Equal("waiting-reply", (await completion.WaitAsync(timeout)).Value);
            }
            else
            {
                // Submit and Completion §§5 and 9 use the same request deadline for admission.
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    completion.WaitAsync(timeout + timeout)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failure.Kind);
                requester.ConnectPeer(endpoint, targetRid);
            }

            await WaitForPeerAsync(source, targetRid);
            Assert.Equal(0, requester.PendingOperationCount);
        }
        finally
        {
            await source.StopAsync();
            await target.StopAsync();
        }
    }

    [Fact]
    public async Task FrameworkDiagnosticLogTests_Expected_route_rejection_completes_while_the_provider_is_blocked()
    {
        var logger = new BlockingDiagnosticLogger<ZLinkManagedMeshNode>(
            "Mesh peer admission rejected:"
        );
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "warning-mesh");
        await using var target = new ZLinkManagedMeshNode(context, "warning-mesh", logger: logger);
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"warning-source-{suffix}");
        var targetRid = RoutingId.From($"warning-target-{suffix}");
        var sourceEndpoint = $"inproc://warning-source-{suffix}";
        var targetEndpoint = $"inproc://warning-target-{suffix}";
        var intentEndpoint = $"inproc://unexpected-{suffix}";
        source.SetRoutingId(sourceRid);
        source.SetBind(sourceEndpoint);
        source.ConnectPeer(targetEndpoint);
        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.SetPeerExpectation(
            sourceRid,
            intentEndpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            source.Status().LifecycleGeneration
        );

        target.Start();
        await using var monitor = target.OpenMonitor(MeshMonitorEventMask.PeerRejected);
        async Task WaitForRejection()
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            Assert.True(await monitor.WaitAsync(timeout.Token));
            Assert.Equal(MeshMonitorEventKind.PeerRejected, monitor.Recv(RecvFlags.DontWait)?.Kind);
        }
        source.Start();
        await logger.AssertDeliveredWhileCompletingAsync(WaitForRejection());
        MessageFlowDeliveryTests.WaitForDelivery();
        var entry = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Warning, entry.Level);
        Assert.Contains("reason=route_mismatch", entry.Message, StringComparison.Ordinal);
        Assert.Contains(
            $"intent_endpoint={intentEndpoint}",
            entry.Message,
            StringComparison.Ordinal
        );
        Assert.Contains(
            $"advertised_endpoint={sourceEndpoint}",
            entry.Message,
            StringComparison.Ordinal
        );
    }

    private static IHost BuildMeshHost(
        RoutingId routingId,
        int listenPort,
        string bindHost = "127.0.0.1",
        RoutingId? expectedPeerRid = null,
        string? peerEndpoint = null
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddZLinkFramework(options =>
        {
            var mesh = options
                .AddRouteMesh("listener-node-direct")
                .Listen(listenPort)
                .SetBindHost(bindHost)
                .SetRoutingId(routingId)
                .AddRouteRequestHandler<ProbeHandler, ProbeRequest, ProbeReply>();
            if (peerEndpoint is null)
                return;
            if (expectedPeerRid is { } expected)
                mesh.PeerConnections.Connect(expected, peerEndpoint);
            else
                mesh.PeerConnections.Connect(peerEndpoint);
        });
        return builder.Build();
    }

    private static async Task WaitForPeerAsync(IHost host, RoutingId peerRid)
    {
        var runtime = host.Services.GetRequiredService<IZLinkRouteMeshRuntime>();
        await WaitUntilAsync(() =>
            runtime
                .GetStatus("listener-node-direct")
                .Peers.Any(peer => peer.NodeRid == peerRid && peer.State == ZLinkPeerState.Ready)
        );
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 5;
        while (Stopwatch.GetTimestamp() < deadline)
        {
            if (condition())
                return;
            await Task.Delay(10);
        }
        Assert.Fail("The expected runtime condition was not reached.");
    }

    public sealed record ProbeRequest(string Value);

    public sealed record ProbeReply(string Value);

    public sealed class ProbeHandler
        : IZLinkRouteRequestHandler<ProbeRequest, ProbeReply>,
            IZLinkRequestHandler<ProbeRequest, ProbeReply>
    {
        ValueTask<ProbeReply> IZLinkRouteRequestHandler<ProbeRequest, ProbeReply>.HandleAsync(
            ProbeRequest request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new ProbeReply($"{request.Value}-reply"));

        public ValueTask<ProbeReply> HandleAsync(
            ProbeRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new ProbeReply($"{request.Value}-reply"));
    }
}
