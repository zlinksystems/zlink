using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed class SingleDealerClientTests
{
    public sealed record EchoReq(string Value);

    public sealed record EchoRep(string Value);

    public sealed record NoticeMsg(string Value);

    public sealed record LargeRep(string Data);

    private sealed class NamedTag(string name)
    {
        public string Name { get; } = name;
    }

    private sealed class NoticeProbe
    {
        public ConcurrentQueue<string> Items { get; } = new();
        public TaskCompletionSource Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class EchoReqHandler(NamedTag tag) : IZLinkRequestHandler<EchoReq, EchoRep>
    {
        public ValueTask<EchoRep> HandleAsync(
            EchoReq request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new EchoRep($"{tag.Name}:{request.Value}"));
    }

    private sealed class NoticeHandler(NoticeProbe probe) : IZLinkSendHandler<NoticeMsg>
    {
        public ValueTask HandleAsync(
            NoticeMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Items.Enqueue(message.Value);
            probe.Received.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class HoldGate
    {
        private readonly TaskCompletionSource _release = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => _release.TrySetResult();

        public async ValueTask HoldAsync()
        {
            Entered.TrySetResult();
            await _release.Task.ConfigureAwait(false);
        }
    }

    private sealed class HeldEchoHandler(NamedTag tag, HoldGate gate)
        : IZLinkRequestHandler<EchoReq, EchoRep>
    {
        public async ValueTask<EchoRep> HandleAsync(
            EchoReq request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            await gate.HoldAsync().ConfigureAwait(false);
            return new EchoRep($"{tag.Name}:{request.Value}");
        }
    }

    private sealed class OversizedReplyHandler : IZLinkRequestHandler<EchoReq, LargeRep>
    {
        public ValueTask<LargeRep> HandleAsync(
            EchoReq request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new LargeRep(new string('x', 4096)));
    }

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new Logger(Entries);

        public void Dispose() { }

        private sealed class Logger(ConcurrentQueue<(LogLevel Level, string Message)> entries)
            : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter
            ) => entries.Enqueue((logLevel, formatter(state, exception)));
        }
    }

    [Fact]
    public async Task SingleDealerPerChannel_NoFrameworkControlTrafficOnWire()
    {
        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router1 = ctx.CreateRouterSocket();
        await using var router2 = ctx.CreateRouterSocket();
        await using var router3 = ctx.CreateRouterSocket();
        router1.SetRoutingId(RoutingId.From("raw-r1"));
        router2.SetRoutingId(RoutingId.From("raw-r2"));
        router3.SetRoutingId(RoutingId.From("raw-r3"));
        router1.Bind("tcp://127.0.0.1:0");
        router2.Bind("tcp://127.0.0.1:0");
        router3.Bind("tcp://127.0.0.1:0");

        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
            options
                .AddClientServerChannel("work")
                .Client()
                .Connect(router1.Options.LastEndpoint!)
                .Connect(router2.Options.LastEndpoint!)
                .Connect(router3.Options.LastEndpoint!)
        );
        await using var client = services.BuildServiceProvider();
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 3, TimeSpan.FromSeconds(5));
            Assert.Equal(3, transport.ConnectedEndpointCount);

            // Wait briefly and verify zero Framework control frames (0x01 hello/probe) arrive.
            await Task.Delay(150);
            using var check = Received.Create();
            Assert.False(router1.Recv(check, RecvFlags.DontWait));
            Assert.False(router2.Recv(check, RecvFlags.DontWait));
            Assert.False(router3.Recv(check, RecvFlags.DontWait));

            // Send 3 one-way business messages; all 3 routers receive a single-part
            // kind=0x02 Channel record with the EXACT SAME 16-byte client RID (1 DEALER).
            var route = client.GetRequiredService<IZLinkRouteClient>();
            for (var i = 0; i < 3; i++)
                await route.SendToChannel("work", new NoticeMsg($"m{i}")).Async();

            var routers = new[] { router1, router2, router3 };
            var observedRids = new HashSet<RoutingId>();
            foreach (var r in routers)
            {
                using var rec = Received.Create();
                var d = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                while (!r.Recv(rec, RecvFlags.DontWait) && DateTime.UtcNow < d)
                    await Task.Delay(5);
                Assert.True(rec.IsSinglePart);
                Assert.Equal((byte)ZLinkRecordKind.Channel, rec.FirstPart().AsReadOnlySpan()[0]);
                Assert.NotNull(rec.RoutingId);
                Assert.Equal(16, rec.RoutingId!.Value.Size);
                observedRids.Add(rec.RoutingId.Value);
            }
            Assert.Single(observedRids);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ManualAndAutomaticSameEndpoint_WithDifferentNotation_DeduplicatesToOneConnection()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("srv"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverHost = server
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await serverHost.StartAsync(CancellationToken.None);

        var serverEndpoint = server
            .GetRequiredService<ZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;
        var port = new Uri(serverEndpoint).Port;
        var altNotation = $"TCP://127.0.0.1:0{port}/";

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.AddClientServerChannel("work").Client().Connect(altNotation);
        });
        await using var client = clientServices.BuildServiceProvider();
        var clientHost = client
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await clientHost.StartAsync(CancellationToken.None);
        try
        {
            var transport = client
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));
            Assert.Equal(1, transport.ConnectedEndpointCount);

            var reply = await client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoReq("dedup"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoRep>();
            Assert.Equal("srv:dedup", reply.Value);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
            await serverHost.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SameProcessLoopbackManualEndpoint_MatchesSameFamilyOnly_AndUsesManualAddress()
    {
        // Unit verification of exact address-family rules (spec 03 §3.1, d9ec0d8369):
        Assert.True(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://localhost:7200",
                "tcp://0.0.0.0:7200"
            )
        );
        Assert.True(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://127.0.0.1:7200",
                "tcp://0.0.0.0:7200"
            )
        );
        Assert.True(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://127.1.2.3:7200",
                "tcp://127.0.0.1:7200"
            )
        );
        // Numeric IPv6 loopback must NOT match IPv4 listener (different address family).
        Assert.False(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://[::1]:7200",
                "tcp://0.0.0.0:7200"
            )
        );
        Assert.False(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://[::1]:7200",
                "tcp://127.0.0.1:7200"
            )
        );
        // Numeric IPv4 loopback must NOT match IPv6 listener; ::1 and localhost DO match.
        Assert.False(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://127.0.0.1:7200",
                "tcp://[::]:7200"
            )
        );
        Assert.True(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://[::1]:7200",
                "tcp://[::]:7200"
            )
        );
        Assert.True(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://localhost:7200",
                "tcp://[::1]:7200"
            )
        );
        // Specific non-loopback listener must NOT merge with loopback manual endpoint.
        Assert.False(
            ZLinkClientServerClientRuntime.IsSameProcessLoopbackMatch(
                "tcp://localhost:7200",
                "tcp://192.168.1.10:7200"
            )
        );

        // Live end-to-end: bind 0.0.0.0 with unroutable advertise host + manual 127.0.0.1:<port>.
        // Merged connection must use the manual endpoint (not AdvertiseHost) and count as 1.
        int port;
        using (
            var probe = new Socket(
                AddressFamily.InterNetwork,
                System.Net.Sockets.SocketType.Stream,
                ProtocolType.Tcp
            )
        )
        {
            probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            port = ((IPEndPoint)probe.LocalEndPoint!).Port;
        }

        var services = new ServiceCollection();
        services.AddSingleton(new NamedTag("loopback-local"));
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            var ch = options.AddClientServerChannel("work");
            ch.Server()
                .Listen(port)
                .SetBindHost("0.0.0.0")
                .SetAdvertiseHost("unroutable-advertise-host.invalid")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
            ch.Client().Connect($"tcp://127.0.0.1:{port}");
        });

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));
            Assert.Equal(1, transport.ConnectedEndpointCount);

            var reply = await provider
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoReq("merged"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoRep>();
            Assert.Equal("loopback-local:merged", reply.Value);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ZeroWeightAllServers_WaitsUntilPositiveWeightOrDeadline()
    {
        var probe = new NoticeProbe();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("z"));
        serverServices.AddSingleton(probe);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetWeight(0)
                .AddSendHandler<NoticeHandler, NoticeMsg>()
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                () =>
                    transport.ReadyCount == 1
                    && transport.SnapshotConnections().Single().Weight == 0,
                TimeSpan.FromSeconds(5)
            );

            var route = client.GetRequiredService<IZLinkRouteClient>();
            // Request with short deadline must WAIT and expire as DeadlineExceeded (not immediate Unavailable).
            var started = Stopwatch.GetTimestamp();
            var timeoutEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new EchoReq("wait-timeout"))
                    .Timeout(TimeSpan.FromMilliseconds(200))
                    .Async<EchoRep>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, timeoutEx.Kind);
            Assert.True(Stopwatch.GetElapsedTime(started) >= TimeSpan.FromMilliseconds(150));

            // Pending send and request wait while weight is 0, then succeed once weight becomes positive.
            var pendingSend = route.SendToChannel("work", new NoticeMsg("woken")).Async().AsTask();
            var pendingReq = route
                .RequestToChannel("work", new EchoReq("woken-req"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoRep>()
                .AsTask();
            await Task.Delay(100);
            Assert.False(pendingSend.IsCompleted);
            Assert.False(pendingReq.IsCompleted);

            server.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 100;
            await pendingSend.WaitAsync(TimeSpan.FromSeconds(5));
            await probe.Received.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var reply = await pendingReq.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("z:woken-req", reply.Value);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task PausedOrBlockedServer_BypassedImmediatelyToHealthyServer()
    {
        // Server A is raw ROUTER that never reads (saturates HWM), Server B is healthy.
        await using var rawCtx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var blockedRouter = rawCtx.CreateRouterSocket();
        blockedRouter.SetRoutingId(RoutingId.From("blocked-a"));
        blockedRouter.Options.ReceiveHighWaterMark = 1;
        blockedRouter.Options.PeerWeight = 100;
        blockedRouter.Bind("tcp://127.0.0.1:0");
        var blockedEndpoint = blockedRouter.Options.LastEndpoint!;

        var healthyServices = new ServiceCollection();
        healthyServices.AddSingleton(new NamedTag("healthy-b"));
        healthyServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetWeight(100)
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var healthyServer = healthyServices.BuildServiceProvider();
        var healthyRuntime = healthyServer.GetRequiredService<ZLinkFrameworkRuntime>();
        await healthyRuntime.StartAsync(CancellationToken.None);
        var healthyEndpoint = healthyRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options
                .AddClientServerChannel("work")
                .Client()
                .Connect(blockedEndpoint)
                .Connect(healthyEndpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        client
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Channels["work"]
            .Client!.SocketConfig.SendHighWaterMark = 1;
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 2, TimeSpan.FromSeconds(5));

            // Flood one-way sends to saturate blockedRouter's HWM=1 pipe, then pause it via weight=0
            // or rely on HWM bypass; verify requests complete promptly on healthy-b!
            blockedRouter.Options.SendHighWaterMark = 1;
            var route = client.GetRequiredService<IZLinkRouteClient>();
            var bigNotice = new NoticeMsg(new string('p', 64 * 1024));
            for (var i = 0; i < 64; i++)
                await route.SendToChannel("work", bigNotice).Async();

            // Even with blockedRouter completely unread and HWM saturated, healthy-b replies!
            var healthyReplies = 0;
            for (var i = 0; i < 10; i++)
            {
                try
                {
                    var rep = await route
                        .RequestToChannel("work", new EchoReq($"r{i}"))
                        .Timeout(TimeSpan.FromMilliseconds(500))
                        .Async<EchoRep>();
                    if (rep.Value.StartsWith("healthy-b:", StringComparison.Ordinal))
                        healthyReplies++;
                }
                catch (ZLinkFrameworkException ex)
                    when (ex.Kind == ZLinkFrameworkErrorKind.DeadlineExceeded)
                {
                    // Any single request that slipped into blockedRouter before its HWM filled.
                }
            }
            Assert.True(
                healthyReplies >= 5,
                $"Expected healthy-b bypass replies, got {healthyReplies}."
            );
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await healthyRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SingleServerDisconnect_FailsOnlyThatServersInflightRequestAsUnavailable()
    {
        var gateA = new HoldGate();
        var gateB = new HoldGate();

        var servicesA = new ServiceCollection();
        servicesA.AddSingleton(new NamedTag("A"));
        servicesA.AddSingleton(gateA);
        servicesA.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<HeldEchoHandler, EchoReq, EchoRep>();
        });
        var servicesB = new ServiceCollection();
        servicesB.AddSingleton(new NamedTag("B"));
        servicesB.AddSingleton(gateB);
        servicesB.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<HeldEchoHandler, EchoReq, EchoRep>();
        });

        await using var serverA = servicesA.BuildServiceProvider();
        await using var serverB = servicesB.BuildServiceProvider();
        var runtimeA = serverA.GetRequiredService<ZLinkFrameworkRuntime>();
        var runtimeB = serverB.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtimeA.StartAsync(CancellationToken.None);
        await runtimeB.StartAsync(CancellationToken.None);

        var epA = runtimeA.GetListenerStatus(ZLinkListenerKind.ClientServer, "work").Endpoint!;
        var epB = runtimeB.GetListenerStatus(ZLinkListenerKind.ClientServer, "work").Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(epA).Connect(epB)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 2, TimeSpan.FromSeconds(5));

            var route = client.GetRequiredService<IZLinkRouteClient>();
            var req1 = route
                .RequestToChannel("work", new EchoReq("one"))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<EchoRep>()
                .AsTask();
            var req2 = route
                .RequestToChannel("work", new EchoReq("two"))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<EchoRep>()
                .AsTask();

            await Task.WhenAll(gateA.Entered.Task, gateB.Entered.Task)
                .WaitAsync(TimeSpan.FromSeconds(5));

            // Disconnect only server A on client (or force-stop A): A's in-flight request fails
            // with Unavailable (NOT NotFound), while B's request completes normally.
            transport.RemoveManual(epA);

            var completedFirst = await Task.WhenAny(req1, req2).WaitAsync(TimeSpan.FromSeconds(5));
            var failedEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => completedFirst);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failedEx.Kind);

            var survivor = ReferenceEquals(completedFirst, req1) ? req2 : req1;
            Assert.False(survivor.IsCompleted);
            gateB.Release();
            var survivorReply = await survivor.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.StartsWith("B:", survivorReply.Value);
        }
        finally
        {
            gateA.Release();
            gateB.Release();
            await clientRuntime.StopAsync(CancellationToken.None);
            await runtimeA.StopAsync(CancellationToken.None);
            await runtimeB.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task OversizedMessage_RejectedByCoreMaxMessageSize_EndsWithRejected()
    {
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("s"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<OversizedReplyHandler, EchoReq, LargeRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        server
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Channels["work"]
            .Server!.SocketConfig.MaxMessageSize = 256;
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        client
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Channels["work"]
            .Client!.SocketConfig.MaxMessageSize = 512;
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));

            var route = client.GetRequiredService<IZLinkRouteClient>();
            // 1) Request exceeding Server MaxMessageSize (256B) -> Rejected immediately.
            var oversizedReq = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new EchoReq(new string('a', 1024)))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<LargeRep>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, oversizedReq.Kind);

            // 2) Small request whose reply (4096B) exceeds Client MaxMessageSize (512B) ->
            //    Server catches Core EMSGSIZE and sends a Rejected error reply (no timeout).
            var oversizedReply = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new EchoReq("small"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<LargeRep>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, oversizedReply.Kind);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ImmediateAcceptedRequest_RegistersZeroDeadlineEntries()
    {
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("fast"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));
            Assert.Equal(0, transport.DeadlineRegistrationCount);

            var route = client.GetRequiredService<IZLinkRouteClient>();
            for (var i = 0; i < 100; i++)
            {
                var rep = await route
                    .RequestToChannel("work", new EchoReq($"req-{i}"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoRep>();
                Assert.Equal($"fast:req-{i}", rep.Value);
            }

            Assert.Equal(0, transport.DeadlineRegistrationCount);
            Assert.Equal(0, transport.ActiveDeadlineCount);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BackpressuredRequest_ExpiresAtOriginalAbsoluteDeadlineEvenWhenAdmittedLate()
    {
        var gate = new HoldGate();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("late"));
        serverServices.AddSingleton(gate);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetWeight(0)
                .AddRequestHandler<HeldEchoHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                () =>
                    transport.ReadyCount == 1
                    && transport.SnapshotConnections().Single().Weight == 0,
                TimeSpan.FromSeconds(5)
            );

            // Issue request with 400ms total deadline while server weight == 0 (BACKPRESSURED).
            var route = client.GetRequiredService<IZLinkRouteClient>();
            var started = Stopwatch.GetTimestamp();
            var reqTask = route
                .RequestToChannel("work", new EchoReq("late-admit"))
                .Timeout(TimeSpan.FromMilliseconds(400))
                .Async<EchoRep>()
                .AsTask();
            await WaitUntilAsync(
                () => transport.DeadlineRegistrationCount == 1,
                TimeSpan.FromSeconds(2)
            );

            // Open server after 250ms; handler enters and holds, so Core's fresh 400ms timer would
            // not expire until ~650ms, but Framework's original 400ms absolute deadline MUST win!
            await Task.Delay(250);
            server.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 100;
            await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var ex = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                reqTask.WaitAsync(TimeSpan.FromSeconds(2))
            );
            var elapsed = Stopwatch.GetElapsedTime(started);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, ex.Kind);
            Assert.True(
                elapsed < TimeSpan.FromMilliseconds(600),
                $"Expected expiry near original 400ms deadline, elapsed={elapsed.TotalMilliseconds:F0}ms."
            );

            // Release late reply and verify no crash or leak.
            gate.Release();
            await Task.Delay(100);
            Assert.Equal(0, transport.ActiveDeadlineCount);
        }
        finally
        {
            gate.Release();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MalformedAutomaticDescriptorEndpoint_IsIsolatedFromOtherEndpointsAndChannels()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var repo = new ZLinkProviderLocationRepository(store);

        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("good"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverHost = server
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await serverHost.StartAsync(CancellationToken.None);

        // Publish a malformed automatic endpoint descriptor alongside the valid server.
        var badOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repo.ClaimOwnerLeaseAsync("bad-endpoint-owner", TimeSpan.FromMinutes(2))
            )
            .Token;
        var writeResult = await repo.UpdateClientServerAsync(
            new ZLinkClientServerServerDescriptor(
                "work",
                RoutingId.From("bad-server"),
                1,
                1,
                "invalid-scheme://bad-endpoint",
                100,
                ZLinkFrameworkRuntimeState.Serving,
                "plaintext",
                badOwner.OwnerId,
                badOwner.LeaseGeneration,
                default
            ),
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, writeResult.Status);

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.AddClientServerChannel("work").Client();
        });
        await using var client = clientServices.BuildServiceProvider();
        var reportedErrors = new ConcurrentQueue<Exception>();
        client.GetRequiredService<ZLinkFrameworkRuntime>().ErrorSink.UnhandledCallbackException +=
            ex => reportedErrors.Enqueue(ex);
        var clientHost = client
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await clientHost.StartAsync(CancellationToken.None);
        try
        {
            var reply = await client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoReq("isolated"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoRep>();
            Assert.Equal("good:isolated", reply.Value);
            Assert.NotEmpty(reportedErrors);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
            await serverHost.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ClientUnsolicitedServerData_LoggedAsProtocolError_AndConnectionStaysOpen()
    {
        await using var ctx = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = ctx.CreateRouterSocket();
        router.SetRoutingId(RoutingId.From("unsolicited-srv"));
        router.Bind("tcp://127.0.0.1:0");
        var endpoint = router.Options.LastEndpoint!;

        var loggerProvider = new CapturingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.AddProvider(loggerProvider));
        services.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = services.BuildServiceProvider();
        var runtime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));

            // Send one message so raw router learns the client's RoutingId.
            var route = client.GetRequiredService<IZLinkRouteClient>();
            await route.SendToChannel("work", new NoticeMsg("hello-peer")).Async();
            using var first = Received.Create();
            var d = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!router.Recv(first, RecvFlags.DontWait) && DateTime.UtcNow < d)
                await Task.Delay(5);
            var clientRid = first.RoutingId!.Value;

            // Server pushes unsolicited non-reply DATA to the Client's DEALER.
            using (var unsolicited = Message.From("unsolicited-server-push"))
                await router.Send(clientRid).Message(unsolicited).Async().EnsureAcceptedAsync();

            await WaitUntilAsync(
                () =>
                    loggerProvider.Entries.Any(e =>
                        e.Level == LogLevel.Error
                        && e.Message.Contains("ProtocolError", StringComparison.Ordinal)
                    ),
                TimeSpan.FromSeconds(5)
            );

            // Connection stays open and continues serving traffic.
            await route.SendToChannel("work", new NoticeMsg("still-alive")).Async();
            using var second = Received.Create();
            d = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!router.Recv(second, RecvFlags.DontWait) && DateTime.UtcNow < d)
                await Task.Delay(5);
            Assert.True(second.IsSinglePart);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Monitoring_ManualUnknownRidOmitted_DefaultWeight100_AndRecoversOnLocalhostRestart()
    {
        // Reserve an ephemeral port so we can restart the server on localhost:<port>.
        int port;
        using (
            var probe = new Socket(
                AddressFamily.InterNetwork,
                System.Net.Sockets.SocketType.Stream,
                ProtocolType.Tcp
            )
        )
        {
            probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            port = ((IPEndPoint)probe.LocalEndPoint!).Port;
        }
        var localhostEndpoint = $"tcp://localhost:{port}";

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(localhostEndpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientHost = client
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await clientHost.StartAsync(CancellationToken.None);
        try
        {
            var monitoring = client.GetRequiredService<IZLinkClientServerRuntime>();
            // 1) Before any connect, manual target RID is unknown -> omitted from Targets.
            var initial = monitoring.GetStatus("work");
            Assert.Empty(initial.Targets);
            Assert.False(initial.IsReady);
            Assert.Equal(0, initial.ReadyTargetCount);

            // 2) Start Server #1 with default weight 100 on localhost:<port>.
            var s1Services = new ServiceCollection();
            s1Services.AddSingleton(new NamedTag("s1"));
            s1Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options
                    .AddClientServerChannel("work")
                    .Server()
                    .Listen(port)
                    .SetBindHost("127.0.0.1")
                    .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
            });
            await using (var s1 = s1Services.BuildServiceProvider())
            {
                var s1Host = s1.GetServices<IHostedService>()
                    .OfType<ZLinkFrameworkHostedService>()
                    .Single();
                await s1Host.StartAsync(CancellationToken.None);
                try
                {
                    await WaitUntilAsync(
                        () => monitoring.GetStatus("work").IsReady,
                        TimeSpan.FromSeconds(5)
                    );
                    var status1 = monitoring.GetStatus("work");
                    var t1 = Assert.Single(status1.Targets);
                    Assert.Equal(ZLinkPeerState.Ready, t1.State);
                    Assert.Equal(100, t1.Weight);
                    Assert.Equal(1, status1.ReadyTargetCount);
                }
                finally
                {
                    await s1Host.StopAsync(CancellationToken.None);
                }
            }

            // Wait for client to observe disconnect.
            await WaitUntilAsync(
                () => !monitoring.GetStatus("work").IsReady,
                TimeSpan.FromSeconds(5)
            );

            // 3) Restart Server #2 on the SAME localhost:<port> with weight 250 (Core 31723f7418).
            var s2Services = new ServiceCollection();
            s2Services.AddSingleton(new NamedTag("s2"));
            s2Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options
                    .AddClientServerChannel("work")
                    .Server()
                    .Listen(port)
                    .SetBindHost("127.0.0.1")
                    .SetWeight(250)
                    .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
            });
            await using var s2 = s2Services.BuildServiceProvider();
            var s2Host = s2.GetServices<IHostedService>()
                .OfType<ZLinkFrameworkHostedService>()
                .Single();
            await s2Host.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () =>
                    {
                        var st = monitoring.GetStatus("work");
                        return st.IsReady && st.Targets.Count == 1 && st.Targets[0].Weight == 250;
                    },
                    TimeSpan.FromSeconds(10)
                );
                var status2 = monitoring.GetStatus("work");
                Assert.True(status2.IsReady);
                Assert.Equal(1, status2.ReadyTargetCount);
                var t2 = Assert.Single(status2.Targets);
                Assert.Equal(ZLinkPeerState.Ready, t2.State);
                Assert.Equal(250, t2.Weight);

                // Weight -> 0: ReadyTargetCount remains 1 while IsReady becomes false!
                s2.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 0;
                await WaitUntilAsync(
                    () =>
                    {
                        var st = monitoring.GetStatus("work");
                        return !st.IsReady && st.Targets.Count == 1 && st.Targets[0].Weight == 0;
                    },
                    TimeSpan.FromSeconds(5)
                );
                var statusZero = monitoring.GetStatus("work");
                Assert.False(statusZero.IsReady);
                Assert.Equal(1, statusZero.ReadyTargetCount);
                Assert.Equal(ZLinkPeerState.Ready, Assert.Single(statusZero.Targets).State);
            }
            finally
            {
                await s2Host.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BlockedUserContinuation_DoesNotBlockOtherRepliesOnSameChannel()
    {
        // Spec 01-submit-and-completion §11: a blocked user continuation attached to one
        // ClientServer reply must not block another reply on the same channel.
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("srv"));
        serverServices.AddZLinkFramework(options =>
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>()
        );
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));
            var route = client.GetRequiredService<IZLinkRouteClient>();

            // Case 1: synchronous blocking inside an awaited continuation.
            var cont1Entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cont1Release = new ManualResetEventSlim(false);
            var req1Task = Task.Run(async () =>
            {
                var rep = await route
                    .RequestToChannel("work", new EchoReq("first"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<EchoRep>();
                Assert.Equal("srv:first", rep.Value);
                cont1Entered.TrySetResult();
                Assert.True(cont1Release.Wait(TimeSpan.FromSeconds(10)));
            });

            // Case 2: synchronous blocking inside ContinueWith(..., ExecuteSynchronously).
            var cont2Entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var cont2Release = new ManualResetEventSlim(false);
            var req2Task = route
                .RequestToChannel("work", new EchoReq("second-sync"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoRep>()
                .AsTask()
                .ContinueWith(
                    t =>
                    {
                        Assert.Equal("srv:second-sync", t.Result.Value);
                        cont2Entered.TrySetResult();
                        Assert.True(cont2Release.Wait(TimeSpan.FromSeconds(10)));
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );

            try
            {
                await cont1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await cont2Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // While BOTH user continuations are synchronously blocked, another
                // request on the exact same ClientServer channel must complete promptly.
                for (var i = 0; i < 8; i++)
                {
                    var rep = await route
                        .RequestToChannel("work", new EchoReq($"unblocked-{i}"))
                        .Timeout(TimeSpan.FromSeconds(3))
                        .Async<EchoRep>();
                    Assert.Equal($"srv:unblocked-{i}", rep.Value);
                }
            }
            finally
            {
                cont1Release.Set();
                cont2Release.Set();
                await Task.WhenAll(req1Task, req2Task).WaitAsync(TimeSpan.FromSeconds(5));
            }
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ReceiveLoop_SurvivesStateChangedSubscriberException_AndObservesSubsequentTransitions()
    {
        var port = NextFreePort();
        var serverEndpoint = $"tcp://127.0.0.1:{port}";
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("srv"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(serverEndpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        var reportedErrors = new ConcurrentQueue<Exception>();
        clientRuntime.ErrorSink.UnhandledCallbackException += ex => reportedErrors.Enqueue(ex);

        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            var notifications = 0;
            var disconnectedObserved = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            transport.StateChanged += () =>
            {
                var count = Interlocked.Increment(ref notifications);
                if (count == 1)
                    throw new InvalidOperationException("subscriber-boom");
                if (transport.ReadyCount == 0)
                    disconnectedObserved.TrySetResult();
            };

            // Connect triggers the first StateChanged inside RunReceiveLoopAsync, which throws.
            await serverRuntime.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => Volatile.Read(ref notifications) >= 1 && transport.ReadyCount == 1,
                    TimeSpan.FromSeconds(5)
                );
                Assert.Contains(reportedErrors, ex => ex.Message.Contains("subscriber-boom"));
            }
            finally
            {
                await serverRuntime.StopAsync(CancellationToken.None);
            }

            // Stopping the server must still be observed by the same receive loop.
            await disconnectedObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, transport.ReadyCount);
            Assert.True(Volatile.Read(ref notifications) >= 2);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task TwoManualEndpointsForSameProcessServer_DeduplicateToFirstRegistered_AndMigrateOnRemoval()
    {
        var port = NextFreePort();
        var firstManual = $"tcp://127.0.0.1:{port}";
        var secondManual = $"tcp://localhost:{port}";

        var services = new ServiceCollection();
        services.AddSingleton(new NamedTag("local"));
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            var channel = options.AddClientServerChannel("work");
            channel
                .Server()
                .Listen(port)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
            channel.Client().Connect(firstManual).Connect(secondManual);
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var transport = runtime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));

            Assert.Equal(1, transport.ConnectedEndpointCount);
            var initialTarget = Assert.Single(transport.SnapshotConnections());
            Assert.Equal(firstManual, initialTarget.Endpoint);
            Assert.True(initialTarget.Ready);

            // Remove the first-registered manual endpoint: connection must migrate to the second.
            transport.RemoveManual(firstManual);
            await WaitUntilAsync(
                () =>
                {
                    var targets = transport.SnapshotConnections();
                    return targets.Count == 1
                        && targets[0].Endpoint == secondManual
                        && targets[0].Ready;
                },
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(1, transport.ConnectedEndpointCount);

            var reply = await provider
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoReq("migrated"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoRep>();
            Assert.Equal("local:migrated", reply.Value);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SnapshotConnections_DoesNotSwallowPendingStateChangedNotification()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(SingleDealerClientTests),
                nameof(SnapshotConnections_DoesNotSwallowPendingStateChangedNotification)
            )
        )
            return;

        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        await using var baseContext = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var unusedEndpoint = NextLoopbackEndpoint();
        var loopBlocked = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseLoop = new ManualResetEventSlim(false);
        // phase 0: AddManual in progress (force Connecting so _attemptsByEndpoint starts at Connecting).
        // phase 1: Armed to hold RunReceiveLoopAsync before it applies AttemptFailed.
        // phase 2: Released.
        var phase = 0;
        var inSnapshotQuery = 0;

        var spyContext = new InterceptingDealerRuntimeContext(
            baseContext,
            inner =>
            {
                var currentPhase = Volatile.Read(ref phase);
                if (currentPhase == 0)
                    return
                    [
                        new ConnectionAttempt(
                            unusedEndpoint,
                            1,
                            1,
                            0,
                            ConnectionAttemptState.Connecting,
                            default
                        ),
                    ];
                var snapshot = inner.ConnectionAttemptsSnapshot();
                if (
                    currentPhase == 1
                    && Volatile.Read(ref inSnapshotQuery) == 0
                    && snapshot.Any(static a => a.State == ConnectionAttemptState.AttemptFailed)
                )
                {
                    loopBlocked.TrySetResult();
                    releaseLoop.Wait(TimeSpan.FromSeconds(5));
                }
                return snapshot;
            }
        );

        var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        var taskRunner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            spyContext,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            taskRunner
        );
        try
        {
            client.AddManual(unusedEndpoint);
            Volatile.Write(ref phase, 1);

            // Wait until the receive loop wakes on PollConnect (Connecting -> AttemptFailed)
            // and blocks before applying the attempts snapshot to client state.
            await loopBlocked.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var stateChangedAfterSnapshot = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            client.StateChanged += () => stateChangedAfterSnapshot.TrySetResult();

            // Query SnapshotConnections BEFORE the receive loop applies AttemptFailed.
            // This must not mutate stored attempt state or swallow the pending StateChanged.
            Volatile.Write(ref inSnapshotQuery, 1);
            try
            {
                _ = client.SnapshotConnections();
            }
            finally
            {
                Volatile.Write(ref inSnapshotQuery, 0);
            }

            Volatile.Write(ref phase, 2);
            releaseLoop.Set();

            await stateChangedAfterSnapshot.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            Volatile.Write(ref phase, 2);
            releaseLoop.Set();
            await stop.CancelAsync();
        }
    }

    [Fact]
    public async Task AddManual_WhenConnectFails_RollsBackMergedLocalEndpointAndRestoresPreviousConnection()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(SingleDealerClientTests),
                nameof(
                    AddManual_WhenConnectFails_RollsBackMergedLocalEndpointAndRestoresPreviousConnection
                )
            )
        )
            return;

        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        var port = NextFreePort();
        var boundEndpoint = $"tcp://127.0.0.1:{port}";
        var failingManual = $"tcp://localhost:{port}";

        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("srv"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);

        await using var baseContext = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var spyContext = new InterceptingDealerRuntimeContext(
            baseContext,
            static inner => inner.ConnectionAttemptsSnapshot(),
            onConnect: (inner, address) =>
            {
                if (StringComparer.Ordinal.Equals(address, failingManual))
                    throw new InvalidOperationException("manual-connect-failed");
                inner.Connect(address);
            }
        );

        var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        var taskRunner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            spyContext,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            taskRunner
        );
        try
        {
            var identity = new ZLinkClientServerServerIdentity(
                "work",
                RoutingId.From(Guid.NewGuid()),
                1,
                "plaintext",
                100,
                boundEndpoint,
                boundEndpoint
            );
            await client.SetLocalServerAsync(identity, connectByDefault: true);
            await WaitUntilAsync(() => client.ReadyCount == 1, TimeSpan.FromSeconds(5));

            var ex = Assert.Throws<InvalidOperationException>(() =>
                client.AddManual(failingManual)
            );
            Assert.Equal("manual-connect-failed", ex.Message);

            // Rollback must restore the local endpoint connection.
            await WaitUntilAsync(
                () =>
                {
                    var targets = client.SnapshotConnections();
                    return targets.Count == 1
                        && targets[0].Endpoint == boundEndpoint
                        && targets[0].Ready;
                },
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal(1, client.ConnectedEndpointCount);
        }
        finally
        {
            await stop.CancelAsync();
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task DisconnectedAutomaticTarget_PrefersNewDescriptorRidOverStaleMonitorRid()
    {
        var port = NextFreePort();
        var serverEndpoint = $"tcp://127.0.0.1:{port}";
        var oldRid = RoutingId.From(Guid.NewGuid());
        var newRid = RoutingId.From(Guid.NewGuid());

        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("srv"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);

        await using var baseContext = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        var taskRunner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            baseContext,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            taskRunner
        );
        try
        {
            await client.ReplaceAutomaticAsync([
                new ZLinkClientServerServerDescriptor(
                    "work",
                    oldRid,
                    1,
                    1,
                    serverEndpoint,
                    100,
                    ZLinkFrameworkRuntimeState.Serving,
                    "plaintext",
                    "owner-1",
                    1,
                    default
                ),
            ]);
            await WaitUntilAsync(() => client.ReadyCount == 1, TimeSpan.FromSeconds(5));
            var liveRid = Assert.Single(client.SnapshotConnections()).ServerRid;
            Assert.NotNull(liveRid);

            // Stop server so monitor marks ConnectionId = 0 while retaining the stale RID.
            await serverRuntime.StopAsync(CancellationToken.None);
            await WaitUntilAsync(() => client.ReadyCount == 0, TimeSpan.FromSeconds(5));

            // Publish replacement automatic descriptor with a new RID and generation while disconnected.
            await client.ReplaceAutomaticAsync([
                new ZLinkClientServerServerDescriptor(
                    "work",
                    newRid,
                    2,
                    2,
                    serverEndpoint,
                    100,
                    ZLinkFrameworkRuntimeState.Serving,
                    "plaintext",
                    "owner-2",
                    2,
                    default
                ),
            ]);

            var target = Assert.Single(client.SnapshotConnections());
            Assert.Equal(newRid, target.ServerRid);
            Assert.Equal(2ul, target.LifecycleGeneration);
            Assert.False(target.Ready);
        }
        finally
        {
            await stop.CancelAsync();
        }
    }

    [Fact]
    public async Task InFlightImmediateRequest_InterruptedByClientShutdown_FailsWithShuttingDown()
    {
        var port = NextFreePort();
        var serverEndpoint = $"tcp://127.0.0.1:{port}";
        var gate = new HoldGate();

        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(new NamedTag("srv"));
        serverServices.AddSingleton(gate);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<HeldEchoHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(serverEndpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();

        await serverRuntime.StartAsync(CancellationToken.None);
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));

            var inflight = client
                .GetRequiredService<IZLinkRouteClient>()
                .RequestToChannel("work", new EchoReq("shutdown-midflight"))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<EchoRep>()
                .AsTask();

            await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Stop the client runtime while the immediate request is waiting for its reply.
            await clientRuntime.StopAsync(CancellationToken.None);

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                inflight.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        }
        finally
        {
            gate.Release();
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    internal sealed class InterceptingDealerAdapterFactory(
        IZLinkBackendAdapterFactory inner,
        Func<IDealerSocket, IReadOnlyList<ConnectionAttempt>> snapshotAttempts,
        Action<IDealerSocket, string>? onConnect = null,
        Action? onCreateDealer = null,
        bool wrapDealer = true,
        Action<Task>? onSendSubmitted = null,
        Action? onClose = null
    ) : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
            new InterceptingDealerRuntimeContext(
                inner.CreateRuntimeContext(),
                snapshotAttempts,
                onConnect,
                onCreateDealer,
                wrapDealer,
                onSendSubmitted,
                onClose
            );

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            inner.CreateMonitoringAdapter();
    }

    internal sealed class InterceptingDealerRuntimeContext(
        IZLinkBackendRuntimeContext inner,
        Func<IDealerSocket, IReadOnlyList<ConnectionAttempt>> snapshotAttempts,
        Action<IDealerSocket, string>? onConnect = null,
        Action? onCreateDealer = null,
        bool wrapDealer = true,
        Action<Task>? onSendSubmitted = null,
        Action? onClose = null
    ) : IZLinkBackendRuntimeContext
    {
        public void ConfigureCoreHwm(
            AutoHwmProfile profile,
            ulong memoryLimitBytes,
            ulong budgetBytes
        ) => inner.ConfigureCoreHwm(profile, memoryLimitBytes, budgetBytes);

        public CoreHwmBudgetSnapshot GetCoreHwmBudgetSnapshot() => inner.GetCoreHwmBudgetSnapshot();

        public void ResetCoreHwmBudgetMetrics() => inner.ResetCoreHwmBudgetMetrics();

        public void ConfigureApplicationJobQueue(ZLinkApplicationJobQueue applicationJobQueue) =>
            inner.ConfigureApplicationJobQueue(applicationJobQueue);

        public IDealerSocket CreateDealerSocket()
        {
            onCreateDealer?.Invoke();
            var socket = inner.CreateDealerSocket();
            return wrapDealer
                ? new InterceptingDealerSocket(
                    socket,
                    snapshotAttempts,
                    onConnect,
                    onSendSubmitted,
                    onClose
                )
                : socket;
        }

        public IRouterSocket CreateRouterSocket() => inner.CreateRouterSocket();

        public IPubSocket CreatePublisherSocket() => inner.CreatePublisherSocket();

        public ISubSocket CreateSubscriberSocket() => inner.CreateSubscriberSocket();

        public IZLinkBackendSpotNode CreateSpotNode(string meshName) =>
            inner.CreateSpotNode(meshName);

        public IZLinkBackendStreamSocket CreateStreamSocket(
            string standaloneMeshName,
            IZLinkBackendSpotNode? actorDispatchNode = null
        ) => inner.CreateStreamSocket(standaloneMeshName, actorDispatchNode);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class InterceptingDealerSocket(
        IDealerSocket inner,
        Func<IDealerSocket, IReadOnlyList<ConnectionAttempt>> snapshotAttempts,
        Action<IDealerSocket, string>? onConnect = null,
        Action<Task>? onSendSubmitted = null,
        Action? onClose = null
    ) : IDealerSocket, ITestUnderlyingSocket
    {
        IZlinkSocket ITestUnderlyingSocket.UnderlyingSocket => inner;
        public DealerSocketOptions Options => inner.Options;
        CommonSocketOptions ISocket.Options => inner.Options;

        public void Bind(string address) => inner.Bind(address);

        public void Unbind(string address) => inner.Unbind(address);

        public void Connect(string address)
        {
            if (onConnect is not null)
                onConnect(inner, address);
            else
                inner.Connect(address);
        }

        public void Disconnect(string address) => inner.Disconnect(address);

        public void DisconnectRid(RoutingId rid) => inner.DisconnectRid(rid);

        public void SetRoutingId(RoutingId routingId) => inner.SetRoutingId(routingId);

        public RoutingId GetRoutingId() => inner.GetRoutingId();

        public SendOperation Send() =>
            onSendSubmitted is null
                ? inner.Send()
                : new ObservedSendOperation(inner.Send(), onSendSubmitted);

        public RequestOperation Request() => inner.Request();

        public bool Recv(Received result, RecvFlags flags = RecvFlags.None) =>
            inner.Recv(result, flags);

        public ISocketMonitor MonitorOpen(SocketEvent events = SocketEvent.All) =>
            inner.MonitorOpen(events);

        public ISocketMonitor MonitorOpen(SocketEvent events, ulong bytes) =>
            inner.MonitorOpen(events, bytes);

        public IReadOnlyList<ConnectionAttempt> ConnectionAttemptsSnapshot() =>
            snapshotAttempts(inner);

        public void SetReceiveFlowState(ReceiveFlowState state) => inner.SetReceiveFlowState(state);

        public void SetTlsServer(string cert, string key, bool requireClientCert = false) =>
            inner.SetTlsServer(cert, key, requireClientCert);

        public void SetTlsClient(string ca, string host, bool trustSystem = false) =>
            inner.SetTlsClient(ca, host, trustSystem);

        public void Close() => inner.Close();

        public void Dispose() => inner.Dispose();

        public ValueTask DisposeAsync()
        {
            onClose?.Invoke();
            return inner.DisposeAsync();
        }
    }

    private sealed class ObservedSendOperation(SendOperation inner, Action<Task> onSubmitted)
        : SendOperation,
            SendSubmitOperation
    {
        private SendSubmitOperation? _submit;

        public SendSubmitOperation Message(Message message)
        {
            _submit = _submit is null ? inner.Message(message) : _submit.Message(message);
            return this;
        }

        public void Submit() => _submit!.Submit();

        public SendSubmission Async(CancellationToken cancellationToken = default)
        {
            var submission = _submit!.Async(cancellationToken);
            onSubmitted(submission.Admitted);
            return submission;
        }
    }

    private sealed class BlockedSendProbe
    {
        public TaskCompletionSource<Task> Pending { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource HandlerEnded { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class BlockedSendHandler(IZLinkRouteClient route, BlockedSendProbe probe)
        : IZLinkSendHandler<NoticeMsg>
    {
        public async ValueTask HandleAsync(
            NoticeMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            var send = route.SendToChannel("blocked", message).Async().AsTask();
            probe.Pending.TrySetResult(send);
            try
            {
                await send;
            }
            finally
            {
                probe.HandlerEnded.TrySetResult();
            }
        }
    }

    public sealed record TimedReq(string Value);

    public sealed record TimedRep(string Value);

    public sealed class DelayedTimedReqProbe
    {
        public int HandlerCalls;
        public TimeSpan ReplyDelay;
    }

    public sealed class DelayedTimedReqHandler(DelayedTimedReqProbe probe)
        : IZLinkRequestHandler<TimedReq, TimedRep>
    {
        public async ValueTask<TimedRep> HandleAsync(
            TimedReq request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref probe.HandlerCalls);
            if (probe.ReplyDelay > TimeSpan.Zero)
                await Task.Delay(probe.ReplyDelay, cancellationToken).ConfigureAwait(false);
            return new TimedRep(request.Value);
        }
    }

    private sealed class SlowTimedReqSerializer : IZLinkMessageSerializer
    {
        public TimeSpan Delay;

        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            if (Delay > TimeSpan.Zero)
                Thread.Sleep(Delay);
            return ZLinkEncodedPayload.From(JsonSerializer.SerializeToUtf8Bytes(value, type));
        }

        public object? Deserialize(ZLinkEncodedPayload payload, Type type) =>
            JsonSerializer.Deserialize(payload.Bytes.Span, type);
    }

    [Fact]
    public async Task ClientServerRequest_SubtractsSerializationTimeFromSubmitTimeout_AndSkipsSendWhenExpired()
    {
        var probe = new DelayedTimedReqProbe();
        var serverSerializer = new SlowTimedReqSerializer();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(probe);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddRequestHandler<DelayedTimedReqHandler, TimedReq, TimedRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        server
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Codecs.AddSerializer(
                "application/x-timed",
                serverSerializer,
                static type => type == typeof(TimedReq) || type == typeof(TimedRep)
            );
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientSerializer = new SlowTimedReqSerializer();
        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        client
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Codecs.AddSerializer(
                "application/x-timed",
                clientSerializer,
                static type => type == typeof(TimedReq) || type == typeof(TimedRep)
            );
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));
            var route = client.GetRequiredService<IZLinkRouteClient>();

            // Case 1: Serialization consumes the full timeout -> must fail with DeadlineExceeded
            // without sending anything to the server.
            clientSerializer.Delay = TimeSpan.FromMilliseconds(160);
            probe.ReplyDelay = TimeSpan.Zero;
            var expiredError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new TimedReq("expired"))
                    .Timeout(TimeSpan.FromMilliseconds(100))
                    .Async<TimedRep>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, expiredError.Kind);
            await Task.Delay(100);
            Assert.Equal(0, Volatile.Read(ref probe.HandlerCalls));

            // Case 2: Serialization consumes 220ms of a 300ms timeout (~80ms left).
            // A server replying after 200ms must time out rather than receiving the full 300ms.
            clientSerializer.Delay = TimeSpan.FromMilliseconds(220);
            probe.ReplyDelay = TimeSpan.FromMilliseconds(200);
            var partialError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new TimedReq("partial"))
                    .Timeout(TimeSpan.FromMilliseconds(300))
                    .Async<TimedRep>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, partialError.Kind);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    public sealed class ShutdownBlockGate
    {
        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class ShutdownBlockHandler(ShutdownBlockGate gate)
        : IZLinkRequestHandler<EchoReq, EchoRep>
    {
        public async ValueTask<EchoRep> HandleAsync(
            EchoReq request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            if (request.Value == "hold-drain")
            {
                gate.Entered.TrySetResult();
                await gate.Release.Task.ConfigureAwait(false);
            }
            return new EchoRep(request.Value);
        }
    }

    public sealed class ShutdownNoticeHandler : IZLinkSendHandler<NoticeMsg>
    {
        public ValueTask HandleAsync(
            NoticeMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    // Spec 01-submit-and-completion section 7: the socket close ends a pending send. A send that
    // ended earlier could still be delivered by the socket that is open.
    [Fact]
    public async Task PendingSend_EndsByTheSocketCloseOfAStoppingClient_AndIsNeverDelivered()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(SingleDealerClientTests),
                nameof(PendingSend_EndsByTheSocketCloseOfAStoppingClient_AndIsNeverDelivered)
            )
        )
            return;

        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        var probe = new NoticeProbe();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(probe);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetWeight(0)
                .AddSendHandler<NoticeHandler, NoticeMsg>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        Task? admission = null;
        bool? endedBeforeClose = null;
        var stoppingServices = new ServiceCollection();
        stoppingServices.AddSingleton<IZLinkBackendAdapterFactory>(
            new InterceptingDealerAdapterFactory(
                new ZLinkDotNetBackendAdapterFactory(),
                static dealer => dealer.ConnectionAttemptsSnapshot(),
                onSendSubmitted: submitted => Volatile.Write(ref admission, submitted),
                onClose: () => endedBeforeClose ??= Volatile.Read(ref admission)?.IsCompleted
            )
        );
        stoppingServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var stopping = stoppingServices.BuildServiceProvider();
        var stoppingRuntime = stopping.GetRequiredService<ZLinkFrameworkRuntime>();
        await stoppingRuntime.StartAsync(CancellationToken.None);

        var laterServices = new ServiceCollection();
        laterServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var later = laterServices.BuildServiceProvider();
        var laterRuntime = later.GetRequiredService<ZLinkFrameworkRuntime>();
        try
        {
            var transport = stoppingRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(
                () =>
                    transport.ReadyCount == 1
                    && transport.SnapshotConnections().Single().Weight == 0,
                TimeSpan.FromSeconds(5)
            );
            var pending = stopping
                .GetRequiredService<IZLinkRouteClient>()
                .SendToChannel("work", new NoticeMsg("pending"))
                .Async()
                .AsTask();
            Assert.False(Volatile.Read(ref admission)!.IsCompleted);

            await stoppingRuntime
                .StopAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                pending.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            Assert.False(endedBeforeClose);

            // The server accepts again only now. It runs every message it accepted before it stops.
            await laterRuntime.StartAsync(CancellationToken.None);
            server.GetRequiredService<IZLinkRouteMeshRuntimeOptions>().Channel("work").Weight = 100;
            await later
                .GetRequiredService<IZLinkRouteClient>()
                .SendToChannel("work", new NoticeMsg("later"))
                .Async()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            await probe.Received.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await serverRuntime.StopAsync(CancellationToken.None);
            Assert.Equal("later", Assert.Single(probe.Items));
        }
        finally
        {
            await stoppingRuntime.StopAsync(CancellationToken.None);
            await laterRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task HostShutdown_EndsWithinItsDeadline_WhileAHandlerAwaitsAPendingSend()
    {
        var probe = new BlockedSendProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddSendHandler<BlockedSendHandler, NoticeMsg>();
            options.AddClientServerChannel("work").Client();
            options.AddClientServerChannel("blocked").Client().Connect("tcp://127.0.0.1:0");
        });
        await using var provider = services.BuildServiceProvider();
        await provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService)
            .StartAsync(CancellationToken.None);

        await provider
            .GetRequiredService<IZLinkRouteClient>()
            .SendToChannel("work", new NoticeMsg("start"))
            .Async()
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        var pending = await probe.Pending.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(pending.IsCompleted);

        // The drain waits for the handler until the deadline, then the forced stop closes the
        // socket that the handler's send waits on.
        var terminated = await provider
            .GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(TimeSpan.FromSeconds(1))
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, terminated.Outcome);
        await probe.HandlerEnded.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => pending);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
    }

    [Fact]
    public async Task SendAndRequestAfterShutdownStarts_FailWithShuttingDownWithoutCreatingNewSocket()
    {
        var dealerCreateCount = 0;
        var adapterFactory = new InterceptingDealerAdapterFactory(
            new ZLinkDotNetBackendAdapterFactory(),
            static dealer => dealer.ConnectionAttemptsSnapshot(),
            onCreateDealer: () => Interlocked.Increment(ref dealerCreateCount),
            wrapDealer: false
        );
        var gate = new ShutdownBlockGate();
        var services = new ServiceCollection();
        services.AddSingleton<IZLinkBackendAdapterFactory>(adapterFactory);
        services.AddSingleton(gate);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddSendHandler<ShutdownNoticeHandler, NoticeMsg>()
                .AddRequestHandler<ShutdownBlockHandler, EchoReq, EchoRep>();
            options.AddClientServerChannel("work").Client();
        });
        await using var provider = services.BuildServiceProvider();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static s => s is ZLinkFrameworkHostedService);
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await hosted.StartAsync(CancellationToken.None);

        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        var serverIdentity = (
            await state.RunStateAsync(() =>
                state.ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "channel")]
            )
        ).ClientServerServer!;
        var transport = runtime.GetClientServerClientRuntime("work");
        await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));
        Assert.Equal(1, Volatile.Read(ref dealerCreateCount));

        var route = provider.GetRequiredService<IZLinkRouteClient>();
        Task? stopTask = null;
        try
        {
            var inflight = route
                .RequestToChannel("work", new EchoReq("hold-drain"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<EchoRep>()
                .AsTask();
            await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Start host shutdown; drain seals application admission while the in-flight handler holds drain open.
            stopTask = hosted.StopAsync(CancellationToken.None);
            await WaitUntilAsync(() => serverIdentity.IsDraining, TimeSpan.FromSeconds(5));
            Assert.False(stopTask.IsCompleted);

            var sendDuringDrain = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route.SendToChannel("work", new NoticeMsg("after-shutdown-start")).Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, sendDuringDrain.Kind);

            var reqDuringDrain = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new EchoReq("after-shutdown-start"))
                    .Timeout(TimeSpan.FromSeconds(2))
                    .Async<EchoRep>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, reqDuringDrain.Kind);
            Assert.Equal(1, Volatile.Read(ref dealerCreateCount));

            gate.Release.TrySetResult();
            Assert.Equal("hold-drain", (await inflight.WaitAsync(TimeSpan.FromSeconds(10))).Value);
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));

            // After shutdown completes, new calls still fail with ShuttingDown and create zero sockets.
            var sendAfterStop = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route.SendToChannel("work", new NoticeMsg("after-stop")).Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, sendAfterStop.Kind);

            var reqAfterStop = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new EchoReq("after-stop"))
                    .Timeout(TimeSpan.FromSeconds(2))
                    .Async<EchoRep>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, reqAfterStop.Kind);
            Assert.Equal(1, Volatile.Read(ref dealerCreateCount));
        }
        finally
        {
            gate.Release.TrySetResult();
            if (stopTask is null)
                await hosted.StopAsync(CancellationToken.None);
        }
    }

    private sealed class FlowLogCollector : ILoggerFactory, ILogger
    {
        public ConcurrentQueue<string> Lines { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider) { }

        public void Dispose() { }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            var text = formatter(state, exception);
            if (!string.IsNullOrEmpty(text))
                Lines.Enqueue(text);
        }
    }

    [Fact]
    public async Task ClientServerFlowTraces_OmitServerRidOnClient_AndIncludeServerRidOnServer()
    {
        var serverLogs = new FlowLogCollector();
        var clientLogs = new FlowLogCollector();
        var noticeReceived = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var serverServices = new ServiceCollection();
        serverServices.AddSingleton<ILoggerFactory>(serverLogs);
        serverServices.AddSingleton(noticeReceived);
        serverServices.AddSingleton(new NamedTag("trace"));
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .AddSendHandler<SignalingNoticeHandler, NoticeMsg>()
                .AddRequestHandler<EchoReqHandler, EchoReq, EchoRep>();
        });
        await using var server = serverServices.BuildServiceProvider();
        server
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var serverRidHex = (
            await serverState.RunStateAsync(() =>
                serverState.ClientServerServerBundles[
                    ZLinkChannelName.FromBoundary("work", "channel")
                ]
            )
        )
            .ClientServerServer!
            .ServerRidHex;

        var clientServices = new ServiceCollection();
        clientServices.AddSingleton<ILoggerFactory>(clientLogs);
        clientServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddClientServerChannel("work").Client().Connect(endpoint);
        });
        await using var client = clientServices.BuildServiceProvider();
        client
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilAsync(() => transport.ReadyCount == 1, TimeSpan.FromSeconds(5));
            var route = client.GetRequiredService<IZLinkRouteClient>();

            await route.SendToChannel("work", new NoticeMsg("traced-send")).Async();
            await noticeReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var reply = await route
                .RequestToChannel("work", new EchoReq("traced-req"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<EchoRep>();
            Assert.Equal("trace:traced-req", reply.Value);

            await WaitUntilAsync(
                () =>
                    clientLogs.Lines.Count(static l =>
                        l.Contains("zlink flow:", StringComparison.Ordinal)
                    ) >= 2
                    && serverLogs.Lines.Count(static l =>
                        l.Contains("zlink flow:", StringComparison.Ordinal)
                    ) >= 4,
                TimeSpan.FromSeconds(5)
            );
            MessageFlowDeliveryTests.WaitForDelivery();

            var clientFlowLines = clientLogs
                .Lines.Where(static l => l.Contains("zlink flow:", StringComparison.Ordinal))
                .ToArray();
            Assert.Contains(
                clientFlowLines,
                static l => l.Contains("phase=sent", StringComparison.Ordinal)
            );
            Assert.All(
                clientFlowLines,
                static line => Assert.DoesNotContain("server_rid=", line, StringComparison.Ordinal)
            );

            var serverFlowLines = serverLogs
                .Lines.Where(static l => l.Contains("zlink flow:", StringComparison.Ordinal))
                .ToArray();
            var expectedServerRid = $"server_rid={serverRidHex}";
            Assert.Contains(
                serverFlowLines,
                static l => l.Contains("phase=received", StringComparison.Ordinal)
            );
            Assert.Contains(
                serverFlowLines,
                static l => l.Contains("phase=admitted", StringComparison.Ordinal)
            );
            Assert.Contains(
                serverFlowLines,
                static l => l.Contains("phase=completed", StringComparison.Ordinal)
            );
            Assert.Contains(
                serverFlowLines,
                static l => l.Contains("phase=replied", StringComparison.Ordinal)
            );
            Assert.All(
                serverFlowLines,
                line => Assert.Contains(expectedServerRid, line, StringComparison.Ordinal)
            );
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void ResolveConnectedMonitorEndpoint_MapsNumericLoopbackToActiveLocalhost_AndIgnoresRemovedEndpoints()
    {
        var connected = new HashSet<string>(StringComparer.Ordinal)
        {
            "tcp://localhost:5000",
            "tls://localhost:5001",
            "tcp://127.0.0.1:6000",
        };

        // Direct hits keep exact endpoint.
        Assert.Equal(
            "tcp://localhost:5000",
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://localhost:5000"
            )
        );
        Assert.Equal(
            "tcp://127.0.0.1:6000",
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://127.0.0.1:6000"
            )
        );

        // Numeric IPv4/IPv6 loopback reconnect events map to active localhost:<port>.
        Assert.Equal(
            "tcp://localhost:5000",
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://127.0.0.1:5000"
            )
        );
        Assert.Equal(
            "tcp://localhost:5000",
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://[::1]:5000"
            )
        );
        Assert.Equal(
            "tls://localhost:5001",
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tls://127.0.0.1:5001"
            )
        );

        // Wrong port, wrong scheme, non-loopback IP, and removed endpoints remain ignored.
        Assert.Null(
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://127.0.0.1:5002"
            )
        );
        Assert.Null(
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "ws://127.0.0.1:5000"
            )
        );
        Assert.Null(
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://10.0.0.1:5000"
            )
        );
        Assert.Null(
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://localhost:6000"
            )
        );

        connected.Remove("tcp://localhost:5000");
        Assert.Null(
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://127.0.0.1:5000"
            )
        );
        Assert.Null(
            ZLinkClientServerClientRuntime.ResolveConnectedMonitorEndpoint(
                connected,
                "tcp://[::1]:5000"
            )
        );
    }

    [Fact]
    public void ApplyMonitorEvents_PreservesReconnectInitialWeightAndFencesStaleConnections()
    {
        const string endpoint = "tcp://127.0.0.1:45901";
        var connected = new HashSet<string>(StringComparer.Ordinal) { endpoint };
        var rid1 = RoutingId.From("srv-v1");
        var rid2 = RoutingId.From("srv-v2");

        MonitorEvent Ready(RoutingId rid, ulong connId) =>
            new(
                Event: MonitorEventType.ConnectionReady,
                Value: 1,
                RoutingId: rid,
                LocalAddr: "",
                RemoteAddr: endpoint,
                ConnectionId: connId,
                TransportLane: 0,
                Flags: MonitorEventFlags.ConnectionReadyEdge
            );
        MonitorEvent Weight(RoutingId rid, long value, ulong connId) =>
            new(
                Event: MonitorEventType.PeerWeightChanged,
                Value: (ulong)value,
                RoutingId: rid,
                LocalAddr: "",
                RemoteAddr: endpoint,
                ConnectionId: connId,
                TransportLane: 0,
                Flags: MonitorEventFlags.None
            );
        MonitorEvent Disc(RoutingId rid, ulong connId) =>
            new(
                Event: MonitorEventType.Disconnected,
                Value: 0,
                RoutingId: rid,
                LocalAddr: "",
                RemoteAddr: endpoint,
                ConnectionId: connId,
                TransportLane: 0,
                Flags: MonitorEventFlags.None
            );

        // (a) READY(C1) -> WEIGHT(C2, 50) -> DISCONNECTED(C1) -> READY(C2) => weight 50, srv-v2
        var stateA = new Dictionary<string, ZLinkClientServerClientRuntime.EndpointMonitorState>(
            StringComparer.Ordinal
        );
        ZLinkClientServerClientRuntime.ApplyMonitorEvents(
            connected,
            stateA,
            [Ready(rid1, 1), Weight(rid2, 50, 2), Disc(rid1, 1), Ready(rid2, 2)]
        );
        Assert.Equal(50, stateA[endpoint].Weight);
        Assert.Equal(rid2, stateA[endpoint].ServerRid);
        Assert.Equal(2UL, stateA[endpoint].ConnectionId);

        // (b) READY(C1) -> DISCONNECTED(C1) -> WEIGHT(C2, 50) -> READY(C2) => weight 50
        var stateB = new Dictionary<string, ZLinkClientServerClientRuntime.EndpointMonitorState>(
            StringComparer.Ordinal
        );
        ZLinkClientServerClientRuntime.ApplyMonitorEvents(
            connected,
            stateB,
            [Ready(rid1, 1), Disc(rid1, 1), Weight(rid2, 50, 2), Ready(rid2, 2)]
        );
        Assert.Equal(50, stateB[endpoint].Weight);
        Assert.Equal(rid2, stateB[endpoint].ServerRid);

        // (c) READY(C1) -> WEIGHT(C2, 50) -> READY(C2) -> stale WEIGHT/READY/DISC(C1) => weight 50
        var stateC = new Dictionary<string, ZLinkClientServerClientRuntime.EndpointMonitorState>(
            StringComparer.Ordinal
        );
        ZLinkClientServerClientRuntime.ApplyMonitorEvents(
            connected,
            stateC,
            [
                Ready(rid1, 1),
                Weight(rid2, 50, 2),
                Ready(rid2, 2),
                Weight(rid1, 77, 1),
                Ready(rid1, 1),
                Disc(rid1, 1),
            ]
        );
        Assert.Equal(50, stateC[endpoint].Weight);
        Assert.Equal(rid2, stateC[endpoint].ServerRid);
        Assert.Equal(2UL, stateC[endpoint].ConnectionId);

        // (d) READY(C1) -> DISCONNECTED(C1) -> stale WEIGHT(C1, 77) => ignored (weight 100)
        var stateD = new Dictionary<string, ZLinkClientServerClientRuntime.EndpointMonitorState>(
            StringComparer.Ordinal
        );
        ZLinkClientServerClientRuntime.ApplyMonitorEvents(
            connected,
            stateD,
            [Ready(rid1, 1), Disc(rid1, 1), Weight(rid1, 77, 1)]
        );
        Assert.Equal(100, stateD[endpoint].Weight);
        Assert.Equal(0UL, stateD[endpoint].ConnectionId);
    }

    [Fact]
    public async Task ApplyMonitorEvents_IgnoresStalePeerWeightChangedFromOlderConnectionId()
    {
        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        await using var context = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        var taskRunner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        var endpoint = NextLoopbackEndpoint();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            context,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            taskRunner
        );
        client.AddManual(endpoint);

        var newRid = RoutingId.From("srv-new");
        var oldRid = RoutingId.From("srv-old");
        Assert.True(
            await client.ApplyMonitorEventsAsync([
                new MonitorEvent(
                    MonitorEventType.ConnectionReady,
                    0,
                    newRid,
                    string.Empty,
                    endpoint,
                    2,
                    0,
                    MonitorEventFlags.ConnectionReadyEdge
                ),
                new MonitorEvent(
                    MonitorEventType.PeerWeightChanged,
                    80,
                    newRid,
                    string.Empty,
                    endpoint,
                    2,
                    0,
                    MonitorEventFlags.None
                ),
            ])
        );

        // A delayed PeerWeightChanged from an older ConnectionId (1 < 2) must be ignored.
        Assert.False(
            await client.ApplyMonitorEventsAsync([
                new MonitorEvent(
                    MonitorEventType.PeerWeightChanged,
                    0,
                    oldRid,
                    string.Empty,
                    endpoint,
                    1,
                    0,
                    MonitorEventFlags.None
                ),
            ])
        );

        var target = Assert.Single(client.SnapshotConnections());
        Assert.Equal(newRid, target.ServerRid);
        Assert.Equal(80, target.Weight);
    }

    [Fact]
    public async Task SnapshotConnections_BeforeMonitorEvent_UsesAutomaticDescriptorWeight()
    {
        await using var pollerLease = TestUnderlyingSocketPoller.CreateLease();
        await using var context = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        var errors = new ZLinkRuntimeErrorSink();
        using var stop = new CancellationTokenSource();
        var taskRunner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        var endpoint = NextLoopbackEndpoint();
        var serverRid = RoutingId.From("srv-auto-w0");
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            context,
            new ZLinkSocketConfig(),
            stop.Token,
            errors,
            taskRunner
        );

        await client.ReplaceAutomaticAsync([
            new ZLinkClientServerServerDescriptor(
                "work",
                serverRid,
                1,
                1,
                endpoint,
                0,
                ZLinkFrameworkRuntimeState.Serving,
                "plaintext",
                "owner-1",
                1,
                DateTimeOffset.UtcNow
            ),
        ]);

        var target = Assert.Single(client.SnapshotConnections());
        Assert.Equal(serverRid, target.ServerRid);
        Assert.Equal(0, target.Weight);
    }

    public sealed class SignalingNoticeHandler(TaskCompletionSource received)
        : IZLinkSendHandler<NoticeMsg>
    {
        public ValueTask HandleAsync(
            NoticeMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            received.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private static int NextFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static string NextLoopbackEndpoint() => $"tcp://127.0.0.1:{NextFreePort()}";

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = Stopwatch.GetTimestamp();
        while (!predicate())
        {
            if (Stopwatch.GetElapsedTime(deadline) >= timeout)
                throw new TimeoutException("Condition was not met before timeout.");
            await Task.Delay(15);
        }
    }
}
