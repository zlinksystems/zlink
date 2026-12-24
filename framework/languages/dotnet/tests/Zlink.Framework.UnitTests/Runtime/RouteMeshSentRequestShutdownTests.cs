using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.UnitTests.ClientServerSentRequestShutdownTests;

namespace Zlink.Framework.UnitTests;

/// <summary>Shutdown waits for the replies to RouteMesh requests its host already sent.</summary>
public sealed class RouteMeshSentRequestShutdownTests(ITestOutputHelper output)
{
    private const string Mesh = "sent-request-mesh";
    private const string Channel = "sent-request-channel";

    public enum Route
    {
        Channel,
        Node,
    }

    public sealed record WorkRequest(string Step, Route Route = Route.Channel);

    public sealed record WorkReply(string Value);

    public sealed class WorkProbe
    {
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Released { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class WorkHandler(WorkProbe probe, IServiceProvider services)
        : IZLinkRequestHandler<WorkRequest, WorkReply>,
            IZLinkRouteRequestHandler<WorkRequest, WorkReply>
    {
        ValueTask<WorkReply> IZLinkRequestHandler<WorkRequest, WorkReply>.HandleAsync(
            WorkRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => HandleAsync(request);

        ValueTask<WorkReply> IZLinkRouteRequestHandler<WorkRequest, WorkReply>.HandleAsync(
            WorkRequest request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => HandleAsync(request);

        private async ValueTask<WorkReply> HandleAsync(WorkRequest request)
        {
            switch (request.Step)
            {
                case "hold":
                    probe.Entered.TrySetResult();
                    await probe.Released.Task.ConfigureAwait(false);
                    return new WorkReply("done");
                case "ask-own-host":
                    probe.Entered.TrySetResult();
                    await probe.Released.Task.ConfigureAwait(false);
                    var nested = Send(services, request.Route, "echo", LongDeadline).Reply;
                    return new WorkReply(
                        (await FailureKindAsync(nested))?.ToString() ?? (await nested).Value
                    );
                case "fail":
                    throw new InvalidOperationException("handler failure");
                default:
                    return new WorkReply("done");
            }
        }
    }

    [Theory]
    [InlineData(Route.Channel, false)]
    [InlineData(Route.Channel, true)]
    [InlineData(Route.Node, false)]
    [InlineData(Route.Node, true)]
    public async Task Shutdown_waits_for_the_reply_to_a_request_it_sent(Route route, bool sentLate)
    {
        await using var hosts = await Hosts.StartAsync(connect: !sentLate);
        var (request, sent) = hosts.Request(route, "hold");
        if (sentLate)
        {
            await WaitUntilAsync(() => hosts.ClientNode.PendingOperationCount != 0);
            Assert.False(sent.IsCompleted);
            hosts.Connect();
        }
        await sent.WaitAsync(Guard);
        await hosts.Probe.Entered.Task.WaitAsync(Guard);

        var shutdown = ShutDownAsync(hosts.Client, LongDeadline);
        await GiveTimeToEndEarlyAsync(shutdown);
        hosts.Probe.Released.TrySetResult();

        Assert.Equal("done", (await request.WaitAsync(Guard)).Value);
        Assert.Null(await shutdown.WaitAsync(Guard));
    }

    [Theory]
    [InlineData(Route.Channel)]
    [InlineData(Route.Node)]
    public async Task Shutdown_does_not_wait_for_a_request_that_could_not_be_sent(Route route)
    {
        await using var hosts = await Hosts.StartAsync(connect: false);
        var (request, sent) = hosts.Request(route, "echo", TimeSpan.FromSeconds(10));
        await WaitUntilAsync(() => hosts.ClientNode.PendingOperationCount != 0);
        Assert.False(sent.IsCompleted);

        var started = Stopwatch.GetTimestamp();
        var reason = await ShutDownAsync(hosts.Client, LongDeadline).WaitAsync(Guard);
        Report("unsent request", started, reason);

        // Waiting for it would have ended it at its own deadline instead.
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, await FailureKindAsync(request));
        Assert.Null(reason);
    }

    [Theory]
    [InlineData(Route.Channel, "disconnected", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(Route.Node, "disconnected", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(Route.Channel, "silent", ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(Route.Node, "silent", ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(
        Route.Channel,
        "silent past the shutdown deadline",
        ZLinkFrameworkErrorKind.ShuttingDown
    )]
    [InlineData(
        Route.Node,
        "silent past the shutdown deadline",
        ZLinkFrameworkErrorKind.ShuttingDown
    )]
    public async Task Shutdown_ends_when_the_peer_never_answers(
        Route route,
        string peer,
        ZLinkFrameworkErrorKind expected
    )
    {
        await using var hosts = await Hosts.StartAsync();
        var shutdownExpiresFirst = expected == ZLinkFrameworkErrorKind.ShuttingDown;
        var request = hosts
            .Request(route, "hold", peer == "silent" ? TimeSpan.FromSeconds(2) : LongDeadline)
            .Reply;
        await hosts.Probe.Entered.Task.WaitAsync(Guard);

        var started = Stopwatch.GetTimestamp();
        var shutdown = ShutDownAsync(
            hosts.Client,
            shutdownExpiresFirst ? TimeSpan.FromSeconds(2) : LongDeadline
        );
        if (peer == "disconnected")
            await hosts.StopServerAsync();
        var reason = await shutdown.WaitAsync(Guard);
        Report($"{route} {peer} peer", started, reason);

        Assert.Equal(expected, await FailureKindAsync(request));
        Assert.Equal(shutdownExpiresFirst ? ZLinkDrainForceReason.DeadlineExceeded : null, reason);
    }

    [Theory]
    [InlineData(Route.Channel, "answered", null)]
    [InlineData(Route.Node, "answered", null)]
    [InlineData(Route.Channel, "failed", ZLinkFrameworkErrorKind.InternalFailure)]
    [InlineData(Route.Node, "failed", ZLinkFrameworkErrorKind.InternalFailure)]
    [InlineData(Route.Channel, "expired", ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(Route.Node, "expired", ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(Route.Channel, "cancelled", null)]
    [InlineData(Route.Node, "cancelled", null)]
    public async Task Every_result_of_a_request_ends_the_wait(
        Route route,
        string result,
        ZLinkFrameworkErrorKind? expected
    )
    {
        await using var hosts = await Hosts.StartAsync();
        var sentRequests = hosts
            .Client.GetRequiredService<ZLinkFrameworkRuntime>()
            .SentMeshRequests;
        using var cancellation = new CancellationTokenSource();
        var step = result == "failed" ? "fail" : "hold";
        var request = hosts
            .Request(
                route,
                step,
                result == "expired" ? TimeSpan.FromSeconds(1) : LongDeadline,
                cancellation.Token
            )
            .Reply;
        if (step == "hold")
            await hosts.Probe.Entered.Task.WaitAsync(Guard);
        if (result is "answered" or "cancelled")
            Assert.False(sentRequests.WaitAsync().IsCompleted);
        if (result == "answered")
            hosts.Probe.Released.TrySetResult();
        if (result == "cancelled")
            await cancellation.CancelAsync();

        var failure = await Record.ExceptionAsync(() => request.WaitAsync(Guard));
        output.WriteLine($"{result}: {failure?.GetType().Name} {failure?.Message}");
        Assert.Equal(expected, (failure as ZLinkFrameworkException)?.Kind);
        Assert.Equal(result == "cancelled", failure is OperationCanceledException);
        Assert.True(sentRequests.WaitAsync().IsCompleted);
    }

    [Theory]
    [InlineData(Route.Channel)]
    [InlineData(Route.Node)]
    public async Task Own_request_whose_handler_has_not_started_does_not_stall_shutdown(Route route)
    {
        await using var hosts = await Hosts.StartInOneHostAsync();
        var jobs = hosts.ClientState.ApplicationJobQueue;
        var taken = jobs.TryReserveBatch(int.MaxValue);
        var (request, sent) = hosts.Request(route, "echo");
        await Task.WhenAny(sent, Task.Delay(TimeSpan.FromSeconds(1)));
        output.WriteLine($"{route}: sent {sent.IsCompleted}");

        var started = Stopwatch.GetTimestamp();
        var shutdown = ShutDownAsync(hosts.Client, LongDeadline);
        await GiveTimeToEndEarlyAsync(shutdown);
        jobs.ReleaseReserved(taken);

        var outcome = await FailureKindAsync(request);
        var reason = await shutdown.WaitAsync(Guard);
        Report($"{route} own request {outcome?.ToString() ?? "answered"}", started, reason);
        Assert.Null(reason);
    }

    [Theory]
    [InlineData(Route.Channel)]
    [InlineData(Route.Node)]
    public async Task Handler_that_asks_its_own_host_does_not_stall_shutdown(Route route)
    {
        await using var hosts = await Hosts.StartInOneHostAsync();
        var request = hosts.Request(route, "ask-own-host").Reply;
        await hosts.Probe.Entered.Task.WaitAsync(Guard);

        var started = Stopwatch.GetTimestamp();
        var shutdown = ShutDownAsync(hosts.Client, LongDeadline);
        await GiveTimeToEndEarlyAsync(shutdown);
        hosts.Probe.Released.TrySetResult();

        var outcome = (await request.WaitAsync(Guard)).Value;
        var reason = await shutdown.WaitAsync(Guard);
        Report($"{route} nested {outcome}", started, reason);
        Assert.Null(reason);
    }

    [Fact]
    public void Request_is_counted_before_it_is_submitted()
    {
        var sentRequests = new ZLinkSentRequests();
        var admission = new ZLinkRequestAdmission();
        admission.CountIn(sentRequests);
        var operation = new ImmediateRequest(sentRequests);

        ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
            operation,
            out _,
            requestAdmission: admission
        );

        Assert.False(operation.WaitAtSubmit!.IsCompleted);
        admission.End(sentRequests, null);
        Assert.True(operation.WaitAtSubmit.IsCompleted);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Request_admitted_after_it_ended_is_not_counted(bool observed)
    {
        var sentRequests = new ZLinkSentRequests();
        ZLinkRequestAdmission? admission = null;
        var request = ZLinkRequestAdmission.Run<int>(created =>
        {
            admission = created;
            created.CountIn(sentRequests);
            if (!observed)
                created.End(sentRequests, new TimeoutException());
            return new ValueTask<int>(new TaskCompletionSource<int>().Task);
        });
        if (observed)
            admission!.End(sentRequests, new TimeoutException());

        admission!.Complete();

        Assert.True(request.Admitted.IsFaulted);
        Assert.True(sentRequests.WaitAsync().IsCompleted);
    }

    /// <summary>A request the transport accepts at once.</summary>
    private sealed class ImmediateRequest(ZLinkSentRequests sentRequests) : RequestSubmitOperation
    {
        internal Task? WaitAtSubmit { get; private set; }

        public RequestSubmitOperation Message(Message message) => this;

        public RequestSubmitOperation Timeout(TimeSpan timeout) => this;

        public IReadOnlyList<Message> Submit() => throw new NotSupportedException();

        public RequestSubmission Async(CancellationToken cancellationToken = default)
        {
            WaitAtSubmit = sentRequests.WaitAsync();
            return default;
        }
    }

    private void Report(string label, long started, ZLinkDrainForceReason? reason) =>
        output.WriteLine(
            $"SHUTDOWN {label}: {Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} ms, "
                + $"reason {reason?.ToString() ?? "none"}"
        );

    private static (Task<WorkReply> Reply, Task Sent) Send(
        IServiceProvider host,
        Route route,
        string step,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    )
    {
        var client = host.GetRequiredService<IZLinkRouteClient>();
        var request = new WorkRequest(step, route);
        var call =
            route == Route.Channel
                ? client.RequestToChannel(Channel, request)
                : client.RequestToNode(Mesh, Hosts.ServerRid, request);
        var pending = call.Timeout(timeout).Async<WorkReply>(cancellationToken);
        return (pending.AsTask(), pending.Admitted.AsTask());
    }

    /// <summary>A RouteMesh node that asks and one that answers, in two hosts or in one.</summary>
    private sealed class Hosts : IAsyncDisposable
    {
        internal static readonly RoutingId ServerRid = RoutingId.From("sent-request-server");
        private static readonly RoutingId ClientRid = RoutingId.From("sent-request-client");
        private readonly ServiceProvider _server;

        // Accepts the connection of a peer that never introduces itself.
        private readonly TcpListener _silentPeer = new(IPAddress.Loopback, 0);

        private Hosts(
            ServiceProvider server,
            ServiceProvider client,
            WorkProbe probe,
            ZLinkFrameworkComponentState clientState
        )
        {
            _server = server;
            Client = client;
            Probe = probe;
            ClientState = clientState;
        }

        internal ServiceProvider Client { get; }

        internal WorkProbe Probe { get; }

        internal ZLinkFrameworkComponentState ClientState { get; }

        internal ZLinkManagedMeshNode ClientNode => NodeOf(Client);

        internal static async Task<Hosts> StartAsync(bool connect = true)
        {
            var probe = new WorkProbe();
            var server = Build(probe, ServerRid, server: true);
            await StartRuntimeAsync(server);
            var client = Build(probe, ClientRid, server: false);
            var hosts = new Hosts(server, client, probe, await StartRuntimeAsync(client));
            if (connect)
            {
                hosts.Connect();
                await WaitUntilAsync(() =>
                    client
                        .GetRequiredService<IZLinkRouteMeshRuntime>()
                        .GetStatus(Mesh)
                        .Peers.Any(static peer =>
                            peer.NodeRid == ServerRid && peer.State == ZLinkPeerState.Ready
                        )
                );
            }
            else
            {
                // A target that may still appear is what keeps a request waiting to be sent.
                hosts._silentPeer.Start();
                hosts.ClientNode.ConnectPeer(
                    $"tcp://{hosts._silentPeer.LocalEndpoint}",
                    RoutingId.From("silent-peer")
                );
                hosts.ClientNode.SetPeerExpectation(
                    ServerRid,
                    hosts.ServerEndpoint,
                    ZLinkServiceSecurityIdentity.Plaintext,
                    NodeOf(server).Status().LifecycleGeneration
                );
            }
            return hosts;
        }

        internal static async Task<Hosts> StartInOneHostAsync()
        {
            var probe = new WorkProbe();
            var host = Build(probe, ServerRid, server: true);
            return new Hosts(host, host, probe, await StartRuntimeAsync(host));
        }

        private string ServerEndpoint => NodeOf(_server).Status().LocalEndpoint!;

        internal void Connect() => ClientNode.ConnectPeer(ServerEndpoint, ServerRid);

        internal (Task<WorkReply> Reply, Task Sent) Request(
            Route route,
            string step,
            TimeSpan? timeout = null,
            CancellationToken cancellationToken = default
        ) => Send(Client, route, step, timeout ?? LongDeadline, cancellationToken);

        internal ValueTask StopServerAsync() =>
            _server
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .ForceStopAsync(CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            Probe.Released.TrySetResult();
            _silentPeer.Stop();
            await Client.DisposeAsync();
            await _server.DisposeAsync();
        }

        private static ZLinkManagedMeshNode NodeOf(ServiceProvider host) =>
            (
                (ZLinkBackendSpotNodeWrapper)
                    host.GetRequiredService<ZLinkFrameworkRuntime>().GetMeshNodeRuntime(Mesh).Node
            ).NativeNode;

        private static ServiceProvider Build(WorkProbe probe, RoutingId routingId, bool server)
        {
            var services = new ServiceCollection();
            services.AddSingleton(probe);
            services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                var mesh = options
                    .AddRouteMesh(Mesh)
                    .Listen(0)
                    .SetBindHost("127.0.0.1")
                    .SetRoutingId(routingId);
                if (server)
                {
                    mesh.Channel(Channel)
                        .Server()
                        .AddRequestHandler<WorkHandler, WorkRequest, WorkReply>();
                    mesh.AddRouteRequestHandler<WorkHandler, WorkRequest, WorkReply>();
                }
                else
                    mesh.Channel(Channel).Client();
            });
            return services.BuildServiceProvider();
        }

        private static async Task<ZLinkFrameworkComponentState> StartRuntimeAsync(
            ServiceProvider host
        )
        {
            var runtime = host.GetRequiredService<ZLinkFrameworkRuntime>();
            await runtime.StartAsync(CancellationToken.None);
            return await runtime.EnsureStartedStateAsync(CancellationToken.None);
        }
    }
}
