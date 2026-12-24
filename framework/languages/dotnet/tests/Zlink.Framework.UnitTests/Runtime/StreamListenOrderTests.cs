using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.StreamListenOrder;

/// <summary>
/// STREAM session §2: the node opens the socket monitor before it binds the first address, so a
/// connection made the moment the address opens still gets its session (#836, #806).
/// </summary>
public sealed class StreamListenOrderTests
{
    /// <summary>
    /// Holds each monitor open call until a client has connected, but only when the address
    /// already accepts connections. A node that binds first lets the client in there and loses its
    /// ConnectionReady.
    /// </summary>
    [Theory]
    [InlineData("tcp")]
    [InlineData("ws")]
    public async Task Connections_made_when_the_addresses_open_get_their_sessions(string scheme)
    {
        var nodes = new[] { new ListeningNode(FreePort()), new ListeningNode(FreePort()) };
        var opened = 0;
        var builder = Host.CreateApplicationBuilder();
        AddMonitorObserver(
            builder,
            monitors: null,
            () =>
            {
                // Nodes start in registration order, and each has one monitor.
                var node = nodes[opened++];
                node.AddressWasOpen = Accepts(node.Port);
                if (node.AddressWasOpen)
                    node.Connected.Task.Wait(TimeSpan.FromSeconds(5));
            }
        );
        AddPlainServer(
            builder,
            TimeSpan.FromSeconds(5),
            nodes.Select(node => $"{scheme}://127.0.0.1:{node.Port}").ToArray()
        );
        using var app = builder.Build();
        using var stopClients = new CancellationTokenSource();
        var clients = nodes
            .Select(node =>
                Task.Run(() =>
                    ConnectAndRequestAsync(
                        $"{scheme}://127.0.0.1:{node.Port}",
                        () => node.Connected.TrySetResult(),
                        stopClients.Token
                    )
                )
            )
            .ToArray();
        try
        {
            await app.StartAsync();
            Assert.All(await Task.WhenAll(clients), static outcome => Assert.Equal("ok", outcome));
            Assert.Equal(2, opened);
            Assert.All(
                nodes,
                static node =>
                    Assert.False(node.AddressWasOpen, "The address was open before the monitor.")
            );
        }
        finally
        {
            await StopClientsAsync(stopClients, clients);
            await app.StopAsync();
        }
    }

    /// <summary>
    /// The second node cannot bind its address. Startup fails, closes the monitors of both nodes
    /// and frees the first address.
    /// </summary>
    [Fact]
    public async Task Bind_failure_closes_the_monitors_that_were_open()
    {
        using var holder = new TcpListener(IPAddress.Loopback, 0) { ExclusiveAddressUse = true };
        holder.Start();
        var taken = ((IPEndPoint)holder.LocalEndpoint).Port;
        var first = FreePort();
        var monitors = new List<ObservedMonitor>();
        var builder = Host.CreateApplicationBuilder();
        AddMonitorObserver(builder, monitors, static () => { });
        AddPlainServer(
            builder,
            TimeSpan.FromSeconds(5),
            $"tcp://127.0.0.1:{first}",
            $"tcp://127.0.0.1:{taken}"
        );
        using var app = builder.Build();

        await Assert.ThrowsAnyAsync<Exception>(() =>
            app.StartAsync().WaitAsync(TimeSpan.FromSeconds(30))
        );

        Assert.Equal(2, monitors.Count);
        Assert.All(monitors, static monitor => Assert.Equal(1, monitor.CloseCount));
        Assert.False(Accepts(first));
    }

    /// <summary>
    /// One host and 48 clients that retry until the address opens. Each client's first request
    /// must be answered.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task First_requests_of_clients_that_wait_for_the_address_are_answered(bool actor)
    {
        var endpoint = $"ws://127.0.0.1:{FreePort()}";
        var builder = Host.CreateApplicationBuilder();
        if (actor)
            AddActorServer(builder, endpoint);
        else
            AddPlainServer(builder, TimeSpan.FromSeconds(30), endpoint);
        using var app = builder.Build();
        using var stopClients = new CancellationTokenSource();
        var clients = Enumerable
            .Range(0, 48)
            .Select(index =>
                Task.Run(() =>
                    ConnectAndRequestAsync(
                        endpoint,
                        static () => { },
                        stopClients.Token,
                        actor ? $"start-actor:{index}:{Guid.NewGuid():N}" : null
                    )
                )
            )
            .ToArray();
        try
        {
            await app.StartAsync();
            var outcomes = await Task.WhenAll(clients);
            Assert.Equal(
                "48x ok",
                string.Join(
                    "; ",
                    outcomes
                        .GroupBy(static outcome => outcome)
                        .Select(static group => $"{group.Count()}x {group.Key}")
                )
            );
        }
        finally
        {
            await StopClientsAsync(stopClients, clients);
            await app.StopAsync();
        }
    }

    /// <summary>Ends the clients that still wait for an address, also when the start failed.</summary>
    private static async Task StopClientsAsync(CancellationTokenSource stop, Task[] clients)
    {
        await stop.CancelAsync();
        await Task.WhenAll(clients).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    /// <summary>Connects as soon as the address accepts, then sends the first request.</summary>
    private static async Task<string> ConnectAndRequestAsync(
        string endpoint,
        Action connected,
        CancellationToken stop,
        string? actor = null
    )
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(stop);
        limit.CancelAfter(TimeSpan.FromSeconds(60));
        while (true)
        {
            await using var client = ZlinkStreamConnectorFactory.Create(
                new()
                {
                    Endpoint = new Uri(endpoint),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    RequestTimeout = TimeSpan.FromSeconds(10),
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                }
            );
            try
            {
                await client.Connect.Async();
            }
            catch (Exception)
            {
                await Task.Delay(2, limit.Token);
                continue;
            }
            connected();
            try
            {
                if (actor is null)
                    await client.Request(new SPing()).Async<SPong>();
                else
                    await client.Request(new SLogin(actor)).Async<SPong>();
                return "ok";
            }
            catch (Exception error)
            {
                return $"{error.GetType().Name}: {error.Message}";
            }
        }
    }

    private static void AddPlainServer(
        HostApplicationBuilder builder,
        TimeSpan requestTimeout,
        params string[] endpoints
    ) =>
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.DefaultRequestTimeout = requestTimeout;
            // Each STREAM node needs its own session type.
            o.AddStreamNode("clients").Bind(endpoints[0]).AddSession<SFirstSession>();
            if (endpoints.Length > 1)
                o.AddStreamNode("more-clients").Bind(endpoints[1]).AddSession<SSecondSession>();
        });

    private static void AddActorServer(HostApplicationBuilder builder, string endpoint) =>
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            var objects = o.AddRouteMesh("start").Listen("tcp://127.0.0.1:0").Objects().Server();
            objects.AddEntrySpot<SEntry>();
            objects.AddActorFactory<SActor, SFactory>("actor", f => f.DisableRelocation());
            o.AddStreamNode("clients")
                .Bind(endpoint)
                .EnableActorDispatch()
                .AddSession<SActorSession>();
        });

    private static void AddMonitorObserver(
        HostApplicationBuilder builder,
        List<ObservedMonitor>? monitors,
        Action beforeOpen
    ) =>
        builder.Services.AddSingleton<IZLinkBackendAdapterFactory>(
            services => new MonitorObserverFactory(
                new ZLinkDotNetBackendAdapterFactory(services.GetService<ILoggerFactory>()),
                monitors,
                beforeOpen
            )
        );

    // Clients retry a closed address here. Below the ephemeral range, none of their own ports can
    // take it or connect to itself.
    private static int FreePort()
    {
        while (true)
        {
            using var listener = new TcpListener(
                IPAddress.Loopback,
                Random.Shared.Next(20000, 32000)
            );
            try
            {
                listener.Start();
                return ((IPEndPoint)listener.LocalEndpoint).Port;
            }
            catch (SocketException) { }
        }
    }

    private static bool Accepts(int port)
    {
        using var probe = new TcpClient();
        try
        {
            probe.Connect(IPAddress.Loopback, port);
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
    }

    private sealed class ListeningNode(int port)
    {
        public int Port { get; } = port;
        public bool AddressWasOpen { get; set; }
        public TaskCompletionSource Connected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class MonitorObserverFactory(
        IZLinkBackendAdapterFactory inner,
        List<ObservedMonitor>? monitors,
        Action beforeOpen
    ) : IZLinkBackendAdapterFactory, IZLinkMonitoringBackendAdapter
    {
        private readonly IZLinkMonitoringBackendAdapter _monitoring =
            inner.CreateMonitoringAdapter();

        public IZLinkBackendRuntimeContext CreateRuntimeContext() => inner.CreateRuntimeContext();

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() => this;

        public IZLinkBackendSocketMonitor OpenSocketMonitor(IAsyncDisposable socket)
        {
            beforeOpen();
            var monitor = new ObservedMonitor(_monitoring.OpenSocketMonitor(socket));
            monitors?.Add(monitor);
            return monitor;
        }
    }

    private sealed class ObservedMonitor(IZLinkBackendSocketMonitor inner)
        : IZLinkBackendSocketMonitor
    {
        public int CloseCount { get; private set; }

        public IZLinkBackendSocketPoller CreateReceivePoller() => inner.CreateReceivePoller();

        public bool TryRecv(out ZLinkBackendSocketMonitorEvent monitorEvent) =>
            inner.TryRecv(out monitorEvent);

        public ValueTask DisposeAsync()
        {
            CloseCount++;
            return inner.DisposeAsync();
        }
    }
}

public sealed record SPing;

public sealed record SPong;

public sealed record SLogin(string Actor);

public sealed class SFirstSession(IZLinkSessionContext context) : SPlainSession(context);

public sealed class SSecondSession(IZLinkSessionContext context) : SPlainSession(context);

public abstract class SPlainSession(IZLinkSessionContext context) : IZLinkSession
{
    public IZLinkSessionContext Context { get; } = context;

    public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage message,
        CancellationToken ct
    ) => await Context.Client.Reply(new SPong()).Async();
}

public sealed class SActorSession(IZLinkSessionContext context, IZLinkActorManager actors)
    : IZLinkSession
{
    public IZLinkSessionContext Context { get; } = context;

    public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage message,
        CancellationToken ct
    )
    {
        var result = await actors
            .GetOrCreate(message.Decode<SLogin>().Actor, "actor")
            .InMesh("start")
            .Async(ct);
        var actor = result switch
        {
            ZLinkActorCreateResult.Created created => created.Actor,
            ZLinkActorCreateResult.Existing existing => existing.Actor,
            _ => throw new InvalidOperationException("Actor creation failed."),
        };
        await Context.Actors.BindAsync(actor, ct);
        await Context.Client.Reply(new SPong()).Async();
    }
}

public sealed class SActor(IZLinkActorContext context) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;
}

public sealed class SFactory : IZLinkActorFactory<SActor>
{
    public ValueTask<SActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct = default
    ) => ValueTask.FromResult(new SActor(context));

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct
    ) => await CreateAsync(context, ct);
}

public sealed class SEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<SActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure() { }

    public ValueTask OnJoinedActorAsync(SActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(SActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(SActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}
