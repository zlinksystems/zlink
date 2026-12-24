using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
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
public sealed class StreamListenOrderTests(ITestOutputHelper output)
{
    /// <summary>
    /// Holds the monitor open call until a client has connected. A node that binds first lets the
    /// client in and loses its ConnectionReady; a node that opens the monitor first refuses the
    /// client until the monitor receives events.
    /// </summary>
    [Theory]
    [InlineData("tcp")]
    [InlineData("ws")]
    public async Task Connection_made_when_the_address_opens_gets_its_session(string scheme)
    {
        var port = FreePort();
        var endpoint = $"{scheme}://127.0.0.1:{port}";
        var connected = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var addressWasOpen = false;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IZLinkBackendAdapterFactory>(
            services => new MonitorGateFactory(
                new ZLinkDotNetBackendAdapterFactory(services.GetService<ILoggerFactory>()),
                () =>
                {
                    addressWasOpen = Accepts(port);
                    if (addressWasOpen)
                        connected.Task.Wait(TimeSpan.FromSeconds(5));
                }
            )
        );
        AddPlainServer(builder, endpoint, TimeSpan.FromSeconds(5));
        using var app = builder.Build();
        var client = Task.Run(() =>
            ConnectAndRequestAsync(endpoint, () => connected.TrySetResult())
        );
        await app.StartAsync();
        try
        {
            var result = await client.WaitAsync(TimeSpan.FromSeconds(30));
            Report(
                $"@@836 scheme={scheme} addressOpenBeforeMonitor={addressWasOpen} result={result.Outcome} afterMs={result.ElapsedMs:F0} disconnected={result.Disconnected}"
            );
            Assert.Equal("ok", result.Outcome);
            Assert.False(addressWasOpen, "The address was open before the monitor.");
        }
        finally
        {
            await app.StopAsync();
        }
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
        var rounds = int.Parse(Environment.GetEnvironmentVariable("DREP_ROUNDS") ?? "3");
        const int clients = 48;
        var outcomes = new ConcurrentQueue<ClientResult>();
        var elapsed = Stopwatch.StartNew();
        var completedRounds = 0;
        for (var round = 0; round < rounds; round++)
        {
            var endpoint = $"ws://127.0.0.1:{FreePort()}";
            var builder = Host.CreateApplicationBuilder();
            if (actor)
                AddActorServer(builder, endpoint);
            else
                AddPlainServer(builder, endpoint, TimeSpan.FromSeconds(30));
            builder.Logging.ClearProviders();
            using var app = builder.Build();
            var pending = Enumerable
                .Range(0, clients)
                .Select(index =>
                    Task.Run(() =>
                        ConnectAndRequestAsync(
                            endpoint,
                            static () => { },
                            actor ? $"start-actor:{index}:{Guid.NewGuid():N}" : null
                        )
                    )
                )
                .ToArray();
            await Task.Delay(50);
            await app.StartAsync();
            var started = Stopwatch.GetTimestamp();
            foreach (var result in await Task.WhenAll(pending).WaitAsync(TimeSpan.FromSeconds(60)))
                outcomes.Enqueue(
                    result with
                    {
                        ConnectedBeforeStarted = result.ConnectedAt < started,
                    }
                );
            await app.StopAsync();
            completedRounds++;
        }

        var lost = outcomes.Count(static item => item.Outcome != "ok");
        var kinds = outcomes
            .Where(static item => item.Outcome != "ok")
            .GroupBy(static item => item.Outcome)
            .Select(static group => $"{group.Count()}x {group.Key}");
        Report(
            $"@@806 actor={actor} gapMs={Environment.GetEnvironmentVariable("DREP_GAP_MS") ?? "0"} monitorFirst={Environment.GetEnvironmentVariable("DREP_MONITOR_FIRST") ?? "0"} rounds={completedRounds} lost={lost}/{outcomes.Count} connectedBeforeHostStarted={outcomes.Count(static item => item.ConnectedBeforeStarted)} maxOkMs={outcomes.Where(static item => item.Outcome == "ok").Select(static item => item.ElapsedMs).DefaultIfEmpty().Max():F0} seconds={elapsed.Elapsed.TotalSeconds:F0} | {string.Join(" ; ", kinds)}"
        );
        Assert.Equal(0, lost);
    }

    private static async Task<ClientResult> ConnectAndRequestAsync(
        string endpoint,
        Action connected,
        string? actor = null
    )
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (true)
        {
            limit.Token.ThrowIfCancellationRequested();
            var client = ZlinkStreamConnectorFactory.Create(
                new()
                {
                    Endpoint = new Uri(endpoint),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    RequestTimeout = TimeSpan.FromSeconds(3),
                    Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                }
            );
            await using var owned = client;
            var disconnected = new TaskCompletionSource<string>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var registration = client.OnDisconnected(
                (_, _) =>
                {
                    disconnected.TrySetResult(client.CloseReason?.ToString() ?? "none");
                    return ValueTask.CompletedTask;
                }
            );
            try
            {
                await client.Connect.Async();
            }
            catch (Exception) when (!limit.IsCancellationRequested)
            {
                await Task.Delay(2, limit.Token);
                continue;
            }
            var at = Stopwatch.GetTimestamp();
            connected();
            string outcome;
            try
            {
                if (actor is null)
                    await client.Request(new SPing()).Async<SPong>();
                else
                    await client.Request(new SLogin(actor)).Async<SPong>();
                outcome = "ok";
            }
            catch (Exception error)
            {
                outcome = error is ZlinkStreamException stream
                    ? $"{nameof(ZlinkStreamException)}({stream.Error.Code}): {error.Message}"
                    : $"{error.GetType().Name}: {error.Message}";
            }
            var elapsedMs = Stopwatch.GetElapsedTime(at).TotalMilliseconds;
            var closed = "no";
            // The single-client test shortens the server's wait to 5 s to see how it ends.
            if (outcome != "ok" && actor is null)
                closed =
                    await Task.WhenAny(disconnected.Task, Task.Delay(TimeSpan.FromSeconds(3)))
                    == disconnected.Task
                        ? $"{await disconnected.Task} at {Stopwatch.GetElapsedTime(at).TotalMilliseconds:F0} ms"
                        : "not within 6 s";
            return new ClientResult(outcome, elapsedMs, at, closed);
        }
    }

    private static void AddPlainServer(
        HostApplicationBuilder builder,
        string endpoint,
        TimeSpan requestTimeout
    ) =>
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.DefaultRequestTimeout = requestTimeout;
            o.AddStreamNode("clients").Bind(endpoint).AddSession<SPlainSession>();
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

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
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

    private void Report(string text)
    {
        output.WriteLine(text);
        if (Environment.GetEnvironmentVariable("DREP_OUT") is { Length: > 0 } path)
            File.AppendAllText(path, text + "\n");
    }

    private sealed record ClientResult(
        string Outcome,
        double ElapsedMs,
        long ConnectedAt,
        string Disconnected
    )
    {
        public bool ConnectedBeforeStarted { get; init; }
    }

    private sealed class MonitorGateFactory(IZLinkBackendAdapterFactory inner, Action beforeOpen)
        : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() => inner.CreateRuntimeContext();

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            new MonitorGate(inner.CreateMonitoringAdapter(), beforeOpen);
    }

    private sealed class MonitorGate(IZLinkMonitoringBackendAdapter inner, Action beforeOpen)
        : IZLinkMonitoringBackendAdapter
    {
        public IZLinkBackendSocketMonitor OpenSocketMonitor(IAsyncDisposable socket)
        {
            beforeOpen();
            return inner.OpenSocketMonitor(socket);
        }
    }
}

public sealed record SPing;

public sealed record SPong;

public sealed record SLogin(string Actor);

public sealed class SPlainSession(IZLinkSessionContext context) : IZLinkSession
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
