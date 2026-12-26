using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;
using Systems.Zlink.Stream.Connector.Runtime.Transport;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Streams;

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

    /// <summary>
    /// Holds the first Serving MeshNode descriptor write so clients deterministically connect and
    /// write Actor or User Spot GetOrCreate requests before publish completes. The STREAM node
    /// must not enter its first dispatch before the Serving descriptor write completes.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task First_requests_for_actor_and_user_spot_wait_until_serving_descriptor_is_published(
        bool userSpot
    )
    {
        var endpoint = $"ws://127.0.0.1:{FreePort()}";
        var observer = new DispatchOrderObserver(expectedRequests: 8);
        var store = new HoldingServingDescriptorStore(
            new ZLinkInMemoryProviderLocationStore(),
            observer
        );
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(observer);
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.AddLocationStore(store);
            var objects = o.AddRouteMesh("start").Listen("tcp://127.0.0.1:0").Objects().Server();
            objects.AddEntrySpot<SEntry>();
            objects.AddActorFactory<SActor, SFactory>("actor", f => f.DisableRelocation());
            objects.AddSpotFactory<SRoomSpot>("room", f => f.DisableRelocation());
            if (userSpot)
                o.AddStreamNode("clients")
                    .Bind(endpoint)
                    .EnableActorDispatch()
                    .AddSession<SObservedSpotSession>();
            else
                o.AddStreamNode("clients")
                    .Bind(endpoint)
                    .EnableActorDispatch()
                    .AddSession<SObservedActorSession>();
        });
        using var app = builder.Build();
        using var stopClients = new CancellationTokenSource();
        var startTask = app.StartAsync();
        Task<string>[] clients = [];
        try
        {
            await store.ServingWriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            clients = Enumerable
                .Range(0, 8)
                .Select(index =>
                    Task.Run(() =>
                        ConnectAndRequestAsync(
                            endpoint,
                            static () => { },
                            stopClients.Token,
                            $"start-object:{index}:{Guid.NewGuid():N}",
                            observer.RecordRequestWritten
                        )
                    )
                )
                .ToArray();
            await observer.AllRequestsWritten.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.False(observer.FirstDispatchEntered.Task.IsCompleted);
            Assert.All(clients, static client => Assert.False(client.IsCompleted));

            observer.RecordReleaseServingWrite();
            store.ReleaseServingWrite.TrySetResult();

            await startTask;
            var outcomes = await Task.WhenAll(clients);
            Assert.Equal(
                "8x ok",
                string.Join(
                    "; ",
                    outcomes
                        .GroupBy(static outcome => outcome)
                        .Select(static group => $"{group.Count()}x {group.Key}")
                )
            );
            Assert.Equal(8, observer.DispatchCount);
            Assert.True(observer.AllRequestsWrittenBeforePublishRelease);
            Assert.True(observer.FirstDispatchAfterPublishCompleted);
        }
        finally
        {
            store.ReleaseServingWrite.TrySetResult();
            await StopClientsAsync(stopClients, clients);
            await startTask.ConfigureAwait(
                ConfigureAwaitOptions.ContinueOnCapturedContext
                    | ConfigureAwaitOptions.SuppressThrowing
            );
            await app.StopAsync();
        }
    }

    /// <summary>
    /// Verifies that the drain admission owner serializes delayed startup callbacks with terminal
    /// shutdown and relocated seals so no node starts after the seal commits.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Delayed_stream_start_respects_terminal_admission_seal(bool relocated)
    {
        var gate = new ZLinkDrainAdmissionGate();
        var checkPassed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sealCommitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var started = 0;

        var delayedStart = Task.Run(async () =>
        {
            // Simulate a callback paused between its initial phase check and starting a node.
            checkPassed.TrySetResult();
            await sealCommitted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            return gate.TryRunIfNotTerminallySealed(
                static () => true,
                () => Interlocked.Increment(ref started)
            );
        });

        await checkPassed.Task.WaitAsync(TimeSpan.FromSeconds(10));
        if (relocated)
            gate.ClaimRelocated();
        else
            gate.ClaimShutdown();
        sealCommitted.TrySetResult();

        Assert.False(await delayedStart.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Equal(0, Volatile.Read(ref started));

        // Reset and verify that if one node starts before sealing, the seal waits for it and
        // blocks any subsequent node in the loop.
        gate.Reset();
        var firstEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirst = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sealFinished = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var startedNodes = new List<string>();

        var multiNodeStart = Task.Run(async () =>
        {
            if (
                !gate.TryRunIfNotTerminallySealed(
                    static () => true,
                    () =>
                    {
                        firstEntered.TrySetResult();
                        Assert.True(releaseFirst.Task.Wait(TimeSpan.FromSeconds(10)));
                        startedNodes.Add("first");
                    }
                )
            )
                return;
            await sealFinished.Task.WaitAsync(TimeSpan.FromSeconds(10));
            gate.TryRunIfNotTerminallySealed(static () => true, () => startedNodes.Add("second"));
        });

        await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var sealStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sealTask = Task.Run(() =>
        {
            sealStarted.TrySetResult();
            if (relocated)
                gate.ClaimRelocated();
            else
                gate.ClaimShutdown();
        });
        await sealStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Task.WhenAny(sealTask, Task.Delay(50));
        Assert.False(sealTask.IsCompleted);
        Assert.False(gate.IsTerminallySealed);
        releaseFirst.TrySetResult();
        await sealTask.WaitAsync(TimeSpan.FromSeconds(10));
        sealFinished.TrySetResult();
        await multiNodeStart.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(["first"], startedNodes);
    }

    /// <summary>
    /// Verifies that a failure while creating the receive poller rolls back startup cleanly and
    /// leaves a STREAM node retryable instead of marking it started before initialization succeeds.
    /// </summary>
    [Fact]
    public async Task Delayed_stream_start_failure_rolls_back_and_leaves_node_retryable()
    {
        var pollerFactory = new TransientFailingPollerFactory();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IZLinkBackendAdapterFactory>(services =>
            pollerFactory.Wrap(
                new ZLinkDotNetBackendAdapterFactory(services.GetService<ILoggerFactory>())
            )
        );
        AddPlainServer(builder, TimeSpan.FromSeconds(5), $"tcp://127.0.0.1:{FreePort()}");
        using var app = builder.Build();
        pollerFactory.FailNextPollerCreate = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            app.StartAsync().WaitAsync(TimeSpan.FromSeconds(30))
        );
        await app.StopAsync();
        Assert.Equal(1, pollerFactory.FailureCount);

        var retryBuilder = Host.CreateApplicationBuilder();
        retryBuilder.Services.AddSingleton<IZLinkBackendAdapterFactory>(services =>
            pollerFactory.Wrap(
                new ZLinkDotNetBackendAdapterFactory(services.GetService<ILoggerFactory>())
            )
        );
        AddPlainServer(retryBuilder, TimeSpan.FromSeconds(5), $"tcp://127.0.0.1:{FreePort()}");
        using var retryApp = retryBuilder.Build();
        try
        {
            await retryApp.StartAsync().WaitAsync(TimeSpan.FromSeconds(30));
            var runtime = retryApp.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
            var socket = state.Context.CreateStreamSocket("retry-probe");
            await using var node = new ZLinkStreamNodeRuntime(
                "retry-probe",
                retryApp.Services,
                socket,
                monitor: null,
                headerSessionType: null,
                state.TaskRunner,
                "tcp"
            );
            var successBefore = pollerFactory.SuccessCount;
            pollerFactory.FailNextPollerCreate = true;
            Assert.Throws<InvalidOperationException>(node.Start);
            Assert.Equal(2, pollerFactory.FailureCount);
            Assert.Equal(successBefore, pollerFactory.SuccessCount);

            node.Start();
            Assert.Equal(successBefore + 1, pollerFactory.SuccessCount);
            await node.RequestStopAsync();
        }
        finally
        {
            await retryApp.StopAsync();
        }
    }

    /// <summary>
    /// Verifies that a receive poller creation failure during startup of a host using a
    /// Location Store fails StartAsync and leaves the host out of Serving state with the listener
    /// closed.
    /// </summary>
    [Fact]
    public async Task Location_store_host_fails_start_when_stream_poller_creation_fails()
    {
        var port = FreePort();
        var pollerFactory = new TransientFailingPollerFactory();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<IZLinkBackendAdapterFactory>(services =>
            pollerFactory.Wrap(
                new ZLinkDotNetBackendAdapterFactory(services.GetService<ILoggerFactory>())
            )
        );
        AddActorServer(builder, $"tcp://127.0.0.1:{port}");
        using var app = builder.Build();
        var frameworkRuntime = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        pollerFactory.FailNextPollerCreate = true;

        try
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                app.StartAsync().WaitAsync(TimeSpan.FromSeconds(30))
            );
            Assert.Equal(1, pollerFactory.FailureCount);
            Assert.NotEqual(ZLinkFrameworkRuntimeState.Serving, frameworkRuntime.Status.State);
            Assert.Equal(ZLinkFrameworkRuntimeState.Error, frameworkRuntime.Status.State);
            Assert.False(Accepts(port));
        }
        finally
        {
            await app.StopAsync();
        }
    }

    /// <summary>
    /// Verifies that a synchronous failure while starting the receive lifetime rolls back owner
    /// state so Start can retry and CloseAsync completes without waiting indefinitely.
    /// </summary>
    [Fact]
    public async Task Receive_socket_owner_start_failure_allows_retry_and_clean_close()
    {
        var closedWithoutRetry = 0;
        var closeOwner = new ZLinkReceiveSocketOwner(() =>
        {
            Interlocked.Increment(ref closedWithoutRetry);
            return ValueTask.CompletedTask;
        });
        Assert.Throws<NullReferenceException>(() =>
            closeOwner.Start(null!, "test-close", static _ => ValueTask.CompletedTask)
        );
        await closeOwner.CloseAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, Volatile.Read(ref closedWithoutRetry));

        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stop = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closedAfterRetry = 0;
        var retryOwner = new ZLinkReceiveSocketOwner(() =>
        {
            Interlocked.Increment(ref closedAfterRetry);
            return ValueTask.CompletedTask;
        });
        Assert.Throws<NullReferenceException>(() =>
            retryOwner.Start(null!, "test-retry", static _ => ValueTask.CompletedTask)
        );
        using var shutdown = new CancellationTokenSource();
        var runner = new ZLinkRuntimeTaskRunner(new NoopFailureReporter(), shutdown.Token);
        retryOwner.Start(
            runner,
            "test-retry",
            async _ =>
            {
                received.TrySetResult();
                await stop.Task.ConfigureAwait(false);
            }
        );
        await received.Task.WaitAsync(TimeSpan.FromSeconds(5));
        stop.TrySetResult();
        await retryOwner.CloseAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        await runner.StopAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, Volatile.Read(ref closedAfterRetry));
    }

    private sealed class NoopFailureReporter : IZLinkRuntimeFailureReporter
    {
        public void ReportHandlerException(Exception exception) { }

        public void ReportUnhandledCallbackException(Exception exception) { }

        public void ReportRuntimeTaskException(string taskName, Exception exception) { }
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
        string? actor = null,
        Action? onRequestWritten = null
    )
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(stop);
        limit.CancelAfter(TimeSpan.FromSeconds(60));
        while (true)
        {
            var options = new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(endpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                RequestTimeout = TimeSpan.FromSeconds(10),
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            };
            await using var client = onRequestWritten is null
                ? ZlinkStreamConnectorFactory.Create(options)
                : new ZlinkStreamConnector(
                    options,
                    async token => new ObservingConnection(
                        await ZlinkStreamTransportFactory
                            .ConnectAsync(options, token)
                            .ConfigureAwait(false),
                        onRequestWritten
                    )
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

    private sealed class HoldingServingDescriptorStore(
        IZLinkLocationStore inner,
        DispatchOrderObserver observer
    ) : IZLinkLocationStore
    {
        private int _held;

        public TaskCompletionSource ServingWriteEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseServingWrite { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var isHeldWrite =
                IsServingMeshNodeWrite(request)
                && Interlocked.CompareExchange(ref _held, 1, 0) == 0;
            if (isHeldWrite)
            {
                ServingWriteEntered.TrySetResult();
                await ReleaseServingWrite
                    .Task.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken)
                    .ConfigureAwait(false);
            }
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (isHeldWrite && result is ZLinkStoreWriteResult.Applied)
                observer.RecordServingWriteCompleted();
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        private static bool IsServingMeshNodeWrite(ZLinkStoreWriteRequest request)
        {
            foreach (var mutation in request.Mutations)
            {
                if (
                    mutation is ZLinkStoreMutation.Put put
                    && put.Key.Value.StartsWith("mesh-node\0", StringComparison.Ordinal)
                    && Encoding
                        .UTF8.GetString(put.Bytes.Span)
                        .Contains("\"state\":\"serving\"", StringComparison.Ordinal)
                )
                    return true;
            }
            return false;
        }
    }

    private sealed class ObservingConnection(IZlinkStreamConnection inner, Action onRequestWritten)
        : IZlinkStreamConnection
    {
        private static readonly ZlinkStreamHeaderCodec HeaderCodec = new();

        public bool HasDatagramUnreliablePath => inner.HasDatagramUnreliablePath;

        public ValueTask<ZlinkStreamFrame> ReadFrameAsync(CancellationToken cancellationToken) =>
            inner.ReadFrameAsync(cancellationToken);

        public void SubmitDatagramUnreliable(
            ZlinkStreamOutboundFrame frame,
            byte channel,
            ZlinkStreamActor? actor,
            CancellationToken cancellationToken
        ) => inner.SubmitDatagramUnreliable(frame, channel, actor, cancellationToken);

        public ZlinkUdpReceiveDrops GetReceiveDrops() => inner.GetReceiveDrops();

        public async ValueTask WriteAsync(
            ReadOnlyMemory<byte> buffer,
            CancellationToken cancellationToken
        )
        {
            await inner.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (IsRequestFrame(buffer))
                onRequestWritten();
        }

        private static bool IsRequestFrame(ReadOnlyMemory<byte> buffer)
        {
            if (!ZlinkStreamFrameCodec.TryDecode(buffer.Span, out var header, out _))
                return false;
            return HeaderCodec.Decode(header.ToArray(), captureFlow: false).Kind
                == ZlinkStreamMessageKind.Request;
        }

        public ValueTask CloseAsync(CancellationToken cancellationToken) =>
            inner.CloseAsync(cancellationToken);
    }

    private sealed class TransientFailingPollerFactory
    {
        public bool FailNextPollerCreate { get; set; }
        public int FailureCount { get; private set; }
        public int SuccessCount { get; private set; }

        public IZLinkBackendAdapterFactory Wrap(IZLinkBackendAdapterFactory inner) =>
            new Factory(this, inner);

        private sealed class Factory(
            TransientFailingPollerFactory owner,
            IZLinkBackendAdapterFactory inner
        ) : IZLinkBackendAdapterFactory, IZLinkMonitoringBackendAdapter
        {
            private readonly IZLinkMonitoringBackendAdapter _monitoring =
                inner.CreateMonitoringAdapter();

            public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
                new Context(owner, inner.CreateRuntimeContext());

            public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() => this;

            public IZLinkBackendSocketMonitor OpenSocketMonitor(IAsyncDisposable socket) =>
                _monitoring.OpenSocketMonitor(
                    socket is StreamSocket wrapped ? wrapped.Inner : socket
                );
        }

        private sealed class Context(
            TransientFailingPollerFactory owner,
            IZLinkBackendRuntimeContext inner
        ) : IZLinkBackendRuntimeContext
        {
            public void Shutdown() => inner.Shutdown();

            public void ConfigureCoreHwm(
                AutoHwmProfile profile,
                ulong memoryLimitBytes,
                ulong budgetBytes
            ) => inner.ConfigureCoreHwm(profile, memoryLimitBytes, budgetBytes);

            public CoreHwmBudgetSnapshot GetCoreHwmBudgetSnapshot() =>
                inner.GetCoreHwmBudgetSnapshot();

            public void ResetCoreHwmBudgetMetrics() => inner.ResetCoreHwmBudgetMetrics();

            public void ConfigureApplicationJobQueue(
                ZLinkApplicationJobQueue applicationJobQueue
            ) => inner.ConfigureApplicationJobQueue(applicationJobQueue);

            public IDealerSocket CreateDealerSocket() => inner.CreateDealerSocket();

            public IRouterSocket CreateRouterSocket() => inner.CreateRouterSocket();

            public IPubSocket CreatePublisherSocket() => inner.CreatePublisherSocket();

            public ISubSocket CreateSubscriberSocket() => inner.CreateSubscriberSocket();

            public IZLinkBackendSpotNode CreateSpotNode(string meshName) =>
                inner.CreateSpotNode(meshName);

            public IZLinkBackendStreamSocket CreateStreamSocket(
                string standaloneMeshName,
                IZLinkBackendSpotNode? actorDispatchNode = null
            ) =>
                new StreamSocket(
                    owner,
                    inner.CreateStreamSocket(standaloneMeshName, actorDispatchNode)
                );

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }

        private sealed class StreamSocket(
            TransientFailingPollerFactory owner,
            IZLinkBackendStreamSocket inner
        ) : IZLinkBackendStreamSocket
        {
            public IZLinkBackendStreamSocket Inner => inner;

            public void Bind(string endpoint) => inner.Bind(endpoint);

            public void ConfigureUdp(ZLinkConnectTokenVerificationOptions options) =>
                inner.ConfigureUdp(options);

            public bool TrySendUnreliable(
                RoutingId routingId,
                byte channel,
                ushort bindingGeneration,
                ushort headerLength,
                ReadOnlySpan<byte> body
            ) => inner.TrySendUnreliable(routingId, channel, bindingGeneration, headerLength, body);

            public IZLinkBackendSocketPoller CreateReceivePoller()
            {
                if (owner.FailNextPollerCreate)
                {
                    owner.FailNextPollerCreate = false;
                    owner.FailureCount++;
                    throw new InvalidOperationException("Simulated poller creation failure.");
                }
                owner.SuccessCount++;
                return inner.CreateReceivePoller();
            }

            public void LimitLinger(TimeSpan remaining) => inner.LimitLinger(remaining);

            public void ApplySocketConfig(IZLinkSocketConfig config) =>
                inner.ApplySocketConfig(config);

            public string GetLastEndpoint() => inner.GetLastEndpoint();

            public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) =>
                inner.SetTlsServer(certPath, keyPath, requireClientCert);

            public bool RecvPacket(
                out ZLinkBackendStreamReceive? received,
                RecvFlags flags = RecvFlags.None
            ) => inner.RecvPacket(out received, flags);

            public Task SendAsync(
                RoutingId routingId,
                Message payload,
                CancellationToken cancellationToken = default
            ) => inner.SendAsync(routingId, payload, cancellationToken);

            public void DisconnectPeer(RoutingId routingId) => inner.DisconnectPeer(routingId);

            public ValueTask BindActorAsync(
                RoutingId sessionRid,
                ZLinkBackendActorRef actor,
                TimeSpan timeout,
                CancellationToken cancellationToken
            ) => inner.BindActorAsync(sessionRid, actor, timeout, cancellationToken);

            public ValueTask UnbindActorAsync(
                RoutingId sessionRid,
                string actorId,
                TimeSpan timeout,
                CancellationToken cancellationToken
            ) => inner.UnbindActorAsync(sessionRid, actorId, timeout, cancellationToken);

            public bool SendBoundActor(
                RoutingId sessionRid,
                string actorId,
                IReadOnlyList<Message> parts,
                SendFlags flags
            ) => inner.SendBoundActor(sessionRid, actorId, parts, flags);

            public ValueTask DisposeAsync() => inner.DisposeAsync();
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

public sealed class DispatchOrderObserver(int expectedRequests)
{
    private readonly object _sync = new();
    private long _sequence;
    private int _writtenCount;
    private long _lastRequestWrittenSequence;
    private long _releaseSequence;
    private long _publishCompletedSequence;
    private int _dispatchCount;
    private long _firstDispatchSequence;
    private long _minimumDispatchSequence;

    public TaskCompletionSource AllRequestsWritten { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TaskCompletionSource FirstDispatchEntered { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public int DispatchCount
    {
        get
        {
            lock (_sync)
                return _dispatchCount;
        }
    }

    public long FirstDispatchSequence
    {
        get
        {
            lock (_sync)
                return _firstDispatchSequence;
        }
    }

    public long MinimumDispatchSequence
    {
        get
        {
            lock (_sync)
                return _minimumDispatchSequence;
        }
    }

    public long PublishCompletedSequence
    {
        get
        {
            lock (_sync)
                return _publishCompletedSequence;
        }
    }

    public bool AllRequestsWrittenBeforePublishRelease
    {
        get
        {
            lock (_sync)
                return _lastRequestWrittenSequence > 0
                    && _releaseSequence > _lastRequestWrittenSequence;
        }
    }

    public bool FirstDispatchAfterPublishCompleted
    {
        get
        {
            lock (_sync)
                return _publishCompletedSequence > 0
                    && _firstDispatchSequence > _publishCompletedSequence
                    && _minimumDispatchSequence > _publishCompletedSequence;
        }
    }

    public void RecordRequestWritten()
    {
        var completed = false;
        lock (_sync)
        {
            var sequence = ++_sequence;
            if (++_writtenCount == expectedRequests)
            {
                _lastRequestWrittenSequence = sequence;
                completed = true;
            }
        }
        if (completed)
            AllRequestsWritten.TrySetResult();
    }

    public void RecordReleaseServingWrite()
    {
        lock (_sync)
            _releaseSequence = ++_sequence;
    }

    public void RecordServingWriteCompleted()
    {
        lock (_sync)
            _publishCompletedSequence = ++_sequence;
    }

    public void RecordDispatchEntered()
    {
        var isFirst = false;
        lock (_sync)
        {
            var sequence = ++_sequence;
            if (++_dispatchCount == 1)
            {
                _firstDispatchSequence = sequence;
                isFirst = true;
            }
            if (_minimumDispatchSequence == 0 || sequence < _minimumDispatchSequence)
                _minimumDispatchSequence = sequence;
        }
        if (isFirst)
            FirstDispatchEntered.TrySetResult();
    }
}

public sealed class SObservedActorSession(
    IZLinkSessionContext context,
    IZLinkActorManager actors,
    DispatchOrderObserver observer
) : IZLinkSession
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
        observer.RecordDispatchEntered();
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

public sealed class SObservedSpotSession(
    IZLinkSessionContext context,
    IZLinkSpotManager spots,
    DispatchOrderObserver observer
) : IZLinkSession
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
        observer.RecordDispatchEntered();
        var result = await spots
            .GetOrCreate(message.Decode<SLogin>().Actor, "room")
            .InMesh("start")
            .Async(ct);
        if (result.State is not (ZLinkSpotCreateState.Created or ZLinkSpotCreateState.Existing))
            throw new InvalidOperationException("User Spot creation failed.");
        await Context.Client.Reply(new SPong()).Async();
    }
}

public sealed class SRoomSpot(IZLinkSpotContext context) : IZLinkSpot
{
    public IZLinkSpotContext Context { get; } = context;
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
