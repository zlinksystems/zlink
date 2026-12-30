using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed class SharedAsyncDisposalTests
{
    [Fact]
    public async Task Stream_linger_before_session_drain_uses_shared_deadline()
    {
        var clock = new ControllableTimeProvider();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options => options.UseTestTimeProvider(clock));
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var maintenance = provider.GetRequiredService<ZLinkFrameworkMaintenanceRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        using var context = Systems.Zlink.Zlink.CreateContext();
        var observed = new List<(string Node, string Operation, TimeSpan? Linger)>();
        var first = CreateDrainNode(
            "drain-a",
            context,
            provider,
            state,
            clock,
            observed,
            () => clock.AdvanceMonotonic(TimeSpan.FromMilliseconds(100))
        );
        var second = CreateDrainNode("drain-b", context, provider, state, clock, observed);
        state.StreamNodes.Add(ZLinkStreamNodeName.FromBoundary("drain-a", "nodeName"), first.Node);
        state.StreamNodes.Add(ZLinkStreamNodeName.FromBoundary("drain-b", "nodeName"), second.Node);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        first.Node.Start();
        second.Node.Start();
        first.Monitor.EmitReady(RoutingId.From("peer-a"));
        second.Monitor.EmitReady(RoutingId.From("peer-b"));
        await WaitForSessionCountAsync(first.Node, 1, timeout.Token);
        await WaitForSessionCountAsync(second.Node, 1, timeout.Token);

        var result = await maintenance
            .ShutdownAsync(TimeSpan.FromMilliseconds(350), timeout.Token)
            .AsTask()
            .WaitAsync(timeout.Token);

        Assert.Equal(
            new ZLinkFrameworkTerminationResult(
                ZLinkFrameworkTerminationOutcome.Stopped,
                ZLinkFrameworkTerminationReason.None
            ),
            result
        );
        Assert.Equal(
            [
                ("drain-a", "send", TimeSpan.FromMilliseconds(350)),
                ("drain-a", "disconnect", TimeSpan.FromMilliseconds(350)),
                ("drain-b", "send", TimeSpan.FromMilliseconds(250)),
                ("drain-b", "disconnect", TimeSpan.FromMilliseconds(250)),
            ],
            observed
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Startup_failure_after_runtime_start_clears_stream_linger(bool cancelStartup)
    {
        var clock = new ControllableTimeProvider();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options => options.UseTestTimeProvider(clock));
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var routeMeshRuntime = provider.GetRequiredService<ZLinkRouteMeshRuntimeService>();
        var maintenance = provider.GetRequiredService<ZLinkFrameworkMaintenanceRuntime>();
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateStreamSocket();
        socket.Options.Linger = TimeSpan.FromSeconds(1);
        var proxy = DispatchProxy.Create<IStreamSocket, BlockingStreamProxy>();
        var capture = (BlockingStreamProxy)(object)proxy;
        var closing = new BlockingSocket();
        capture.Close = closing;
        capture.Socket = socket;
        var wrapper = new ZLinkBackendStreamSocketWrapper(
            proxy,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var monitor = DispatchProxy.Create<IZLinkBackendSocketMonitor, BlockingMonitorProxy>();
        var monitorClose = new BlockingSocket();
        monitorClose.Release.TrySetResult();
        ((BlockingMonitorProxy)(object)monitor).Close = monitorClose;
        using var startupCts = new CancellationTokenSource();
        var autoConnect = new ZLinkAutoConnectLifecycleCoordinator(
            start: (state, _, _, _) =>
            {
                var node = new ZLinkStreamNodeRuntime(
                    "startup-fail",
                    provider,
                    wrapper,
                    monitor,
                    null,
                    state.TaskRunner,
                    "tcp",
                    clock
                );
                state.StreamNodes.Add(
                    ZLinkStreamNodeName.FromBoundary("startup-fail", "nodeName"),
                    node
                );
                if (cancelStartup)
                    startupCts.Cancel();
                return ValueTask.FromException(new InvalidOperationException("ready failed"));
            },
            stop: _ => ValueTask.CompletedTask
        );
        var coordinator = new ZLinkFrameworkHostRuntimeCoordinator(
            runtime,
            routeMeshRuntime,
            null,
            autoConnect,
            maintenance
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var starting = coordinator.StartAsync(startupCts.Token);
        try
        {
            await closing.Started.Task.WaitAsync(timeout.Token);
            Assert.Equal(TimeSpan.Zero, socket.Options.Linger);
        }
        finally
        {
            closing.Release.TrySetResult();
            var failure = await Assert.ThrowsAnyAsync<Exception>(() =>
                starting.WaitAsync(timeout.Token)
            );
            if (cancelStartup)
                Assert.IsType<InvalidOperationException>(failure);
            else
                Assert.All(
                    Assert.IsType<AggregateException>(failure).InnerExceptions,
                    inner => Assert.IsType<InvalidOperationException>(inner)
                );
        }
    }

    private static (
        ZLinkStreamNodeRuntime Node,
        ReadySocketMonitor Monitor,
        IStreamSocket Socket
    ) CreateDrainNode(
        string name,
        IContext context,
        IServiceProvider provider,
        ZLinkFrameworkComponentState state,
        TimeProvider clock,
        List<(string Node, string Operation, TimeSpan? Linger)> observed,
        Action? onSend = null
    )
    {
        var nativeSocket = context.CreateStreamSocket();
        nativeSocket.Options.Linger = TimeSpan.FromSeconds(1);
        var wrapper = new ZLinkBackendStreamSocketWrapper(
            nativeSocket,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var socket = new DrainObservingStreamSocket(name, nativeSocket, wrapper, observed, onSend);
        var monitor = new ReadySocketMonitor();
        var node = new ZLinkStreamNodeRuntime(
            name,
            provider,
            socket,
            monitor,
            typeof(NoopDrainSession),
            state.TaskRunner,
            "tcp",
            clock
        );
        return (node, monitor, nativeSocket);
    }

    private static async Task WaitForSessionCountAsync(
        ZLinkStreamNodeRuntime node,
        int expected,
        CancellationToken cancellationToken
    )
    {
        while (node.SessionCount < expected)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Delay(5, cancellationToken);
        }
    }

    private sealed class NoopDrainSession(IZLinkSessionContext context) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class WakePoller(Func<bool> hasPending) : IZLinkBackendSocketPoller
    {
        private readonly SemaphoreSlim _signal = new(0);

        public async ValueTask<ZLinkBackendSocketReadiness> WaitAsync(
            TimeSpan timeout,
            CancellationToken cancellationToken
        )
        {
            if (hasPending())
                return ZLinkBackendSocketReadiness.Readable;
            if (timeout == TimeSpan.Zero)
                return ZLinkBackendSocketReadiness.None;
            if (timeout == Timeout.InfiniteTimeSpan)
                await _signal.WaitAsync(cancellationToken).ConfigureAwait(false);
            else
                await _signal.WaitAsync(timeout, cancellationToken).ConfigureAwait(false);
            return hasPending()
                ? ZLinkBackendSocketReadiness.Readable
                : ZLinkBackendSocketReadiness.None;
        }

        public ValueTask ResumeAsync() => ValueTask.CompletedTask;

        public void Wake() => _signal.Release();

        public async ValueTask WaitForWakeAsync(CancellationToken cancellationToken)
        {
            if (hasPending())
                return;
            await _signal.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        public ValueTask DisposeAsync()
        {
            Wake();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ReadySocketMonitor : IZLinkBackendSocketMonitor
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<ZLinkBackendSocketMonitorEvent> _events =
            new();
        private WakePoller? _poller;

        public IZLinkBackendSocketPoller CreateReceivePoller() =>
            _poller = new WakePoller(() => !_events.IsEmpty);

        public void EmitReady(RoutingId routingId)
        {
            _events.Enqueue(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://127.0.0.1:1",
                    "remote",
                    1,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            _poller?.Wake();
        }

        public bool TryRecv(out ZLinkBackendSocketMonitorEvent monitorEvent) =>
            _events.TryDequeue(out monitorEvent);

        public ValueTask DisposeAsync()
        {
            _poller?.Wake();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class DrainObservingStreamSocket(
        string name,
        IStreamSocket nativeSocket,
        ZLinkBackendStreamSocketWrapper wrapper,
        List<(string Node, string Operation, TimeSpan? Linger)> observed,
        Action? onSend
    ) : IZLinkBackendStreamSocket
    {
        public void Bind(string endpoint) => wrapper.Bind(endpoint);

        public IZLinkBackendSocketPoller CreateReceivePoller() => new WakePoller(() => false);

        public void LimitLinger(TimeSpan remaining) => wrapper.LimitLinger(remaining);

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) =>
            wrapper.SetTlsServer(certPath, keyPath, requireClientCert);

        public bool RecvPacket(
            out ZLinkBackendStreamReceive? received,
            RecvFlags flags = RecvFlags.None
        )
        {
            received = null;
            return false;
        }

        public Task SendAsync(
            RoutingId routingId,
            Message payload,
            CancellationToken cancellationToken = default
        )
        {
            lock (observed)
                observed.Add((name, "send", nativeSocket.Options.Linger));
            onSend?.Invoke();
            payload.Dispose();
            return Task.CompletedTask;
        }

        public void DisconnectPeer(RoutingId routingId)
        {
            lock (observed)
                observed.Add((name, "disconnect", nativeSocket.Options.Linger));
        }

        public ValueTask BindActorAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask UnbindActorAsync(
            RoutingId sessionRid,
            string actorId,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public bool SendBoundActor(
            RoutingId sessionRid,
            string actorId,
            IReadOnlyList<Message> parts,
            SendFlags flags
        ) => throw new NotSupportedException();

        public ValueTask DisposeAsync() => wrapper.DisposeAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Stream_linger_at_native_disposal(bool forceStop)
    {
        var clock = new ControllableTimeProvider();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options => options.UseTestTimeProvider(clock));
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateStreamSocket();
        socket.Options.Linger = TimeSpan.FromSeconds(1);
        var proxy = DispatchProxy.Create<IStreamSocket, BlockingStreamProxy>();
        var capture = (BlockingStreamProxy)(object)proxy;
        var closing = new BlockingSocket();
        capture.Close = closing;
        capture.Socket = socket;
        var wrapper = new ZLinkBackendStreamSocketWrapper(
            proxy,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var monitor = DispatchProxy.Create<IZLinkBackendSocketMonitor, BlockingMonitorProxy>();
        var beforeClose = new BlockingSocket();
        ((BlockingMonitorProxy)(object)monitor).Close = beforeClose;
        var node = new ZLinkStreamNodeRuntime(
            "drain",
            provider,
            wrapper,
            monitor,
            null,
            state.TaskRunner,
            "tcp",
            clock
        );
        state.StreamNodes.Add(ZLinkStreamNodeName.FromBoundary("drain", "nodeName"), node);
        var budget = TimeSpan.FromMilliseconds(350);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var stopping = (
            forceStop
                ? runtime.ForceStopAsync(timeout.Token)
                : runtime.StopAsync(
                    clock.GetUtcNow() + budget,
                    clock.GetElapsedTime(0, clock.GetTimestamp()) + budget,
                    timeout.Token
                )
        ).AsTask();
        try
        {
            await beforeClose.Started.Task.WaitAsync(timeout.Token);
            clock.AdvanceMonotonic(TimeSpan.FromMilliseconds(100));
            beforeClose.Release.TrySetResult();
            await closing.Started.Task.WaitAsync(timeout.Token);
            Assert.Equal(
                forceStop ? TimeSpan.Zero : TimeSpan.FromMilliseconds(250),
                socket.Options.Linger
            );
        }
        finally
        {
            beforeClose.Release.TrySetResult();
            closing.Release.TrySetResult();
            await stopping.WaitAsync(timeout.Token);
        }
    }

    public class BlockingMonitorProxy : DispatchProxy
    {
        internal IAsyncDisposable Close { get; set; } = null!;

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            method?.Name == nameof(IAsyncDisposable.DisposeAsync)
                ? Close.DisposeAsync()
                : throw new NotSupportedException(method?.Name);
    }

    public class BlockingStreamProxy : DispatchProxy
    {
        internal IStreamSocket Socket { get; set; } = null!;
        internal IAsyncDisposable Close { get; set; } = null!;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name switch
            {
                "get_Options" => Socket.Options,
                nameof(IAsyncDisposable.DisposeAsync) => Close.DisposeAsync(),
                _ => throw new NotSupportedException(targetMethod?.Name),
            };
    }

    [Theory]
    [InlineData(null, 2000, 1000)]
    [InlineData(700, 300, 300)]
    [InlineData(200, 500, 200)]
    [InlineData(0, 500, 0)]
    [InlineData(500, 0, 0)]
    [InlineData(500, -1, 0)]
    public async Task Stream_linger_uses_host_clock(int? configured, int budget, int expected)
    {
        var clock = new ControllableTimeProvider();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(clock);
            var node = options.AddStreamNode("linger");
            node.Bind("tcp://127.0.0.1:0")
                .AddSession<Runtime.BoundSessionShutdownTests.ShutdownBoundSession>();
            Assert.Equal(TimeSpan.FromSeconds(1), node.ConfigureSocket().Linger);
            node.ConfigureSocket().Linger = configured.HasValue
                ? TimeSpan.FromMilliseconds(configured.Value)
                : null;
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        var stream = state.StreamNodes.Values.Single();
        var socket = Assert.IsType<ZLinkBackendStreamSocketWrapper>(stream.Socket).NativeSocket;
        Assert.Equal(TimeSpan.FromMilliseconds(configured ?? 1000), socket.Options.Linger);
        var now = clock.GetElapsedTime(0, clock.GetTimestamp());
        stream.LimitLinger(now + TimeSpan.FromMilliseconds(budget));
        Assert.Equal(TimeSpan.FromMilliseconds(expected), socket.Options.Linger);
        await state.ForceStopStreamSessionsAsync(CancellationToken.None);
        Assert.Equal(TimeSpan.Zero, socket.Options.Linger);
        await runtime.ForceStopAsync(CancellationToken.None);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Listener_close_deadline_uses_runtime_clock(bool forceStop)
    {
        var clock = new ControllableTimeProvider();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options => options.UseTestTimeProvider(clock));
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);

        using var nativeContext = Systems.Zlink.Zlink.CreateContext();
        using var router = nativeContext.CreateRouterSocket();
        router.Options.Linger = TimeSpan.FromMilliseconds(100);
        var listener = DispatchProxy.Create<IRouterSocket, BlockingListenerSocketProxy>();
        var proxy = (BlockingListenerSocketProxy)(object)listener;
        var close = new BlockingSocket();
        proxy.Router = router;
        proxy.Close = close;
        state.ClientServerServerBundles.Add(
            ZLinkChannelName.FromBoundary("work", "channelName"),
            new ZLinkChannelRuntimeBundle(listener)
        );

        var budget = TimeSpan.FromSeconds(2);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var stopping = (
            forceStop
                ? runtime.ForceStopAsync(timeout.Token)
                : runtime.StopAsync(
                    clock.GetUtcNow() + budget,
                    clock.GetElapsedTime(0, clock.GetTimestamp()) + budget,
                    timeout.Token
                )
        ).AsTask();
        try
        {
            await close.Started.Task.WaitAsync(timeout.Token);
            Assert.Equal(forceStop ? TimeSpan.Zero : budget, router.Options.Linger);
        }
        finally
        {
            close.Release.TrySetResult();
            await stopping.WaitAsync(TimeSpan.FromSeconds(5));
            router.Options.Linger = TimeSpan.Zero;
        }
    }

    [Fact]
    public async Task RelocationDrainFailureStillStopsAndJoinsReceiveResources()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var context = DispatchProxy.Create<IZLinkBackendRuntimeContext, BlockingContextProxy>();
        var proxy = (BlockingContextProxy)(object)context;
        proxy.Release.TrySetResult();
        using var errors = new ZLinkRuntimeErrorSink();
        var failure = new InvalidOperationException("Injected relocation drain failure.");
        var failDrain = true;
        var state = new ZLinkFrameworkComponentState(
            context,
            new ZLinkFrameworkRegistration(),
            services,
            errors,
            new object(),
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                8,
                1
            ),
            new ZLinkListenerRecords(),
            _ => failDrain ? ValueTask.FromException(failure) : ValueTask.CompletedTask
        );
        var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        source.SetCancellationToken(state.StopTokenSource.Token);
        var receiving = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var loop = state.TaskRunner.Run(
            "relocation-drain-receiver",
            async token =>
            {
                try
                {
                    await source.ResumeAsync();
                    receiving.TrySetResult();
                    while (!token.IsCancellationRequested)
                        await source.WaitAsync(
                            Array.Empty<ZLinkProcessExecutionPool.ReceiveEvent>(),
                            Timeout.InfiniteTimeSpan
                        );
                }
                finally
                {
                    await source.DisposeAsync();
                }
            }
        );
        await receiving.Task.WaitAsync(TimeSpan.FromSeconds(5));
        try
        {
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    state.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5))
                )
            );
            Assert.True(state.StopTokenSource.IsCancellationRequested);
            Assert.True(loop.IsCompleted);
            Assert.True(source.IsTerminated);
            Assert.True(source.Removed.Task.IsCompletedSuccessfully);
            Assert.False(proxy.Started.Task.IsCompleted);
        }
        finally
        {
            failDrain = false;
            state.StopTokenSource.Cancel();
            await loop.WaitAsync(TimeSpan.FromSeconds(5));
            await state.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FrameworkRuntimeState_Joins_Listener_Before_Closing_Server_Socket(bool forced)
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var context = DispatchProxy.Create<IZLinkBackendRuntimeContext, BlockingContextProxy>();
        ((BlockingContextProxy)(object)context).Release.TrySetResult();
        using var errors = new ZLinkRuntimeErrorSink();
        var reported = new List<Exception>();
        errors.UnhandledCallbackException += reported.Add;
        var state = new ZLinkFrameworkComponentState(
            context,
            new ZLinkFrameworkRegistration(),
            services,
            errors,
            new object(),
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                8,
                1
            ),
            new ZLinkListenerRecords()
        );
        var listenerFailure = new InvalidOperationException("receive loop failed");
        var listenerEnded = false;
        var socket = new BlockingSocket();
        using var nativeContext = Systems.Zlink.Zlink.CreateContext();
        using var router = nativeContext.CreateRouterSocket();
        var listener = DispatchProxy.Create<IRouterSocket, BlockingListenerSocketProxy>();
        var listenerProxy = (BlockingListenerSocketProxy)(object)listener;
        listenerProxy.Router = router;
        listenerProxy.Close = socket;
        var bundle = new ZLinkChannelRuntimeBundle(listener);
        bundle.StartReceiveLoop(
            state.TaskRunner,
            "test-listener",
            token =>
            {
                token.WaitHandle.WaitOne();
                listenerEnded = true;
                throw listenerFailure;
            }
        );
        state.ClientServerServerBundles.Add(
            ZLinkChannelName.FromBoundary("work", "channelName"),
            bundle
        );
        var disposal = forced
            ? state.ForceStopAsync(new CancellationToken(true), TimeSpan.Zero).AsTask()
            : state.DisposeAsync().AsTask();
        bool listenerJoinedBeforeClose;
        try
        {
            await socket.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            listenerJoinedBeforeClose = listenerEnded;
            Assert.False(((BlockingContextProxy)(object)context).Started.Task.IsCompleted);
        }
        finally
        {
            socket.Release.TrySetResult();
        }
        await disposal;
        Assert.Equal(1, ((BlockingContextProxy)(object)context).DisposeCount);
        Assert.Contains(listenerFailure, reported);
        Assert.True(
            listenerJoinedBeforeClose,
            "The listener must be joined before its socket closes."
        );
    }

    [Fact]
    public async Task FrameworkRuntimeState_Reports_Close_Failure_And_Retains_Context()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var context = DispatchProxy.Create<IZLinkBackendRuntimeContext, BlockingContextProxy>();
        var proxy = (BlockingContextProxy)(object)context;
        var failure = new Systems.Zlink.ZlinkCloseException(
            Systems.Zlink.ZlinkCloseException.ErrorCode.Busy
        );
        proxy.DisposeFailure = failure;
        proxy.Release.TrySetResult();
        using var errors = new ZLinkRuntimeErrorSink();
        var reported = new List<Exception>();
        errors.UnhandledCallbackException += reported.Add;
        var state = new ZLinkFrameworkComponentState(
            context,
            new ZLinkFrameworkRegistration(),
            services,
            errors,
            new object(),
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                8,
                1
            ),
            new ZLinkListenerRecords()
        );
        Assert.Same(
            failure,
            await Assert.ThrowsAsync<Systems.Zlink.ZlinkCloseException>(async () =>
                await state.DisposeAsync()
            )
        );
        Assert.Same(failure, Assert.Single(reported));
        proxy.DisposeFailure = null;
        await state.DisposeAsync();
        Assert.Equal(2, proxy.DisposeCount);
    }

    [Fact]
    public async Task AutoConnectHost_Repeated_Dispose_Callers_Share_Finalization()
    {
        var store = new ZLinkInMemoryLocationStore();
        var host = new ZLinkLocationAutoConnectHost(
            new ZLinkLocationRuntime(new ZLinkLocationOptions(), store),
            null!,
            new ZLinkLocationOptions(),
            store: store
        );
        var first = host.DisposeAsync().AsTask();
        var second = host.DisposeAsync().AsTask();
        Assert.Same(first, second);
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task LocationStoreOwner_Repeated_Dispose_Callers_Share_Finalization()
    {
        var owner = new ZLinkLocationStoreInstanceOwner(new ZLinkLocationRegistration());
        var first = owner.DisposeAsync().AsTask();
        var second = owner.DisposeAsync().AsTask();
        Assert.Same(first, second);
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task LocationStoreOwner_Disposes_Dependents_Before_The_Store()
    {
        var store = DispatchProxy.Create<ITrackedLocationStore, TrackedLocationStoreProxy>();
        var tracker = (TrackedLocationStoreProxy)(object)store;
        var dependent = new StoreUsingDisposable(tracker);
        var owner = new ZLinkLocationStoreInstanceOwner(
            new ZLinkLocationRegistration { StoreInstance = store }
        );
        owner.RegisterBeforeStoreDispose(dependent);

        await owner.DisposeAsync();

        Assert.Equal(1, dependent.DisposeCount);
        Assert.Equal(1, tracker.DisposeCount);
        Assert.True(dependent.ObservedUsableStore);
    }

    [Fact]
    public async Task LocationStoreOwner_Disposes_Distinct_Provider_Stores_Once()
    {
        var locationStore = DispatchProxy.Create<
            ITrackedLocationStore,
            TrackedLocationStoreProxy
        >();
        var relocationStore = DispatchProxy.Create<
            ITrackedRelocationStore,
            TrackedRelocationStoreProxy
        >();
        var locationTracker = (TrackedLocationStoreProxy)(object)locationStore;
        var relocationTracker = (TrackedRelocationStoreProxy)(object)relocationStore;
        var owner = new ZLinkLocationStoreInstanceOwner(
            new ZLinkLocationRegistration
            {
                StoreInstance = locationStore,
                RelocationStoreInstance = relocationStore,
            }
        );

        await owner.DisposeAsync();

        Assert.Equal(1, locationTracker.DisposeCount);
        Assert.Equal(1, relocationTracker.DisposeCount);
    }

    [Fact]
    public async Task LocationStoreOwner_Disposes_Shared_Provider_Store_Once()
    {
        var store = DispatchProxy.Create<ITrackedProviderStore, TrackedProviderStoreProxy>();
        var tracker = (TrackedProviderStoreProxy)(object)store;
        var owner = new ZLinkLocationStoreInstanceOwner(
            new ZLinkLocationRegistration { StoreInstance = store, RelocationStoreInstance = store }
        );

        await owner.DisposeAsync();

        Assert.Equal(1, tracker.DisposeCount);
    }

    [Fact]
    public async Task SerialQueue_Concurrent_Dispose_Callers_Share_The_Drain()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var errors = new ZLinkRuntimeErrorSink();
        var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None
        );
        Assert.True(
            queue.TryPost(
                async _ =>
                {
                    entered.TrySetResult();
                    await release.Task.ConfigureAwait(false);
                },
                out _
            )
        );
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var first = queue.DisposeAsync().AsTask();
        var second = queue.DisposeAsync().AsTask();
        Assert.Same(first, second);
        Assert.False(second.IsCompleted);

        release.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task ChannelBundle_Concurrent_Dispose_Callers_Share_Socket_Cleanup()
    {
        var socket = new BlockingSocket();
        var bundle = new ZLinkChannelRuntimeBundle(socket);
        var first = bundle.DisposeAsync().AsTask();
        await socket.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = bundle.DisposeAsync().AsTask();

        Assert.Same(first, second);
        Assert.False(second.IsCompleted);
        socket.Release.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, socket.DisposeCount);
    }

    [Fact]
    public async Task ChannelBundle_Dispose_Detaches_Manual_Generation_And_Joins_Connect()
    {
        var socket = new BlockingConnectableSocket();
        var bundle = new ZLinkChannelRuntimeBundle(socket, socket.Connect, socket.Disconnect);
        var connections = new ZLinkEndpointConnections();
        bundle.OwnManualConnectionAttachment(
            connections.Attach(bundle.ConnectManual, bundle.DisconnectManual)
        );
        var connect = Task.Run(() => connections.Connect("tcp://127.0.0.1:7401"));
        await socket.ConnectStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var dispose = bundle.DisposeAsync().AsTask();
        Assert.False(dispose.IsCompleted);

        socket.ConnectRelease.TrySetResult();
        await Task.WhenAll(connect, dispose).WaitAsync(TimeSpan.FromSeconds(5));
        connections.Connect("tcp://127.0.0.1:7402");

        Assert.Equal(1, socket.ConnectCount);
        Assert.Equal(1, socket.DisposeCount);
    }

    [Fact]
    public async Task HandlerOwner_Concurrent_Dispose_Callers_Share_Fallback_Cleanup()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var owner = new ZLinkScopedHandlerInstanceOwner(services);
        var handler = (BlockingHandler)owner.Resolve(typeof(BlockingHandler));
        var first = owner.DisposeAsync().AsTask();
        await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = owner.DisposeAsync().AsTask();

        Assert.Same(first, second);
        Assert.False(second.IsCompleted);
        handler.Release.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, handler.DisposeCount);
    }

    [Fact]
    public void NonDisposableHandlerCleanupAllocatesLikeAnEmptyOwner()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        for (var i = 0; i < 32; i++)
        {
            var warm = new ZLinkScopedHandlerInstanceOwner(services);
            warm.Resolve<NonDisposableCleanupHandler>();
            warm.DisposeAsync().GetAwaiter().GetResult();
            new ZLinkScopedHandlerInstanceOwner(services).DisposeAsync().GetAwaiter().GetResult();
        }
        const int iterations = 128;
        var empty = new ZLinkScopedHandlerInstanceOwner[iterations];
        var resolved = new ZLinkScopedHandlerInstanceOwner[iterations];
        // Every window disposes freshly created owners, created outside the window.
        var emptyBytes = PerCallAllocation.MinWindow(
            index => empty[index].DisposeAsync().GetAwaiter().GetResult(),
            iterations,
            beforeWindow: _ =>
            {
                for (var i = 0; i < iterations; i++)
                    empty[i] = new ZLinkScopedHandlerInstanceOwner(services);
            }
        );
        var resolvedBytes = PerCallAllocation.MinWindow(
            index => resolved[index].DisposeAsync().GetAwaiter().GetResult(),
            iterations,
            beforeWindow: _ =>
            {
                for (var i = 0; i < iterations; i++)
                {
                    resolved[i] = new ZLinkScopedHandlerInstanceOwner(services);
                    resolved[i].Resolve<NonDisposableCleanupHandler>();
                }
            }
        );
        Assert.True(
            resolvedBytes <= emptyBytes,
            $"Empty owner cleanup {emptyBytes / iterations} B; non-disposable cleanup {resolvedBytes / iterations} B."
        );
        Assert.Throws<ObjectDisposedException>(() =>
            resolved[0].Resolve<NonDisposableCleanupHandler>()
        );
    }

    public sealed class NonDisposableCleanupHandler { }

    [Fact]
    public async Task HandlerOwner_Disposes_Synchronous_Handler_Outside_Lane_Without_A_ThreadPool_Hop()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var owner = new ZLinkScopedHandlerInstanceOwner(services);
        var handler = (SynchronousThreadCapturingHandler)
            owner.Resolve(typeof(SynchronousThreadCapturingHandler));
        var completion = new TaskCompletionSource<(bool Completed, int CallerThreadId, Task Task)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var caller = new Thread(() =>
        {
            try
            {
                var callerThreadId = Environment.CurrentManagedThreadId;
                var task = owner.DisposeAsync().AsTask();
                completion.TrySetResult((task.IsCompleted, callerThreadId, task));
            }
            catch (Exception exception)
            {
                completion.TrySetException(exception);
            }
        });

        caller.Start();
        var result = await completion.Task.WaitAsync(TimeSpan.FromSeconds(5));
        caller.Join();
        await result.Task;

        Assert.True(result.Completed);
        Assert.Equal(result.CallerThreadId, handler.DisposeThreadId);
        Assert.Null(handler.LaneDuringDispose);
    }

    [Fact]
    public async Task HandlerOwner_Aggregates_Disposal_Failures_After_The_Async_Cleanup_Path()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var owner = new ZLinkScopedHandlerInstanceOwner(services);
        _ = owner.Resolve(typeof(FirstFailingAsyncHandler));
        _ = owner.Resolve(typeof(SecondFailingDisposableHandler));

        var exception = await Assert.ThrowsAsync<AggregateException>(() =>
            owner.DisposeAsync().AsTask()
        );

        Assert.Collection(
            exception.InnerExceptions,
            first => Assert.Equal("second", first.Message),
            second => Assert.Equal("first", second.Message)
        );
    }

    [Fact]
    public async Task SpotPublisherRegistry_Concurrent_Create_And_Dispose_Closes_Admission_And_Disposes_All_Accepted_Bundles()
    {
        var node = DispatchProxy.Create<IZLinkBackendSpotNode, SpotNodeProxy>();
        var proxy = (SpotNodeProxy)(object)node;
        var registry = new ZLinkSpotNodeBundleRegistry(node);

        var operations = Enumerable
            .Range(0, 100)
            .Select(index =>
                Task.Run(async () =>
                {
                    try
                    {
                        await registry.GetOrCreatePublisherBundleAsync($"channel-{index}");
                    }
                    catch (ObjectDisposedException) { }
                })
            )
            .Append(Task.Run(async () => await registry.DisposeAsync()))
            .ToArray();

        await Task.WhenAll(operations).WaitAsync(TimeSpan.FromSeconds(5));
        var first = registry.DisposeAsync().AsTask();
        var second = registry.DisposeAsync().AsTask();

        Assert.Same(first, second);
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            proxy.CreatedSpots.Count,
            proxy.CreatedSpots.Sum(static spot => spot.DisposeCount)
        );
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await registry.GetOrCreatePublisherBundleAsync("after-close")
        );
    }

    [Fact]
    public async Task FrameworkRuntimeState_Concurrent_Dispose_Callers_Share_Blocked_Context_Cleanup()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var context = DispatchProxy.Create<IZLinkBackendRuntimeContext, BlockingContextProxy>();
        var proxy = (BlockingContextProxy)(object)context;
        var failure = new InvalidOperationException("context cleanup failed");
        proxy.DisposeFailure = failure;
        var state = new ZLinkFrameworkComponentState(
            context,
            new ZLinkFrameworkRegistration(),
            services,
            new ZLinkRuntimeErrorSink(),
            new object(),
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                8,
                1
            ),
            new ZLinkListenerRecords()
        );

        var first = state.DisposeAsync().AsTask();
        await proxy.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = state.DisposeAsync().AsTask();

        Assert.Same(first, second);
        Assert.False(second.IsCompleted);
        proxy.Release.TrySetResult();
        var firstFailure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            first.WaitAsync(TimeSpan.FromSeconds(5))
        );
        var secondFailure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            second.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Same(failure, firstFailure);
        Assert.Same(firstFailure, secondFailure);
        Assert.Equal(1, proxy.DisposeCount);
    }

    [Fact]
    public async Task StreamSessionSerialExecutor_Concurrent_Dispose_Callers_Share_Queued_Cleanup()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var executor = new ZLinkSessionSerialExecutor(new object(), errors);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(
            executor.ExecuteInfrastructure(async () =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            })
        );
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var first = executor.DisposeAsync().AsTask();
        var second = executor.DisposeAsync().AsTask();
        Assert.Same(first, second);
        Assert.False(second.IsCompleted);

        release.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
    }

    private interface ITrackedLocationStore
        : Zlink.Framework.LocationProvider.IZLinkLocationStore,
            IAsyncDisposable;

    private interface ITrackedRelocationStore
        : Zlink.Framework.LocationProvider.IZLinkRelocationStore,
            IAsyncDisposable;

    private interface ITrackedProviderStore
        : Zlink.Framework.LocationProvider.IZLinkLocationStore,
            Zlink.Framework.LocationProvider.IZLinkRelocationStore,
            IAsyncDisposable;

    private class TrackedLocationStoreProxy : DispatchProxy
    {
        public int DisposeCount { get; private set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            Assert.NotNull(targetMethod);
            if (targetMethod.DeclaringType == typeof(IAsyncDisposable))
            {
                DisposeCount++;
                return ValueTask.CompletedTask;
            }

            throw new NotSupportedException(
                "This disposal probe does not execute Store operations."
            );
        }
    }

    private class TrackedRelocationStoreProxy : DispatchProxy
    {
        public int DisposeCount { get; private set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            Assert.NotNull(targetMethod);
            if (targetMethod.DeclaringType == typeof(IAsyncDisposable))
            {
                DisposeCount++;
                return ValueTask.CompletedTask;
            }

            throw new NotSupportedException(
                "This disposal probe does not execute Store operations."
            );
        }
    }

    private class TrackedProviderStoreProxy : DispatchProxy
    {
        public int DisposeCount { get; private set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            Assert.NotNull(targetMethod);
            if (targetMethod.DeclaringType == typeof(IAsyncDisposable))
            {
                DisposeCount++;
                return ValueTask.CompletedTask;
            }

            throw new NotSupportedException(
                "This disposal probe does not execute Store operations."
            );
        }
    }

    private sealed class StoreUsingDisposable(TrackedLocationStoreProxy store) : IAsyncDisposable
    {
        public int DisposeCount { get; private set; }

        public bool ObservedUsableStore { get; private set; }

        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            ObservedUsableStore = store.DisposeCount == 0;
            return ValueTask.CompletedTask;
        }
    }

    public class BlockingListenerSocketProxy : DispatchProxy
    {
        internal IRouterSocket Router { get; set; } = null!;
        internal IAsyncDisposable Close { get; set; } = null!;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name switch
            {
                "get_Options" => Router.Options,
                nameof(IAsyncDisposable.DisposeAsync) => Close.DisposeAsync(),
                _ => throw new NotSupportedException(targetMethod?.Name),
            };
    }

    private sealed class BlockingSocket : IAsyncDisposable
    {
        private int _disposeCount;
        internal TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Bind(string endpoint) { }

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            Started.TrySetResult();
            await Release.Task.ConfigureAwait(false);
        }
    }

    private sealed class BlockingConnectableSocket : IAsyncDisposable
    {
        private int _connectCount;
        private int _disposeCount;

        internal TaskCompletionSource ConnectStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource ConnectRelease { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int ConnectCount => Volatile.Read(ref _connectCount);

        internal int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Connect(string endpoint)
        {
            Interlocked.Increment(ref _connectCount);
            ConnectStarted.TrySetResult();
            ConnectRelease.Task.GetAwaiter().GetResult();
        }

        public void Disconnect(string endpoint) { }

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class EmptyBackendAdapterFactory : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() => null!;

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            new EmptyMonitoringAdapter();
    }

    private class SpotNodeProxy : DispatchProxy
    {
        internal List<SpotProxy> CreatedSpots { get; } = [];

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            ArgumentNullException.ThrowIfNull(targetMethod);
            if (targetMethod.Name == nameof(IZLinkBackendSpotNode.CreateSpot))
            {
                var spot = DispatchProxy.Create<IZLinkBackendSpot, SpotProxy>();
                CreatedSpots.Add((SpotProxy)(object)spot);
                return spot;
            }

            throw new NotSupportedException(targetMethod.Name);
        }
    }

    internal class BlockingContextProxy : DispatchProxy
    {
        private int _disposeCount;
        internal TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int DisposeCount => Volatile.Read(ref _disposeCount);
        internal Exception? DisposeFailure { get; set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            ArgumentNullException.ThrowIfNull(targetMethod);
            return targetMethod.Name switch
            {
                // The runtime state wires the Application Job Queue into the
                // backend context during construction; this dispose-sharing test
                // does not exercise that path, so the proxy accepts it as a no-op.
                nameof(IZLinkBackendRuntimeContext.ConfigureApplicationJobQueue) => null,
                nameof(IZLinkBackendRuntimeContext.GetCoreHwmBudgetSnapshot) => Common
                    .EmptyCoreHwmBudget
                    .Snapshot,
                nameof(IZLinkBackendRuntimeContext.Shutdown) => null,
                nameof(IAsyncDisposable.DisposeAsync) => Dispose(),
                _ => throw new NotSupportedException(targetMethod.Name),
            };
        }

        private async ValueTask Dispose()
        {
            Interlocked.Increment(ref _disposeCount);
            Started.TrySetResult();
            await Release.Task.ConfigureAwait(false);
            if (DisposeFailure is not null)
                System
                    .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(DisposeFailure)
                    .Throw();
        }
    }

    private class SpotProxy : DispatchProxy
    {
        private int _disposeCount;
        internal int DisposeCount => Volatile.Read(ref _disposeCount);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            ArgumentNullException.ThrowIfNull(targetMethod);
            return targetMethod.Name switch
            {
                nameof(IAsyncDisposable.DisposeAsync) => Dispose(),
                _ => throw new NotSupportedException(targetMethod.Name),
            };
        }

        private ValueTask Dispose()
        {
            Interlocked.Increment(ref _disposeCount);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class EmptyMonitoringAdapter : IZLinkMonitoringBackendAdapter
    {
        public IZLinkBackendSocketMonitor OpenSocketMonitor(IAsyncDisposable socket) => null!;
    }

    public sealed class BlockingHandler : IAsyncDisposable
    {
        private int _disposeCount;
        internal TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int DisposeCount => Volatile.Read(ref _disposeCount);

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            Started.TrySetResult();
            await Release.Task.ConfigureAwait(false);
        }
    }

    public sealed class SynchronousThreadCapturingHandler : IDisposable
    {
        internal int DisposeThreadId { get; private set; }

        internal ZLinkStateLane? LaneDuringDispose { get; private set; }

        public void Dispose()
        {
            DisposeThreadId = Environment.CurrentManagedThreadId;
            LaneDuringDispose = ZLinkStateLane.Current;
        }
    }

    public sealed class FirstFailingAsyncHandler : IAsyncDisposable
    {
        public ValueTask DisposeAsync() =>
            ValueTask.FromException(new InvalidOperationException("first"));
    }

    public sealed class SecondFailingDisposableHandler : IDisposable
    {
        public void Dispose() => throw new InvalidOperationException("second");
    }
}
