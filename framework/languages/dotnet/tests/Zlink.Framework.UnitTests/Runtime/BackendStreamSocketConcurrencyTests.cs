using System.Reflection;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Codecs;

namespace Zlink.Framework.UnitTests;

public sealed class BackendStreamSocketConcurrencyTests
{
    private static readonly RoutingId NodeRid = RoutingId.From("stream-node");

    [Fact]
    public async Task Multiple_stream_endpoints_share_the_first_bind_receive_mode()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var socket = context.CreateStreamSocket();
        await using var backend = new ZLinkBackendStreamSocketWrapper(
            socket, null!, new ZLinkMeshCompletionTable(), ownsNode: false
        );

        backend.Bind("tcp://127.0.0.1:0");
        var first = backend.GetLastEndpoint();
        backend.Bind("tcp://127.0.0.1:0");

        Assert.Equal(StreamReceiveMode.Packet, socket.Options.ReceiveMode);
        Assert.NotEqual(first, backend.GetLastEndpoint());
    }

    [Fact]
    public async Task CloseAbsentPhysicalSession_AbsorbsOnlyConnectNotFound()
    {
        var socket = DispatchProxy.Create<IStreamSocket, NoopStreamSocketProxy>();
        var proxy = (NoopStreamSocketProxy)(object)socket;
        proxy.DisconnectFailure = new ZlinkConnectException(
            ZlinkConnectException.ErrorCode.NotFound
        );
        await using var backend = new ZLinkBackendStreamSocketWrapper(
            socket,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var stream = new ZLinkManagedStream(
            backend,
            RoutingId.From("absent-session"),
            new ZLinkCodecRegistryBuilder(),
            "test"
        );

        await stream.CloseAsync();
        await stream.CloseAsync();

        Assert.Equal(2, proxy.DisconnectCount);
    }

    [Theory]
    [InlineData(ZlinkConnectException.ErrorCode.InvalidHandle)]
    [InlineData(ZlinkConnectException.ErrorCode.InvalidArgument)]
    [InlineData(ZlinkConnectException.ErrorCode.InternalError)]
    public async Task ClosePhysicalSession_PropagatesOtherConnectErrors(
        ZlinkConnectException.ErrorCode error
    )
    {
        var socket = DispatchProxy.Create<IStreamSocket, NoopStreamSocketProxy>();
        var failure = new ZlinkConnectException(error);
        ((NoopStreamSocketProxy)(object)socket).DisconnectFailure = failure;
        await using var backend = new ZLinkBackendStreamSocketWrapper(
            socket,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var stream = new ZLinkManagedStream(
            backend,
            RoutingId.From("session"),
            new ZLinkCodecRegistryBuilder(),
            "test"
        );

        var actual = await Assert.ThrowsAsync<ZlinkConnectException>(async () =>
            await stream.CloseAsync()
        );

        Assert.Same(failure, actual);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ClosePhysicalSession_PropagatesNotFoundFromOtherOperationTypes(
        bool configurationError
    )
    {
        var socket = DispatchProxy.Create<IStreamSocket, NoopStreamSocketProxy>();
        Exception failure = configurationError
            ? new ZlinkConfigException(ZlinkConfigException.ErrorCode.NotFound)
            : new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound);
        ((NoopStreamSocketProxy)(object)socket).DisconnectFailure = failure;
        await using var backend = new ZLinkBackendStreamSocketWrapper(
            socket,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var stream = new ZLinkManagedStream(
            backend,
            RoutingId.From("session"),
            new ZLinkCodecRegistryBuilder(),
            "test"
        );

        var actual = await Assert.ThrowsAsync(
            failure.GetType(),
            async () => await stream.CloseAsync()
        );

        Assert.Same(failure, actual);
    }

    [Fact]
    public async Task ConcurrentBoundActorMessages_AreSubmittedSerially()
    {
        // RouteMesh 10.0.0 moved the bound-actor plane onto IStreamSessionService,
        // created lazily from the MeshNode. The framework wrapper still serialises
        // concurrent SendBoundActor submits under a single send gate; this exercises
        // that guarantee through the new session-service surface.
        var socket = DispatchProxy.Create<IStreamSocket, NoopStreamSocketProxy>();
        var node = DispatchProxy.Create<IMeshNode, StreamNodeProxy>();
        var session = DispatchProxy.Create<IStreamSessionService, BlockingSessionProxy>();
        var sessionProxy = (BlockingSessionProxy)(object)session;
        ((StreamNodeProxy)(object)node).Session = session;
        var sessionRid = RoutingId.From("session");
        sessionProxy.Bindings =
        [
            new StreamSessionBinding(
                sessionRid,
                new ActorRef("actor-1", 1, "actors", NodeRid),
                0,
                0
            ),
            new StreamSessionBinding(
                sessionRid,
                new ActorRef("actor-2", 1, "actors", NodeRid),
                0,
                0
            ),
        ];

        await using var backend = new ZLinkBackendStreamSocketWrapper(
            socket,
            node,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        using var firstHeader = Message.From("first-header");
        using var firstBody = Message.From("first-body");
        using var secondHeader = Message.From("second-header");
        using var secondBody = Message.From("second-body");

        var first = Task.Run(() =>
            backend.SendBoundActor(sessionRid, "actor-1", [firstHeader, firstBody], SendFlags.None)
        );
        await sessionProxy.FirstSubmitEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var secondStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var second = Task.Run(() =>
        {
            secondStarted.TrySetResult();
            return backend.SendBoundActor(
                sessionRid,
                "actor-2",
                [secondHeader, secondBody],
                SendFlags.None
            );
        });
        await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        await Task.Delay(100);
        Assert.Equal(1, sessionProxy.SubmitCount);
        Assert.Equal(1, sessionProxy.MaximumConcurrentSubmits);

        sessionProxy.AllowFirstSubmit.TrySetResult();
        Assert.True(await first.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.True(await second.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(2, sessionProxy.SubmitCount);
        Assert.Equal(1, sessionProxy.MaximumConcurrentSubmits);
    }

    private class NoopStreamSocketProxy : DispatchProxy
    {
        public Exception? DisconnectFailure { get; set; }
        public int DisconnectCount { get; private set; }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            ArgumentNullException.ThrowIfNull(targetMethod);
            if (targetMethod.Name == "DisconnectRid")
            {
                DisconnectCount++;
                if (DisconnectFailure is not null)
                    System
                        .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(DisconnectFailure)
                        .Throw();
                return null;
            }
            return targetMethod.Name switch
            {
                "DisposeAsync" => ValueTask.CompletedTask,
                "Dispose" => null,
                _ => throw new NotSupportedException(targetMethod.Name),
            };
        }
    }

    private class StreamNodeProxy : DispatchProxy
    {
        public IStreamSessionService Session { get; set; } = null!;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            ArgumentNullException.ThrowIfNull(targetMethod);
            return targetMethod.Name switch
            {
                "CreateStreamSessionService" => Session,
                "DisposeAsync" => ValueTask.CompletedTask,
                "Dispose" => null,
                _ => throw new NotSupportedException(targetMethod.Name),
            };
        }
    }

    private class BlockingSessionProxy : DispatchProxy
    {
        private int _activeSubmits;
        private int _maximumConcurrentSubmits;
        private int _submitCount;

        public StreamSessionBinding[] Bindings { get; set; } = [];

        public TaskCompletionSource FirstSubmitEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowFirstSubmit { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int MaximumConcurrentSubmits => Volatile.Read(ref _maximumConcurrentSubmits);

        public int SubmitCount => Volatile.Read(ref _submitCount);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            ArgumentNullException.ThrowIfNull(targetMethod);
            switch (targetMethod.Name)
            {
                case "Start":
                    return null;
                case "Bindings":
                    return Bindings;
                case "SendToActor":
                    return Submit();
                case "DisposeAsync":
                    return ValueTask.CompletedTask;
                case "Dispose":
                    return null;
                default:
                    throw new NotSupportedException(targetMethod.Name);
            }
        }

        private SubmitResult Submit()
        {
            var active = Interlocked.Increment(ref _activeSubmits);
            UpdateMaximum(active);
            var submit = Interlocked.Increment(ref _submitCount);
            try
            {
                if (submit == 1)
                {
                    FirstSubmitEntered.TrySetResult();
                    AllowFirstSubmit.Task.GetAwaiter().GetResult();
                }

                return SubmitResult.Ok;
            }
            finally
            {
                Interlocked.Decrement(ref _activeSubmits);
            }
        }

        private void UpdateMaximum(int active)
        {
            while (true)
            {
                var current = Volatile.Read(ref _maximumConcurrentSubmits);
                if (current >= active)
                    return;
                if (
                    Interlocked.CompareExchange(ref _maximumConcurrentSubmits, active, current)
                    == current
                )
                    return;
            }
        }
    }
}
