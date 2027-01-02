using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class StreamDirectWriteFailureTests
{
    [Theory]
    [InlineData("ping", "stream-control:$zlink.heartbeat.ping")]
    [InlineData("pong", "stream-control:$zlink.heartbeat.pong")]
    [InlineData("protocol-error", "stream-control:session-closing")]
    [InlineData("session-closing", "stream-control:session-closing")]
    public async Task Control_frame_send_failure_leaves_no_unobserved_exception_and_disposes_once(
        string kind,
        string expectedOperation
    )
    {
        var disposeCount = 0;
        var reporter = new RecordingFailureReporter();
        var socket = new FaultingStreamSocket(payload =>
        {
            try
            {
                return Task.FromException(
                    new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
                );
            }
            finally
            {
                ZLinkMessageParts.Dispose(payload);
                Interlocked.Increment(ref disposeCount);
            }
        });

        await AssertNoUnobservedSubmitFailuresAsync(async () =>
        {
            InvokeControlFrame(socket, reporter, kind);
            await reporter.WaitForTaskExceptionsAsync(1);
        });

        Assert.Equal(1, disposeCount);
        var reported = Assert.Single(reporter.RuntimeTaskExceptions);
        Assert.Equal(expectedOperation, reported.TaskName);
        var submitError = Assert.IsType<ZlinkSubmitException>(reported.Exception);
        Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, submitError.Result);
    }

    [Fact]
    public async Task Control_frame_send_failure_on_session_does_not_invoke_OnErrorAsync()
    {
        var disposeCount = 0;
        var socket = new FaultingStreamSocket(payload =>
        {
            try
            {
                return Task.FromException(
                    new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
                );
            }
            finally
            {
                ZLinkMessageParts.Dispose(payload);
                Interlocked.Increment(ref disposeCount);
            }
        });

        var observer = new SessionErrorObserver();
        var runtime = CreateRuntime();
        await using var services = new ServiceCollection()
            .AddSingleton(runtime)
            .AddSingleton(observer)
            .BuildServiceProvider();

        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            services,
            socket,
            RoutingId.From("session-control-fail"),
            typeof(ErrorObservingSession),
            static _ => { },
            "tcp",
            TimeProvider.System
        );

        await AssertNoUnobservedSubmitFailuresAsync(async () =>
        {
            await session.DispatchControlPacketAsync(
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Control,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    ZlinkStreamControlProtocol.HeartbeatPingName,
                    ZlinkStreamMetadata.Empty
                ),
                ReadOnlyMemory<byte>.Empty
            );
            ZLinkStreamControlFrames.SendHeartbeatPing(session.Stream);
            ZLinkStreamControlFrames.SendProtocolError(session.Stream);
        });

        Assert.Equal(3, disposeCount);
        Assert.Equal(0, observer.ErrorCount);
    }

    [Fact]
    public async Task Managed_stream_write_throws_immediate_failure_and_observes_late_failure()
    {
        var immediateDisposes = 0;
        var immediateReporter = new RecordingFailureReporter();
        var immediateSocket = new FaultingStreamSocket(payload =>
        {
            try
            {
                return Task.FromException(
                    new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
                );
            }
            finally
            {
                ZLinkMessageParts.Dispose(payload);
                Interlocked.Increment(ref immediateDisposes);
            }
        });

        await AssertNoUnobservedSubmitFailuresAsync(() =>
        {
            var stream = new ZLinkManagedStream(
                immediateSocket,
                RoutingId.From("immediate-fail-peer"),
                new ZLinkCodecRegistryBuilder(),
                immediateReporter
            );
            var failure = Assert.Throws<ZlinkSubmitException>(() =>
                stream.Write(ZLinkMessage.From(new byte[] { 1, 2, 3 }))
            );
            Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, failure.Result);
            return Task.CompletedTask;
        });
        Assert.Equal(1, immediateDisposes);
        Assert.Empty(immediateReporter.RuntimeTaskExceptions);

        var lateDisposes = 0;
        var lateReporter = new RecordingFailureReporter();
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lateSocket = new FaultingStreamSocket(async payload =>
        {
            try
            {
                await pending.Task.ConfigureAwait(false);
            }
            finally
            {
                ZLinkMessageParts.Dispose(payload);
                Interlocked.Increment(ref lateDisposes);
            }
        });

        await AssertNoUnobservedSubmitFailuresAsync(async () =>
        {
            var stream = new ZLinkManagedStream(
                lateSocket,
                RoutingId.From("late-fail-peer"),
                new ZLinkCodecRegistryBuilder(),
                lateReporter
            );
            Assert.True(stream.Write(ZLinkMessage.From(new byte[] { 4, 5, 6 })));
            pending.TrySetException(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
            );
            await lateReporter.WaitForTaskExceptionsAsync(1);
        });
        Assert.Equal(1, lateDisposes);
        var reported = Assert.Single(lateReporter.RuntimeTaskExceptions);
        Assert.Equal("stream-direct-write", reported.TaskName);
        Assert.IsType<ZlinkSubmitException>(reported.Exception);
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.NotConnected, SubmitResult.NotConnected)]
    [InlineData(ZlinkSubmitException.ErrorCode.Backpressured, SubmitResult.Backpressured)]
    [InlineData(ZlinkSubmitException.ErrorCode.Terminated, SubmitResult.Terminated)]
    public async Task TryWriteRaw_returns_actual_submit_result_on_immediate_failure(
        ZlinkSubmitException.ErrorCode errorCode,
        SubmitResult expected
    )
    {
        var disposeCount = 0;
        var reporter = new RecordingFailureReporter();
        var socket = new FaultingStreamSocket(payload =>
        {
            try
            {
                return Task.FromException(new ZlinkSubmitException(errorCode));
            }
            finally
            {
                ZLinkMessageParts.Dispose(payload);
                Interlocked.Increment(ref disposeCount);
            }
        });

        SubmitResult actual = SubmitResult.Ok;
        await AssertNoUnobservedSubmitFailuresAsync(() =>
        {
            var stream = new ZLinkManagedStream(
                socket,
                RoutingId.From("try-write-immediate"),
                new ZLinkCodecRegistryBuilder(),
                reporter
            );
            actual = stream.TryWriteRaw(Message.From(new byte[] { 7, 8, 9 }), "direct-reply-test");
            return Task.CompletedTask;
        });

        Assert.Equal(expected, actual);
        Assert.Equal(1, disposeCount);
        Assert.Empty(reporter.RuntimeTaskExceptions);
    }

    [Fact]
    public async Task TryWriteRaw_observes_late_failure_without_unobserved_exception()
    {
        var disposeCount = 0;
        var reporter = new RecordingFailureReporter();
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var socket = new FaultingStreamSocket(async payload =>
        {
            try
            {
                await pending.Task.ConfigureAwait(false);
            }
            finally
            {
                ZLinkMessageParts.Dispose(payload);
                Interlocked.Increment(ref disposeCount);
            }
        });

        SubmitResult actual = SubmitResult.InternalError;
        await AssertNoUnobservedSubmitFailuresAsync(async () =>
        {
            var stream = new ZLinkManagedStream(
                socket,
                RoutingId.From("try-write-late"),
                new ZLinkCodecRegistryBuilder(),
                reporter
            );
            actual = stream.TryWriteRaw(Message.From(new byte[] { 10, 11 }), "direct-reply-test");
            pending.TrySetException(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
            );
            await reporter.WaitForTaskExceptionsAsync(1);
        });

        Assert.Equal(SubmitResult.Ok, actual);
        Assert.Equal(1, disposeCount);
        var reported = Assert.Single(reporter.RuntimeTaskExceptions);
        Assert.Equal("direct-reply-test", reported.TaskName);
        Assert.IsType<ZlinkSubmitException>(reported.Exception);
    }

    [Fact]
    public async Task DirectReply_failure_propagates_not_connected_and_allows_subsequent_replies()
    {
        var disposeCount = 0;
        var mode = 0; // 0 = NotConnected, 1 = Backpressured, 2 = Ok
        var socket = new FaultingStreamSocket(payload =>
        {
            try
            {
                return mode switch
                {
                    0 => Task.FromException(
                        new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
                    ),
                    1 => Task.FromException(
                        new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured)
                    ),
                    _ => Task.CompletedTask,
                };
            }
            finally
            {
                ZLinkMessageParts.Dispose(payload);
                Interlocked.Increment(ref disposeCount);
            }
        });

        var reporter = new RecordingFailureReporter();
        var stream = new ZLinkManagedStream(
            socket,
            RoutingId.From("direct-reply-peer"),
            new ZLinkCodecRegistryBuilder(),
            reporter
        );
        Func<IReadOnlyList<Message>, SubmitResult> directReply = messages =>
            messages.Count == 0
                ? SubmitResult.Ok
                : stream.TryWriteRaw(messages[0].Copy(), "stream-actor-direct-reply");

        var runtime = CreateRuntime();
        var actorRef = new ZLinkBackendActorRef(RoutingId.From("node-1"), "actor-1", 1);
        var requestHeader = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            new ZlinkStreamRequestSeq(1),
            "ping",
            ZlinkStreamMetadata.Empty
        );
        var reply = new ZLinkActorReply(
            ZlinkStreamMessageKind.Response,
            ZlinkStreamCodec.Raw,
            new byte[] { 1, 2, 3 },
            ZlinkStreamHeaderFlags.None,
            ZlinkStreamMetadata.Empty
        );

        await AssertNoUnobservedSubmitFailuresAsync(async () =>
        {
            mode = 0;
            var failure = await Assert.ThrowsAsync<ZlinkSubmitException>(async () =>
                await ZLinkActorBoundSessionRelay.SendReplyAsync(
                    runtime,
                    actorRef.ActorId,
                    actorRef,
                    RoutingId.From("node-1"),
                    RoutingId.From("direct-reply-peer"),
                    1,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    replyCapability: null,
                    isNoBind: true,
                    requestHeader,
                    reply,
                    CancellationToken.None,
                    directReply
                )
            );
            Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, failure.Result);

            mode = 1;
            await ZLinkActorBoundSessionRelay.SendReplyAsync(
                runtime,
                actorRef.ActorId,
                actorRef,
                RoutingId.From("node-1"),
                RoutingId.From("direct-reply-peer"),
                2,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                replyCapability: null,
                isNoBind: true,
                requestHeader,
                reply,
                CancellationToken.None,
                directReply
            );

            mode = 2;
            await ZLinkActorBoundSessionRelay.SendReplyAsync(
                runtime,
                actorRef.ActorId,
                actorRef,
                RoutingId.From("node-1"),
                RoutingId.From("direct-reply-peer"),
                3,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                replyCapability: null,
                isNoBind: true,
                requestHeader,
                reply,
                CancellationToken.None,
                directReply
            );
        });

        Assert.Equal(3, disposeCount);
        Assert.Empty(reporter.RuntimeTaskExceptions);
    }

    private static ZLinkFrameworkRuntime CreateRuntime()
    {
        var registration = new ZLinkFrameworkRegistration();
        var services = new ServiceCollection();
        services.AddSingleton(registration);
        var provider = services.BuildServiceProvider();
        return new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void InvokeControlFrame(
        IZLinkBackendStreamSocket socket,
        IZLinkRuntimeFailureReporter reporter,
        string kind
    )
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        var stream = new ZLinkManagedStream(
            socket,
            RoutingId.From("control-peer"),
            codecs,
            reporter
        );
        switch (kind)
        {
            case "ping":
                ZLinkStreamControlFrames.SendHeartbeatPing(stream);
                break;
            case "pong":
                ZLinkStreamControlFrames.Dispatch(
                    stream,
                    new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Control,
                        ZlinkStreamCodec.Raw,
                        ZlinkStreamHeaderFlags.None,
                        null,
                        ZlinkStreamControlProtocol.HeartbeatPingName,
                        ZlinkStreamMetadata.Empty
                    ),
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMessageFlowTracer(new ZLinkDispatchOptionsModel(), null)
                );
                break;
            case "protocol-error":
                ZLinkStreamControlFrames.SendProtocolError(stream);
                break;
            case "session-closing":
                ZLinkStreamFrameWriter.Write(
                    stream,
                    ZlinkStreamSessionClosingCodec.CreateHeader(),
                    ZlinkStreamSessionClosingCodec.EncodeHeartbeatTimeout().AsMemory(),
                    "Could not submit the liveness session-closing control packet."
                );
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(kind));
        }
    }

    private static async Task AssertNoUnobservedSubmitFailuresAsync(Func<Task> run)
    {
        var unobserved = new ConcurrentQueue<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var error in args.Exception.Flatten().InnerExceptions)
                if (error is ZlinkSubmitException)
                {
                    unobserved.Enqueue(error);
                    args.SetObserved();
                }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await run();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Empty(unobserved);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    private sealed class SessionErrorObserver
    {
        private int _errorCount;

        public int ErrorCount => Volatile.Read(ref _errorCount);

        public void RecordError() => Interlocked.Increment(ref _errorCount);
    }

    private sealed class ErrorObservingSession(
        IZLinkSessionContext context,
        SessionErrorObserver observer
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public void Configure() { }

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken cancellationToken)
        {
            observer.RecordError();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RecordingFailureReporter : IZLinkRuntimeFailureReporter
    {
        private readonly ConcurrentQueue<(string TaskName, Exception Exception)> _taskExceptions =
            new();
        private readonly SemaphoreSlim _signal = new(0);

        public IReadOnlyList<(string TaskName, Exception Exception)> RuntimeTaskExceptions =>
            _taskExceptions.ToArray();

        public void ReportHandlerException(Exception exception) { }

        public void ReportUnhandledCallbackException(Exception exception) { }

        public void ReportRuntimeTaskException(string taskName, Exception exception)
        {
            _taskExceptions.Enqueue((taskName, exception));
            _signal.Release();
        }

        public async Task WaitForTaskExceptionsAsync(int count)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            for (var index = 0; index < count; index++)
                await _signal.WaitAsync(timeout.Token);
        }
    }

    private sealed class FaultingStreamSocket(Func<Message, Task> onSend)
        : IZLinkBackendStreamSocket
    {
        public void Bind(string endpoint) { }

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
        ) => onSend(payload);

        public void DisconnectPeer(RoutingId routingId) { }

        public ValueTask BindActorAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask UnbindActorAsync(
            RoutingId sessionRid,
            string actorId,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public bool SendBoundActor(
            RoutingId sessionRid,
            string actorId,
            IReadOnlyList<Message> parts,
            SendFlags flags = SendFlags.None
        ) => true;

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) { }

        public string GetLastEndpoint() => "tcp://127.0.0.1:0";

        public void ApplySocketConfig(IZLinkSocketConfig config) { }

        public void LimitLinger(TimeSpan remaining) { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
