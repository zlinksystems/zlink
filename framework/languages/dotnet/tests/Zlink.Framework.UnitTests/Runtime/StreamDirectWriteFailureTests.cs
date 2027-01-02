using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class StreamDirectWriteFailureTests
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public sealed record BindRequest(string ActorId);

    public sealed record BindReply(string ActorId);

    public sealed record EchoRequest(string Text);

    public sealed record EchoResponse(string Text);

    [Theory]
    [InlineData("ping", false)]
    [InlineData("ping", true)]
    [InlineData("pong", false)]
    [InlineData("pong", true)]
    [InlineData("protocol-error", false)]
    [InlineData("protocol-error", true)]
    [InlineData("session-closing", false)]
    [InlineData("session-closing", true)]
    public async Task Control_frame_closed_failure_does_not_invoke_app_callback_and_disposes_once(
        string kind,
        bool late
    )
    {
        var disposeCount = 0;
        var callbackCount = 0;
        using var errorSink = new ZLinkRuntimeErrorSink();
        errorSink.UnhandledCallbackException += _ => Interlocked.Increment(ref callbackCount);

        await AssertNoUnobservedFailuresAsync(async track =>
        {
            var pending = late
                ? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
                : null;
            var socket = new FaultingStreamSocket(payload =>
            {
                if (!late)
                {
                    try
                    {
                        return Task.FromException(
                            track(
                                new ZlinkSubmitException(
                                    ZlinkSubmitException.ErrorCode.NotConnected
                                )
                            )
                        );
                    }
                    finally
                    {
                        ZLinkMessageParts.Dispose(payload);
                        Interlocked.Increment(ref disposeCount);
                    }
                }

                return FailLateAsync(
                    payload,
                    pending!,
                    () => Interlocked.Increment(ref disposeCount)
                );
            });

            InvokeControlFrame(socket, errorSink, kind);
            if (pending is not null)
            {
                pending.TrySetException(
                    track(new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected))
                );
                await WaitUntilAsync(() => Volatile.Read(ref disposeCount) == 1);
            }
        });

        Assert.Equal(1, disposeCount);
        Assert.Equal(0, Volatile.Read(ref callbackCount));
    }

    [Theory]
    [InlineData("not-connected", false)]
    [InlineData("not-connected", true)]
    [InlineData("terminated", false)]
    [InlineData("terminated", true)]
    [InlineData("invalid-handle", false)]
    [InlineData("invalid-handle", true)]
    [InlineData("object-disposed", false)]
    [InlineData("object-disposed", true)]
    [InlineData("close-exception", false)]
    [InlineData("close-exception", true)]
    public async Task Closed_failure_classification_suppresses_app_callback_for_immediate_and_late_sends(
        string failureKind,
        bool late
    )
    {
        var disposeCount = 0;
        var callbackCount = 0;
        using var errorSink = new ZLinkRuntimeErrorSink();
        errorSink.UnhandledCallbackException += _ => Interlocked.Increment(ref callbackCount);

        await AssertNoUnobservedFailuresAsync(async track =>
        {
            var pending = late
                ? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
                : null;
            var socket = new FaultingStreamSocket(payload =>
            {
                if (!late)
                {
                    try
                    {
                        return Task.FromException(track(CreateFailure(failureKind)));
                    }
                    finally
                    {
                        ZLinkMessageParts.Dispose(payload);
                        Interlocked.Increment(ref disposeCount);
                    }
                }

                return FailLateAsync(
                    payload,
                    pending!,
                    () => Interlocked.Increment(ref disposeCount)
                );
            });

            InvokeControlFrame(socket, errorSink, "ping");
            if (pending is not null)
            {
                pending.TrySetException(track(CreateFailure(failureKind)));
                await WaitUntilAsync(() => Volatile.Read(ref disposeCount) == 1);
            }
        });

        Assert.Equal(1, disposeCount);
        Assert.Equal(0, Volatile.Read(ref callbackCount));
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.InternalError, false)]
    [InlineData(ZlinkSubmitException.ErrorCode.InternalError, true)]
    [InlineData(ZlinkSubmitException.ErrorCode.Backpressured, false)]
    [InlineData(ZlinkSubmitException.ErrorCode.Backpressured, true)]
    public async Task Control_frame_non_closed_failure_reports_once_with_fixed_name_for_immediate_and_late(
        ZlinkSubmitException.ErrorCode errorCode,
        bool late
    )
    {
        var disposeCount = 0;
        var callbackCount = 0;
        using var errorSink = new ZLinkRuntimeErrorSink();
        var callbackReceived = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        errorSink.UnhandledCallbackException += ex =>
        {
            Interlocked.Increment(ref callbackCount);
            callbackReceived.TrySetResult(ex);
        };

        var recorder = new RecordingFailureReporter();
        await AssertNoUnobservedFailuresAsync(async track =>
        {
            var sinkPending = late
                ? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
                : null;
            var sinkSocket = new FaultingStreamSocket(payload =>
            {
                if (!late)
                {
                    try
                    {
                        return Task.FromException(track(new ZlinkSubmitException(errorCode)));
                    }
                    finally
                    {
                        ZLinkMessageParts.Dispose(payload);
                        Interlocked.Increment(ref disposeCount);
                    }
                }

                return FailLateAsync(
                    payload,
                    sinkPending!,
                    () => Interlocked.Increment(ref disposeCount)
                );
            });

            InvokeControlFrame(sinkSocket, errorSink, "ping");
            if (sinkPending is not null)
                sinkPending.TrySetException(track(new ZlinkSubmitException(errorCode)));

            var callbackException = await callbackReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var submitFromSink = Assert.IsType<ZlinkSubmitException>(callbackException);
            Assert.Equal(errorCode, submitFromSink.Result);

            var recorderSocket = new FaultingStreamSocket(payload =>
            {
                try
                {
                    return Task.FromException(track(new ZlinkSubmitException(errorCode)));
                }
                finally
                {
                    ZLinkMessageParts.Dispose(payload);
                }
            });
            InvokeControlFrame(recorderSocket, recorder, "protocol-error");
            await recorder.WaitForTaskExceptionsAsync(1);
        });

        Assert.Equal(1, disposeCount);
        Assert.Equal(1, Volatile.Read(ref callbackCount));
        var recorded = Assert.Single(recorder.RuntimeTaskExceptions);
        Assert.Equal("stream-control", recorded.TaskName);
        var submitFromRecorder = Assert.IsType<ZlinkSubmitException>(recorded.Exception);
        Assert.Equal(errorCode, submitFromRecorder.Result);
    }

    [Fact]
    public async Task Control_frame_send_failure_on_session_does_not_invoke_OnErrorAsync_or_app_callback()
    {
        var disposeCount = 0;
        var callbackCount = 0;
        var observer = new SessionErrorObserver();
        var runtime = CreateRuntime();
        runtime.ErrorSink.UnhandledCallbackException += _ =>
            Interlocked.Increment(ref callbackCount);

        await AssertNoUnobservedFailuresAsync(async track =>
        {
            var socket = new FaultingStreamSocket(payload =>
            {
                try
                {
                    return Task.FromException(
                        track(new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected))
                    );
                }
                finally
                {
                    ZLinkMessageParts.Dispose(payload);
                    Interlocked.Increment(ref disposeCount);
                }
            });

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
        Assert.Equal(0, Volatile.Read(ref callbackCount));
    }

    [Fact]
    public async Task Managed_stream_write_throws_immediate_and_filters_late_failures_by_closed_state()
    {
        var immediateDisposes = 0;
        var immediateCallbacks = 0;
        using var immediateSink = new ZLinkRuntimeErrorSink();
        immediateSink.UnhandledCallbackException += _ =>
            Interlocked.Increment(ref immediateCallbacks);

        await AssertNoUnobservedFailuresAsync(track =>
        {
            var immediateSocket = new FaultingStreamSocket(payload =>
            {
                try
                {
                    return Task.FromException(
                        track(new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected))
                    );
                }
                finally
                {
                    ZLinkMessageParts.Dispose(payload);
                    Interlocked.Increment(ref immediateDisposes);
                }
            });

            var stream = new ZLinkManagedStream(
                immediateSocket,
                RoutingId.From("immediate-fail-peer"),
                new ZLinkCodecRegistryBuilder(),
                immediateSink
            );
            var failure = Assert.Throws<ZlinkSubmitException>(() =>
                stream.Write(ZLinkMessage.From(new byte[] { 1, 2, 3 }))
            );
            Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, failure.Result);
            return Task.CompletedTask;
        });
        Assert.Equal(1, immediateDisposes);
        Assert.Equal(0, Volatile.Read(ref immediateCallbacks));

        var lateClosedDisposes = 0;
        var lateClosedCallbacks = 0;
        using var lateClosedSink = new ZLinkRuntimeErrorSink();
        lateClosedSink.UnhandledCallbackException += _ =>
            Interlocked.Increment(ref lateClosedCallbacks);

        await AssertNoUnobservedFailuresAsync(async track =>
        {
            var pending = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var lateSocket = new FaultingStreamSocket(payload =>
                FailLateAsync(payload, pending, () => Interlocked.Increment(ref lateClosedDisposes))
            );
            var stream = new ZLinkManagedStream(
                lateSocket,
                RoutingId.From("late-closed-peer"),
                new ZLinkCodecRegistryBuilder(),
                lateClosedSink
            );
            Assert.True(stream.Write(ZLinkMessage.From(new byte[] { 4, 5, 6 })));
            pending.TrySetException(
                track(new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected))
            );
            await WaitUntilAsync(() => Volatile.Read(ref lateClosedDisposes) == 1);
        });
        Assert.Equal(1, lateClosedDisposes);
        Assert.Equal(0, Volatile.Read(ref lateClosedCallbacks));

        var lateErrorDisposes = 0;
        var lateErrorCallbacks = 0;
        using var lateErrorSink = new ZLinkRuntimeErrorSink();
        var lateErrorReceived = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        lateErrorSink.UnhandledCallbackException += ex =>
        {
            Interlocked.Increment(ref lateErrorCallbacks);
            lateErrorReceived.TrySetResult(ex);
        };

        await AssertNoUnobservedFailuresAsync(async track =>
        {
            var pending = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var lateSocket = new FaultingStreamSocket(payload =>
                FailLateAsync(payload, pending, () => Interlocked.Increment(ref lateErrorDisposes))
            );
            var stream = new ZLinkManagedStream(
                lateSocket,
                RoutingId.From("late-error-peer"),
                new ZLinkCodecRegistryBuilder(),
                lateErrorSink
            );
            Assert.True(stream.Write(ZLinkMessage.From(new byte[] { 7, 8, 9 })));
            pending.TrySetException(
                track(new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.InternalError))
            );
            var reported = await lateErrorReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var submit = Assert.IsType<ZlinkSubmitException>(reported);
            Assert.Equal(ZlinkSubmitException.ErrorCode.InternalError, submit.Result);
        });
        Assert.Equal(1, lateErrorDisposes);
        Assert.Equal(1, Volatile.Read(ref lateErrorCallbacks));
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.NotConnected, 0)]
    [InlineData(ZlinkSubmitException.ErrorCode.Terminated, 0)]
    [InlineData(ZlinkSubmitException.ErrorCode.InternalError, 1)]
    [Trait("native", "true")]
    public async Task Session_relay_direct_reply_failure_sends_no_duplicate_error_and_serves_next_actor_request(
        ZlinkSubmitException.ErrorCode errorCode,
        int expectedAppCallbacks
    )
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = deadline.Token;
        var store = new ZLinkInMemoryLocationStore();
        var mesh = $"dw-{Guid.NewGuid():N}"[..20];
        var observer = new RelaySessionObserver();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(observer);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(20);
            var routeMesh = options.AddRouteMesh(mesh).Listen("tcp://127.0.0.1:0");
            routeMesh.Channel(mesh).Server();
            var objects = routeMesh.Objects().Server();
            objects.AddEntrySpot<EchoEntrySpot>();
            objects.AddActorFactory<EchoActor, EchoActorFactory>(
                "echo",
                f => f.DisableRelocation()
            );
        });

        using var host = builder.Build();
        await host.StartAsync(ct);
        try
        {
            var actorManager = host.Services.GetRequiredService<IZLinkActorManager>();
            Assert.IsType<ZLinkActorCreateResult.Created>(
                await actorManager.GetOrCreate("actor-1", "echo").InMesh(mesh).Async(ct)
            );

            var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var callbackCount = 0;
            runtime.ErrorSink.UnhandledCallbackException += _ =>
                Interlocked.Increment(ref callbackCount);

            var sentHeaders = new ConcurrentQueue<(ZlinkStreamHeader Header, byte[] Payload)>();
            var bindReplyReceived = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var secondReplyReceived = new TaskCompletionSource<(
                ZlinkStreamHeader Header,
                byte[] Payload
            )>(TaskCreationOptions.RunContinuationsAsynchronously);
            var failNextDirectReply = 0;

            await AssertNoUnobservedFailuresAsync(async track =>
            {
                var socket = new FaultingStreamSocket(payload =>
                {
                    var bytes = payload.ToArray();
                    ZLinkMessageParts.Dispose(payload);
                    Assert.True(
                        ZLinkStreamFrameCodec.TryDecode(
                            bytes,
                            out var headerBytes,
                            out var bodyBytes
                        )
                    );
                    var decodedHeader = ZLinkStreamProtocolDefaults.DecodeHeader(
                        headerBytes.ToArray()
                    );
                    var bodyCopy = bodyBytes.ToArray();
                    sentHeaders.Enqueue((decodedHeader, bodyCopy));

                    if (decodedHeader.RequestSeq?.Value == 1)
                    {
                        if (decodedHeader.Kind != ZlinkStreamMessageKind.Response)
                            bindReplyReceived.TrySetException(
                                new InvalidOperationException(
                                    $"Bind failed: {decodedHeader.Kind} {System.Text.Encoding.UTF8.GetString(bodyCopy)} | {observer.BindException}"
                                )
                            );
                        else
                            bindReplyReceived.TrySetResult();
                        return Task.CompletedTask;
                    }

                    if (
                        decodedHeader.RequestSeq?.Value == 2
                        && Interlocked.Exchange(ref failNextDirectReply, 0) == 1
                    )
                    {
                        return Task.FromException(track(new ZlinkSubmitException(errorCode)));
                    }

                    if (decodedHeader.RequestSeq?.Value == 3)
                        secondReplyReceived.TrySetResult((decodedHeader, bodyCopy));

                    return Task.CompletedTask;
                });

                await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
                    host.Services,
                    socket,
                    RoutingId.From("relay-direct-fail"),
                    typeof(RelayTestSession),
                    static _ => { },
                    "tcp",
                    TimeProvider.System
                );

                EnqueueJsonRequest(session, 1, nameof(BindRequest), new BindRequest("actor-1"));
                await bindReplyReceived.Task.WaitAsync(ct);

                var actorState = await runtime.GetOrCreateActorStateAsync("actor-1");
                const string handoffId = "direct-reply-failure-handoff";
                actorState.Handoff.BeginCanonicalMaintenanceImport(handoffId, []);
                actorState.Handoff.MarkAuthorityCommitted(handoffId, 1, 1);
                actorState.Handoff.PrepareCanonicalMaintenanceReplay(handoffId);
                Assert.True(actorState.Handoff.TryOpenCanonicalMaintenanceAdmission(handoffId, -1));
                Assert.True(actorState.Handoff.MayBlockLocalDispatch);

                Volatile.Write(ref failNextDirectReply, 1);
                EnqueueJsonRequest(session, 2, nameof(EchoRequest), new EchoRequest("first"));
                await observer.FirstRelayCompleted.Task.WaitAsync(ct);

                Assert.Null(observer.FirstRelayException);

                EnqueueJsonRequest(session, 3, nameof(EchoRequest), new EchoRequest("second"));
                var second = await secondReplyReceived.Task.WaitAsync(ct);
                Assert.Equal(ZlinkStreamMessageKind.Response, second.Header.Kind);
                Assert.Equal(3ul, second.Header.RequestSeq?.Value);
                var secondBody = JsonSerializer.Deserialize<EchoResponse>(
                    second.Payload,
                    JsonOptions
                );
                Assert.NotNull(secondBody);
                Assert.Equal("echo:second", secondBody.Text);
            });

            var seq2Sends = sentHeaders.Where(item => item.Header.RequestSeq?.Value == 2).ToArray();
            var singleSeq2 = Assert.Single(seq2Sends);
            Assert.Equal(ZlinkStreamMessageKind.Response, singleSeq2.Header.Kind);
            Assert.Equal(expectedAppCallbacks, Volatile.Read(ref callbackCount));
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private static void EnqueueJsonRequest<T>(
        ZLinkStreamSessionRuntime session,
        ulong requestSeq,
        string name,
        T body
    )
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(requestSeq),
            name,
            ZlinkStreamMetadata.Empty
        );
        var encodedHeader = ZLinkStreamProtocolDefaults.EncodeHeader(header);
        var encodedBody = JsonSerializer.SerializeToUtf8Bytes(body, JsonOptions);
        session.EnqueuePacket(Message.From(encodedHeader.Span), Message.From(encodedBody), header);
    }

    private static Exception CreateFailure(string kind) =>
        kind switch
        {
            "not-connected" => new ZlinkSubmitException(
                ZlinkSubmitException.ErrorCode.NotConnected
            ),
            "terminated" => new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Terminated),
            "invalid-handle" => new ZlinkSubmitException(
                ZlinkSubmitException.ErrorCode.InvalidHandle
            ),
            "object-disposed" => new ObjectDisposedException("stream"),
            "close-exception" => new ZlinkCloseException(ZlinkCloseException.ErrorCode.Busy),
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };

    private static async Task FailLateAsync(
        Message payload,
        TaskCompletionSource pending,
        Action onDisposed
    )
    {
        try
        {
            await pending.Task.ConfigureAwait(false);
        }
        finally
        {
            ZLinkMessageParts.Dispose(payload);
            onDisposed();
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
                throw new TimeoutException("Condition was not satisfied before timeout.");
            await Task.Delay(10);
        }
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

    private static async Task AssertNoUnobservedFailuresAsync(
        Func<Func<Exception, Exception>, Task> run
    )
    {
        var tracked = new ConcurrentDictionary<Exception, byte>(ReferenceEqualityComparer.Instance);
        var unobserved = new ConcurrentQueue<Exception>();
        Exception Track(Exception exception)
        {
            tracked.TryAdd(exception, 0);
            return exception;
        }

        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var error in args.Exception.Flatten().InnerExceptions)
                if (tracked.ContainsKey(error))
                {
                    unobserved.Enqueue(error);
                    args.SetObserved();
                }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await run(Track);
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

    public sealed class EchoEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<EchoActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<EchoHandler, EchoActor>();
        }

        public ValueTask OnJoinedActorAsync(EchoActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(EchoActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class EchoActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class EchoActorFactory : IZLinkActorFactory<EchoActor>
    {
        public ValueTask<EchoActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new EchoActor(context));
    }

    public sealed class EchoHandler
        : IZLinkEntrySpotActorRequestHandler<EchoEntrySpot, EchoActor, EchoRequest, EchoResponse>
    {
        public ValueTask<EchoResponse> HandleAsync(
            EchoEntrySpot spot,
            EchoActor actor,
            IZLinkMessageContext context,
            EchoRequest request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new EchoResponse($"echo:{request.Text}"));
    }

    private sealed class RelaySessionObserver
    {
        public TaskCompletionSource FirstRelayCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Exception? BindException { get; set; }
        public Exception? FirstRelayException { get; set; }
    }

    private sealed class RelayTestSession(
        IZLinkSessionContext context,
        IZLinkActorManager actorManager,
        RelaySessionObserver observer
    ) : IZLinkSession
    {
        private int _relayCount;

        public IZLinkSessionContext Context { get; } = context;

        public void Configure() { }

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage message,
            CancellationToken cancellationToken
        )
        {
            if (dispatch.PacketName == nameof(BindRequest))
            {
                try
                {
                    var req = message.Decode<BindRequest>();
                    var actorRef =
                        await actorManager.FindAsync(req.ActorId, cancellationToken)
                        ?? throw new InvalidOperationException($"Actor {req.ActorId} not found.");
                    await Context.Actors.BindAsync(actorRef, cancellationToken);
                    await Context.Client.Reply(new BindReply(req.ActorId)).Async();
                }
                catch (Exception ex)
                {
                    observer.BindException = ex;
                    throw;
                }
                return;
            }

            var callIndex = Interlocked.Increment(ref _relayCount);
            try
            {
                await Context.Actors.Bound.Single().RelayAsync(message);
            }
            catch (Exception ex) when (callIndex == 1)
            {
                observer.FirstRelayException = ex;
                throw;
            }
            finally
            {
                if (callIndex == 1)
                    observer.FirstRelayCompleted.TrySetResult();
            }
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
