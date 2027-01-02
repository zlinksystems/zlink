using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class ChannelEnvelopeHandoffTests
{
    [Fact]
    public async Task ClientServerReplyAddsNoCallbackAllocationToTheRequestPipeline()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Off);
        var errors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance
        );
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var pipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            new ZLinkHandlerRegistry([]),
            null!,
            _ => groups,
            registration.Codecs,
            errors
        );
        var dispatcher = new ZLinkClientServerDispatcher(
            null!,
            pipeline,
            registration.Codecs,
            static () => false,
            errors
        );
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollCompletion, 1);
        var endpoint = $"inproc://reply-alloc-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        using var probe = Message.From([1]);
        var pendingReply = dealer
            .Request()
            .Message(probe)
            .Timeout(TimeSpan.FromSeconds(5))
            .Async()
            .Reply;
        _ = pendingReply.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        using var received = Received.Create();
        Assert.True(router.Recv(received));
        var gate = new ZLinkChannelReplyGate();
        await gate.CloseAsync();
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "work",
            "missing",
            "application/json",
            "correlation",
            null,
            null,
            null,
            null
        );
        var dispatchHeader = ZLinkDispatchHeader.From(header);
        Task Baseline() =>
            pipeline
                .DispatchAsync(
                    "work",
                    default(ZLinkMultipartPayloadView),
                    dispatchHeader,
                    gate,
                    static (
                        ZLinkChannelReplyGate _,
                        ZLinkEnvelopeHeaderWrite _,
                        object? _,
                        Type? _
                    ) => throw new InvalidOperationException(),
                    static (ZLinkChannelReplyGate gate, ZLinkEnvelopeHeaderWrite _) =>
                    {
                        gate.TryInvoke(static () => { });
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
        ValueTask Dispatch() =>
            dispatcher.DispatchAsync(
                "work",
                null!,
                received,
                gate,
                CancellationToken.None,
                (header, null, default)
            );
        for (var i = 0; i < 1000; i++)
        {
            await Baseline();
            await Dispatch();
        }
        // Both paths finish synchronously here. Measure the same pipeline and reply gate;
        // the dispatcher must add no per-record callback storage before the absent-token check.
        var pipelineStorage = await PerCallAllocation.MinWindowAsync(
            () => new ValueTask(Baseline()),
            1000
        );
        var dispatchStorage = await PerCallAllocation.MinWindowAsync(Dispatch, 1000);
        Assert.Equal(pipelineStorage, dispatchStorage);
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    public async Task ClientServer_dispatch_uses_the_ingress_header_or_error_after_frame_release(
        bool captureFlow,
        bool malformed,
        bool invalidFlow
    )
    {
        using var admissionQueue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        var admission = await admissionQueue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        admission.MarkQueued();
        using var applicationAdmission = ZLinkApplicationJobQueueInvocation.Enter(admission);
        ulong permitsAtReplySubmit = ulong.MaxValue;
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(
            captureFlow ? ZLinkDiagnosticsLevel.Normal : ZLinkDiagnosticsLevel.Off
        );
        var logger = new DispatchLogger();
        var errors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, logger);
        var requestPipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            new ZLinkHandlerRegistry([]),
            null!,
            static _ => new HashSet<string>(StringComparer.Ordinal),
            registration.Codecs,
            errors
        );
        var dispatcher = new ZLinkClientServerDispatcher(
            null!,
            requestPipeline,
            registration.Codecs,
            () => captureFlow,
            errors
        );
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        var observedRouter = CreateReplyObservedRouter(
            router,
            () => permitsAtReplySubmit = admissionQueue.GetStatus().PermitsInUse
        );
        using var dealer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollCompletion, 1);
        var endpoint = $"inproc://header-handoff-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        var flowId = invalidFlow ? "invalid-flow" : "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        var protoHeader = new global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader
        {
            Kind = global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind.Request,
            ChannelName = "work",
            MessageName = "missing-handler",
            ContentType = "application/json",
            CorrelationId = "handoff-request",
            FlowId = flowId,
            FlowOrigin = global::Zlink
                .Framework
                .Runtime
                .Protocol
                .ChannelHeaderV1
                .FlowOrigin
                .Inbound,
        };
        if (malformed)
            protoHeader.Metadata.Add(
                new global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry
                {
                    Key = "",
                    Value = "invalid",
                }
            );
        using var headerFrame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Channel, protoHeader);
        var replyTask = dealer.Request().Message(headerFrame).Async(CancellationToken.None).Reply;
        using var received = Received.Create();
        Assert.True(router.Recv(received));
        var envelope = dispatcher.ReadHeader(received.Parts);
        var rejected = malformed || (captureFlow && invalidFlow);
        if (rejected)
        {
            Assert.Null(envelope.Header);
            Assert.NotNull(envelope.Error);
            Assert.Equal("handoff-request", envelope.Error.Header.CorrelationId);
        }
        else
        {
            Assert.Null(envelope.Error);
            Assert.Equal("missing-handler", envelope.Header!.MessageName);
            Assert.Equal(captureFlow ? flowId : null, envelope.Header.FlowId);
        }
        // Releasing the frame makes any attempt to parse it again observable.
        received.Parts[0].Dispose();
        await dispatcher.DispatchAsync(
            "work",
            observedRouter,
            received,
            new ZLinkChannelReplyGate(),
            CancellationToken.None,
            envelope
        );
        Assert.Equal(0UL, admissionQueue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, permitsAtReplySubmit);
        Assert.Equal(0UL, admissionQueue.GetStatus().QueuedApplicationJobs);
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Equal(captureFlow ? (rejected ? 1 : 2) : 0, logger.Messages.Count);
        if (captureFlow && !rejected)
        {
            // Spec 26 §2.1: a missing handler produces an error reply terminal.
            Assert.Contains("phase=replied", logger.Messages[^1], StringComparison.Ordinal);
        }
        var events = new PollEvent[1];
        Assert.True(poller.Wait(events, TimeSpan.FromSeconds(3)) > 0);
        var reply = await replyTask;
        try
        {
            var error = ZLinkEnvelopeCodec.DecodeHeader(
                ZLinkEnvelopeCodec.DecodeChannelRecord(reply)
            );
            Assert.Equal(ZLinkMessageKind.Error, error.Kind);
            Assert.Equal("handoff-request", error.CorrelationId);
            Assert.Equal(
                ZLinkErrorWireNames.Name(
                    rejected
                        ? ZLinkFrameworkErrorKind.ProtocolError
                        : ZLinkFrameworkErrorKind.NotFound
                ),
                error.ErrorCode
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(reply);
        }
    }

    [Fact]
    public async Task ClientServer_QueueClosedReject_ReleasesPermitBeforeReplySubmission()
    {
        using var admissionQueue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        var admission = await admissionQueue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        admission.MarkQueued();
        ulong permitsAtReplySubmit = ulong.MaxValue;
        var registration = new ZLinkFrameworkRegistration();
        var errors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance
        );
        var dispatcher = new ZLinkClientServerDispatcher(
            null!,
            new ZLinkChannelRequestDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([]),
                null!,
                static _ => new HashSet<string>(StringComparer.Ordinal),
                registration.Codecs,
                errors
            ),
            registration.Codecs,
            static () => false,
            errors
        );
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollCompletion, 1);
        var endpoint = $"inproc://queue-closed-reply-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        var observedRouter = CreateReplyObservedRouter(
            router,
            () => permitsAtReplySubmit = admissionQueue.GetStatus().PermitsInUse
        );
        var request = ZLinkEnvelopeCodec.EncodeChannelRecord(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                "queued-request",
                ZLinkEnvelopeCodec.DefaultContentType,
                "queue-closed-correlation",
                null,
                null,
                null,
                null
            ),
            new PublishPayload(1),
            typeof(PublishPayload),
            registration.Codecs
        );
        var replyTask = dealer.Request().Messages(request).Async(CancellationToken.None).Reply;
        ZLinkMessageParts.DisposeAll(request);
        var receivePool = new ZLinkReceivedStoragePool();
        var received = receivePool.Rent();
        Assert.True(router.Recv(received));
        var envelope = dispatcher.ReadHeader(received.Parts);
        var gate = new ZLinkChannelReplyGate();
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("rtr-qclosed"),
            1,
            "local",
            100,
            endpoint
        );
        var dispatchContext = new ZLinkChannelReceiveLoop.ClientServerChannelDispatchContext(
            dispatcher,
            "work",
            observedRouter,
            identity,
            new ConcurrentDictionary<RoutingId, ZLinkChannelReceiveLoop.PeerAddressEntry>(),
            receivePool,
            gate,
            static () => true
        );

        dispatchContext.Reject(
            new ZLinkChannelReceiveLoop.ClientServerDispatchWork(
                received,
                admission,
                envelope,
                DateTimeOffset.UtcNow,
                Accepted: false,
                ReceivedTimestamp: 0
            )
        );

        Assert.Equal(0UL, permitsAtReplySubmit);
        Assert.Equal(0UL, admissionQueue.GetStatus().PermitsInUse);
        Assert.True(poller.Wait(new PollEvent[1], TimeSpan.FromSeconds(3)) > 0);
        var reply = await replyTask;
        try
        {
            var error = ZLinkEnvelopeCodec.DecodeHeader(
                ZLinkEnvelopeCodec.DecodeChannelRecord(reply)
            );
            Assert.Equal(ZLinkMessageKind.Error, error.Kind);
            Assert.Equal("queue-closed-correlation", error.CorrelationId);
            Assert.Equal(
                ZLinkErrorWireNames.Name(ZLinkFrameworkErrorKind.ShuttingDown),
                error.ErrorCode
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(reply);
        }
    }

    [Theory]
    [InlineData(typeof(InvalidOperationException))]
    [InlineData(typeof(TaskCanceledException))]
    [InlineData(typeof(OperationCanceledException))]
    public async Task ClientServer_handler_exception_replies_internal_failure(Type exceptionType)
    {
        var failure = (Exception)Activator.CreateInstance(exceptionType, "order store failed")!;
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var handlerMessages = new ConcurrentQueue<string>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source =>
                source.Name
                == Zlink.Framework.Runtime.Diagnostics.ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                var reason = activity.TagObjects.FirstOrDefault(tag => tag.Key == "reason").Value;
                var message = activity
                    .TagObjects.FirstOrDefault(tag => tag.Key == "error_message")
                    .Value;
                if (Equals(reason, "handler_exception") && message is string text)
                    handlerMessages.Enqueue(text);
            },
        };
        ActivitySource.AddActivityListener(listener);
        var errors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance
        );
        await using var services = new ServiceCollection()
            .AddSingleton(new PublishProbe())
            .BuildServiceProvider();
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var dispatcher = new ZLinkClientServerDispatcher(
            null!,
            new ZLinkChannelRequestDispatchPipeline(
                null,
                new ZLinkHandlerRegistry([
                    new ZLinkHandlerEndpointDescriptor(
                        ZLinkMessageKind.Request,
                        "failing-request",
                        typeof(PublishHandler),
                        (_, _, _, _, _, _) => throw failure,
                        [ZLinkHandlerArgumentKind.Message],
                        typeof(PublishPayload),
                        typeof(PublishPayload),
                        null,
                        false,
                        groups,
                        "work"
                    ),
                ]),
                new ZLinkHandlerDispatcher(
                    services.GetRequiredService<IServiceScopeFactory>(),
                    registration
                ),
                _ => groups,
                registration.Codecs,
                errors
            ),
            registration.Codecs,
            static () => false,
            errors
        );
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollCompletion, 1);
        var endpoint = $"inproc://handler-failure-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        var request = ZLinkEnvelopeCodec.EncodeChannelRecord(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                "failing-request",
                ZLinkEnvelopeCodec.DefaultContentType,
                "failing-correlation",
                null,
                null,
                null,
                null
            ),
            new PublishPayload(1),
            typeof(PublishPayload),
            registration.Codecs
        );
        var replyTask = dealer.Request().Messages(request).Async(CancellationToken.None).Reply;
        ZLinkMessageParts.DisposeAll(request);
        using var received = Received.Create();
        Assert.True(router.Recv(received));

        await dispatcher.DispatchAsync(
            "work",
            router,
            received,
            new ZLinkChannelReplyGate(),
            CancellationToken.None
        );

        Assert.True(poller.Wait(new PollEvent[1], TimeSpan.FromSeconds(3)) > 0);
        var reply = await replyTask;
        try
        {
            var error = ZLinkEnvelopeCodec.DecodeHeader(
                ZLinkEnvelopeCodec.DecodeChannelRecord(reply)
            );
            Assert.Equal(ZLinkMessageKind.Error, error.Kind);
            Assert.Equal("internal_failure", error.ErrorCode);
            Assert.Equal("The request failed.", error.ErrorMessage);
            Assert.Null(error.Metadata);
            MessageFlowDeliveryTests.WaitForDelivery();
            Assert.Contains(failure.Message, handlerMessages);
            var observed = Assert.IsType<ZLinkFrameworkException>(
                ZLinkEnvelopeErrorMapper.CreateException(error, "fallback")
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, observed.Kind);
            Assert.Equal(ZLinkErrorOrigin.Application, observed.Origin);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(reply);
        }
    }

    [Theory]
    [InlineData("work", "handoff-event", null)]
    [InlineData("work", "", "ZLink envelope message name is missing.")]
    [InlineData("", "handoff-event", "ZLink envelope channel name is missing.")]
    public async Task Fanout_dispatch_uses_the_ingress_header_or_error_after_frame_release(
        string channelName,
        string messageName,
        string? expectedError
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var probe = new PublishProbe();
        await using var services = new ServiceCollection()
            .AddSingleton(probe)
            .BuildServiceProvider();
        var registry = new ZLinkHandlerRegistry([
            new ZLinkHandlerEndpointDescriptor(
                ZLinkMessageKind.Publish,
                "handoff-event",
                typeof(PublishHandler),
                static (target, message, _, _, _, _) =>
                {
                    var handler = (PublishHandler)target;
                    handler.Probe.Calls++;
                    handler.Probe.Value = ((PublishPayload)message!).Value;
                    return default;
                },
                [ZLinkHandlerArgumentKind.Message],
                typeof(PublishPayload),
                null,
                null,
                false,
                new HashSet<string>(StringComparer.Ordinal),
                "work"
            ),
        ]);
        var logger = new DispatchLogger();
        var dispatcher = new ZLinkFanoutPacketDispatcher(
            registry,
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            ),
            registration,
            null,
            logger
        );
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var publisher = context.CreateXPubSocket();
        using var subscriber = context.CreateSubSocket();
        publisher.Options.ReceiveTimeout = TimeSpan.FromSeconds(3);
        subscriber.Options.ReceiveTimeout = TimeSpan.FromSeconds(3);
        var endpoint = $"inproc://fanout-header-handoff-{Guid.NewGuid():N}";
        publisher.Bind(endpoint);
        subscriber.Connect(endpoint);
        subscriber.SetSubscription("events");
        Assert.True(publisher.ReceiveSubscriptionEvent(new SubscriptionEvent()));
        using var headerFrame = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Publish,
                channelName,
                messageName,
                "application/json",
                null,
                null,
                "events",
                null,
                null
            )
        );
        using var bodyFrame = Message.From("{\"value\":42}"u8);
        publisher.Publish("events").Messages([headerFrame, bodyFrame]).Submit();
        using var received = new TopicMessage();
        Assert.True(subscriber.Subscribe(received));
        var envelope = dispatcher.ReadHeader(received.Parts);
        Assert.Equal(expectedError, envelope.Error?.Message);
        received.Parts[0].Dispose();
        await dispatcher.DispatchEventMessageAsync(
            "work",
            received,
            CancellationToken.None,
            envelope
        );
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.True(
            probe.Calls == (expectedError is null ? 1 : 0),
            string.Join("; ", logger.Messages)
        );
        if (expectedError is not null)
            Assert.Single(logger.Messages);
        else
        {
            Assert.Equal(42, probe.Value);
            Assert.Empty(logger.Messages);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Empty_fanout_reports_missing_header_once_without_throwing(bool readAtIngress)
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var logger = new DispatchLogger();
        var dispatcher = new ZLinkFanoutPacketDispatcher(
            new ZLinkHandlerRegistry([]),
            null!,
            registration,
            null,
            logger
        );
        using var received = new TopicMessage();
        Assert.Empty(received.Parts);
        if (readAtIngress)
        {
            // The receive loop reads the header and passes the result to dispatch.
            var envelope = dispatcher.ReadHeader(received.Parts);
            Assert.Null(envelope.Header);
            Assert.NotNull(envelope.Error);
            Assert.Equal(ZLinkEnvelopeCodec.MissingHeader().Message, envelope.Error.Message);
            Assert.Empty(logger.Messages);
            await dispatcher.DispatchEventMessageAsync(
                "work",
                received,
                CancellationToken.None,
                envelope
            );
        }
        else
        {
            await dispatcher.DispatchEventMessageAsync("work", received, CancellationToken.None);
        }
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var report = Assert.Single(logger.Messages);
        Assert.Contains(ZLinkEnvelopeCodec.MissingHeader().Message, report);
        Assert.Contains(nameof(ZLinkEnvelopeProtocolException), report);
        Assert.Contains("invalid_frame", report);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Empty_ClientServer_reports_a_protocol_error_without_a_reply(
        bool readAtIngress
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var dispatcher = new ZLinkClientServerDispatcher(
            null!,
            null!,
            registration.Codecs,
            static () => false
        );
        using var received = Received.Create();
        Assert.Empty(received.Parts);
        if (readAtIngress)
        {
            var envelope = dispatcher.ReadHeader(received.Parts);
            Assert.Null(envelope.Header);
            Assert.NotNull(envelope.Error);
        }
        else
            await dispatcher.DispatchAsync(
                "work",
                null!,
                received,
                new ZLinkChannelReplyGate(),
                CancellationToken.None
            );
    }

    private sealed record PublishPayload(int Value);

    private sealed class PublishHandler(PublishProbe probe)
    {
        public PublishProbe Probe { get; } = probe;
    }

    private sealed class PublishProbe
    {
        public int Calls;
        public int Value;
    }

    private sealed class DispatchLogger : ILogger<ZLinkFanoutPacketDispatcher>
    {
        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => Messages.Add(formatter(state, exception));
    }

    private static IRouterSocket CreateReplyObservedRouter(IRouterSocket inner, Action onReply) =>
        (
            (ReplyObservedRouterProxy)
                (object)DispatchProxy.Create<IRouterSocket, ReplyObservedRouterProxy>()
        ).Initialize(inner, onReply);

    public class ReplyObservedRouterProxy : DispatchProxy
    {
        private IRouterSocket _inner = null!;
        private Action? _onReply;

        internal IRouterSocket Initialize(IRouterSocket inner, Action onReply)
        {
            _inner = inner;
            _onReply = onReply;
            return (IRouterSocket)(object)this;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            ArgumentNullException.ThrowIfNull(targetMethod);
            if (targetMethod.Name == nameof(IRouterSocket.Reply))
                _onReply?.Invoke();
            try
            {
                return targetMethod.Invoke(_inner, args);
            }
            catch (TargetInvocationException error) when (error.InnerException is not null)
            {
                ExceptionDispatchInfo.Capture(error.InnerException).Throw();
                throw;
            }
        }
    }
}
