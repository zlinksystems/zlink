using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Messaging;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class UnhandledDispatchPolicyTests
{
    [Fact]
    public async Task Dynamic_Spot_Subscription_Retries_Transient_Native_Attachment_Failures()
    {
        var registry = new ZLinkSpotSubscriptionRegistry();
        var nativeSpot = new CapturingSpot { SubscriptionFailuresRemaining = 2 };
        registry.Add("events", "events", typeof(TestSubscriptionHandler));

        await registry.BindAsync(
            new TestSubscriptionSpot(),
            nativeSpot,
            TimeSpan.FromSeconds(1),
            CancellationToken.None,
            ["events"]
        );

        Assert.Equal(3, nativeSpot.SubscriptionAttempts);
    }

    [Fact]
    public async Task SpotSubscription_OffModeUnknownTopic_DoesNotEmitPublishFlowMonitoring()
    {
        var result = await ObserveUnknownSpotSubscriptionAsync();

        Assert.Null(result.Received);
        Assert.Null(result.Terminal);
        Assert.Equal(0, result.DispatchCount);
        Assert.Empty(result.LogMessages);
    }

    public enum InvalidPublish
    {
        NoParts,
        HeaderOnly,
        ExtraPart,
        BrokenHeader,
    }

    [Theory]
    [InlineData(InvalidPublish.NoParts, "events")]
    [InlineData(InvalidPublish.HeaderOnly, "events")]
    [InlineData(InvalidPublish.ExtraPart, "events")]
    [InlineData(InvalidPublish.BrokenHeader, "events")]
    [InlineData(InvalidPublish.ExtraPart, "unknown")]
    [InlineData(InvalidPublish.BrokenHeader, "unknown")]
    public async Task SpotSubscription_InvalidFrame_IsReportedOnceAndDropped(
        InvalidPublish invalid,
        string topic
    )
    {
        var registry = new ZLinkSpotSubscriptionRegistry();
        var spot = new CapturingSpot();
        registry.Add("events", "events", typeof(TestSubscriptionHandler));
        registry.Bind(new TestSubscriptionSpot(), spot, ["events"]);
        var valid = ZLinkEnvelopeCodec.EncodeParts(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Publish,
                "events",
                nameof(TestSubscriptionEvent),
                ZLinkEnvelopeCodec.DefaultContentType,
                "invalid-publish",
                null,
                topic,
                null,
                null
            )
            {
                FlowId = TestFlowId,
                FlowOrigin = ZLinkFlowOrigin.Application,
            },
            new TestSubscriptionEvent("payload"),
            typeof(TestSubscriptionEvent),
            null
        );
        IReadOnlyList<Message> parts = invalid switch
        {
            InvalidPublish.NoParts => [],
            InvalidPublish.HeaderOnly => [valid[0]],
            InvalidPublish.ExtraPart => [valid[0], valid[1], Message.From("extra")],
            _ => [Message.From("{"), valid[1]],
        };
        spot.NextSubscriptionMessage = new ZLinkBackendSubscribeMessage("events", topic, parts);
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var logger = new CapturingLogger<ZLinkSpotSubscriptionRegistry>();
        var handled = 0;

        await registry.DrainAsync(
            spot,
            null,
            new ZLinkDispatchErrorReporter(options, logger),
            logger,
            (_, _, _, _) =>
            {
                handled++;
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        ZLinkMessageParts.DisposeAll(valid);

        Assert.Equal(0, handled);
        MessageFlowDeliveryTests.WaitForDelivery();
        var error = Assert.Single(
            logger.Messages,
            message => message.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
        );
        Assert.Contains("surface=spot", error);
        Assert.Contains("kind=send", error);
        Assert.Contains($"topic={topic}", error);
        Assert.Contains("reason=invalid_frame", error);
        Assert.Contains("action=drop", error);
        // A header that could be read identifies the dropped message.
        var readable = invalid is InvalidPublish.HeaderOnly or InvalidPublish.ExtraPart;
        Assert.Equal(
            readable,
            error.Contains($"packet={nameof(TestSubscriptionEvent)}", StringComparison.Ordinal)
        );
        Assert.Equal(readable, error.Contains("corr=invalid-publish", StringComparison.Ordinal));
        Assert.Equal(readable, error.Contains($"flow={TestFlowId}", StringComparison.Ordinal));
        // An unreadable header gets no flow of its own.
        Assert.Equal(readable, error.Contains(" flow=", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SpotSubscription_Context_KeepsAcceptedTimeAcrossDrainWait()
    {
        var clock = new ControllableTimeProvider();
        var acceptedAt = clock.GetUtcNow();
        var registry = new ZLinkSpotSubscriptionRegistry();
        var spot = new CapturingSpot();
        registry.Add("events", "events", typeof(TestSubscriptionHandler));
        registry.Bind(new TestSubscriptionSpot(), spot, ["events"]);
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Publish,
            "play",
            nameof(TestSubscriptionEvent),
            ZLinkEnvelopeCodec.DefaultContentType,
            "received-at-correlation",
            null,
            "events",
            null,
            null,
            "source-rid"
        );
        spot.NextSubscriptionMessage = new ZLinkBackendSubscribeMessage(
            "events",
            "events",
            ZLinkEnvelopeCodec.EncodeParts(
                header,
                new TestSubscriptionEvent("payload"),
                typeof(TestSubscriptionEvent),
                null
            ),
            timeProvider: clock
        );
        clock.Advance(TimeSpan.FromSeconds(10));
        var options = new ZLinkDispatchOptionsModel();
        var reporter = new ZLinkDispatchErrorReporter(options);
        var logger = new CapturingLogger<ZLinkSpotSubscriptionRegistry>();
        DateTimeOffset? handlerReceivedAt = null;

        await registry.DrainAsync(
            spot,
            null,
            reporter,
            logger,
            (_, _, context, _) =>
            {
                handlerReceivedAt = context.ReceivedAt;
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        Assert.Equal(acceptedAt, handlerReceivedAt);
        Assert.Equal(TimeSpan.Zero, handlerReceivedAt!.Value.Offset);
    }

    [Fact]
    public async Task SpotSubscription_Fanout_Instances_Keep_One_Flow_And_Owner_Skip_Uses_The_Same_Identity()
    {
        using var observer = new CapturingMessageFlowObserver();
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var services = new ServiceCollection().BuildServiceProvider();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None
        );
        var reporter = new ZLinkDispatchErrorReporter(options);
        var logger = new CapturingLogger<ZLinkSpotSubscriptionRegistry>();
        var registryA = new ZLinkSpotSubscriptionRegistry();
        var registryB = new ZLinkSpotSubscriptionRegistry();
        var spotA = new CapturingSpot();
        var spotB = new CapturingSpot();
        var applicationProbe = new TestSubscriptionProbe();
        var owner = new TestSubscriptionSpot(true, applicationProbe);
        var nonOwner = new TestSubscriptionSpot(false, applicationProbe);
        registryA.Add("events", "events.child", typeof(TestSubscriptionHandler));
        registryB.Add("events", "events.child", typeof(TestSubscriptionHandler));
        registryA.Bind(owner, spotA, ["events"]);
        registryB.Bind(nonOwner, spotB, ["events"]);

        var backendFactory = new ZLinkDotNetBackendAdapterFactory();
        await using var context = backendFactory.CreateRuntimeContext();
        await using var publisher = context.CreatePublisherSocket();
        await using var subscriberA = context.CreateSubscriberSocket();
        await using var subscriberB = context.CreateSubscriberSocket();
        var endpoint = GetInprocEndpoint();
        publisher.Bind(endpoint);
        subscriberA.Connect(endpoint);
        subscriberB.Connect(endpoint);
        subscriberA.SetSubscription("events.child");
        subscriberB.SetSubscription("events.child");
        spotA.SubscribeHandler = storage => subscriberA.Subscribe(storage, RecvFlags.DontWait);
        spotB.SubscribeHandler = storage => subscriberB.Subscribe(storage, RecvFlags.DontWait);

        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Publish,
            "play",
            nameof(TestSubscriptionEvent),
            ZLinkEnvelopeCodec.DefaultContentType,
            "fanout-correlation",
            null,
            "events.child",
            null,
            null,
            "source-rid"
        )
        {
            FlowId = TestFlowId,
            FlowOrigin = ZLinkFlowOrigin.Application,
        };
        var dispatchA = 0;
        var dispatchB = 0;
        try
        {
            for (var attempt = 0; attempt < 100 && (dispatchA == 0 || dispatchB == 0); attempt++)
            {
                var parts = ZLinkEnvelopeCodec.EncodeParts(
                    header,
                    new TestSubscriptionEvent("payload"),
                    typeof(TestSubscriptionEvent),
                    null
                );
                try
                {
                    TryPublishParts(publisher, "events.child", parts);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(parts);
                }

                await Task.Delay(5);
                await registryA.DrainAsync(
                    spotA,
                    null,
                    reporter,
                    logger,
                    async (_, body, context, cancellationToken) =>
                    {
                        dispatchA++;
                        await new TestSubscriptionHandler().HandleAsync(
                            owner,
                            Assert.IsType<TestSubscriptionEvent>(body),
                            context,
                            cancellationToken
                        );
                    },
                    CancellationToken.None
                );
                await registryB.DrainAsync(
                    spotB,
                    null,
                    reporter,
                    logger,
                    async (_, body, context, cancellationToken) =>
                    {
                        dispatchB++;
                        await new TestSubscriptionHandler().HandleAsync(
                            nonOwner,
                            Assert.IsType<TestSubscriptionEvent>(body),
                            context,
                            cancellationToken
                        );
                    },
                    CancellationToken.None
                );
            }

            Assert.True(dispatchA > 0);
            Assert.True(dispatchB > 0);
            Assert.True(applicationProbe.OwnerHandled > 0);
            Assert.True(applicationProbe.NonOwnerSkipped > 0);
            Assert.Empty(observer.Events);
        }
        finally
        {
            await runner.StopAsync();
        }
    }

    [Fact]
    public async Task ActorJoinMissingHandler_OffMode_KeepsTelemetryButSuppressesLog()
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
        };
        var activities = new ConcurrentQueue<Activity>();
        listener.ActivityStopped = activities.Enqueue;
        ActivitySource.AddActivityListener(listener);
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Off);
        using var runtimeServices = CreateDispatchRuntime(out var runtime);
        var nativeSpot = new CapturingSpot();
        var logger = new CapturingLogger<ZLinkSpotActorJoinDispatcher>();
        var dispatcher = new ZLinkSpotActorJoinDispatcher(
            runtime,
            nativeSpot,
            "entry",
            new ZLinkSpotActorJoinRegistry(),
            new ZLinkSpotActorMembership(),
            static () => throw new InvalidOperationException("Handler invoker should not be used."),
            logger,
            dispatchErrors: new ZLinkDispatchErrorReporter(options)
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "entry",
                "JoinReq",
                ZLinkEnvelopeCodec.DefaultContentType,
                "join-request-1",
                null,
                null,
                null,
                null
            ),
            new { Value = "join" },
            typeof(object),
            null
        );
        var request = new ZLinkBackendActorJoinRequest(
            new ZLinkBackendActorRef(RoutingId.From("source-node"), "source-actor", 1),
            new ZLinkBackendActorRef(RoutingId.From("target-node"), "target-actor", 1),
            RoutingId.From("source-node"),
            "target-spot",
            1,
            parts[0],
            parts
        );

        try
        {
            await dispatcher.DispatchAsync(request, CancellationToken.None);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }

        Assert.Equal(1, nativeSpot.LastJoinResultCode);
        Assert.Empty(logger.Messages);
        Assert.Empty(activities);
    }

    [Fact]
    public async Task ActorJoinMissingHandler_RepliesRejected_AndLogsReason()
    {
        using var runtimeServices = CreateDispatchRuntime(out var runtime);
        var nativeSpot = new CapturingSpot();
        var logger = new CapturingLogger<ZLinkSpotActorJoinDispatcher>();
        var dispatcher = new ZLinkSpotActorJoinDispatcher(
            runtime,
            nativeSpot,
            "entry",
            new ZLinkSpotActorJoinRegistry(),
            new ZLinkSpotActorMembership(),
            static () => throw new InvalidOperationException("Handler invoker should not be used."),
            logger
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "entry",
                "JoinReq",
                ZLinkEnvelopeCodec.DefaultContentType,
                "join-request-2",
                null,
                null,
                null,
                null
            ),
            new { Value = "join" },
            typeof(object),
            null
        );
        var request = new ZLinkBackendActorJoinRequest(
            new ZLinkBackendActorRef(RoutingId.From("source-node"), "source-actor", 1),
            new ZLinkBackendActorRef(RoutingId.From("target-node"), "target-actor", 1),
            RoutingId.From("source-node"),
            "target-spot",
            1,
            parts[0],
            parts
        );

        try
        {
            await dispatcher.DispatchAsync(request, CancellationToken.None);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }

        Assert.Equal(1, nativeSpot.LastJoinResultCode);
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Contains(
            logger.Messages,
            message => message.Contains("no_handler", StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task HandlerMissing_EmitsTrace()
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
        };
        var activities = new ConcurrentQueue<Activity>();
        listener.ActivityStopped = activities.Enqueue;
        ActivitySource.AddActivityListener(listener);
        using var runtimeServices = CreateDispatchRuntime(out var runtime);
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Errors);
        var nativeSpot = new CapturingSpot();
        var dispatcher = new ZLinkSpotActorJoinDispatcher(
            runtime,
            nativeSpot,
            "entry",
            new ZLinkSpotActorJoinRegistry(),
            new ZLinkSpotActorMembership(),
            static () => throw new InvalidOperationException("Handler invoker should not be used."),
            new CapturingLogger<ZLinkSpotActorJoinDispatcher>(),
            dispatchErrors: new ZLinkDispatchErrorReporter(options)
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "entry",
                "JoinReq",
                ZLinkEnvelopeCodec.DefaultContentType,
                "join-request-3",
                null,
                null,
                null,
                null
            ),
            new { Value = "join" },
            typeof(object),
            null
        );
        var request = new ZLinkBackendActorJoinRequest(
            new ZLinkBackendActorRef(RoutingId.From("source-node"), "source-actor", 1),
            new ZLinkBackendActorRef(RoutingId.From("target-node"), "target-actor", 1),
            RoutingId.From("source-node"),
            "target-spot",
            1,
            parts[0],
            parts
        );

        try
        {
            await dispatcher.DispatchAsync(request, CancellationToken.None);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }

        TelemetryReceipt.Wait(() =>
            activities.Any(activity => activity.OperationName == "zlink.dispatch_error")
        );
        Assert.Contains(
            activities,
            activity =>
                activity.OperationName == "zlink.dispatch_error"
                && activity.Tags.Any(tag => tag.Key == "reason" && tag.Value == "no_handler")
        );
    }

    [Fact]
    public async Task ChannelPublishDecodeFailure_DoesNotStopOtherEndpointTypes()
    {
        var dropReasons = new ConcurrentQueue<string>();
        using var metricListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (
                    instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name == "zlink.mesh_node.messages.dropped"
                )
                    listener.EnableMeasurementEvents(instrument);
            },
        };
        metricListener.SetMeasurementEventCallback<long>(
            (_, _, tags, _) =>
            {
                foreach (var tag in tags)
                    if (tag.Key == "reason" && tag.Value is string reason)
                        dropReasons.Enqueue(reason);
            }
        );
        metricListener.Start();

        var probe = new PublishProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<CapturingPublishHandler>()
            .BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        registration.Filters.Add(typeof(CapturingFanoutFilter));
        using var observer = new CapturingMessageFlowObserver();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None
        );
        var registry = new ZLinkHandlerRegistry([
            new ZLinkHandlerEndpointDescriptor(
                ZLinkMessageKind.Publish,
                "SharedEvent",
                typeof(NeverInvokedHandler),
                static (_, _, _, _, _, _) => default,
                [ZLinkHandlerArgumentKind.Message],
                typeof(int),
                null,
                null,
                false,
                new HashSet<string>(StringComparer.Ordinal),
                "play"
            ),
            new ZLinkHandlerEndpointDescriptor(
                ZLinkMessageKind.Publish,
                "SharedEvent",
                typeof(CapturingPublishHandler),
                static (target, message, _, _, _, _) =>
                    ZLinkHandlerResultAwaiter.AwaitValueTaskAsync(
                        ((CapturingPublishHandler)target).Handle((TestPublishedEvent)message!)
                    ),
                [ZLinkHandlerArgumentKind.Message],
                typeof(TestPublishedEvent),
                null,
                null,
                false,
                new HashSet<string>(StringComparer.Ordinal),
                "play"
            ),
        ]);
        var pipeline = new ZLinkChannelPublishDispatchPipeline(
            registry,
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            ),
            static _ => new HashSet<string>(StringComparer.Ordinal),
            new ZLinkDispatchErrorReporter(registration.DispatchOptions),
            registration.Codecs
        );
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Publish,
            "play",
            "SharedEvent",
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            "events",
            null,
            null
        );
        var backendFactory = new ZLinkDotNetBackendAdapterFactory();
        await using var context = backendFactory.CreateRuntimeContext();
        await using var publisher = context.CreatePublisherSocket();
        await using var subscriber = context.CreateSubscriberSocket();
        var endpoint = GetInprocEndpoint();
        publisher.Bind(endpoint);
        subscriber.Connect(endpoint);
        subscriber.SetSubscription(string.Empty);
        using var topicMessage = new TopicMessage();

        var timeout = Stopwatch.StartNew();
        var received = false;
        while (timeout.Elapsed < TimeSpan.FromSeconds(2))
        {
            var parts = ZLinkEnvelopeCodec.EncodeParts(
                header,
                new TestPublishedEvent("delivered"),
                typeof(TestPublishedEvent),
                null
            );
            try
            {
                TryPublishParts(publisher, "events", parts);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }

            if (subscriber.Subscribe(topicMessage, RecvFlags.DontWait))
            {
                received = true;
                break;
            }

            await Task.Delay(10);
        }

        Assert.True(received, "The publish test message was not received.");
        await pipeline.DispatchAsync("play", topicMessage, header, CancellationToken.None);

        Assert.Equal("delivered", probe.Value);
        Assert.Equal(ZLinkHandlerDispatchKind.ClassicFanout, probe.FilterDispatchKind);
        Assert.Null(probe.FilterMeshName);
        Assert.Empty(observer.Events);
        Assert.Empty(dropReasons);
        await runner.StopAsync();
    }

    [Fact]
    public async Task DispatchErrorReporter_DeliversMessageFlowErrorSnapshot()
    {
        using var observer = new CapturingMessageFlowObserver();
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var services = new ServiceCollection().BuildServiceProvider();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None
        );
        var reporter = new ZLinkDispatchErrorReporter(options);
        var error = new ZLinkDispatchFailure(
            ZLinkDispatchErrorSurface.Channel,
            ZLinkDispatchMessageKind.Request,
            ZLinkDispatchErrorReason.HandlerMissing,
            ZLinkDispatchErrorAction.ReplyError,
            "MissingReq",
            "api",
            CorrelationId: "corr-1"
        );

        reporter.Report(error);

        var observed = await observer.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("failed", observed.Outcome);
        Assert.Equal("channel", observed.Surface);
        Assert.Equal("request", observed.MessageKind);
        Assert.Equal("no_handler", observed.Reason);
        Assert.Equal("reply_error", observed.Action);
        Assert.Equal("MissingReq", observed.PacketName);
        Assert.Equal("api", observed.ChannelName);
        Assert.Equal("corr-1", observed.CorrelationId);
        await runner.StopAsync();
    }

    [Fact]
    public async Task ReplyPathMissing_ReportsFailCallerMessageFlowError()
    {
        using var observer = new CapturingMessageFlowObserver();
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var services = new ServiceCollection().BuildServiceProvider();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None
        );
        var reporter = new ZLinkDispatchErrorReporter(options);
        var scope = new ZLinkDispatchFlowScope(
            ZLinkDispatchErrorSurface.SpotActor,
            reporter.Flow.CaptureEnabled,
            ZLinkDispatchMessageKind.ActorRequest,
            "MissingReply",
            actorId: "actor-1"
        );

        scope.ReplyPathMissing(
            reporter,
            new InvalidOperationException("The handler returned no reply.")
        );

        var observed = await observer.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("failed", observed.Outcome);
        Assert.Equal("reply_path_missing", observed.Reason);
        Assert.Equal("fail_caller", observed.Action);
        Assert.Equal("MissingReply", observed.PacketName);
        Assert.Equal("actor-1", observed.ActorId);
        await runner.StopAsync();
    }

    [Fact]
    public async Task SpotActorSendMissingHandler_LogsOneDispatchError()
    {
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var services = new ServiceCollection().BuildServiceProvider();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None
        );
        var logger = new CapturingLogger<ZLinkSpotActorPacketDispatcher>();
        var dispatcher = new ZLinkSpotActorPacketDispatcher(
            static () => new ZLinkSpotActorHandlerRegistry(ZLinkSpotActorHandlerSurface.UserSpot),
            static () => throw new InvalidOperationException("Handler invoker should not be used."),
            new ZLinkDispatchErrorReporter(options, logger)
        );
        var actor = new TestActor("actor-1");
        var runtimeState = new ZLinkActorRuntimeState(actor.ActorId);
        runtimeState.BindActorInstance(actor);
        using var body = Message.From("payload");
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            "missing-actor-send",
            ZlinkStreamMetadata.Empty
        );

        await dispatcher.DispatchAsync(
            actor,
            runtimeState,
            header,
            body,
            CancellationToken.None,
            null
        );

        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Contains(
            logger.Messages,
            message =>
                message.StartsWith("zlink flow: ", StringComparison.Ordinal)
                && message.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                && message.Contains("surface=actor", StringComparison.Ordinal)
                && message.Contains("kind=send", StringComparison.Ordinal)
                && message.Contains("packet=missing-actor-send", StringComparison.Ordinal)
                && message.Contains("actor=actor-1", StringComparison.Ordinal)
                && message.Contains("outcome=failed", StringComparison.Ordinal)
                && message.Contains("reason=no_handler", StringComparison.Ordinal)
        );
        Assert.Single(
            logger.Messages.Where(message =>
                message.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
            )
        );
        Assert.DoesNotContain(
            logger.Messages,
            message => message.Contains("reason=stale_target", StringComparison.Ordinal)
        );
        await runner.StopAsync();
    }

    [Fact]
    public async Task SpotActorSendMalformedPayload_ReportsPayloadDecodeFailureBeforeHandlerInvocation()
    {
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var probe = new TestActorSendProbe();
        using var services = new ServiceCollection().AddSingleton(probe).BuildServiceProvider();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None
        );
        var logger = new CapturingLogger<ZLinkSpotActorPacketDispatcher>();
        var registry = new ZLinkSpotActorHandlerRegistry(
            ZLinkSpotActorHandlerSurface.UserSpot,
            typeof(TestActorSpot)
        );
        registry.AddPacket(typeof(TestActorSendHandler), typeof(TestActor), "malformed-actor-send");
        registry.Bind();
        await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(services);
        var invoker = new ZLinkSpotHandlerInvoker(
            handlerInstances,
            new TestActorSpot(),
            new ZLinkCodecRegistryBuilder(),
            null
        );
        var dispatcher = new ZLinkSpotActorPacketDispatcher(
            () => registry,
            () => invoker,
            new ZLinkDispatchErrorReporter(options, logger)
        );
        var actor = new TestActor("actor-1");
        var runtimeState = new ZLinkActorRuntimeState(actor.ActorId);
        runtimeState.BindActorInstance(actor);
        using var body = Message.From("{");
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            "malformed-actor-send",
            ZlinkStreamMetadata.Empty
        );

        await dispatcher.DispatchAsync(
            actor,
            runtimeState,
            header,
            body,
            CancellationToken.None,
            null
        );

        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Contains(
            logger.Messages,
            message =>
                message.StartsWith("zlink flow: ", StringComparison.Ordinal)
                && message.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                && message.Contains("surface=actor", StringComparison.Ordinal)
                && message.Contains("kind=send", StringComparison.Ordinal)
                && message.Contains("packet=malformed-actor-send", StringComparison.Ordinal)
                && message.Contains("actor=actor-1", StringComparison.Ordinal)
                && message.Contains("outcome=failed", StringComparison.Ordinal)
                && message.Contains("reason=decode_error", StringComparison.Ordinal)
        );
        Assert.Equal(0, probe.InvocationCount);
        await runner.StopAsync();
    }

    private static bool TryPublishParts(
        IPublisherSocket publisher,
        string topic,
        IReadOnlyList<Message> parts
    )
    {
        if (parts.Count == 0)
            throw new ArgumentException("At least one message part is required.", nameof(parts));
        var submit = publisher.TryPublish(topic).Message(parts[0]);
        for (var index = 1; index < parts.Count; index++)
            submit = submit.Message(parts[index]);
        return submit.Submit();
    }

    private static async Task<Received> ReceiveAsync(IRouterSocket router, TimeSpan timeout)
    {
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < timeout)
        {
            var received = Received.Create();
            if (router.Recv(received, RecvFlags.DontWait))
                return received;
            received.Dispose();

            await Task.Yield();
        }

        throw new TimeoutException("Timed out waiting for router request.");
    }

    private const string TestFlowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";

    private static async Task<SpotSubscriptionObservation> ObserveUnknownSpotSubscriptionAsync()
    {
        using var observer = new CapturingMessageFlowObserver();
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        var services = new ServiceCollection().BuildServiceProvider();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None
        );
        var reporter = new ZLinkDispatchErrorReporter(options);
        var logger = new CapturingLogger<ZLinkSpotSubscriptionRegistry>();
        var registry = new ZLinkSpotSubscriptionRegistry();
        var nativeSpot = new CapturingSpot();
        registry.Add("events", "events", typeof(TestSubscriptionHandler));
        await registry.BindAsync(
            new TestSubscriptionSpot(),
            nativeSpot,
            TimeSpan.FromSeconds(1),
            CancellationToken.None,
            ["events"]
        );

        var backendFactory = new ZLinkDotNetBackendAdapterFactory();
        await using var context = backendFactory.CreateRuntimeContext();
        await using var publisher = context.CreatePublisherSocket();
        await using var subscriber = context.CreateSubscriberSocket();
        var endpoint = GetInprocEndpoint();
        publisher.Bind(endpoint);
        subscriber.Connect(endpoint);
        subscriber.SetSubscription("events");
        nativeSpot.SubscribeHandler = storage => subscriber.Subscribe(storage, RecvFlags.DontWait);

        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Publish,
            "play",
            nameof(TestSubscriptionEvent),
            ZLinkEnvelopeCodec.DefaultContentType,
            "subscription-correlation",
            null,
            "events.child",
            null,
            null,
            "source-rid"
        )
        {
            FlowId = TestFlowId,
            FlowOrigin = ZLinkFlowOrigin.Application,
        };
        var dispatchCount = 0;
        try
        {
            for (var attempt = 0; attempt < 100 && !observer.HasTerminal; attempt++)
            {
                var parts = ZLinkEnvelopeCodec.EncodeParts(
                    header,
                    new TestSubscriptionEvent("payload"),
                    typeof(TestSubscriptionEvent),
                    null
                );
                try
                {
                    TryPublishParts(publisher, "events.child", parts);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(parts);
                }

                await Task.Delay(5);
                await registry.DrainAsync(
                    nativeSpot,
                    null,
                    reporter,
                    logger,
                    (_, _, _, _) =>
                    {
                        dispatchCount++;
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                );
            }

            var error = observer.Events.FirstOrDefault();
            var received = observer.Events.Skip(1).FirstOrDefault();
            return new SpotSubscriptionObservation(
                received,
                error,
                dispatchCount,
                logger.Messages.ToArray()
            );
        }
        finally
        {
            await runner.StopAsync();
        }
    }

    private static string GetInprocEndpoint() => $"inproc://unhandled-dispatch-{Guid.NewGuid():N}";

    private sealed class NeverInvokedHandler;

    private sealed record TestRequest(string Value);

    private sealed record TestReply(string Value);

    private sealed record TestPublishedEvent(string Value);

    private sealed record TestSubscriptionEvent(string Value);

    private sealed class TestSubscriptionSpot(
        bool ownsMessage = true,
        TestSubscriptionProbe? probe = null
    ) : IZLinkSpot
    {
        public bool OwnsMessage { get; } = ownsMessage;

        public TestSubscriptionProbe? Probe { get; } = probe;

        public IZLinkSpotContext Context => null!;
    }

    private sealed class TestSubscriptionProbe
    {
        public int OwnerHandled;

        public int NonOwnerSkipped;
    }

    [ZLinkSpotSubscriptionHandler("events", "events")]
    private sealed class TestSubscriptionHandler
        : IZLinkSpotSubscriptionHandler<TestSubscriptionSpot, TestSubscriptionEvent>
    {
        public ValueTask HandleAsync(
            TestSubscriptionSpot spot,
            TestSubscriptionEvent message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = message;
            cancellationToken.ThrowIfCancellationRequested();
            if (!spot.OwnsMessage)
            {
                Interlocked.Increment(ref spot.Probe!.NonOwnerSkipped);
                return ValueTask.CompletedTask;
            }

            if (spot.Probe is not null)
                Interlocked.Increment(ref spot.Probe.OwnerHandled);
            return ValueTask.CompletedTask;
        }
    }

    private sealed record SpotSubscriptionObservation(
        ObservedMessageFlow? Received,
        ObservedMessageFlow? Terminal,
        int DispatchCount,
        IReadOnlyList<string> LogMessages
    );

    private sealed class PublishProbe
    {
        public string? Value { get; set; }

        public ZLinkHandlerDispatchKind? FilterDispatchKind { get; set; }

        public string? FilterMeshName { get; set; }
    }

    private sealed class CapturingFanoutFilter(PublishProbe probe) : IZLinkHandlerFilter
    {
        public async ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            probe.FilterDispatchKind = context.DispatchKind;
            probe.FilterMeshName = context.MeshName;
            await next();
        }
    }

    private sealed class CapturingPublishHandler(PublishProbe probe)
    {
        public ValueTask Handle(TestPublishedEvent message)
        {
            probe.Value = message.Value;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class TestActorSpot;

    private sealed class TestActorSendProbe
    {
        public int InvocationCount;
    }

    private sealed class TestActorSendHandler(TestActorSendProbe probe)
        : IZLinkSpotActorSendHandler<TestActorSpot, TestActor, TestRequest>
    {
        public ValueTask HandleAsync(
            TestActorSpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            TestRequest message,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref probe.InvocationCount);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class CapturingMessageFlowObserver : IDisposable
    {
        private readonly ActivityListener _listener;
        private readonly ConcurrentQueue<ObservedMessageFlow> _events = new();
        private readonly TaskCompletionSource<ObservedMessageFlow> _observed = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public CapturingMessageFlowObserver()
        {
            _listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                    ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = Capture,
            };
            ActivitySource.AddActivityListener(_listener);
        }

        public IReadOnlyCollection<ObservedMessageFlow> Events
        {
            get
            {
                global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
                return _events.ToArray();
            }
        }

        public bool HasTerminal => _observed.Task.IsCompleted;

        public async Task<ObservedMessageFlow> WaitAsync(TimeSpan timeout)
        {
            return await _observed.Task.WaitAsync(timeout);
        }

        public void Dispose() => _listener.Dispose();

        private void Capture(Activity activity)
        {
            string? Tag(string name) =>
                activity.TagObjects.FirstOrDefault(tag => tag.Key == name).Value?.ToString();
            var phase = Tag("phase") ?? activity.Events.FirstOrDefault().Name;
            var messageKind = Normalize(Tag("message_kind") ?? Tag("zlink.kind"));
            if (messageKind == "publish")
                return;
            var flow = new ObservedMessageFlow(
                phase,
                Tag("event_id") == "zlink.dispatch_error" ? "failed" : phase,
                Normalize(Tag("surface") ?? Tag("zlink.surface")),
                messageKind,
                Tag("packet_name") ?? Tag("zlink.packet.name"),
                Tag("channel_name") ?? Tag("zlink.channel.name"),
                Tag("correlation_id"),
                Tag("actor_id") ?? Tag("zlink.actor.id"),
                Normalize(Tag("reason") ?? Tag("zlink.reason")),
                Normalize(Tag("action") ?? Tag("zlink.action"))
            );
            _events.Enqueue(flow);
            if (flow.Phase == "dropped" || flow.Outcome == "failed" && flow.Action != "drop")
                _observed.TrySetResult(flow);
        }

        private static string? Normalize(string? value) =>
            value switch
            {
                "SpotActor" => "actor",
                "SpotSubscription" => "subscription",
                "Channel" => "channel",
                "HandlerMissing" => "no_handler",
                "PayloadDecodeFailed" => "decode_error",
                "ReplyPathMissing" => "reply_path_missing",
                "ReplyError" => "reply_error",
                "FailCaller" => "fail_caller",
                "ActorSend" => "send",
                "ActorRequest" => "request",
                _ => value?.ToLowerInvariant(),
            };
    }

    private sealed record ObservedMessageFlow(
        string? Phase,
        string? Outcome,
        string? Surface,
        string? MessageKind,
        string? PacketName,
        string? ChannelName,
        string? CorrelationId,
        string? ActorId,
        string? Reason,
        string? Action
    );

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return true;
        }

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            Messages.Add(formatter(state, exception));
        }
    }

    private static ServiceProvider CreateDispatchRuntime(out ZLinkFrameworkRuntime runtime)
    {
        var registration = new ZLinkFrameworkRegistration();
        var services = new ServiceCollection();
        services.AddSingleton(registration);
        var provider = services.BuildServiceProvider();
        runtime = new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        return provider;
    }

    private sealed class CapturingSpot : IZLinkBackendSpot
    {
        public ulong LifecycleGeneration => 1;

        public int SubscriptionAttempts { get; private set; }

        public int SubscriptionFailuresRemaining { get; init; }

        public Func<TopicMessage, bool>? SubscribeHandler { get; set; }

        public ZLinkBackendSubscribeMessage? NextSubscriptionMessage { get; set; }

        public int? LastJoinResultCode { get; private set; }

        public RoutingId RoutingId => RoutingId.From("spot");

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }

        public void SetRoutingId(RoutingId routingId) { }

        public void SetSubscription(string channelName, string topic)
        {
            SubscriptionAttempts++;
            if (SubscriptionAttempts <= SubscriptionFailuresRemaining)
                throw new ZlinkConfigException(ZlinkConfigException.ErrorCode.InternalError);
        }

        public ZLinkBackendSubscribeMessage? Subscribe(RecvFlags flags)
        {
            if (NextSubscriptionMessage is { } next)
            {
                NextSubscriptionMessage = null;
                return next;
            }
            if (SubscribeHandler is null)
                return null;
            var topicMessage = new TopicMessage();
            try
            {
                if (!SubscribeHandler(topicMessage))
                    return null;
                var parts = topicMessage
                    .Parts.Select(static part => Message.From(part.AsReadOnlySpan()))
                    .ToArray();
                return new ZLinkBackendSubscribeMessage("events", topicMessage.Topic, parts);
            }
            finally
            {
                topicMessage.Dispose();
            }
        }

        public ZLinkBackendRouteReceived? RecvRoute(RecvFlags flags) => null;

        public void OnDispatchEvent(
            Func<
                ZLinkBackendSpotDispatchInfo,
                (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain)
            > handler
        ) { }

        public bool RequestToChannel(
            string channelName,
            Message message,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        )
        {
            return false;
        }

        public bool RequestToChannel(
            string channelName,
            IReadOnlyList<Message> parts,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        )
        {
            return false;
        }

        public SubmitResult SendToChannel(
            string channelName,
            Message message,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            return SubmitResult.Backpressured;
        }

        public SubmitResult SendToChannel(
            string channelName,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            return SubmitResult.Backpressured;
        }

        public void Publish(
            string channelName,
            string topic,
            Message message,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        ) { }

        public void Publish(
            string channelName,
            string topic,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        ) { }

        public SubmitResult SendToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            Message message,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            return SubmitResult.Backpressured;
        }

        public SubmitResult SendToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            return SubmitResult.Backpressured;
        }

        public bool RequestToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            Message message,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        )
        {
            return false;
        }

        public bool RequestToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            IReadOnlyList<Message> parts,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        )
        {
            return false;
        }

        public ZLinkBackendActorJoinRequest? RecvActorJoin(RecvFlags flags)
        {
            return null;
        }

        public ZLinkBackendSpotActorLifecycleEvent? RecvActorLifecycle(RecvFlags flags)
        {
            return null;
        }

        public void ReplyActorJoin(
            ZLinkBackendActorJoinRequest request,
            int joinResultCode,
            Message reply
        )
        {
            LastJoinResultCode = joinResultCode;
        }

        public void ReplyActorJoin(
            ZLinkBackendActorJoinRequest request,
            int joinResultCode,
            IReadOnlyList<Message> parts
        )
        {
            LastJoinResultCode = joinResultCode;
        }

        public void OnActorLifecycle(
            Action<ZLinkBackendSpotActorLifecycleInfo>? onJoin,
            Action<ZLinkBackendSpotActorLifecycleInfo>? onLeave
        ) { }
    }
}
