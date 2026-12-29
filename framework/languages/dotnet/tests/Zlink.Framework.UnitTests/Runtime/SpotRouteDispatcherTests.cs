using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SpotRouteDispatcherTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TerminalErrorReply_ReleasesApplicationPermitBeforeReply(bool malformedBody)
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        var admission = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        admission.MarkQueued();

        using var services = new ServiceCollection()
            .AddSingleton(new DispatchProbe())
            .BuildServiceProvider();
        await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(services);
        var dispatcher = CreateDispatcher(handlerInstances, new ZLinkDispatchOptionsModel());
        IReadOnlyList<Message> parts;
        if (malformedBody)
        {
            parts = ZLinkEnvelopeCodec.EncodeParts(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "route",
                    nameof(TestRequest),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    "request-correlation",
                    null,
                    null,
                    null,
                    null
                ),
                "not a request object",
                typeof(string),
                null
            );
        }
        else
        {
            parts = Encode(new UnregisteredRequest(), kind: ZLinkMessageKind.Request);
        }

        ulong permitsAtReply = ulong.MaxValue;
        await dispatcher.DispatchAsync(
            new ZLinkBackendRouteReceived(
                parts,
                sourceNodeRid: RoutingId.From("route-source"),
                spotId: "target-spot",
                requestSeq: 1UL,
                reply: _ =>
                {
                    permitsAtReply = queue.GetStatus().PermitsInUse;
                    return SubmitResult.Ok;
                },
                payloadOwner: new ZLinkApplicationJobQueueRecordOwner(null, admission)
            ),
            CancellationToken.None
        );

        Assert.Equal(0UL, permitsAtReply);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().QueuedApplicationJobs);
    }

    [Fact]
    public async Task MalformedSendPayload_IsDropped_WithoutBlockingTheNextMessage()
    {
        var activities = new ConcurrentBag<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activities.Add,
        };
        ActivitySource.AddActivityListener(listener);
        var probe = new DispatchProbe();
        using var services = new ServiceCollection().AddSingleton(probe).BuildServiceProvider();
        await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(services);
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        _ = new ZLinkDiagnosticsRuntimeService(options.Diagnostics);
        var dispatcher = CreateDispatcher(handlerInstances, options);

        var malformed = Encode(new TestMessage("ignored"));
        malformed[1].Dispose();
        malformed = [malformed[0], Message.From("{")];
        var valid = Encode(new TestMessage("next"));

        try
        {
            await dispatcher.DispatchAsync(CreateRoutedReceived(malformed), CancellationToken.None);
            await dispatcher.DispatchAsync(CreateRoutedReceived(valid), CancellationToken.None);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(malformed);
            ZLinkMessageParts.DisposeAll(valid);
        }

        Assert.Equal(["next"], probe.Values);
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var spotTraces = activities
            .Where(activity =>
                activity.OperationName == "zlink.message_flow"
                && Equals(activity.GetTagItem("surface")?.ToString(), "spot")
            )
            .ToArray();
        Assert.NotEmpty(spotTraces);
        Assert.All(
            spotTraces,
            activity => Assert.Equal("target-spot", activity.GetTagItem("spot_id"))
        );
    }

    [Theory]
    [InlineData("", false)]
    [InlineData("unrelated-channel", false)]
    [InlineData("", true)]
    [InlineData("unrelated-channel", true)]
    public async Task SpotIdDispatch_IgnoresEnvelopeChannelName(string channelName, bool request)
    {
        var probe = new DispatchProbe();
        using var services = new ServiceCollection().AddSingleton(probe).BuildServiceProvider();
        await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(services);
        var dispatcher = CreateDispatcher(handlerInstances, new ZLinkDispatchOptionsModel());
        var parts = Encode(
            request ? new TestRequest("delivered") : new TestMessage("delivered"),
            channelName,
            request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command
        );
        ZLinkEnvelopeHeader? replyHeader = null;
        var received = new ZLinkBackendRouteReceived(
            parts,
            sourceNodeRid: RoutingId.From("route-source"),
            spotId: "target-spot",
            requestSeq: request ? 1UL : null,
            reply: request
                ? replyParts =>
                {
                    replyHeader = ZLinkEnvelopeCodec.DecodeHeader(replyParts);
                    return SubmitResult.Ok;
                }
                : null
        );

        await dispatcher.DispatchAsync(received, CancellationToken.None);

        Assert.Equal(["delivered"], probe.Values);
        if (request)
        {
            Assert.NotNull(replyHeader);
            Assert.Equal(ZLinkMessageKind.Response, replyHeader.Kind);
            Assert.Equal("request-correlation", replyHeader.CorrelationId);
        }
    }

    [Fact]
    public async Task SpotRequest_HandlerException_RepliesInternalFailure()
    {
        using var services = new ServiceCollection()
            .AddSingleton(new DispatchProbe())
            .BuildServiceProvider();
        await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(services);
        var dispatcher = CreateDispatcher(handlerInstances, new ZLinkDispatchOptionsModel());
        ZLinkEnvelopeHeader? replyHeader = null;

        await dispatcher.DispatchAsync(
            new ZLinkBackendRouteReceived(
                Encode(new FailingRequest(), kind: ZLinkMessageKind.Request),
                sourceNodeRid: RoutingId.From("route-source"),
                spotId: "target-spot",
                requestSeq: 1UL,
                reply: replyParts =>
                {
                    replyHeader = ZLinkEnvelopeCodec.DecodeHeader(replyParts);
                    return SubmitResult.Ok;
                }
            ),
            CancellationToken.None
        );

        Assert.NotNull(replyHeader);
        Assert.Equal(ZLinkMessageKind.Error, replyHeader.Kind);
        Assert.Equal("internal_failure", replyHeader.ErrorCode);
        Assert.Equal("expected Spot handler failure", replyHeader.ErrorMessage);
        Assert.Equal("request-correlation", replyHeader.CorrelationId);
        Assert.Null(replyHeader.Metadata);
    }

    private static ZLinkSpotRouteDispatcher CreateDispatcher(
        ZLinkScopedHandlerInstanceOwner handlerInstances,
        ZLinkDispatchOptionsModel options
    )
    {
        var spot = new TestSpot();
        var packets = new ZLinkSpotPacketRegistry();
        packets.Add(typeof(TestHandler));
        packets.Add(typeof(TestRequestHandler));
        packets.Add(typeof(FailingRequestHandler));
        packets.Bind(spot);
        var codecs = new ZLinkCodecRegistryBuilder();
        var invoker = new ZLinkSpotHandlerInvoker(handlerInstances, spot, codecs, null);
        return new ZLinkSpotRouteDispatcher(
            "route",
            "target-spot",
            packets,
            () => invoker,
            codecs,
            new ZLinkDispatchErrorReporter(options)
        );
    }

    private static IReadOnlyList<Message> Encode(
        object message,
        string channelName = "route",
        ZLinkMessageKind kind = ZLinkMessageKind.Command
    )
    {
        return ZLinkEnvelopeCodec.EncodeParts(
            new ZLinkEnvelopeHeader(
                kind,
                channelName,
                message.GetType().Name,
                ZLinkEnvelopeCodec.DefaultContentType,
                kind == ZLinkMessageKind.Request ? "request-correlation" : null,
                null,
                null,
                null,
                null
            ),
            message,
            message.GetType(),
            null
        );
    }

    // RouteMesh 10.0.0 delivers per-spot route records to the dispatcher as a
    // framework-owned ZLinkBackendRouteReceived (the pump drains Core claims into
    // this record). The record owns a private copy of the parts; the dispatcher
    // disposes it via `using (received)`, so the caller's originals stay valid.
    private static ZLinkBackendRouteReceived CreateRoutedReceived(IReadOnlyList<Message> parts)
    {
        var owned = parts.Select(static part => Message.From(part.AsReadOnlySpan())).ToArray();
        return new ZLinkBackendRouteReceived(
            owned,
            sourceNodeRid: RoutingId.From("route-source"),
            spotId: "route-target",
            requestSeq: null,
            reply: null
        );
    }

    private sealed record TestMessage(string Value);

    private sealed record TestRequest(string Value);

    private sealed record UnregisteredRequest;

    private sealed class TestRequestHandler(DispatchProbe probe)
        : IZLinkSpotRequestHandler<TestSpot, TestRequest, TestMessage>
    {
        public ValueTask<TestMessage> HandleAsync(
            TestSpot spot,
            IZLinkMessageContext context,
            TestRequest request,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            probe.Values.Add(request.Value);
            return ValueTask.FromResult(new TestMessage(request.Value));
        }
    }

    private sealed record FailingRequest;

    private sealed class FailingRequestHandler
        : IZLinkSpotRequestHandler<TestSpot, FailingRequest, TestMessage>
    {
        public ValueTask<TestMessage> HandleAsync(
            TestSpot spot,
            IZLinkMessageContext context,
            FailingRequest request,
            CancellationToken cancellationToken
        ) => throw new InvalidOperationException("expected Spot handler failure");
    }

    private sealed class DispatchProbe
    {
        public List<string> Values { get; } = [];
    }

    private sealed class TestSpot : IZLinkSpot
    {
        public IZLinkSpotContext Context => throw new NotSupportedException();
    }

    private sealed class TestHandler(DispatchProbe probe)
        : IZLinkSpotPacketHandler<TestSpot, TestMessage>
    {
        public ValueTask HandleAsync(
            TestSpot spot,
            IZLinkMessageContext context,
            TestMessage message,
            CancellationToken cancellationToken
        )
        {
            _ = spot;
            cancellationToken.ThrowIfCancellationRequested();
            probe.Values.Add(message.Value);
            return ValueTask.CompletedTask;
        }
    }
}
