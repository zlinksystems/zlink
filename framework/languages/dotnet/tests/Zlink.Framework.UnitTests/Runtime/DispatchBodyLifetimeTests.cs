using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests.Runtime;

// A handler body never borrows received storage, whether the parts arrived inside one
// frame or as separate messages. Dispatch closes a Message body after the handler and
// reply finish. Other bodies stay readable after dispatch.
public sealed class DispatchBodyLifetimeTests
{
    private const string Packet = "BodyPacket";
    private static readonly byte[] Json = ZLinkEnvelopeCodec.EncodeJsonBytes(new Probe("body"));

    public static TheoryData<string, bool, bool, Type> Bodies()
    {
        var data = new TheoryData<string, bool, bool, Type>();
        foreach (var (surface, request, framed) in Paths())
        foreach (
            var type in new[]
            {
                typeof(Message),
                typeof(ZLinkMessage),
                typeof(ReadOnlyMemory<byte>),
                typeof(Probe),
            }
        )
            data.Add(surface, request, framed, type);
        return data;
    }

    public static TheoryData<string, bool, bool> FailurePaths()
    {
        var data = new TheoryData<string, bool, bool>();
        foreach (var (surface, request, framed) in Paths())
            data.Add(surface, request, framed);
        return data;
    }

    private static IEnumerable<(string Surface, bool Request, bool Framed)> Paths() =>
        from surface in new[] { "channel", "node", "spot" }
        from request in new[] { false, true }
        from framed in new[] { false, true }
        select (surface, request, framed);

    [Theory]
    [MemberData(nameof(Bodies))]
    public async Task Body_is_readable_until_the_reply_and_owned_by_dispatch(
        string surface,
        bool request,
        bool framed,
        Type bodyType
    )
    {
        var capture = new Capture();
        var (storage, replies) = await DispatchAsync(surface, request, framed, bodyType, capture);

        Assert.Equal(Json, capture.ReadAfterAwait);
        Assert.Equal(request ? [ZLinkMessageKind.Response] : [], replies);
        if (request)
            Assert.Equal(Json, capture.ReadAtReply);
        Assert.All(storage, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
        if (capture.Body is Message raw)
        {
            // Received storage and the handler body are distinct messages, so each has one owner.
            Assert.DoesNotContain(storage, part => ReferenceEquals(part, raw));
            Assert.True(MessageTestAssertions.IsDisposed(raw));
        }
        else
            Assert.Equal(Json, Read(capture.Body!));
    }

    [Theory]
    [MemberData(nameof(FailurePaths))]
    public async Task Message_body_is_closed_after_a_handler_failure(
        string surface,
        bool request,
        bool framed
    )
    {
        var capture = new Capture { Fail = true };
        var (storage, replies) = await DispatchAsync(
            surface,
            request,
            framed,
            typeof(Message),
            capture
        );

        Assert.Equal(Json, capture.ReadAfterAwait);
        Assert.Equal(request ? [ZLinkMessageKind.Error] : [], replies);
        Assert.All(storage, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
        Assert.True(MessageTestAssertions.IsDisposed(Assert.IsType<Message>(capture.Body)));
    }

    [Fact]
    public void Message_reply_carried_as_parts_belongs_to_the_requester()
    {
        var parts = Encode(ZLinkMessageKind.Response);
        using var body = ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<Message>(
            parts,
            "empty",
            "failed",
            null
        );
        Assert.All(parts, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
        Assert.Equal(Json, body.ToArray());
    }

    private static async Task<(
        IReadOnlyList<Message> Storage,
        List<ZLinkMessageKind> Replies
    )> DispatchAsync(string surface, bool request, bool framed, Type bodyType, Capture capture)
    {
        var parts = Encode(request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command);
        IReadOnlyList<Message> storage = parts;
        ZLinkMultipartPayloadView? view = null;
        if (framed)
        {
            var frame = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(parts);
            ZLinkMessageParts.DisposeAll(parts);
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out var decoded)
            );
            storage = [frame];
            view = decoded;
        }

        var replies = new List<ZLinkMessageKind>();
        var received = new ZLinkBackendRouteReceived(
            storage,
            RoutingId.From("source-node"),
            surface == "spot" ? "target-spot" : null,
            request ? 41UL : null,
            request
                ? reply =>
                {
                    capture.ReadAtReply = Read(capture.Body!);
                    replies.Add(ZLinkEnvelopeCodec.DecodeHeader(reply).Kind);
                    return SubmitResult.Ok;
                }
                : null,
            surface == "channel" ? "play" : null,
            applicationPayloadView: view
        );

        var handlerType = (
            surface == "spot"
                ? request
                    ? typeof(SpotRequestHandler<>)
                    : typeof(SpotSendHandler<>)
                : typeof(NodeHandler<>)
        ).MakeGenericType(bodyType);
        await using var services = new ServiceCollection()
            .AddSingleton(capture)
            .AddTransient(handlerType)
            .BuildServiceProvider();
        if (surface == "spot")
            await DispatchSpotAsync(services, handlerType, received);
        else
            await DispatchNodeAsync(services, handlerType, bodyType, request, received);
        return (storage, replies);
    }

    private static async Task DispatchSpotAsync(
        IServiceProvider services,
        Type handlerType,
        ZLinkBackendRouteReceived received
    )
    {
        await using var instances = new ZLinkScopedHandlerInstanceOwner(services);
        var spot = new Spot();
        var packets = new ZLinkSpotPacketRegistry();
        packets.Add(handlerType, Packet);
        packets.Bind(spot);
        var codecs = new ZLinkCodecRegistryBuilder();
        var invoker = new ZLinkSpotHandlerInvoker(instances, spot, codecs, null);
        await new ZLinkSpotRouteDispatcher(
            "play",
            "target-spot",
            packets,
            () => invoker,
            codecs,
            new ZLinkDispatchErrorReporter(new ZLinkDispatchOptionsModel())
        ).DispatchAsync(received, CancellationToken.None);
    }

    private static async Task DispatchNodeAsync(
        IServiceProvider services,
        Type handlerType,
        Type bodyType,
        bool request,
        ZLinkBackendRouteReceived received
    )
    {
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.FreezeScannedHandlerCatalog();
        var node = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh",
            RoutingId = RoutingId.From("mesh-node"),
        };
        var replyType = request ? bodyType : null;
        if (received.ChannelName is { } channel)
        {
            var membership = new ZLinkMeshChannelMembership { ChannelName = channel };
            (request ? membership.RequestHandlers : membership.SendHandlers).Add(
                new ZLinkChannelHandlerRegistration(handlerType, bodyType, replyType, Packet)
            );
            node.ChannelMemberships.Add(membership);
        }
        else
            (request ? node.RouteRequestHandlers : node.RouteSendHandlers).Add(
                new ZLinkRouteHandlerRegistration(handlerType, bodyType, replyType, Packet)
            );

        var runtime = new ZLinkFrameworkRuntime(
            services,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var runner = new ZLinkRuntimeTaskRunner(new ThrowingErrorSink(), CancellationToken.None);
        await Assert
            .IsType<ZLinkMeshNodeRouteDispatcher>(
                ZLinkMeshNodeRouteDispatcher.Create(services, registration, node, runtime, runner)
            )
            .DispatchBatchAsync([received], CancellationToken.None);
        await runner.StopAsync();
    }

    private static IReadOnlyList<Message> Encode(ZLinkMessageKind kind) =>
        ZLinkEnvelopeCodec.EncodeParts(
            new ZLinkEnvelopeHeader(
                kind,
                "play",
                Packet,
                ZLinkEnvelopeCodec.DefaultContentType,
                kind == ZLinkMessageKind.Command ? null : "correlation",
                null,
                null,
                null,
                null
            ),
            new Probe("body"),
            typeof(Probe),
            null
        );

    private static byte[] Read(object body) =>
        body switch
        {
            Message message => message.ToArray(),
            ZLinkMessage message => message.Decode<byte[]>(),
            ReadOnlyMemory<byte> memory => memory.ToArray(),
            _ => ZLinkEnvelopeCodec.EncodeJsonBytes((Probe)body),
        };

    private sealed record Probe(string Value);

    private sealed class Capture
    {
        public bool Fail { get; init; }
        public object? Body { get; private set; }
        public byte[]? ReadAfterAwait { get; private set; }
        public byte[]? ReadAtReply { get; set; }

        public async ValueTask<T> HandleAsync<T>(T body)
        {
            Body = body;
            await Task.Yield();
            ReadAfterAwait = Read(body!);
            return Fail ? throw new InvalidOperationException("expected handler failure") : body;
        }
    }

    private sealed class NodeHandler<T>(Capture capture)
        : IZLinkSendHandler<T>,
            IZLinkRequestHandler<T, T>,
            IZLinkRouteSendHandler<T>,
            IZLinkRouteRequestHandler<T, T>
    {
        async ValueTask IZLinkSendHandler<T>.HandleAsync(
            T message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => await capture.HandleAsync(message);

        ValueTask<T> IZLinkRequestHandler<T, T>.HandleAsync(
            T request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => capture.HandleAsync(request);

        async ValueTask IZLinkRouteSendHandler<T>.HandleAsync(
            T message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => await capture.HandleAsync(message);

        ValueTask<T> IZLinkRouteRequestHandler<T, T>.HandleAsync(
            T request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => capture.HandleAsync(request);
    }

    private sealed class SpotSendHandler<T>(Capture capture) : IZLinkSpotPacketHandler<Spot, T>
    {
        public async ValueTask HandleAsync(
            Spot spot,
            IZLinkMessageContext context,
            T message,
            CancellationToken cancellationToken
        ) => await capture.HandleAsync(message);
    }

    private sealed class SpotRequestHandler<T>(Capture capture)
        : IZLinkSpotRequestHandler<Spot, T, T>
    {
        public ValueTask<T> HandleAsync(
            Spot spot,
            IZLinkMessageContext context,
            T request,
            CancellationToken cancellationToken
        ) => capture.HandleAsync(request);
    }

    private sealed class Spot : IZLinkSpot
    {
        public IZLinkSpotContext Context => throw new NotSupportedException();
    }

    private sealed class ThrowingErrorSink : IZLinkRuntimeFailureReporter
    {
        public void ReportHandlerException(Exception exception) =>
            throw new InvalidOperationException("Runtime handler failed.", exception);

        public void ReportUnhandledCallbackException(Exception exception) =>
            throw new InvalidOperationException("Runtime callback failed.", exception);

        public void ReportRuntimeTaskException(string operation, Exception exception) =>
            throw new InvalidOperationException(operation, exception);
    }
}
