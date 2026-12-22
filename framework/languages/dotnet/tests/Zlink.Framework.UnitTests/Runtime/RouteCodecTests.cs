using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Service;
using Command = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class RouteCodecTests
{
    [Fact]
    public void UnfilteredDispatchAllocatesOnlyItsScopeAndHandler()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var dispatcher = new ZLinkHandlerDispatcher(
            services.GetRequiredService<IServiceScopeFactory>(),
            new ZLinkFrameworkRegistration()
        );
        ZLinkHandlerMethodInvoker invoke = static (_, _, _, _, _, _) => default;
        var descriptor = new ZLinkRouteHandlerDescriptor(
            ZLinkMessageKind.Command,
            "mesh",
            "allocation",
            typeof(AllocationHandler),
            typeof(object),
            null,
            invoke
        );
        var context = new ZLinkRouteMessageContext(
            "mesh",
            null,
            RoutingId.From("source"),
            "allocation",
            "application/json",
            null,
            null
        );
        for (var index = 0; index < 32; index++)
            dispatcher
                .DispatchRouteAsync(
                    descriptor,
                    null,
                    context,
                    ZLinkHandlerDispatchKind.NodeDirectSend,
                    default
                )
                .GetAwaiter()
                .GetResult();

        const int iterations = 128;
        var beforeInstances = AllocationHandler.Created;
        var calls = 0;
        var directBytes = PerCallAllocation.MinWindow(
            () =>
            {
                calls++;
                var scope = services.CreateAsyncScope();
                ZLinkHandlerInvocationEngine
                    .InvokeAsync(
                        new AllocationHandler(),
                        invoke,
                        null,
                        context,
                        CancellationToken.None
                    )
                    .GetAwaiter()
                    .GetResult();
                scope.DisposeAsync().GetAwaiter().GetResult();
            },
            iterations
        );
        var dispatchBytes = PerCallAllocation.MinWindow(
            () =>
            {
                calls++;
                dispatcher
                    .DispatchRouteAsync(
                        descriptor,
                        null,
                        context,
                        ZLinkHandlerDispatchKind.NodeDirectSend,
                        default
                    )
                    .GetAwaiter()
                    .GetResult();
            },
            iterations
        );
        Assert.Equal(calls, AllocationHandler.Created - beforeInstances);
        Assert.True(
            dispatchBytes <= directBytes + iterations * 64L,
            $"Dispatch allocated {dispatchBytes} bytes; owned scope and handler allocated {directBytes} bytes."
        );
    }

    private sealed class AllocationHandler
    {
        internal static int Created;

        public AllocationHandler() => Interlocked.Increment(ref Created);
    }

    [Fact]
    public void MeshMetadataCodec_RoundTrips_The_Last_Value_Snapshot()
    {
        var callMetadata = new ZLinkCallMetadata();
        callMetadata.Set("trace-id", "first");
        callMetadata.Set("trace-id", "last");
        callMetadata.Set("tenant", "sample");

        var encoded = ZLinkServiceWireCodec.EncodeApplicationRecord(
            Command.NodeSend,
            0,
            null,
            callMetadata.Encode(),
            payloadBytes: 0
        );

        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(encoded, out var wire, out _, 0));
        var decoded = ZLinkMeshMetadataCodec.ProjectWireMetadata(wire.NodeSend.Metadata);
        Assert.Equal("last", decoded.Find("trace-id"));
        Assert.Equal("sample", decoded.Find("tenant"));
        Assert.Equal(2, decoded.Values.Count);
    }

    [Fact]
    public void MeshMetadataCodec_Rejects_A_Malformed_Ingress_Frame()
    {
        // A NodeSend with a truncated MetadataEntry key.
        var malformed = Convert.FromHexString("8201070a050a030a026b");

        Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(malformed, out _, out _, 0));
    }

    [Fact]
    public void SocketConfig_Uses_The_Framework_Default_PeerWeight()
    {
        var config = new ZLinkSocketConfig();

        Assert.Equal(ZLinkSocketConfig.DefaultPeerWeight, config.Weight);
    }

    [Fact]
    public async Task ChannelBundleFactory_Applies_MaxMessageSize_To_BindingSocket()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var socket = context.CreateRouterSocket();
        var config = new ZLinkSocketConfig
        {
            MaxMessageSize = 4096,
            SendHighWaterMark = 12,
            ReceiveHighWaterMark = 34,
        };

        ZLinkChannelBundleFactory.ApplySocketConfig(socket.Options, config);

        Assert.Equal(4096, socket.Options.MaxMessageSize);
        Assert.Equal(12UL, socket.Options.SendHighWaterMark);
        Assert.Equal(34UL, socket.Options.ReceiveHighWaterMark);
    }

    [Fact]
    public async Task RouteHandlerInvoker_Uses_Configured_Codec()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.AddSerializer("application/route-test", new RouteProbeSerializer());
        var filterProbe = new RouteFilterProbe();
        var services = new ServiceCollection()
            .AddSingleton<RouteProbeHandler>()
            .AddSingleton(filterProbe)
            .BuildServiceProvider();
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "play",
            "Probe",
            ZLinkEnvelopeCodec.DefaultContentType,
            "route-request-1",
            null,
            null,
            null,
            null
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            header,
            new RouteProbe("hello"),
            typeof(RouteProbe),
            codecs
        );
        var descriptor = new ZLinkRouteHandlerDescriptor(
            ZLinkMessageKind.Request,
            "play",
            "Probe",
            typeof(RouteProbeHandler),
            typeof(RouteProbe),
            typeof(RouteProbeReply),
            ZLinkHandlerMethodInvokerFactory.Create(
                typeof(RouteProbeHandler).GetMethod(nameof(RouteProbeHandler.HandleAsync))!
            )
        );

        var registration = new ZLinkFrameworkRegistration();
        registration.Filters.Add(typeof(RouteProbeFilter));
        var dispatcher = new ZLinkHandlerDispatcher(
            services.GetRequiredService<IServiceScopeFactory>(),
            registration
        );
        var invoker = new ZLinkRouteHandlerInvoker(dispatcher, codecs);

        var reply = await invoker.InvokeRequestAsync(
            descriptor,
            "play",
            RoutingId.From("source-node"),
            ZLinkEnvelopeCodec.DecodeHeader(parts),
            new ZLinkMultipartPayloadView(parts),
            CancellationToken.None
        );

        Assert.Equal("hello", RouteProbeHandler.LastRequest?.Text);
        Assert.Equal("application/route-test", ZLinkEnvelopeCodec.DecodeHeader(parts).ContentType);
        Assert.Equal(new RouteProbeReply("HELLO"), reply.Message);
        Assert.Equal(ZLinkHandlerDispatchKind.NodeDirectRequest, filterProbe.DispatchKind);
        Assert.Equal("play", filterProbe.MeshName);
    }

    [Fact]
    public async Task RouteReplyWriter_Uses_Configured_Codec_Over_BindingSocket()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.AddSerializer("application/route-test", new RouteProbeSerializer());
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var dealer = context.CreateDealerSocket();
        await using var router = context.CreateRouterSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollCompletion, 1);
        var endpoint = $"inproc://route-reply-codec-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        var requestHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "play",
            "Probe",
            ZLinkEnvelopeCodec.DefaultContentType,
            "corr-1",
            null,
            null,
            null,
            null
        );

        using var request = Message.From("request");
        var replyTask = dealer
            .Request()
            .Message(request)
            .Timeout(TimeSpan.FromSeconds(2))
            .Async()
            .Reply;
        using var received = await ReceiveAsync(router, TimeSpan.FromSeconds(2));
        ZLinkChannelReplyWriter.ReplyRequest(
            received,
            ZLinkChannelReplyWriter.CreateReplyHeader(
                ZLinkMessageKind.Response,
                "play",
                requestHeader
            ),
            new RouteProbe("reply"),
            typeof(RouteProbe),
            codecs
        );

        var events = new PollEvent[1];
        Assert.Equal(1, poller.Wait(events, TimeSpan.FromSeconds(2)));
        var parts = await replyTask;
        try
        {
            Assert.Single(parts);
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(parts);
            var header = ZLinkEnvelopeCodec.DecodeHeader(view);
            Assert.Equal("application/route-test", header.ContentType);
            Assert.Equal("ROUTE:reply", Encoding.UTF8.GetString(view.GetSpan(1)));
            Assert.Equal(string.Empty, header.MessageName);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static async Task<Received> ReceiveAsync(IRouterSocket router, TimeSpan timeout)
    {
        var deadlineStarted = Stopwatch.GetTimestamp();
        var received = Received.Create();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < timeout)
        {
            if (router.Recv(received, RecvFlags.DontWait))
                return received;
            await Task.Delay(10);
        }

        received.Dispose();
        throw new TimeoutException("Timed out waiting for route request.");
    }

    [Fact]
    public async Task RouterProbe_AllowsNonInitiatorRidAddressedSendOverInboundIdentity()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var initiator = context.CreateRouterSocket();
        await using var nonInitiator = context.CreateRouterSocket();
        var initiatorRid = RoutingId.From("route-a-initiator");
        var nonInitiatorRid = RoutingId.From("route-z-non-initiator");
        var endpoint = $"inproc://route-inbound-identity-{Guid.NewGuid():N}";

        initiator.SetRoutingId(initiatorRid);
        nonInitiator.SetRoutingId(nonInitiatorRid);
        initiator.Options.Linger = TimeSpan.Zero;
        nonInitiator.Options.Linger = TimeSpan.Zero;
        nonInitiator.Options.Mandatory = true;
        nonInitiator.Bind(endpoint);
        initiator.Options.SetConnectRoutingId(nonInitiatorRid);
        initiator.Options.Probe = true;
        initiator.Connect(endpoint);

        await SendUntilReceivedAsync(
            nonInitiator,
            initiator,
            initiatorRid,
            "reply-from-non-initiator",
            TimeSpan.FromSeconds(3)
        );
    }

    private static async Task SendUntilReceivedAsync(
        IRouterSocket sender,
        IRouterSocket receiver,
        RoutingId targetRid,
        string payload,
        TimeSpan timeout
    )
    {
        var deadlineStarted = Stopwatch.GetTimestamp();
        using var received = Received.Create();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < timeout)
        {
            using (var message = Message.From(payload))
            {
                try
                {
                    await sender
                        .Send(targetRid)
                        .Message(message)
                        .Async(CancellationToken.None)
                        .Admitted;
                }
                catch (ZlinkException) { }
            }

            if (receiver.Recv(received, RecvFlags.DontWait))
            {
                Assert.Equal(payload, received.SinglePartOrThrow().GetString());
                return;
            }

            await Task.Delay(10);
        }

        throw new TimeoutException("Timed out waiting for inbound identity routed send.");
    }

    private sealed record RouteProbe(string Text);

    private sealed record RouteProbeReply(string Text);

    private sealed class RouteProbeHandler : IZLinkRouteRequestHandler<RouteProbe, RouteProbeReply>
    {
        public static RouteProbe? LastRequest { get; private set; }

        public ValueTask<RouteProbeReply> HandleAsync(
            RouteProbe request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = context;
            _ = cancellationToken;
            LastRequest = request;
            return ValueTask.FromResult(new RouteProbeReply(request.Text.ToUpperInvariant()));
        }
    }

    private sealed class RouteFilterProbe
    {
        public ZLinkHandlerDispatchKind? DispatchKind { get; set; }

        public string? MeshName { get; set; }
    }

    private sealed class RouteProbeFilter(RouteFilterProbe probe) : IZLinkHandlerFilter
    {
        public async ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            probe.DispatchKind = context.DispatchKind;
            probe.MeshName = context.MeshName;
            await next();
        }
    }

    private sealed class RouteProbeSerializer : IZLinkMessageSerializer
    {
        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            var text = value switch
            {
                RouteProbe probe => probe.Text,
                RouteProbeReply reply => reply.Text,
                _ => throw new NotSupportedException(type.FullName),
            };
            return ZLinkEncodedPayload.From(Encoding.UTF8.GetBytes("ROUTE:" + text));
        }

        public object? Deserialize(ZLinkEncodedPayload payload, Type type)
        {
            var text = Encoding.UTF8.GetString(payload.Bytes.Span);
            var value = text.StartsWith("ROUTE:", StringComparison.Ordinal)
                ? text["ROUTE:".Length..]
                : text;
            if (type == typeof(RouteProbe))
                return new RouteProbe(value);
            if (type == typeof(RouteProbeReply))
                return new RouteProbeReply(value);
            throw new NotSupportedException(type.FullName);
        }
    }
}
