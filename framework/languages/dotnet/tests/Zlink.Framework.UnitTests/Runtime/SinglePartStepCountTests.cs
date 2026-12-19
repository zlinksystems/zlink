// SPDX-License-Identifier: Elastic-2.0

using System.Buffers.Binary;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Codecs;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using ProtoChannelHeader = global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader;
using ProtoChannelKind = global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SinglePartStepCountTests(ITestOutputHelper output)
{
    private const int PayloadTextLength = 1000;

    [Fact]
    public async Task ClientServer_send_and_request_use_one_core_part_per_direction()
    {
        var payload = new LargeJsonPayload(new string('a', PayloadTextLength));
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var rawRouter = context.CreateRouterSocket();
        rawRouter.Options.Handover = true;
        rawRouter.SetRoutingId(RoutingId.From("step-server"));
        rawRouter.Bind("tcp://127.0.0.1:0");
        var routerEndpoint = rawRouter.Options.LastEndpoint;

        await using var client = CreateClient(routerEndpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            using var hello = await ReceiveRouterRecordAsync(rawRouter, isHello: true);
            Assert.Single(hello.Parts);
            ReplyAdmission(hello, routerEndpoint);
            var transport = clientRuntime.GetClientServerClientRuntime("work");
            await WaitUntilReadyAsync(transport);

            var routeClient = client.GetRequiredService<IZLinkRouteClient>();
            await routeClient.SendToChannel("work", payload).Async();

            using var sendReceived = await ReceiveRouterRecordAsync(rawRouter, isHello: false);
            AssertChannelRecord(sendReceived.Parts, ZLinkMessageKind.Command);

            var replyTask = routeClient
                .RequestToChannel("work", payload)
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<LargeJsonPayload>()
                .AsTask();

            using var reqReceived = await ReceiveRouterRecordAsync(rawRouter, isHello: false);
            var reqHeader = AssertChannelRecord(reqReceived.Parts, ZLinkMessageKind.Request);

            var respHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Response,
                "work",
                string.Empty,
                ZLinkEnvelopeCodec.DefaultContentType,
                reqHeader.CorrelationId,
                null,
                null,
                null,
                null
            );
            var respParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                respHeader,
                payload,
                typeof(LargeJsonPayload),
                null
            );
            try
            {
                Assert.Single(respParts);
                reqReceived.Reply().Message(respParts[0]).Submit();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(respParts);
            }

            var reply = await replyTask;
            Assert.Equal(PayloadTextLength, reply.Data.Length);
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
        }

        await using var server = CreateServer(0);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        try
        {
            var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
            var serverEndpoint = (
                await serverState
                    .ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "work")]
                    .ClientServerServer!.ReadAsync()
            ).AdvertisedEndpoint;
            using var rawDealer = context.CreateDealerSocket();
            rawDealer.SetRoutingId(RoutingId.From("step-client"));
            rawDealer.Connect(serverEndpoint);
            using var dealerPoller = Systems.Zlink.Zlink.CreatePoller();
            dealerPoller.Add(rawDealer, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);

            using var helloMsg = ZLinkClientServerControlProtocol.EncodeHello(
                new ZLinkClientServerControlProtocol.Hello("work", "plaintext", 1024 * 1024)
            );
            var admitted = await SendRequestWithPollerAsync(
                rawDealer,
                dealerPoller,
                helloMsg,
                TimeSpan.FromSeconds(5)
            );
            try
            {
                Assert.Single(admitted);
                Assert.True(
                    ZLinkClientServerControlProtocol.TryDecodeRecord(admitted, out var admitWire)
                );
                Assert.NotNull(admitWire.Admit);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(admitted);
            }

            var reqHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "work",
                nameof(LargeJsonPayload),
                ZLinkEnvelopeCodec.DefaultContentType,
                "step-corr-1",
                null,
                null,
                null,
                null
            );
            var reqParts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                reqHeader,
                payload,
                typeof(LargeJsonPayload),
                null
            );
            IReadOnlyList<Message> replyReceived;
            try
            {
                Assert.Single(reqParts);
                replyReceived = await SendRequestWithPollerAsync(
                    rawDealer,
                    dealerPoller,
                    reqParts[0],
                    TimeSpan.FromSeconds(5)
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(reqParts);
            }
            try
            {
                AssertChannelRecordAndPayload(replyReceived, "step-corr-1", PayloadTextLength);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(replyReceived);
            }
        }
        finally
        {
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ClientServer_serialization_counts_and_uses_span_decode()
    {
        var serializer = new CountingSpanSerializer();
        var probe = new SendProbe();
        await using var server = CreateServer(0, serializer, probe);
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        try
        {
            var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
            var endpoint = (
                await serverState
                    .ClientServerServerBundles[ZLinkChannelName.FromBoundary("work", "work")]
                    .ClientServerServer!.ReadAsync()
            ).AdvertisedEndpoint;
            await using var client = CreateClient(endpoint, serializer);
            var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
            await clientRuntime.StartAsync(CancellationToken.None);
            try
            {
                var transport = clientRuntime.GetClientServerClientRuntime("work");
                await WaitUntilReadyAsync(transport);

                var routeClient = client.GetRequiredService<IZLinkRouteClient>();
                var body = new LargeJsonPayload(new string('b', PayloadTextLength));

                serializer.Reset();
                await routeClient.SendToChannel("work", body).Async();
                await probe.Received.Task.WaitAsync(TimeSpan.FromSeconds(5));
                output.WriteLine(
                    $"send: serialize={serializer.SerializeCalls} spanDeserialize={serializer.SpanDeserializeCalls} ownedDeserialize={serializer.OwnedDeserializeCalls}"
                );
                Assert.Equal(1, serializer.SerializeCalls);
                Assert.Equal(1, serializer.SpanDeserializeCalls);
                Assert.Equal(0, serializer.OwnedDeserializeCalls);

                serializer.Reset();
                var reply = await routeClient
                    .RequestToChannel("work", body)
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<LargeJsonPayload>();
                Assert.Equal(PayloadTextLength, reply.Data.Length);
                output.WriteLine(
                    $"request: serialize={serializer.SerializeCalls} spanDeserialize={serializer.SpanDeserializeCalls} ownedDeserialize={serializer.OwnedDeserializeCalls}"
                );
                Assert.Equal(2, serializer.SerializeCalls);
                Assert.Equal(2, serializer.SpanDeserializeCalls);
                Assert.Equal(0, serializer.OwnedDeserializeCalls);
            }
            finally
            {
                await clientRuntime.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void Default_json_channel_record_reads_zero_copy_and_reuses_scratch_buffer()
    {
        var body = new LargeJsonPayload(new string('j', PayloadTextLength));
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            "work",
            string.Empty,
            ZLinkEnvelopeCodec.DefaultContentType,
            "corr-json",
            null,
            null,
            null,
            null
        )
        {
            Encoding = new ZLinkEnvelopeCodec.PreparedEncoding(typeof(LargeJsonPayload), null),
        };
        var initial = ZLinkEnvelopeCodec.EncodeChannelRecord(
            header,
            body,
            typeof(LargeJsonPayload),
            null
        );
        try
        {
            var record = Assert.Single(initial);
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(initial);
            Assert.True(view.GetSpan(1).Overlaps(record.AsReadOnlySpan()));
            var decoded = (LargeJsonPayload?)
                ZLinkEnvelopeCodec.DecodeBody(
                    view,
                    typeof(LargeJsonPayload),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    null
                );
            Assert.Equal(body.Data, decoded!.Data);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(initial);
        }

        using var encodedHeader = ZLinkEnvelopeCodec.EncodeHeader(header);
        var headerOnlyBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    using var head = ZLinkEnvelopeCodec.EncodeHeader(header);
                },
                512,
                warmup: 64
            ) / 512;
        var fullRecordBytes =
            PerCallAllocation.MinWindow(
                () =>
                {
                    var parts = ZLinkEnvelopeCodec.EncodeChannelRecord(
                        header,
                        body,
                        typeof(LargeJsonPayload),
                        null
                    );
                    ZLinkMessageParts.DisposeAll(parts);
                },
                512,
                warmup: 64
            ) / 512;
        var payloadOverheadBytes = fullRecordBytes - headerOnlyBytes;
        output.WriteLine(
            $"default json 1KB: full={fullRecordBytes} B/call header={headerOnlyBytes} B/call payload+record={payloadOverheadBytes} B/call"
        );
        // After warm-up the scratch writer is reused with 0 writer/pool allocations.
        // The overhead covers only the single Message wrapper + single-element array.
        Assert.True(
            payloadOverheadBytes <= 160,
            $"Default JSON payload encoding allocated {payloadOverheadBytes} B/call above header (full={fullRecordBytes}, header={headerOnlyBytes})."
        );
    }

#if DEBUG
    [Fact]
    public async Task RouteMesh_response_writes_once_without_intermediate_message()
    {
        var body = new LargeJsonPayload(new string('r', PayloadTextLength));
        using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "step-mesh");
        var submittedParts = 0;
        var packedWrites = 0;
        var submitCount = 0;
        var packedWriteAlloc = 0L;
        var submitAlloc = 0L;
        var packedWriteAtSubmit = 0;
        node.NativeTerminalReplySubmitOverride = (submit, _) =>
        {
            submittedParts++;
            submitCount++;
            packedWriteAtSubmit = packedWrites;
            submitAlloc = GC.GetAllocatedBytesForCurrentThread();
            return SubmitResult.Ok;
        };
        using var router = context.CreateRouterSocket();
        var endpoint = $"inproc://step-mesh-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        using var dealer = context.CreateDealerSocket();
        dealer.Connect(endpoint);
        using var dealerPoller = Systems.Zlink.Zlink.CreatePoller();
        dealerPoller.Add(dealer, PollEventFlags.PollCompletion, 1);

        var services = new ServiceCollection();
        services.AddTransient<RouteEchoHandler>();
        await using var provider = services.BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var spotNode = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "step-mesh",
            RoutingId = RoutingId.From("step-mesh-node"),
        };
        var membership = new ZLinkMeshChannelMembership { ChannelName = "play" };
        membership.RequestHandlers.Add(
            new ZLinkChannelHandlerRegistration(
                typeof(RouteEchoHandler),
                typeof(LargeJsonPayload),
                typeof(LargeJsonPayload),
                nameof(LargeJsonPayload)
            )
        );
        spotNode.ChannelMemberships.Add(membership);
        var runtime = new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        var dispatcher = Assert.IsType<ZLinkMeshNodeRouteDispatcher>(
            ZLinkMeshNodeRouteDispatcher.Create(provider, registration, spotNode, runtime, runner)
        );

        var reqHeader = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Request,
            ChannelName = "play",
            MessageName = nameof(LargeJsonPayload),
            ContentType = ZLinkEnvelopeCodec.DefaultContentType,
            CorrelationId = "mesh-corr",
        };
        var reqBodyBytes = ZLinkFrameworkJsonPayloadCodec.Serialize(body);
        var reqHeaderBytes = Google.Protobuf.MessageExtensions.ToByteArray(reqHeader);

        // Pipeline one native request per iteration so socket I/O stays outside measurement.
        const int total = 64;
        const int warmup = 16;
        var incoming = new Received[total];
        var pendingDealerRequests = new Task<IReadOnlyList<Message>>[total];
        try
        {
            for (var i = 0; i < total; i++)
            {
                using var dummyReq = Message.From([1]);
                pendingDealerRequests[i] = StartRequestWithConnectRetry(
                    dealer,
                    dummyReq,
                    TimeSpan.FromSeconds(10)
                );
                incoming[i] = await ReceiveRouterRecordAsync(router, isHello: false);
            }

            var samples = new List<long>();
            var startThread = Environment.CurrentManagedThreadId;
            var collectionsBefore = PerCallAllocation.CollectionCounts();
            ZLinkApplicationPayloadEnvelopeCodec.EncodingObserver.Value = name =>
            {
                if (name == "packed-write")
                {
                    packedWrites++;
                    packedWriteAlloc = GC.GetAllocatedBytesForCurrentThread();
                }
            };
            try
            {
                for (var i = 0; i < total; i++)
                {
                    packedWrites = 0;
                    submitCount = 0;
                    packedWriteAlloc = 0;
                    submitAlloc = 0;
                    packedWriteAtSubmit = 0;
                    var parts = new[] { Message.From(reqHeaderBytes), Message.From(reqBodyBytes) };
                    var nativeReply = new ZLinkManagedMeshNode.NativeApplicationReply(
                        node,
                        incoming[i].Reply(),
                        (ulong)(i + 1)
                    );
                    collectionsBefore = PerCallAllocation.CollectionCounts();
                    try
                    {
                        var dispatch = dispatcher.DispatchBatchAsync(
                            [
                                new ZLinkBackendRouteReceived(
                                    parts,
                                    RoutingId.From("source"),
                                    null,
                                    (ulong)(i + 1),
                                    null,
                                    "play",
                                    nativeApplicationReply: nativeReply
                                ),
                            ],
                            CancellationToken.None
                        );
                        Assert.True(dispatch.IsCompletedSuccessfully);
                        await dispatch;
                    }
                    finally
                    {
                        ZLinkMessageParts.DisposeAll(parts);
                    }
                    Assert.Equal(startThread, Environment.CurrentManagedThreadId);
                    Assert.Equal(1, packedWrites);
                    Assert.Equal(1, submitCount);
                    Assert.Equal(1, packedWriteAtSubmit);
                    if (
                        i >= warmup
                        && PerCallAllocation.CollectionCountsUnchanged(collectionsBefore)
                    )
                        samples.Add(submitAlloc - packedWriteAlloc);
                }
            }
            finally
            {
                ZLinkApplicationPayloadEnvelopeCodec.EncodingObserver.Value = null;
            }
            await runner.StopAsync();
            Assert.Equal(total, submittedParts);
            Assert.NotEmpty(samples);
            var maxBetweenAlloc = samples.Max();
            var minBetweenAlloc = samples.Min();
            output.WriteLine(
                $"RouteMesh native reply alloc between packed-write and submit: min={minBetweenAlloc} B, max={maxBetweenAlloc} B (valid={samples.Count})"
            );
            // Direct write must encode the payload directly into the already-allocated final
            // ServiceRecord immediately before reply.Message(record) submission: zero bytes
            // allocated between packed-write and NativeTerminalReplySubmitOverride. With an
            // intermediate EncodeMultipart Message (96acbf8b61), head encoding and final record
            // allocation happen after packed-write.
            Assert.Equal(0, maxBetweenAlloc);
        }
        finally
        {
            foreach (var item in incoming)
                item?.Dispose();
            dealer.Dispose();
            foreach (var task in pendingDealerRequests)
            {
                if (task is null)
                    continue;
                try
                {
                    ZLinkMessageParts.DisposeAll(await task);
                }
                catch (ZlinkRequestException error)
                    when (error.Result
                            is ZlinkRequestException.ErrorCode.Terminated
                                or ZlinkRequestException.ErrorCode.InvalidState
                                or ZlinkRequestException.ErrorCode.TimedOut
                    )
                {
                    // Expected when tearing down the pipelined dealer socket.
                }
            }
        }
    }
#endif

    private static ZLinkEnvelopeHeader AssertChannelRecord(
        IReadOnlyList<Message> parts,
        ZLinkMessageKind expectedKind
    )
    {
        Assert.Single(parts);
        var bytes = parts[0].AsReadOnlySpan();
        Assert.Equal((byte)ZLinkRecordKind.Channel, bytes[0]);
        var view = ZLinkEnvelopeCodec.DecodeChannelRecord(parts);
        var header = ZLinkEnvelopeCodec.DecodeHeader(view);
        Assert.Equal(expectedKind, header.Kind);
        Assert.True(view.GetSpan(1).Overlaps(bytes));
        return header;
    }

    private static void AssertChannelRecordAndPayload(
        IReadOnlyList<Message> parts,
        string expectedCorrelation,
        int expectedLength
    )
    {
        Assert.Single(parts);
        var bytes = parts[0].AsReadOnlySpan();
        Assert.Equal((byte)ZLinkRecordKind.Channel, bytes[0]);
        var view = ZLinkEnvelopeCodec.DecodeChannelRecord(parts);
        var header = ZLinkEnvelopeCodec.DecodeHeader(view);
        Assert.Equal(ZLinkMessageKind.Response, header.Kind);
        Assert.Equal(expectedCorrelation, header.CorrelationId);
        Assert.True(view.GetSpan(1).Overlaps(bytes));
        var decoded = ZLinkFrameworkJsonPayloadCodec.Deserialize<LargeJsonPayload>(view.GetSpan(1));
        Assert.Equal(expectedLength, decoded!.Data.Length);
    }

    private static async Task<IReadOnlyList<Message>> SendRequestWithPollerAsync(
        IDealerSocket dealer,
        IPoller poller,
        Message message,
        TimeSpan timeout
    )
    {
        var deadline = DateTime.UtcNow.Add(timeout);
        Task<IReadOnlyList<Message>> replyTask;
        while (true)
        {
            using var attempt = message.Copy();
            try
            {
                replyTask = dealer.Request().Message(attempt).Timeout(timeout).Async().Reply;
                break;
            }
            catch (ZlinkSubmitException error)
                when (error.Result == ZlinkSubmitException.ErrorCode.NotConnected
                    && DateTime.UtcNow < deadline
                )
            {
                await Task.Delay(5);
            }
        }
        var events = new PollEvent[4];
        while (!replyTask.IsCompleted)
        {
            var count = poller.Wait(events, TimeSpan.FromMilliseconds(5));
            for (var i = 0; i < count; i++)
            {
                if ((events[i].Revents & PollEventFlags.PollIn) != 0)
                {
                    using var extra = Received.Create();
                    dealer.Recv(extra, RecvFlags.DontWait);
                }
            }
            if (!replyTask.IsCompleted)
                await Task.Yield();
        }
        return await replyTask;
    }

#if DEBUG
    private static Task<IReadOnlyList<Message>> StartRequestWithConnectRetry(
        IDealerSocket dealer,
        Message message,
        TimeSpan timeout
    )
    {
        var deadline = DateTime.UtcNow.Add(timeout);
        while (true)
        {
            var attempt = message.Copy();
            try
            {
                return dealer.Request().Message(attempt).Timeout(timeout).Async().Reply;
            }
            catch (ZlinkSubmitException error)
                when (error.Result == ZlinkSubmitException.ErrorCode.NotConnected
                    && DateTime.UtcNow < deadline
                )
            {
                attempt.Dispose();
                Thread.Sleep(5);
            }
            catch
            {
                attempt.Dispose();
                throw;
            }
        }
    }
#endif

    private static async Task<Received> ReceiveRouterRecordAsync(IRouterSocket router, bool isHello)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            var storage = Received.Create();
            if (router.Recv(storage, RecvFlags.DontWait))
            {
                if (
                    isHello
                    && ZLinkClientServerControlProtocol.TryDecodeRecord(storage.Parts, out var wire)
                    && wire.Hello is not null
                )
                    return storage;
                if (
                    !isHello
                    && ZLinkClientServerControlProtocol.TryDecodeRecord(storage.Parts, out var ctrl)
                    && ctrl.LivenessProbe is not null
                )
                {
                    using var ack = ZLinkClientServerControlProtocol.EncodeLivenessAck(
                        ctrl.LivenessProbe.ProbeId
                    );
                    storage.Reply().Message(ack).Submit();
                    storage.Dispose();
                    continue;
                }
                return storage;
            }
            storage.Dispose();
            await Task.Delay(5);
        }
        throw new TimeoutException("Timed out waiting for router record.");
    }

    private static void ReplyAdmission(Received hello, string endpoint)
    {
        using var admission = ZLinkClientServerControlProtocol.EncodeAdmission(
            new ZLinkClientServerControlProtocol.Admission(
                "work",
                RoutingId.From("step-server"),
                1,
                1,
                100,
                ZLinkFrameworkRuntimeState.Serving,
                "plaintext",
                1024 * 1024,
                endpoint
            )
        );
        hello.Reply().Message(admission).Submit();
    }

    private static async Task WaitUntilReadyAsync(ZLinkClientServerClientRuntime transport)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (transport.ReadyCount > 0)
                return;
            await Task.Delay(5);
        }
        throw new TimeoutException("ClientServer transport did not become ready.");
    }

    private static ServiceProvider CreateClient(
        string endpoint,
        CountingSpanSerializer? serializer = null
    )
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        var provider = services.BuildServiceProvider();
        if (serializer is not null)
            provider
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Codecs.AddSerializer(
                    "application/x-step-count",
                    serializer,
                    static type => type == typeof(LargeJsonPayload)
                );
        return provider;
    }

    private static ServiceProvider CreateServer(
        int port,
        CountingSpanSerializer? serializer = null,
        SendProbe? probe = null
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton(probe ?? new SendProbe());
        services.AddZLinkFramework(options =>
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(port)
                .AddSendHandler<StepSendHandler, LargeJsonPayload>()
                .AddRequestHandler<StepRequestHandler, LargeJsonPayload, LargeJsonPayload>()
        );
        var provider = services.BuildServiceProvider();
        if (serializer is not null)
            provider
                .GetRequiredService<ZLinkFrameworkRegistration>()
                .Codecs.AddSerializer(
                    "application/x-step-count",
                    serializer,
                    static type => type == typeof(LargeJsonPayload)
                );
        return provider;
    }

    public sealed record LargeJsonPayload(string Data);

    private sealed class SendProbe
    {
        public TaskCompletionSource<bool> Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class StepSendHandler(SendProbe probe) : IZLinkSendHandler<LargeJsonPayload>
    {
        public ValueTask HandleAsync(
            LargeJsonPayload message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Received.TrySetResult(true);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StepRequestHandler(SendProbe probe)
        : IZLinkRequestHandler<LargeJsonPayload, LargeJsonPayload>
    {
        public ValueTask<LargeJsonPayload> HandleAsync(
            LargeJsonPayload request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Received.TrySetResult(true);
            return ValueTask.FromResult(request);
        }
    }

#if DEBUG
    private sealed class RouteEchoHandler : IZLinkRequestHandler<LargeJsonPayload, LargeJsonPayload>
    {
        public ValueTask<LargeJsonPayload> HandleAsync(
            LargeJsonPayload request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(request);
    }
#endif

    private sealed class CountingSpanSerializer
        : IZLinkMessageSerializer,
            IZLinkMessageSpanDeserializer
    {
        private int _serialize;
        private int _spanDeserialize;
        private int _ownedDeserialize;

        public int SerializeCalls => Volatile.Read(ref _serialize);
        public int SpanDeserializeCalls => Volatile.Read(ref _spanDeserialize);
        public int OwnedDeserializeCalls => Volatile.Read(ref _ownedDeserialize);

        public void Reset()
        {
            Interlocked.Exchange(ref _serialize, 0);
            Interlocked.Exchange(ref _spanDeserialize, 0);
            Interlocked.Exchange(ref _ownedDeserialize, 0);
        }

        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            Interlocked.Increment(ref _serialize);
            var payload = (LargeJsonPayload)value;
            return ZLinkEncodedPayload.FromOwned(Encoding.UTF8.GetBytes(payload.Data));
        }

        public object? Deserialize(ZLinkEncodedPayload payload, Type type)
        {
            Interlocked.Increment(ref _ownedDeserialize);
            return new LargeJsonPayload(Encoding.UTF8.GetString(payload.Bytes.Span));
        }

        public object? Deserialize(ReadOnlySpan<byte> payload, Type type)
        {
            Interlocked.Increment(ref _spanDeserialize);
            return new LargeJsonPayload(Encoding.UTF8.GetString(payload));
        }
    }

#if DEBUG
    private sealed class ThrowingRuntimeErrorSink : IZLinkRuntimeFailureReporter
    {
        public void ReportHandlerException(Exception exception)
        {
            throw new InvalidOperationException("Runtime handler failed.", exception);
        }

        public void ReportUnhandledCallbackException(Exception exception)
        {
            throw new InvalidOperationException("Runtime callback failed.", exception);
        }

        public void ReportRuntimeTaskException(string name, Exception exception)
        {
            throw new InvalidOperationException($"Runtime task '{name}' failed.", exception);
        }
    }
#endif
}
