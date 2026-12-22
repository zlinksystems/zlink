using System.Collections.Concurrent;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using ProtoChannelHeader = global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader;
using ProtoChannelKind = global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind;
using ProtoMetadataEntry = global::Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public async Task MalformedReplyRouteMatchesSharedFourLanguageContract()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        const string relative = "framework/test/fixtures/malformed-envelope-reply-route.tsv";
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, relative)))
            directory = directory.Parent;
        Assert.NotNull(directory);
        int count = 0;
        foreach (var row in File.ReadLines(Path.Combine(directory!.FullName, relative)))
        {
            if (row.Length == 0 || row.StartsWith('#'))
                continue;
            var fields = row.Split('\t');
            bool request = bool.Parse(fields[1]);
            var header = CreateMalformedHeader(fields[0]);
            var logger = new MeshFlowLoggerFactory();
            await using var services = new ServiceCollection()
                .AddSingleton<ILoggerFactory>(logger)
                .AddTransient<MeshChannelRequestHandler>()
                .BuildServiceProvider();
            var registration = new ZLinkFrameworkRegistration();
            registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            var spotNode = new ZLinkSpotNodeRegistration
            {
                SpotNodeName = "mesh",
                RoutingId = RoutingId.From("mesh-node"),
            };
            var membership = new ZLinkMeshChannelMembership { ChannelName = "play" };
            membership.RequestHandlers.Add(
                new ZLinkChannelHandlerRegistration(
                    typeof(MeshChannelRequestHandler),
                    typeof(MeshRequest),
                    typeof(MeshReply),
                    "String"
                )
            );
            spotNode.ChannelMemberships.Add(membership);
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
            var runner = new ZLinkRuntimeTaskRunner(
                new ThrowingRuntimeErrorSink(),
                CancellationToken.None
            );
            var dispatcher = Assert.IsType<ZLinkMeshNodeRouteDispatcher>(
                ZLinkMeshNodeRouteDispatcher.Create(
                    services,
                    registration,
                    spotNode,
                    runtime,
                    runner
                )
            );
            int replies = 0;
            ZLinkEnvelopeHeader? replyHeader = null;
            var parts = new[]
            {
                Message.From(header.ToByteArray()),
                Message.From(System.Text.Encoding.UTF8.GetBytes("request")),
            };
            Func<IReadOnlyList<Message>, SubmitResult>? reply = request
                ? replyParts =>
                {
                    replies++;
                    replyHeader = ZLinkEnvelopeCodec.DecodeHeader(replyParts, false);
                    return SubmitResult.Ok;
                }
                : null;
            await dispatcher.DispatchBatchAsync(
                [
                    new ZLinkBackendRouteReceived(
                        parts,
                        RoutingId.From("source-node"),
                        null,
                        request ? 41UL : null,
                        reply,
                        "play"
                    ),
                ],
                CancellationToken.None
            );
            await runner.StopAsync();
            Assert.True(replies == (fields[3] == "reply_error" ? 1 : 0), fields[0]);
            if (replyHeader is not null)
            {
                Assert.Equal(ZLinkMessageKind.Error, replyHeader.Kind);
                Assert.Equal("protocol_error", replyHeader.ErrorCode);
                Assert.Equal(
                    header.HasCorrelationId ? header.CorrelationId : null,
                    replyHeader.CorrelationId
                );
            }
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
            var errors = logger
                .Messages.Where(line =>
                    line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                )
                .ToArray();
            Assert.Single(errors);
            Assert.True(
                errors[0].Contains("reason=invalid_frame", StringComparison.Ordinal),
                $"{fields[0]}: {errors[0]}"
            );
            Assert.True(
                errors[0].Contains("action=" + fields[3], StringComparison.Ordinal),
                $"{fields[0]}: {errors[0]}"
            );
            count++;
        }
        Assert.Equal(22, count);
    }

    private static ProtoChannelHeader CreateMalformedHeader(string id)
    {
        var header = new ProtoChannelHeader
        {
            Kind = ProtoChannelKind.Request,
            ChannelName = "play",
            MessageName = "String",
            ContentType = "application/json",
        };

        switch (id)
        {
            case "metadata":
                header.CorrelationId = "reply-correlation";
                AddDuplicateMetadata(header);
                break;
            case "content-type":
                header.ContentType = string.Empty;
                header.CorrelationId = "reply-correlation";
                break;
            case "marker":
            case "kind-type":
            case "kind-value":
            case "kind-boolean":
            case "kind-fraction":
            case "kind-overflow":
            case "marker-fraction":
                header.Kind = (ProtoChannelKind)99;
                header.CorrelationId = "reply-correlation";
                break;
            case "syntax":
            case "trailing-json":
                return new ProtoChannelHeader();
            case "correlation-65":
                header.CorrelationId = new string('a', 65);
                AddDuplicateMetadata(header);
                break;
            case "correlation-nonascii":
                header.CorrelationId = "é";
                AddDuplicateMetadata(header);
                break;
            case "correlation-64":
                header.CorrelationId = new string('a', 64);
                AddDuplicateMetadata(header);
                break;
            case "correlation-space":
                header.CorrelationId = " ";
                AddDuplicateMetadata(header);
                break;
            case "correlation-control":
                header.CorrelationId = "\u007f";
                AddDuplicateMetadata(header);
                break;
            case "correlation-empty":
                header.CorrelationId = string.Empty;
                AddDuplicateMetadata(header);
                break;
            case "correlation-null":
            case "correlation-number":
                AddDuplicateMetadata(header);
                break;
            case "send-metadata":
                header.Kind = ProtoChannelKind.Command;
                AddDuplicateMetadata(header);
                break;
            case "send-header-request":
            case "send-marker":
                header.Kind = (ProtoChannelKind)99;
                header.CorrelationId = "reply-correlation";
                break;
            default:
                throw new InvalidOperationException($"Unknown malformed-header case '{id}'.");
        }

        return header;
    }

    private static void AddDuplicateMetadata(ProtoChannelHeader header)
    {
        header.Metadata.Add(new ProtoMetadataEntry { Key = "bad", Value = "first" });
        header.Metadata.Add(new ProtoMetadataEntry { Key = "bad", Value = "second" });
    }

    [Theory]
    [MemberData(nameof(MeshTurnCases))]
    public async Task MeshNode_Starts_Next_Record_Before_Prior_Terminal(
        bool firstIsRequest,
        bool secondIsRequest,
        bool separateBatches,
        bool nodeDirect
    )
    {
        var capture = new MeshChannelTurnCapture();
        using var admissionQueue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 2, 1, 2)
        );
        capture.Admissions["first"] = await admissionQueue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        capture.Admissions["second"] = await admissionQueue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        foreach (var admission in capture.Admissions.Values)
            admission.MarkQueued();
        await using var services = new ServiceCollection()
            .AddSingleton(capture)
            .AddScoped<MeshTurnScope>()
            .AddTransient<MeshChannelTurnHandler>()
            .BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.FreezeScannedHandlerCatalog();
        var spotNode = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh",
            RoutingId = RoutingId.From("mesh-node"),
        };
        spotNode.RouteSendHandlers.Add(
            new ZLinkRouteHandlerRegistration(
                typeof(MeshChannelTurnHandler),
                typeof(MeshTurnMessage),
                null,
                "TurnSend"
            )
        );
        spotNode.RouteRequestHandlers.Add(
            new ZLinkRouteHandlerRegistration(
                typeof(MeshChannelTurnHandler),
                typeof(MeshTurnMessage),
                typeof(MeshReply),
                "TurnRequest"
            )
        );
        foreach (var name in new[] { "play" })
        {
            var membership = new ZLinkMeshChannelMembership { ChannelName = name };
            membership.SendHandlers.Add(
                new ZLinkChannelHandlerRegistration(
                    typeof(MeshChannelTurnHandler),
                    typeof(MeshTurnMessage),
                    null,
                    "TurnSend"
                )
            );
            membership.RequestHandlers.Add(
                new ZLinkChannelHandlerRegistration(
                    typeof(MeshChannelTurnHandler),
                    typeof(MeshTurnMessage),
                    typeof(MeshReply),
                    "TurnRequest"
                )
            );
            spotNode.ChannelMemberships.Add(membership);
        }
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
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        var dispatcher = Assert.IsType<ZLinkMeshNodeRouteDispatcher>(
            ZLinkMeshNodeRouteDispatcher.Create(services, registration, spotNode, runtime, runner)
        );
        var batch = new[]
        {
            Record("play", "first", firstIsRequest),
            Record("play", "second", secondIsRequest),
        };
        Task? shutdown = null;
        Task dispatch;
        if (separateBatches)
        {
            var first = runner.Run(
                "mesh-first-claim",
                _ => dispatcher.DispatchBatchAsync([batch[0]], CancellationToken.None)
            );
            await capture.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            dispatch = Task.WhenAll(
                first,
                runner.Run(
                    "mesh-next-claim",
                    _ => dispatcher.DispatchBatchAsync(batch[1..], CancellationToken.None)
                )
            );
        }
        else
            dispatch = runner.Run(
                "mesh-claim",
                _ => dispatcher.DispatchBatchAsync(batch, CancellationToken.None)
            );
        try
        {
            await capture.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await capture.SecondCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (secondIsRequest)
                await capture.SecondReplied.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(new[] { "first", "second" }, capture.Starts.ToArray());
            Assert.Equal(new[] { "second" }, capture.Completions.ToArray());
            Assert.DoesNotContain("first", capture.DisposedScopes);
            Assert.DoesNotContain("first", capture.ReleasedPayloads);
            Assert.False(capture.FirstReplied.Task.IsCompleted);
            Assert.False(dispatch.IsCompleted);
            Assert.Equal(0UL, admissionQueue.GetStatus().PermitsInUse);
            if (!nodeDirect)
            {
                shutdown = runner.StopAsync().AsTask();
                Assert.False(shutdown.IsCompleted);
            }
        }
        finally
        {
            capture.Release.TrySetResult();
            await dispatch.WaitAsync(TimeSpan.FromSeconds(5));
            if (shutdown is not null)
                await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
            await runner.StopAsync();
        }
        Assert.Equal(0UL, admissionQueue.GetStatus().PermitsInUse);
        Assert.Equal(new[] { "second", "first" }, capture.Completions.ToArray());
        Assert.Equal(new[] { "first", "second" }, capture.DisposedScopes.Order().ToArray());
        Assert.Equal(new[] { "first", "second" }, capture.ReleasedPayloads.Order().ToArray());
        Assert.Equal(firstIsRequest, capture.FirstReplied.Task.IsCompletedSuccessfully);

        ZLinkBackendRouteReceived Record(string channel, string value, bool request)
        {
            var header = new ZLinkEnvelopeHeader(
                request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                nodeDirect ? "mesh" : channel,
                request ? "TurnRequest" : "TurnSend",
                ZLinkEnvelopeCodec.DefaultContentType,
                request ? value : null,
                null,
                null,
                null,
                null
            );
            return new ZLinkBackendRouteReceived(
                ZLinkEnvelopeCodec.EncodeParts(
                    header,
                    new MeshTurnMessage(value),
                    typeof(MeshTurnMessage),
                    null
                ),
                sourceNodeRid: RoutingId.From("source-node"),
                spotId: null,
                requestSeq: request ? 41 : null,
                reply: request
                    ? parts =>
                    {
                        Assert.Equal(
                            ZLinkMessageKind.Response,
                            ZLinkEnvelopeCodec.DecodeHeader(parts).Kind
                        );
                        if (value == "second")
                            capture.SecondReplied.TrySetResult();
                        else
                            capture.FirstReplied.TrySetResult();
                        return SubmitResult.Ok;
                    }
                    : null,
                channelName: nodeDirect ? null : channel,
                payloadOwner: new ZLinkApplicationJobQueueRecordOwner(
                    new MeshTurnPayload(capture, value),
                    capture.Admissions[value]
                )
            );
        }
    }

    public static IEnumerable<object[]> MeshTurnCases()
    {
        foreach (var firstRequest in new[] { false, true })
        foreach (var secondRequest in new[] { false, true })
        foreach (var separateBatches in new[] { false, true })
        foreach (var nodeDirect in new[] { false, true })
            yield return [firstRequest, secondRequest, separateBatches, nodeDirect];
    }

    private sealed record MeshTurnMessage(string Value);

    private sealed class MeshChannelTurnCapture
    {
        internal Dictionary<string, ZLinkApplicationJobQueueLease> Admissions { get; } = new();
        internal ConcurrentQueue<string> Starts { get; } = new();
        internal ConcurrentQueue<string> Completions { get; } = new();
        internal ConcurrentQueue<string> DisposedScopes { get; } = new();
        internal ConcurrentQueue<string> ReleasedPayloads { get; } = new();
        internal TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource SecondCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource SecondReplied { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource FirstReplied { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class MeshTurnScope(MeshChannelTurnCapture capture) : IDisposable
    {
        internal string Value { get; set; } = "unset";
        internal bool Disposed { get; private set; }

        public void Dispose()
        {
            Assert.False(Disposed);
            Disposed = true;
            capture.DisposedScopes.Enqueue(Value);
        }
    }

    private sealed class MeshTurnPayload(MeshChannelTurnCapture capture, string value) : IDisposable
    {
        public void Dispose() => capture.ReleasedPayloads.Enqueue(value);
    }

    private sealed class MeshChannelTurnHandler(MeshChannelTurnCapture capture, MeshTurnScope scope)
        : IZLinkSendHandler<MeshTurnMessage>,
            IZLinkRequestHandler<MeshTurnMessage, MeshReply>,
            IZLinkRouteSendHandler<MeshTurnMessage>,
            IZLinkRouteRequestHandler<MeshTurnMessage, MeshReply>
    {
        ValueTask IZLinkSendHandler<MeshTurnMessage>.HandleAsync(
            MeshTurnMessage message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => HandleTurnAsync(message, cancellationToken);

        async ValueTask<MeshReply> IZLinkRequestHandler<MeshTurnMessage, MeshReply>.HandleAsync(
            MeshTurnMessage message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            await HandleTurnAsync(message, cancellationToken);
            return new MeshReply(message.Value);
        }

        ValueTask IZLinkRouteSendHandler<MeshTurnMessage>.HandleAsync(
            MeshTurnMessage message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => HandleTurnAsync(message, cancellationToken);

        async ValueTask<MeshReply> IZLinkRouteRequestHandler<
            MeshTurnMessage,
            MeshReply
        >.HandleAsync(
            MeshTurnMessage message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            await HandleTurnAsync(message, cancellationToken);
            return new MeshReply(message.Value);
        }

        private async ValueTask HandleTurnAsync(
            MeshTurnMessage message,
            CancellationToken cancellationToken
        )
        {
            Assert.True(capture.Admissions[message.Value].IsReleased);
            scope.Value = message.Value;
            capture.Starts.Enqueue(message.Value);
            Assert.False(scope.Disposed);
            if (message.Value == "first")
            {
                capture.Started.TrySetResult();
                await capture.Release.Task;
            }
            Assert.False(scope.Disposed);
            Assert.DoesNotContain(message.Value, capture.ReleasedPayloads);
            capture.Completions.Enqueue(message.Value);
            if (message.Value == "second")
                capture.SecondCompleted.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task MeshNode_Rid_Decodes_The_Retained_Body_View_Directly(bool request, bool raw)
    {
        var capture = new RetainedBodyCapture();
        await using var services = new ServiceCollection()
            .AddSingleton(capture)
            .AddTransient<RetainedBodyRouteSendHandler>()
            .AddTransient<RetainedBodyRouteRequestHandler>()
            .AddTransient<RetainedBodyRawRequestHandler>()
            .BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.FreezeScannedHandlerCatalog();
        var spotNode = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh",
            RoutingId = RoutingId.From("mesh-node"),
        };
        spotNode.RouteSendHandlers.Add(
            new ZLinkRouteHandlerRegistration(
                typeof(RetainedBodyRouteSendHandler),
                typeof(RetainedBody),
                null,
                "RetainedBody"
            )
        );
        spotNode.RouteRequestHandlers.Add(
            new ZLinkRouteHandlerRegistration(
                raw
                    ? typeof(RetainedBodyRawRequestHandler)
                    : typeof(RetainedBodyRouteRequestHandler),
                raw ? typeof(Message) : typeof(RetainedBody),
                raw ? typeof(Message) : typeof(MeshReply),
                "RetainedBody"
            )
        );
        registration.Codecs.AddSerializer(
            "application/x-retained-body",
            new RetainedBodySerializer(capture)
        );
        var handlers = new ZLinkHandlerRegistry([]);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            null!,
            registration,
            handlers,
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var taskRunner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        var dispatcher = Assert.IsType<ZLinkMeshNodeRouteDispatcher>(
            ZLinkMeshNodeRouteDispatcher.Create(
                services,
                registration,
                spotNode,
                runtime,
                taskRunner
            )
        );
        var header = new ZLinkEnvelopeHeader(
            request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
            "mesh",
            "RetainedBody",
            "application/x-retained-body",
            request ? "retained-request" : null,
            null,
            null,
            null,
            null
        );
        using var headerPart = ZLinkEnvelopeCodec.EncodeHeader(header);
        using var bodyPart = Message.From(new byte[] { 1, 2, 3, 4 });
        var owner = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([
            headerPart,
            bodyPart,
        ]);
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(owner, out var view)
        );
        capture.Owner = owner;

        dispatcher.Dispatch(
            new ZLinkBackendRouteReceived(
                [],
                sourceNodeRid: RoutingId.From("source-node"),
                spotId: null,
                requestSeq: request ? 41UL : null,
                reply: request
                    ? parts =>
                    {
                        if (raw)
                        {
                            Assert.Equal(bodyPart.ToArray(), parts[1].ToArray());
                            capture.Result.TrySetResult(true);
                        }
                        return SubmitResult.Ok;
                    }
                    : null,
                payloadOwner: owner,
                applicationPayloadView: view
            )
        );

        Assert.True(await capture.Result.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        await taskRunner.StopAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNode_Rid_Request_Malformed_Payload_Replies_Protocol_Error(bool view)
    {
        var capture = new MeshRouteContextCapture();

        var (reply, logs) = await DispatchNodeRouteRequestAsync(
            typeof(MeshRouteRequestHandler),
            typeof(MeshRequest),
            typeof(MeshReply),
            "{",
            view,
            services => services.AddSingleton(capture)
        );

        Assert.Equal(ZLinkMessageKind.Error, reply.Kind);
        Assert.Equal("protocol_error", reply.ErrorCode);
        Assert.StartsWith("PayloadDecodeFailed: ", reply.ErrorMessage, StringComparison.Ordinal);
        Assert.Equal(MeshCorrelationId, reply.CorrelationId);
        Assert.Equal("framework", reply.Metadata!["zlink.origin"]);
        Assert.Null(capture.MeshName);
        var error = Assert.Single(
            logs,
            line => line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
        );
        Assert.Contains("reason=decode_error", error, StringComparison.Ordinal);
        Assert.Contains("action=reply_error", error, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNode_Rid_Request_Decodes_With_The_Registered_Codec(bool view)
    {
        var capture = new MeshRouteContextCapture();

        var (reply, _) = await DispatchNodeRouteRequestAsync(
            typeof(MeshRouteRequestHandler),
            typeof(MeshRequest),
            typeof(MeshReply),
            "MESH:hello",
            view,
            services => services.AddSingleton(capture),
            registration =>
                registration.Codecs.AddSerializer(
                    "application/x-mesh-test",
                    new MeshRequestSerializer()
                ),
            contentType: "application/x-mesh-test"
        );

        Assert.Equal("hello", capture.Value);
        Assert.Equal(ZLinkMessageKind.Response, reply.Kind);
    }

    [Fact]
    public async Task MeshNode_Rid_Request_Filter_Rejection_Is_Framework_Marked()
    {
        var capture = new MeshRouteContextCapture();

        var (reply, _) = await DispatchNodeRouteRequestAsync(
            typeof(MeshRouteRequestHandler),
            typeof(MeshRequest),
            typeof(MeshReply),
            "{\"value\":\"route\"}",
            view: false,
            services => services.AddSingleton(capture),
            registration => registration.Filters.Add(typeof(RejectingMeshFilter))
        );

        Assert.Equal("rejected", reply.ErrorCode);
        Assert.Equal("framework", reply.Metadata!["zlink.origin"]);
        Assert.Null(capture.MeshName);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNode_Rid_View_Request_Releases_The_Decoded_Message_After_The_Terminal(
        bool fail
    )
    {
        var probe = new DecodedMessageProbe { Fail = fail };

        var (reply, _) = await DispatchNodeRouteRequestAsync(
            typeof(DecodedMessageRequestHandler),
            typeof(Message),
            typeof(Message),
            "raw-body",
            view: true,
            services => services.AddSingleton(probe)
        );

        Assert.Equal(fail ? ZLinkMessageKind.Error : ZLinkMessageKind.Response, reply.Kind);
        Assert.Equal("raw-body", probe.Seen);
        // A released message reads as empty.
        Assert.True(probe.Request!.IsEmpty);
    }

    private static async Task<(
        ZLinkEnvelopeHeader Reply,
        IReadOnlyCollection<string> Logs
    )> DispatchNodeRouteRequestAsync(
        Type handlerType,
        Type messageType,
        Type replyType,
        string body,
        bool view,
        Action<IServiceCollection> configureServices,
        Action<ZLinkFrameworkRegistration>? configure = null,
        string contentType = "application/json"
    )
    {
        var loggerFactory = new MeshFlowLoggerFactory();
        var collection = new ServiceCollection()
            .AddSingleton<ILoggerFactory>(loggerFactory)
            .AddTransient(handlerType);
        configureServices(collection);
        await using var services = collection.BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.FreezeScannedHandlerCatalog();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        configure?.Invoke(registration);
        var spotNode = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh",
            RoutingId = RoutingId.From("mesh-node"),
        };
        spotNode.RouteRequestHandlers.Add(
            new ZLinkRouteHandlerRegistration(handlerType, messageType, replyType, "ExactRequest")
        );
        var taskRunner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        var dispatcher = Assert.IsType<ZLinkMeshNodeRouteDispatcher>(
            ZLinkMeshNodeRouteDispatcher.Create(
                services,
                registration,
                spotNode,
                new ZLinkFrameworkRuntime(
                    services,
                    null!,
                    registration,
                    new ZLinkHandlerRegistry([]),
                    new ZLinkHandlerDispatcher(
                        services.GetRequiredService<IServiceScopeFactory>(),
                        registration
                    )
                ),
                taskRunner
            )
        );
        var headerPart = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "mesh",
                "ExactRequest",
                contentType,
                MeshCorrelationId,
                null,
                null,
                null,
                null
            )
        );
        var parts = new[] { headerPart, Message.From(body) };
        Message? owner = null;
        ZLinkMultipartPayloadView? payloadView = null;
        if (view)
        {
            owner = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(parts);
            ZLinkMessageParts.DisposeAll(parts);
            parts = [];
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(owner, out var decoded)
            );
            payloadView = decoded;
        }
        ZLinkEnvelopeHeader? reply = null;
        dispatcher.Dispatch(
            new ZLinkBackendRouteReceived(
                parts,
                sourceNodeRid: RoutingId.From("source-node"),
                spotId: null,
                requestSeq: 41,
                reply: replyParts =>
                {
                    Assert.Null(reply);
                    reply = ZLinkEnvelopeCodec.DecodeHeader(replyParts);
                    return SubmitResult.Ok;
                },
                payloadOwner: owner,
                applicationPayloadView: payloadView
            )
        );
        await taskRunner.StopAsync();
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        Assert.NotNull(reply);
        return (reply, loggerFactory.Messages);
    }

    [Fact]
    public async Task MeshNode_Channel_Request_Emits_Receiver_Phases_With_Wire_Identity()
    {
        var membership = new ZLinkMeshChannelMembership { ChannelName = "play" };
        membership.RequestHandlers.Add(
            new ZLinkChannelHandlerRegistration(
                typeof(MeshChannelRequestHandler),
                typeof(MeshRequest),
                typeof(MeshReply),
                "ExactRequest"
            )
        );

        var result = await DispatchMeshRequestAsync(
            membership,
            routeHandler: null,
            channelName: "play",
            expectedSurface: ZLinkDispatchErrorSurface.Channel
        );

        Assert.Equal("CHANNEL", result);
    }

    [Fact]
    public async Task MeshNode_Channel_Request_Dispatches_Scanned_Handler_Group()
    {
        var membership = new ZLinkMeshChannelMembership { ChannelName = "play" };
        membership.HandlerGroups.Add("mesh-node-auto-test");

        var result = await DispatchMeshRequestAsync(
            membership,
            routeHandler: null,
            channelName: "play",
            expectedSurface: ZLinkDispatchErrorSurface.Channel,
            packetName: nameof(MeshAutoRequest)
        );

        Assert.Equal("AUTO", result);
    }

    [Fact]
    public async Task MeshNode_Channel_Request_Context_Includes_Source_Node_Rid()
    {
        var membership = new ZLinkMeshChannelMembership { ChannelName = "play" };
        membership.RequestHandlers.Add(
            new ZLinkChannelHandlerRegistration(
                typeof(MeshChannelRequestHandler),
                typeof(MeshRequest),
                typeof(MeshReply),
                "ExactRequest"
            )
        );

        var result = await DispatchMeshRequestAsync(
            membership,
            routeHandler: null,
            channelName: "play",
            expectedSurface: ZLinkDispatchErrorSurface.Channel,
            expectedChannelSourceNodeRid: RoutingId.From("source-node")
        );

        Assert.Equal("CHANNEL", result);
    }

    [Fact]
    public async Task MeshNode_Rid_Request_Emits_Received_Then_Replied_With_Wire_Identity()
    {
        var routeHandler = new ZLinkRouteHandlerRegistration(
            typeof(MeshRouteRequestHandler),
            typeof(MeshRequest),
            typeof(MeshReply),
            "ExactRequest"
        );

        var result = await DispatchMeshRequestAsync(
            membership: null,
            routeHandler,
            channelName: null,
            expectedSurface: ZLinkDispatchErrorSurface.RouteMeshChannel
        );

        Assert.Equal("ROUTE", result);
    }

    [Fact]
    public async Task MeshNode_Rid_Request_Context_Uses_Registered_Mesh_Name()
    {
        var routeHandler = new ZLinkRouteHandlerRegistration(
            typeof(MeshRouteRequestHandler),
            typeof(MeshRequest),
            typeof(MeshReply),
            "ExactRequest"
        );

        var result = await DispatchMeshRequestAsync(
            membership: null,
            routeHandler,
            channelName: null,
            expectedSurface: ZLinkDispatchErrorSurface.RouteMeshChannel,
            expectedRouteMeshName: "mesh"
        );

        Assert.Equal("ROUTE", result);
    }

    [Fact]
    public async Task MeshNode_Channel_Request_Handler_Failure_Logs_Wire_Flow_And_Correlation()
    {
        var membership = new ZLinkMeshChannelMembership { ChannelName = "play" };
        membership.RequestHandlers.Add(
            new ZLinkChannelHandlerRegistration(
                typeof(FailingMeshChannelRequestHandler),
                typeof(MeshRequest),
                typeof(MeshReply),
                "FailingExactRequest"
            )
        );

        var result = await DispatchMeshRequestAsync(
            membership,
            routeHandler: null,
            channelName: "play",
            expectedSurface: ZLinkDispatchErrorSurface.Channel,
            packetName: "FailingExactRequest",
            expectHandlerError: true
        );

        Assert.Equal("internal_failure", result);
    }

    [Fact]
    public async Task MeshNode_Rid_Request_Handler_Failure_Replies_Internal_Failure()
    {
        var result = await DispatchMeshRequestAsync(
            membership: null,
            new ZLinkRouteHandlerRegistration(
                typeof(FailingMeshRouteRequestHandler),
                typeof(MeshRequest),
                typeof(MeshReply),
                "FailingExactRequest"
            ),
            channelName: null,
            expectedSurface: ZLinkDispatchErrorSurface.RouteMeshChannel,
            packetName: "FailingExactRequest",
            expectHandlerError: true
        );

        Assert.Equal("internal_failure", result);
    }

    //  Spec 06 §13.1 splits the two refusals: `Rejected` is an application
    //  policy decision, while new admission closed by host shutdown is
    //  `ShuttingDown`. The drain seal is the second, and a select-one caller
    //  relies on that classification to choose another eligible member.
    [Fact]
    public async Task MeshNode_Channel_Request_Reports_ShuttingDown_After_Drain_Admission_Is_Sealed()
    {
        var membership = new ZLinkMeshChannelMembership { ChannelName = "play" };
        membership.RequestHandlers.Add(
            new ZLinkChannelHandlerRegistration(
                typeof(MeshChannelRequestHandler),
                typeof(MeshRequest),
                typeof(MeshReply),
                "ExactRequest"
            )
        );

        var result = await DispatchMeshRequestAsync(
            membership,
            routeHandler: null,
            channelName: "play",
            expectedSurface: ZLinkDispatchErrorSurface.Channel,
            sealAdmission: true
        );

        Assert.Equal("shutting_down", result);
    }

    private static async Task<string> DispatchMeshRequestAsync(
        ZLinkMeshChannelMembership? membership,
        ZLinkRouteHandlerRegistration? routeHandler,
        string? channelName,
        ZLinkDispatchErrorSurface expectedSurface,
        string packetName = "ExactRequest",
        bool expectHandlerError = false,
        bool sealAdmission = false,
        string? expectedRouteMeshName = null,
        RoutingId? expectedChannelSourceNodeRid = null
    )
    {
        var loggerFactory = new MeshFlowLoggerFactory();
        var routeContextCapture = new MeshRouteContextCapture();
        await using var services = new ServiceCollection()
            .AddSingleton<ILoggerFactory>(loggerFactory)
            .AddSingleton(routeContextCapture)
            .AddTransient<MeshChannelRequestHandler>()
            .AddTransient<MeshAutoRequestHandler>()
            .AddTransient<FailingMeshChannelRequestHandler>()
            .AddTransient<MeshRouteRequestHandler>()
            .AddTransient<FailingMeshRouteRequestHandler>()
            .BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.HandlerAssemblies.Add(typeof(MeshAutoRequestHandler).Assembly);
        registration.FreezeScannedHandlerCatalog();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var spotNode = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh",
            RoutingId = RoutingId.From("mesh-node"),
        };
        if (membership is not null)
            spotNode.ChannelMemberships.Add(membership);
        if (routeHandler is not null)
            spotNode.RouteRequestHandlers.Add(routeHandler);

        var handlerRegistry = new ZLinkHandlerRegistry([]);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            null!,
            registration,
            handlerRegistry,
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var taskRunner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        var dispatcher = Assert.IsType<ZLinkMeshNodeRouteDispatcher>(
            ZLinkMeshNodeRouteDispatcher.Create(
                services,
                registration,
                spotNode,
                runtime,
                taskRunner
            )
        );
        if (sealAdmission)
            runtime.SealApplicationAdmissionsForDrain(CancellationToken.None);

        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            channelName ?? "mesh",
            packetName,
            ZLinkEnvelopeCodec.DefaultContentType,
            MeshCorrelationId,
            null,
            null,
            null,
            null
        )
        {
            FlowId = MeshFlowId,
            FlowOrigin = ZLinkFlowOrigin.Application,
        };
        var request =
            packetName == nameof(MeshAutoRequest)
                ? (object)new MeshAutoRequest("auto")
                : new MeshRequest(channelName is null ? "route" : "channel");
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, request, request.GetType(), null);
        var reply = new TaskCompletionSource<string>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        dispatcher.Dispatch(
            new ZLinkBackendRouteReceived(
                parts,
                sourceNodeRid: RoutingId.From("source-node"),
                spotId: null,
                requestSeq: 41,
                reply: replyParts =>
                {
                    var replyHeader = ZLinkEnvelopeCodec.DecodeHeader(replyParts);
                    if (replyHeader.Kind == ZLinkMessageKind.Error)
                        reply.TrySetResult(replyHeader.ErrorCode ?? nameof(ZLinkMessageKind.Error));
                    else
                    {
                        var decoded = ZLinkEnvelopeCodec.DecodeBody(replyParts, typeof(MeshReply));
                        reply.TrySetResult(Assert.IsType<MeshReply>(decoded).Value);
                    }
                    return SubmitResult.Ok;
                },
                channelName
            )
        );

        var result = await reply.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await taskRunner.StopAsync();
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();

        var matching = loggerFactory
            .Messages.Where(line =>
                line.Contains(
                    $"surface={ZLinkTraceFormat.SurfaceKey(expectedSurface)}",
                    StringComparison.Ordinal
                )
            )
            .ToArray();
        // Spec 26 §2.1/§2.2 requires queue admission and typed handler entry
        // in addition to receive and terminal reply for Channel requests.
        if (channelName is not null)
        {
            Assert.Contains("phase=received", matching[0], StringComparison.Ordinal);
            Assert.Contains("phase=admitted", matching[1], StringComparison.Ordinal);
            if (sealAdmission)
            {
                // This fixture seals runtime operation admission after the Channel
                // queue has accepted the record. No typed handler starts.
                Assert.Equal(2, matching.Length);
                return result;
            }
            Assert.Equal(expectHandlerError ? 5 : 4, matching.Length);
            Assert.Contains("phase=dispatched", matching[2], StringComparison.Ordinal);
            if (expectHandlerError)
            {
                Assert.Contains(
                    "event=zlink.dispatch_error",
                    matching[3],
                    StringComparison.Ordinal
                );
                Assert.DoesNotContain("phase=", matching[3], StringComparison.Ordinal);
            }
            Assert.Contains("phase=replied", matching[^1], StringComparison.Ordinal);
        }
        else
        {
            Assert.Equal(2, matching.Length);
            Assert.Contains("phase=received", matching[0], StringComparison.Ordinal);
            Assert.Contains(
                expectHandlerError ? "event=zlink.dispatch_error" : "phase=replied",
                matching[1],
                StringComparison.Ordinal
            );
        }
        Assert.All(
            matching,
            line =>
            {
                Assert.Contains($"flow={MeshFlowId}", line, StringComparison.Ordinal);
                Assert.Contains($"corr={MeshCorrelationId}", line, StringComparison.Ordinal);
            }
        );
        if (expectedRouteMeshName is not null)
            Assert.Equal(expectedRouteMeshName, routeContextCapture.MeshName);
        if (expectedChannelSourceNodeRid is { } expectedSource)
            Assert.Equal(expectedSource, routeContextCapture.SourceNodeRid);
        return result;
    }

    private const string MeshFlowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
    private const string MeshCorrelationId = "mesh-dispatch-correlation-41";

    private sealed record MeshRequest(string Value);

    private sealed record MeshReply(string Value);

    private sealed record MeshAutoRequest(string Value);

    [ZLinkHandlerGroup("mesh-node-auto-test")]
    private sealed class MeshAutoRequestHandler : IZLinkRequestHandler<MeshAutoRequest, MeshReply>
    {
        public ValueTask<MeshReply> HandleAsync(
            MeshAutoRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = request;
            _ = context;
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(new MeshReply("AUTO"));
        }
    }

    private sealed class MeshChannelRequestHandler(MeshRouteContextCapture capture)
        : IZLinkRequestHandler<MeshRequest, MeshReply>
    {
        public ValueTask<MeshReply> HandleAsync(
            MeshRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            if (context is ZLinkRouteMessageContext route)
                capture.SourceNodeRid = route.SourceNodeRid;
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(new MeshReply(request.Value.ToUpperInvariant()));
        }
    }

    private sealed class MeshRouteRequestHandler : IZLinkRouteRequestHandler<MeshRequest, MeshReply>
    {
        private readonly MeshRouteContextCapture _capture;

        public MeshRouteRequestHandler(MeshRouteContextCapture capture)
        {
            _capture = capture;
        }

        public ValueTask<MeshReply> HandleAsync(
            MeshRequest request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _capture.MeshName = context.MeshName;
            _capture.Value = request.Value;
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(new MeshReply(request.Value.ToUpperInvariant()));
        }
    }

    private sealed class FailingMeshRouteRequestHandler
        : IZLinkRouteRequestHandler<MeshRequest, MeshReply>
    {
        public ValueTask<MeshReply> HandleAsync(
            MeshRequest request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => throw new InvalidOperationException("expected node route handler failure");
    }

    private sealed class MeshRequestSerializer : IZLinkMessageSerializer
    {
        public ZLinkEncodedPayload Serialize(object value, Type type) =>
            ZLinkEncodedPayload.From(
                System.Text.Encoding.UTF8.GetBytes("MESH:" + ((MeshReply)value).Value)
            );

        public object Deserialize(ZLinkEncodedPayload payload, Type type)
        {
            var text = System.Text.Encoding.UTF8.GetString(payload.Bytes.Span);
            Assert.StartsWith("MESH:", text, StringComparison.Ordinal);
            return new MeshRequest(text["MESH:".Length..]);
        }
    }

    private sealed class RejectingMeshFilter : IZLinkHandlerFilter
    {
        public ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class DecodedMessageProbe
    {
        public bool Fail { get; init; }

        public Message? Request { get; set; }

        public string? Seen { get; set; }
    }

    private sealed class DecodedMessageRequestHandler(DecodedMessageProbe probe)
        : IZLinkRouteRequestHandler<Message, Message>
    {
        public ValueTask<Message> HandleAsync(
            Message request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Request = request;
            probe.Seen = System.Text.Encoding.UTF8.GetString(request.ToArray());
            return probe.Fail
                ? throw new InvalidOperationException("expected raw handler failure")
                : ValueTask.FromResult(request);
        }
    }

    private sealed class MeshRouteContextCapture
    {
        public string? MeshName { get; set; }

        public string? Value { get; set; }

        public RoutingId? SourceNodeRid { get; set; }
    }

    private sealed class RetainedBodyCapture
    {
        public Message Owner { get; set; } = null!;

        public TaskCompletionSource<bool> Result { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed record RetainedBody;

    private sealed class RetainedBodySerializer(RetainedBodyCapture capture)
        : IZLinkMessageSerializer,
            IZLinkMessageSpanDeserializer
    {
        public ZLinkEncodedPayload Serialize(object value, Type type) =>
            throw new NotSupportedException();

        public object Deserialize(ZLinkEncodedPayload payload, Type type) =>
            throw new NotSupportedException();

        public object Deserialize(ReadOnlySpan<byte> payload, Type type)
        {
            capture.Result.TrySetResult(payload.Overlaps(capture.Owner.AsReadOnlySpan()));
            return new RetainedBody();
        }
    }

    private sealed class RetainedBodyRouteSendHandler : IZLinkRouteSendHandler<RetainedBody>
    {
        public ValueTask HandleAsync(
            RetainedBody message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = message;
            _ = context;
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RetainedBodyRouteRequestHandler
        : IZLinkRouteRequestHandler<RetainedBody, MeshReply>
    {
        public ValueTask<MeshReply> HandleAsync(
            RetainedBody message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new MeshReply("retained"));
    }

    private sealed class RetainedBodyRawRequestHandler : IZLinkRouteRequestHandler<Message, Message>
    {
        public ValueTask<Message> HandleAsync(
            Message message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(message);
    }

    private sealed class FailingMeshChannelRequestHandler
        : IZLinkRequestHandler<MeshRequest, MeshReply>
    {
        public ValueTask<MeshReply> HandleAsync(
            MeshRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = request;
            _ = context;
            cancellationToken.ThrowIfCancellationRequested();
            throw new InvalidOperationException("expected current MeshNode handler failure");
        }
    }

    private sealed class MeshFlowLoggerFactory : ILoggerFactory
    {
        private readonly MeshFlowLogger _logger = new();

        public IReadOnlyCollection<string> Messages => _logger.Messages;

        public void AddProvider(ILoggerProvider provider)
        {
            _ = provider;
        }

        public ILogger CreateLogger(string categoryName)
        {
            _ = categoryName;
            return _logger;
        }

        public void Dispose() { }
    }

    private sealed class MeshFlowLogger : ILogger
    {
        public ConcurrentQueue<string> Messages { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            Messages.Enqueue(formatter(state, exception));
        }
    }
}
