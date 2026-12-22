using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Codecs.MessagePack;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Locations;
using ProtobufExtension = Zlink.Framework.Codecs.Protobuf.ZLinkProtobufCodec;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ActorReplyCodecTests
{
    private const string MeshName = "reply-codec";
    private const string ActorType = "reply-codec-actor";

    [Fact]
    public void Decode_Protobuf_WithRegisteredCodecs_DecodesValueAndEmptyMessage()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.Use(ProtobufExtension.Default);
        var expected = new StringValue { Value = "proto-payload" };

        var parts = ReplyParts(
            ZlinkStreamMessageKind.Response,
            ZlinkStreamCodec.Protobuf,
            expected.ToByteArray()
        );
        try
        {
            Assert.Equal(
                expected,
                ZLinkActorReplyDecoder.Decode<StringValue>(parts, captureFlow: true, codecs)
            );
            Assert.Equal(
                expected,
                ZLinkActorReplyDecoder.Decode<StringValue>(parts, captureFlow: true, codecs: null)
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }

        var emptyParts = ReplyParts(ZlinkStreamMessageKind.Response, ZlinkStreamCodec.Protobuf, []);
        try
        {
            Assert.Equal(
                new StringValue(),
                ZLinkActorReplyDecoder.Decode<StringValue>(emptyParts, captureFlow: true, codecs)
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(emptyParts);
        }
    }

    [Fact]
    public void Decode_MessagePack_RespectsRegisteredCodecs_AndUnregisteredFailsWithProtocolError()
    {
        var payload = MessagePackSerializer.Serialize(
            new MsgPackReply { Text = "msgpack-reply" },
            MessagePackSerializerOptions.Standard
        );
        var parts = ReplyParts(
            ZlinkStreamMessageKind.Response,
            ZlinkStreamCodec.MessagePack,
            payload
        );
        try
        {
            var unregistered = new ZLinkCodecRegistryBuilder();
            var error = Assert.Throws<ZLinkFrameworkException>(() =>
                ZLinkActorReplyDecoder.Decode<MsgPackReply>(parts, captureFlow: true, unregistered)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, error.Kind);
            Assert.Contains("MessagePack", error.Message, StringComparison.Ordinal);

            var registered = new ZLinkCodecRegistryBuilder();
            registered.Use(ZLinkMessagePackCodec.Default);
            var decoded = ZLinkActorReplyDecoder.Decode<MsgPackReply>(
                parts,
                captureFlow: true,
                registered
            );
            Assert.Equal("msgpack-reply", decoded.Text);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public void Decode_Json_AndError_FollowStreamWireSpec()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        codecs.Use(ProtobufExtension.Default);

        var jsonParts = ReplyParts(
            ZlinkStreamMessageKind.Response,
            ZlinkStreamCodec.Json,
            System.Text.Encoding.UTF8.GetBytes("{\"text\":\"json-reply\"}")
        );
        try
        {
            Assert.Equal(
                new JsonEchoReply("json-reply"),
                ZLinkActorReplyDecoder.Decode<JsonEchoReply>(jsonParts, captureFlow: true, codecs)
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(jsonParts);
        }

        var errorParts = ReplyParts(
            ZlinkStreamMessageKind.Error,
            ZlinkStreamCodec.Json,
            System.Text.Encoding.UTF8.GetBytes("{\"code\":\"not_found\",\"message\":\"missing\"}")
        );
        try
        {
            var failure = Assert.Throws<ZLinkFrameworkException>(() =>
                ZLinkActorReplyDecoder.Decode<StringValue>(errorParts, captureFlow: true, codecs)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, failure.Kind);
            Assert.Equal("missing", failure.Message);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(errorParts);
        }

        var nonJsonErrorParts = MalformedErrorCodecParts(
            ZlinkStreamCodec.Protobuf,
            new StringValue { Value = "bad" }.ToByteArray()
        );
        try
        {
            var failure = Assert.Throws<ZLinkFrameworkException>(() =>
                ZLinkActorReplyDecoder.Decode<StringValue>(
                    nonJsonErrorParts,
                    captureFlow: true,
                    codecs
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, failure.Kind);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(nonJsonErrorParts);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RequestToActor_DecodesProtobufJsonAndErrorReplies(bool remote)
    {
        var locationStore = new ZLinkInMemoryProviderLocationStore();
        var relocationStore = new SynchronizedRelocationStore();
        await using var actorHost = await StartHostAsync("actor", locationStore, relocationStore);
        await using var callerHost = remote
            ? await StartHostAsync("caller", locationStore, relocationStore)
            : null;

        var actorId = $"reply-codec-actor-{Guid.NewGuid():N}";
        var creation = await actorHost
            .Services.GetRequiredService<IZLinkActorManager>()
            .Create(actorId, ActorType)
            .InMesh(MeshName)
            .Request(new CreateReplyCodecActor())
            .Async();

        // Either host may own the actor: the creator does not choose the node, placement picks one
        // by weight (actor model 6.3). The remote caller is the host that did not get it.
        var owner = Assert.IsType<ZLinkActorCreateResult.Created>(creation).Actor.NodeRid;
        var caller =
            callerHost is not null && owner == actorHost.LocalNodeRid ? callerHost : actorHost;
        var resolvers = caller.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        ZLinkResolvedActorLocation? row = null;
        while (DateTime.UtcNow < deadline)
        {
            var resolution = await resolvers.ResolveActorRowWithStatusAsync(
                new ZLinkActorLocationKey(actorId),
                CancellationToken.None
            );
            if (resolution.Row is not null)
            {
                row = resolution.Row;
                break;
            }
            await Task.Yield();
        }
        Assert.NotNull(row);
        if (remote)
            Assert.NotEqual(caller.LocalNodeRid, row!.ActorRef.NodeRid);
        else
            Assert.Equal(caller.LocalNodeRid, row!.ActorRef.NodeRid);

        var client = caller.Services.GetRequiredService<IZLinkActorClient>();

        var protoReply = await client
            .RequestToActor(actorId, new AskProto("hello-proto"))
            .Async<StringValue>();
        Assert.Equal("hello-proto", protoReply.Value);

        var emptyProtoReply = await client
            .RequestToActor(actorId, new AskProto(string.Empty))
            .Async<StringValue>();
        Assert.Equal(new StringValue(), emptyProtoReply);

        var jsonReply = await client
            .RequestToActor(actorId, new AskJson("hello-json"))
            .Async<JsonEchoReply>();
        Assert.Equal(new JsonEchoReply("hello-json"), jsonReply);

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await client.RequestToActor(actorId, new AskError("boom")).Async<StringValue>()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
        Assert.Equal("boom", failure.Message);
    }

    private static IReadOnlyList<Message> ReplyParts(
        ZlinkStreamMessageKind kind,
        ZlinkStreamCodec codec,
        byte[] payload
    )
    {
        var header = new ZlinkStreamHeader(
            kind,
            codec,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            string.Empty,
            ZlinkStreamMetadata.Empty
        );
        return
        [
            Message.From(
                ZLinkStreamFrameCodec.Encode(
                    ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                    payload
                )
            ),
        ];
    }

    private static IReadOnlyList<Message> MalformedErrorCodecParts(
        ZlinkStreamCodec codec,
        byte[] payload
    )
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Error,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            string.Empty,
            ZlinkStreamMetadata.Empty
        );
        // Header prefix layout: [version u8, kind u8, codec u8, flags u8].
        var headerBytes = ZLinkStreamProtocolDefaults.EncodeHeader(header).ToArray();
        headerBytes[2] = (byte)codec;
        return [Message.From(ZLinkStreamFrameCodec.Encode(headerBytes, payload))];
    }

    private static async Task<CodecTestHost> StartHostAsync(
        string node,
        IZLinkLocationStore locationStore,
        IZLinkRelocationStore relocationStore
    )
    {
        var services = new ServiceCollection();
        services.AddTransient<AskProtoHandler>();
        services.AddTransient<AskJsonHandler>();
        services.AddTransient<AskErrorHandler>();
        services.AddZLinkFramework(options =>
        {
            options.Codecs.Use(ProtobufExtension.Default);
            options.AddLocationStore(locationStore);
            options.AddRelocationStore(relocationStore);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            options
                .AddRouteMesh(MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingIdPrefix($"reply-codec-{node}")
                .SetActorLimit(16)
                .SetSpotLimit(16)
                .Objects()
                .Server()
                .AddEntrySpot<CodecEntrySpot>()
                .AddActorFactory<CodecActor, CodecActorFactory>(
                    ActorType,
                    static factory => factory.DisableRelocation()
                );
        });
        var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        try
        {
            await hosted.StartAsync(CancellationToken.None);
            using var startupTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await foreach (
                var observed in provider
                    .GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
                    .ObserveAsync(startupTimeout.Token)
            )
                if (observed.Status.State == ZLinkFrameworkRuntimeState.Serving)
                    break;
            return new CodecTestHost(provider, runtime, hosted);
        }
        catch
        {
            await provider.DisposeAsync();
            throw;
        }
    }

    private sealed class CodecTestHost(
        ServiceProvider provider,
        ZLinkFrameworkRuntime runtime,
        IHostedService hosted
    ) : IAsyncDisposable
    {
        internal IServiceProvider Services => provider;
        internal RoutingId LocalNodeRid => runtime.GetMeshNodeRuntime(MeshName).Node.RoutingId;

        public async ValueTask DisposeAsync()
        {
            await hosted.StopAsync(CancellationToken.None);
            await provider.DisposeAsync();
        }
    }

    private sealed record CreateReplyCodecActor;

    private sealed record AskProto(string Text);

    private sealed record AskJson(string Text);

    private sealed record AskError(string Message);

    private sealed record JsonEchoReply(string Text);

    [MessagePackObject]
    public sealed class MsgPackReply
    {
        [Key(0)]
        public string Text { get; set; } = string.Empty;
    }

    private sealed class CodecEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<CodecActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<AskProtoHandler, CodecActor>(nameof(AskProto));
            Context.Handlers.AddActorPacket<AskJsonHandler, CodecActor>(nameof(AskJson));
            Context.Handlers.AddActorPacket<AskErrorHandler, CodecActor>(nameof(AskError));
        }

        public ValueTask OnJoinedActorAsync(
            CodecActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(CodecActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class CodecActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class CodecActorFactory : IZLinkActorFactory<CodecActor>
    {
        public ValueTask<CodecActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new CodecActor(context));
    }

    private sealed class AskProtoHandler
        : IZLinkEntrySpotActorRequestHandler<CodecEntrySpot, CodecActor, AskProto, StringValue>
    {
        public ValueTask<StringValue> HandleAsync(
            CodecEntrySpot entrySpot,
            CodecActor actor,
            IZLinkMessageContext context,
            AskProto request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new StringValue { Value = request.Text });
    }

    private sealed class AskJsonHandler
        : IZLinkEntrySpotActorRequestHandler<CodecEntrySpot, CodecActor, AskJson, JsonEchoReply>
    {
        public ValueTask<JsonEchoReply> HandleAsync(
            CodecEntrySpot entrySpot,
            CodecActor actor,
            IZLinkMessageContext context,
            AskJson request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new JsonEchoReply(request.Text));
    }

    private sealed class AskErrorHandler
        : IZLinkEntrySpotActorRequestHandler<CodecEntrySpot, CodecActor, AskError, StringValue>
    {
        public ValueTask<StringValue> HandleAsync(
            CodecEntrySpot entrySpot,
            CodecActor actor,
            IZLinkMessageContext context,
            AskError request,
            CancellationToken cancellationToken
        ) =>
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                request.Message
            );
    }
}
