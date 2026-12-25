using System.Text.Json;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Codecs;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class CreationReplyEncodingTests
{
    private const string Mesh = "creation-reply-mesh";
    private const string ActorType = "creation-reply-actor";
    private const string SpotType = "creation-reply-spot";
    private const string ObjectId = "creation-reply-id";

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_creation_whose_reply_cannot_be_encoded_leaves_its_id_free(
        bool actor,
        bool accept
    )
    {
        using var host = BuildHost();
        await host.StartAsync();
        try
        {
            Task<(bool Created, string? Reply)> CreateAsync(CreationRequest request) =>
                actor ? CreateActorAsync(host, request) : CreateSpotAsync(host, request);

            var failure = await Record.ExceptionAsync(() =>
                CreateAsync(new CreationRequest("first", accept, Refuse: true))
            );
            Assert.NotNull(failure);

            // This call creates its own object: the first one left neither it nor a reservation.
            var second = await CreateAsync(new CreationRequest("second", accept, Refuse: false));
            Assert.Equal((accept, "second"), second);

            if (actor)
                Assert.Equal(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    Assert.IsType<ZLinkFrameworkException>(failure).Kind
                );
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    public async Task A_creation_reply_is_encoded_once_and_a_received_one_is_not_encoded_again(
        bool actor,
        bool accept,
        bool echo
    )
    {
        var serializer = new CountingReplySerializer();
        using var host = BuildHost(serializer);
        await host.StartAsync();
        try
        {
            var request = new CreationRequest("only", accept, Refuse: false, echo);
            var result = await (
                actor ? CreateActorAsync(host, request) : CreateSpotAsync(host, request)
            );

            Assert.Equal((accept, "only"), result);
            Assert.Equal(echo ? 0 : 1, serializer.Encoded);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private static async Task<(bool Created, string? Reply)> CreateActorAsync(
        IHost host,
        CreationRequest request
    )
    {
        var result = await host
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(ObjectId, ActorType)
            .InMesh(Mesh)
            .Request(ZLinkMessage.From(request))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        return result switch
        {
            ZLinkActorCreateResult.Created created => (true, Name(created.Reply, request)),
            ZLinkActorCreateResult.Rejected rejected => (false, Name(rejected.Reply, request)),
            _ => (false, result.ToString()),
        };
    }

    private static async Task<(bool Created, string? Reply)> CreateSpotAsync(
        IHost host,
        CreationRequest request
    )
    {
        var result = await host
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(ObjectId, SpotType)
            .InMesh(Mesh)
            .Request(request)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        return result.State == ZLinkSpotCreateState.Existing
            ? (false, result.ToString())
            : (result.State == ZLinkSpotCreateState.Created, Name(result.Reply, request));
    }

    private static string? Name(ZLinkMessage? reply, CreationRequest request) =>
        request.Echo ? reply?.Decode<CreationRequest>().Name : reply?.Decode<CreationReply>().Name;

    private static IHost BuildHost(CountingReplySerializer? serializer = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            if (serializer is not null)
                options.Codecs.Use(serializer);
            options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            options.AddRelocationStore(new InMemoryRelocationStore());
            options
                .AddRouteMesh(Mesh)
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server()
                .AddEntrySpot<ReplyEntrySpot>()
                .AddActorFactory<ReplyActor, ReplyActorFactory>(
                    ActorType,
                    factory => factory.DisableRelocation()
                )
                .AddSpotFactory<ReplySpot>(SpotType, factory => factory.DisableRelocation());
        });
        return builder.Build();
    }

    public sealed record CreationRequest(string Name, bool Accept, bool Refuse, bool Echo = false)
    {
        internal ZLinkMessage Reply(ZLinkMessage received) =>
            Echo
                ? received
                : ZLinkMessage.From(
                    new CreationReply(Name, Refuse ? ProtobufInJsonTests.Message() : null)
                );
    }

    public sealed record CreationReply(string Name, ListValue? Body);

    private sealed class CountingReplySerializer : IZLinkCodecExtension, IZLinkMessageSerializer
    {
        private int _encoded;

        public int Encoded => Volatile.Read(ref _encoded);

        public void Register(IZLinkCodecRegistrar codecs) =>
            codecs.AddSerializer(
                "application/x-creation-reply",
                this,
                type => type == typeof(CreationReply)
            );

        public ZLinkEncodedPayload Serialize(object value, System.Type type)
        {
            Interlocked.Increment(ref _encoded);
            return ZLinkEncodedPayload.From(
                JsonSerializer.SerializeToUtf8Bytes(((CreationReply)value).Name)
            );
        }

        public object? Deserialize(ZLinkEncodedPayload payload, System.Type type) =>
            new CreationReply(JsonSerializer.Deserialize<string>(payload.Bytes.Span)!, null);
    }

    public sealed class ReplyActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class ReplyActorFactory : IZLinkActorFactory<ReplyActor>
    {
        public ValueTask<ReplyActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new ReplyActor(context));
    }

    public sealed class ReplyEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<ReplyActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            ReplyActor actor,
            ZLinkMessage createRequest,
            CancellationToken cancellationToken
        )
        {
            var request = createRequest.Decode<CreationRequest>();
            return ValueTask.FromResult(
                request.Accept
                    ? ZLinkActorCreateResponse.Accept(request.Reply(createRequest))
                    : ZLinkActorCreateResponse.Reject(request.Reply(createRequest))
            );
        }

        public ValueTask OnJoinedActorAsync(
            ReplyActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ReplyActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    public sealed class ReplySpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage createRequest,
            CancellationToken cancellationToken
        )
        {
            var request = createRequest.Decode<CreationRequest>();
            return ValueTask.FromResult(
                request.Accept
                    ? ZLinkSpotCreateResponse.Accept(request.Reply(createRequest))
                    : ZLinkSpotCreateResponse.Reject(request.Reply(createRequest))
            );
        }
    }
}
