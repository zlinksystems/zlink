using System.Threading.Channels;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using ProtobufExtension = Zlink.Framework.Codecs.Protobuf.ZLinkProtobufCodec;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// A Protobuf message whose fields all have their default value is encoded in zero bytes. Every
/// receiving path has to hand it over as a message, not as null.
/// </summary>
public sealed class EmptyProtobufPayloadTests
{
    private const string Work = "empty-work";
    private const string Mesh = "empty-mesh";
    private const string MeshWork = "empty-mesh-work";
    private const string Events = "empty-events";
    private const string Topic = "empty-topic";
    private const string SpotType = "empty-spot";
    private const string Filled = "filled";
    private const string Empty = "value:";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData("client-server", "send")]
    [InlineData("client-server", "request")]
    [InlineData("client-server", "reply")]
    [InlineData("mesh-channel", "send")]
    [InlineData("mesh-channel", "request")]
    [InlineData("mesh-channel", "reply")]
    [InlineData("node", "send")]
    [InlineData("node", "request")]
    [InlineData("node", "reply")]
    [InlineData("spot", "send")]
    [InlineData("spot", "request")]
    [InlineData("spot", "reply")]
    [InlineData("spot-local", "send")]
    [InlineData("spot-local", "request")]
    [InlineData("spot-local", "reply")]
    [InlineData("spot", "create")]
    [InlineData("spot", "publish")]
    [InlineData("fanout", "publish")]
    [InlineData("stream", "send")]
    [InlineData("stream", "request")]
    [InlineData("stream", "reply")]
    public async Task Empty_protobuf_message_is_received_as_a_message(string path, string kind)
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var probe = new Probe();
        await using var server = await EmptyHost.StartAsync(store, probe, server: true);
        await using var client = await EmptyHost.StartAsync(store, probe, server: false);

        // A publish reaches only the subscribers that are already connected.
        if (path == "fanout")
            await server.WaitForPublisherAsync();

        // The same path with a value proves that the path itself works.
        var filled = await ReceiveAsync(Filled, warm: true);
        var empty = await ReceiveAsync(string.Empty, warm: false);

        Assert.Equal((Filled: $"value:{Filled}", Empty), (filled, empty));

        async Task<string> ReceiveAsync(string value, bool warm)
        {
            var deadline = DateTime.UtcNow + Wait;
            while (true)
            {
                try
                {
                    return await SubmitAsync(value, warm ? null : $"value:{Filled}");
                }
                catch (Exception) when (warm && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(50);
                }
                catch (Exception error)
                {
                    return error is ZLinkFrameworkException framework
                        ? $"{framework.Kind}: {framework.Message}"
                        : $"{error.GetType().Name}: {error.Message}";
                }
            }
        }

        Task<string> SubmitAsync(string value, string? skip)
        {
            var message = new StringValue { Value = value };
            var routes = client.Services.GetRequiredService<IZLinkRouteClient>();
            var rid = server.NodeRid;
            switch (path)
            {
                case "client-server" or "mesh-channel":
                    var channel = path == "mesh-channel" ? MeshWork : Work;
                    return kind switch
                    {
                        "send" => SentAsync(
                            skip,
                            () => routes.SendToChannel(channel, message).Async()
                        ),
                        "request" => RequestedAsync(
                            skip,
                            async () =>
                                await routes
                                    .RequestToChannel(channel, message)
                                    .Timeout(Wait)
                                    .Async<Handled>()
                        ),
                        _ => RepliedAsync(async () =>
                            await routes
                                .RequestToChannel(channel, new Ask(value))
                                .Timeout(Wait)
                                .Async<StringValue>()
                        ),
                    };
                case "node":
                    return kind switch
                    {
                        "send" => SentAsync(
                            skip,
                            () => routes.SendToNode(Mesh, rid, message).Async()
                        ),
                        "request" => RequestedAsync(
                            skip,
                            async () =>
                                await routes
                                    .RequestToNode(Mesh, rid, message)
                                    .Timeout(Wait)
                                    .Async<Handled>()
                        ),
                        _ => RepliedAsync(async () =>
                            await routes
                                .RequestToNode(Mesh, rid, new Ask(value))
                                .Timeout(Wait)
                                .Async<StringValue>()
                        ),
                    };
                case "fanout":
                    return SentAsync(
                        skip,
                        () =>
                            client
                                .Services.GetRequiredService<IZLinkFanoutClient>()
                                .Publish(Events, message)
                                .Async()
                    );
                case "stream":
                    return StreamAsync(message, skip);
                default:
                    return SpotAsync(message, skip);
            }
        }

        async Task<string> SpotAsync(StringValue message, string? skip)
        {
            var spotId = $"empty-{Guid.NewGuid():N}";
            var caller = path == "spot-local" ? server : client;
            var creation = caller
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(spotId, SpotType)
                .InMesh(Mesh)
                .Timeout(Wait);
            if (kind == "create")
                return await SentAsync(skip, async () => await creation.Request(message).Async());
            await creation.Async();
            probe.Drain();
            var spots = caller.Services.GetRequiredService<IZLinkSpotClient>();
            return kind switch
            {
                "send" => await SentAsync(
                    skip,
                    () =>
                        // One Spot cannot take the same packet as both a send and a request.
                        spots
                            .SendToSpot(
                                spotId,
                                new BytesValue { Value = ByteString.CopyFromUtf8(message.Value) }
                            )
                            .Async()
                ),
                "request" => await RequestedAsync(
                    skip,
                    async () =>
                        await spots.RequestToSpot(spotId, message).Timeout(Wait).Async<Handled>()
                ),
                "publish" => await SentAsync(
                    skip,
                    () =>
                        server
                            .Services.GetRequiredService<IZLinkSpotPublisherClient>()
                            .Publish(MeshWork, Topic, message)
                            .Async()
                ),
                _ => await RepliedAsync(async () =>
                    await spots
                        .RequestToSpot(spotId, new Ask(message.Value))
                        .Timeout(Wait)
                        .Async<StringValue>()
                ),
            };
        }

        async Task<string> StreamAsync(StringValue message, string? skip)
        {
            var state = await server.Runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
            await using var connector = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = new Uri(state.StreamNodes.Values.Single().BoundEndpoint!),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new() { Enabled = false },
                    Heartbeat = new() { Enabled = false },
                    PayloadCodec = ProtobufExtension.Default,
                }
            );
            await connector.Connect.Async();
            var result = kind switch
            {
                "send" => await SentAsync(
                    skip,
                    async () => await connector.Send(message).PacketName("record").Async()
                ),
                "request" => await RequestedAsync(
                    skip,
                    async () =>
                        await connector
                            .Request(message)
                            .PacketName("record-and-reply")
                            .Timeout(Wait)
                            .Async<StringValue>()
                ),
                _ => await RepliedAsync(async () =>
                    await connector
                        .Request(new StringValue { Value = "ask" + message.Value })
                        .PacketName("ask")
                        .Timeout(Wait)
                        .Async<StringValue>()
                ),
            };
            await connector.Close.Async();
            return result;
        }

        async Task<string> SentAsync(string? skip, Func<ValueTask> submit)
        {
            await submit();
            return await probe.ReadAsync(skip);
        }

        async Task<string> RequestedAsync<TReply>(string? skip, Func<Task<TReply>> request)
        {
            await request();
            return await probe.ReadAsync(skip);
        }

        static async Task<string> RepliedAsync(Func<Task<StringValue>> request) =>
            Probe.Describe(await request());
    }

    private sealed class Probe
    {
        private readonly Channel<string> _received = Channel.CreateUnbounded<string>();

        internal static string Describe(StringValue? message) =>
            message is null ? "null" : $"value:{message.Value}";

        internal void Record(StringValue? message) => _received.Writer.TryWrite(Describe(message));

        internal void Record(BytesValue? message) =>
            _received.Writer.TryWrite(
                message is null ? "null" : $"value:{message.Value.ToStringUtf8()}"
            );

        internal async Task<string> ReadAsync(string? skip)
        {
            // Cancel the read itself: an abandoned read would take the next message.
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
            while (true)
            {
                var received = await _received.Reader.ReadAsync(timeout.Token);
                if (received != skip)
                    return received;
            }
        }

        internal void Drain()
        {
            while (_received.Reader.TryRead(out _)) { }
        }
    }

    private sealed class EmptyHost(ServiceProvider provider, IHostedService hosted)
        : IAsyncDisposable
    {
        internal IServiceProvider Services => provider;
        internal ZLinkFrameworkRuntime Runtime { get; } =
            provider.GetRequiredService<ZLinkFrameworkRuntime>();
        internal RoutingId NodeRid => Runtime.GetMeshNodeRuntime(Mesh).Node.RoutingId;

        internal static async Task<EmptyHost> StartAsync(
            ZLinkInMemoryProviderLocationStore store,
            Probe probe,
            bool server
        )
        {
            var services = new ServiceCollection();
            services.AddSingleton(probe);
            services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.Codecs.Use(ProtobufExtension.Default);
                options.AddLocationStore(store);
                options.AddRelocationStore(new InMemoryRelocationStore());
                options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
                var mesh = options
                    .AddRouteMesh(Mesh)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix(server ? "empty-server" : "empty-client");
                if (!server)
                {
                    options.AddClientServerChannel(Work).Client();
                    options.AddFanoutChannel(Events).EnablePublisher();
                    mesh.Channel(MeshWork).Client();
                    mesh.Objects().Client();
                    return;
                }
                options
                    .AddClientServerChannel(Work)
                    .Server()
                    .Listen(0)
                    .AddSendHandler<ChannelSendHandler, StringValue>()
                    .AddRequestHandler<ChannelRequestHandler, StringValue, Handled>()
                    .AddRequestHandler<ChannelAskHandler, Ask, StringValue>();
                options
                    .AddFanoutChannel(Events)
                    .EnableSubscriber()
                    .AddHandler<FanoutHandler, StringValue>();
                mesh.AddRouteSendHandler<NodeSendHandler, StringValue>()
                    .AddRouteRequestHandler<NodeRequestHandler, StringValue, Handled>()
                    .AddRouteRequestHandler<NodeAskHandler, Ask, StringValue>();
                mesh.Channel(MeshWork)
                    .Server()
                    .AddSendHandler<ChannelSendHandler, StringValue>()
                    .AddRequestHandler<ChannelRequestHandler, StringValue, Handled>()
                    .AddRequestHandler<ChannelAskHandler, Ask, StringValue>();
                mesh.Objects()
                    .Server()
                    .AddSpotFactory<EmptySpot>(
                        SpotType,
                        static factory => factory.DisableRelocation()
                    );
                options
                    .AddStreamNode("empty-stream")
                    .Bind("tcp://127.0.0.1:0")
                    .AddSession<EmptySession>();
            });
            var provider = services.BuildServiceProvider();
            var hosted = provider
                .GetServices<IHostedService>()
                .Single(static service => service is ZLinkFrameworkHostedService);
            try
            {
                await hosted.StartAsync(CancellationToken.None);
                return new EmptyHost(provider, hosted);
            }
            catch
            {
                await provider.DisposeAsync();
                throw;
            }
        }

        internal async Task WaitForPublisherAsync()
        {
            using var timeout = new CancellationTokenSource(Wait);
            var fanout = provider.GetRequiredService<IZLinkFanoutRuntime>();
            await foreach (var observed in fanout.ObserveAsync(Events, timeout.Token))
            {
                if (observed.Status.IsReady)
                    return;
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await hosted.StopAsync(CancellationToken.None);
            }
            finally
            {
                await provider.DisposeAsync();
            }
        }
    }

    private sealed record Ask(string Value);

    private sealed record Handled(bool Received);

    private sealed class ChannelSendHandler(Probe probe) : IZLinkSendHandler<StringValue>
    {
        public ValueTask HandleAsync(
            StringValue message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Record(message);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ChannelRequestHandler(Probe probe)
        : IZLinkRequestHandler<StringValue, Handled>
    {
        public ValueTask<Handled> HandleAsync(
            StringValue request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Record(request);
            return ValueTask.FromResult(new Handled(true));
        }
    }

    private sealed class ChannelAskHandler : IZLinkRequestHandler<Ask, StringValue>
    {
        public ValueTask<StringValue> HandleAsync(
            Ask request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new StringValue { Value = request.Value });
    }

    private sealed class FanoutHandler(Probe probe) : IZLinkFanoutHandler<StringValue>
    {
        public ValueTask HandleAsync(
            StringValue message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Record(message);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class NodeSendHandler(Probe probe) : IZLinkRouteSendHandler<StringValue>
    {
        public ValueTask HandleAsync(
            StringValue message,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Record(message);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class NodeRequestHandler(Probe probe)
        : IZLinkRouteRequestHandler<StringValue, Handled>
    {
        public ValueTask<Handled> HandleAsync(
            StringValue request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Record(request);
            return ValueTask.FromResult(new Handled(true));
        }
    }

    private sealed class NodeAskHandler : IZLinkRouteRequestHandler<Ask, StringValue>
    {
        public ValueTask<StringValue> HandleAsync(
            Ask request,
            ZLinkRouteMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new StringValue { Value = request.Value });
    }

    private sealed class EmptySpot(IZLinkSpotContext context, Probe probe) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<SpotSendHandler>();
            Context.Handlers.AddPacket<SpotRequestHandler>();
            Context.Handlers.AddPacket<SpotAskHandler>();
            Context.Handlers.AddSubscribe<SpotSubscriptionHandler>(MeshWork, Topic);
        }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            probe.Record(request.Decode<StringValue>());
            return ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());
        }
    }

    private sealed class SpotSendHandler(Probe probe)
        : IZLinkSpotPacketHandler<EmptySpot, BytesValue>
    {
        public ValueTask HandleAsync(
            EmptySpot spot,
            IZLinkMessageContext context,
            BytesValue message,
            CancellationToken cancellationToken
        )
        {
            probe.Record(message);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SpotRequestHandler(Probe probe)
        : IZLinkSpotRequestHandler<EmptySpot, StringValue, Handled>
    {
        public ValueTask<Handled> HandleAsync(
            EmptySpot spot,
            IZLinkMessageContext context,
            StringValue request,
            CancellationToken cancellationToken
        )
        {
            probe.Record(request);
            return ValueTask.FromResult(new Handled(true));
        }
    }

    private sealed class SpotAskHandler : IZLinkSpotRequestHandler<EmptySpot, Ask, StringValue>
    {
        public ValueTask<StringValue> HandleAsync(
            EmptySpot spot,
            IZLinkMessageContext context,
            Ask request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new StringValue { Value = request.Value });
    }

    private sealed class SpotSubscriptionHandler(Probe probe)
        : IZLinkSpotSubscriptionHandler<EmptySpot, StringValue>
    {
        public ValueTask HandleAsync(
            EmptySpot spot,
            StringValue message,
            ZLinkPublishMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Record(message);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class EmptySession(IZLinkSessionContext context, Probe probe) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        // The typed session handlers decode with the same call.
        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            var message = payload.Decode<StringValue>();
            if (dispatch.PacketName == "ask")
            {
                await Context
                    .Client.Reply(new StringValue { Value = message.Value["ask".Length..] })
                    .Async();
                return;
            }
            probe.Record(message);
            if (dispatch.PacketName == "record-and-reply")
                await Context.Client.Reply(new StringValue { Value = "handled" }).Async();
        }
    }
}
