using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.CompressedSessionRelay;

/// <summary>
/// A client may compress a packet that the Session handler relays to its Actor. The Actor and the
/// client then see the same values as without compression.
/// </summary>
public sealed class CompressedSessionRelayTests
{
    private const string Mesh = "compressed-relay";
    private const string ActorId = "relay-actor";
    private static readonly string Text = new('a', 256);

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public Task Relayed_request_is_the_same_with_and_without_compression(
        bool remoteActor,
        bool newPayload
    ) =>
        RunAsync(
            remoteActor,
            async (actor, received, token) =>
            {
                var expected = newPayload ? RelaySession.NewText : Text;
                foreach (var compress in new[] { false, true })
                {
                    var request = actor.Request(new RelayAsk(Text, newPayload));
                    if (compress)
                        request = request.Compress();
                    var answer = await request.Async<RelayAnswer>(token);
                    Assert.Equal(new RelayAnswer(expected), answer);
                    Assert.Equal(expected, await received.ReadAsync(token));
                }
            }
        );

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public Task Relayed_send_is_the_same_with_and_without_compression(
        bool remoteActor,
        bool newPayload
    ) =>
        RunAsync(
            remoteActor,
            async (actor, received, token) =>
            {
                var expected = newPayload ? RelaySession.NewText : Text;
                foreach (var compress in new[] { false, true })
                {
                    var send = actor.Send(new RelayNote(Text, newPayload));
                    if (compress)
                        send = send.Compress();
                    await send.Async(token);
                    Assert.Equal(expected, await received.ReadAsync(token));
                }
            }
        );

    private static async Task RunAsync(
        bool remoteActor,
        Func<IZlinkStreamActor, ChannelReader<string>, CancellationToken, Task> verify
    )
    {
        var locations = new ZLinkInMemoryProviderLocationStore();
        var received = Channel.CreateUnbounded<string>();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var token = deadline.Token;

        IHost Build(bool ownsActor, bool ownsSession)
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(received.Writer);
            builder.Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.AddLocationStore(locations);
                var mesh = options.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0");
                if (ownsActor)
                {
                    var objects = mesh.Objects().Server();
                    objects.AddEntrySpot<RelayEntry>();
                    objects.AddActorFactory<RelayActor, RelayActorFactory>(
                        "actor",
                        factory => factory.DisableRelocation()
                    );
                }
                else
                    mesh.Objects().Client();
                if (ownsSession)
                    options
                        .AddStreamNode("clients")
                        .Bind("tcp://127.0.0.1:0")
                        .EnableActorDispatch()
                        .AddSession<RelaySession>();
            });
            return builder.Build();
        }

        using var owner = Build(ownsActor: true, ownsSession: !remoteActor);
        using var gateway = remoteActor ? Build(ownsActor: false, ownsSession: true) : null;
        await owner.StartAsync(token);
        try
        {
            if (gateway is not null)
            {
                await gateway.StartAsync(token);
                await foreach (
                    var observed in gateway
                        .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                        .ObserveAsync(Mesh, token)
                )
                    if (observed.Status.ReadyPeerCount >= 1)
                        break;
            }
            Assert.IsType<ZLinkActorCreateResult.Created>(
                await owner
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(ActorId, "actor")
                    .InMesh(Mesh)
                    .Async(token)
            );
            var endpoint = (gateway ?? owner)
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                .Endpoint;
            await using var client = ZlinkStreamConnectorFactory.Create(
                new() { Endpoint = new(endpoint), DispatchMode = ZlinkStreamDispatchMode.Immediate }
            );
            await client.Connect.Async(token);
            await client.Request(new RelayBind(ActorId)).Async<RelayBind>(token);
            var actor = Assert.IsAssignableFrom<IZlinkStreamActor>(client.Actor(ActorId));

            await verify(actor, received.Reader, token);
        }
        finally
        {
            if (gateway is not null)
                await gateway.StopAsync();
            await owner.StopAsync();
        }
    }
}

public sealed record RelayBind(string ActorId);

public sealed record RelayAsk(string Text, bool NewPayload);

public sealed record RelayNote(string Text, bool NewPayload);

public sealed record RelayAnswer(string Text);

public sealed class RelaySession(IZLinkSessionContext context, IZLinkActorManager actors)
    : IZLinkSession
{
    internal const string NewText = "written by the Session handler";

    public IZLinkSessionContext Context { get; } = context;

    public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage message,
        CancellationToken ct
    )
    {
        if (dispatch.PacketName == nameof(RelayBind))
        {
            var bind = message.Decode<RelayBind>();
            var found = await actors
                .GetOrCreate(bind.ActorId, "actor")
                .InMesh("compressed-relay")
                .Async(ct);
            await Context.Actors.BindAsync(
                Assert.IsType<ZLinkActorCreateResult.Existing>(found).Actor,
                ct
            );
            await Context.Client.Reply(bind).Async();
            return;
        }
        // Both packets have the same fields.
        if (message.Decode<RelayNote>().NewPayload)
            message = ZLinkMessage.From(new RelayNote(NewText, true));
        await Context.Actors.Bound.Single().RelayAsync(message);
    }
}

public sealed class RelayActor(IZLinkActorContext context) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;
}

public sealed class RelayActorFactory : IZLinkActorFactory<RelayActor>
{
    public ValueTask<RelayActor> CreateAsync(IZLinkActorContext context, CancellationToken ct) =>
        ValueTask.FromResult(new RelayActor(context));

    async ValueTask<IZLinkActor> IZLinkActorFactory.CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct
    ) => await CreateAsync(context, ct);
}

public sealed class RelayEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<RelayActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<RelayAskHandler, RelayActor>();
        Context.Handlers.AddActorPacket<RelayNoteHandler, RelayActor>();
    }

    public ValueTask OnJoinedActorAsync(RelayActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(RelayActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(RelayActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class RelayAskHandler(ChannelWriter<string> received)
    : IZLinkEntrySpotActorRequestHandler<RelayEntry, RelayActor, RelayAsk, RelayAnswer>
{
    public async ValueTask<RelayAnswer> HandleAsync(
        RelayEntry spot,
        RelayActor actor,
        IZLinkMessageContext context,
        RelayAsk request,
        CancellationToken ct
    )
    {
        await received.WriteAsync(request.Text, ct);
        return new RelayAnswer(request.Text);
    }
}

public sealed class RelayNoteHandler(ChannelWriter<string> received)
    : IZLinkEntrySpotActorSendHandler<RelayEntry, RelayActor, RelayNote>
{
    public ValueTask HandleAsync(
        RelayEntry spot,
        RelayActor actor,
        IZLinkMessageContext context,
        RelayNote message,
        CancellationToken ct
    ) => received.WriteAsync(message.Text, ct);
}
