using System.Diagnostics;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class MessageFlowFailureTests
{
    private const string EncodeMesh = "encode-mesh";
    private const string EncodeMeshChannel = "encode-mesh-channel";
    private const string EncodeWork = "encode-work";
    private const string EncodeEvents = "encode-events";
    private const string EncodeTopic = "encode-topic";
    private const string EncodeSpotId = "encode-spot-id";
    private const string EncodeInstanceId = "encode-instance-id";
    private const string EncodeActorId = "encode-actor-id";
    private const string EncodeSpotType = "encode-spot-type";
    private const string EncodeInstanceType = "encode-instance-type";
    private const string EncodeActorType = "encode-actor-type";

    // Stands for a value that differs between runs: the tag must be there.
    private const string Present = "*";

    // Every call that turns an application message into bytes for its sender.
    private static readonly Dictionary<string, EncodeRow> EncodeRows = new()
    {
        ["mesh channel send"] = new(
            "channel",
            "send",
            host => host.Routes.SendToChannel(EncodeMeshChannel, Refused()).Async(),
            ("channel_name", EncodeMeshChannel),
            ("channel_route_kind", "route_mesh")
        ),
        ["mesh channel request"] = new(
            "channel",
            "request",
            host => Reply(host.Routes.RequestToChannel(EncodeMeshChannel, Refused())),
            ("channel_name", EncodeMeshChannel),
            ("channel_route_kind", "route_mesh"),
            ("correlation_id", Present)
        ),
        ["client-server send"] = new(
            "channel",
            "send",
            host => host.Routes.SendToChannel(EncodeWork, Refused()).Async(),
            ("channel_name", EncodeWork),
            ("channel_route_kind", "client_server")
        ),
        ["client-server request"] = new(
            "channel",
            "request",
            host => Reply(host.Routes.RequestToChannel(EncodeWork, Refused())),
            ("channel_name", EncodeWork),
            ("channel_route_kind", "client_server"),
            ("correlation_id", Present)
        ),
        ["node send"] = new(
            "node",
            "send",
            host => host.Routes.SendToNode(EncodeMesh, host.NodeRid, Refused()).Async(),
            ("mesh_name", EncodeMesh),
            ("target_rid", Present)
        ),
        ["node request"] = new(
            "node",
            "request",
            host => Reply(host.Routes.RequestToNode(EncodeMesh, host.NodeRid, Refused())),
            ("mesh_name", EncodeMesh),
            ("target_rid", Present),
            ("correlation_id", Present)
        ),
        ["fanout publish"] = new(
            "classic_fanout",
            "send",
            host =>
                host.Get<IZLinkFanoutClient>()
                    .Publish(EncodeEvents, EncodeTopic, Refused())
                    .Async(),
            ("channel_name", EncodeEvents),
            ("topic", EncodeTopic)
        ),
        ["spot publish"] = new(
            "spot",
            "send",
            host =>
                host.Get<IZLinkSpotPublisherClient>()
                    .Publish(EncodeMeshChannel, EncodeTopic, Refused())
                    .Async(),
            ("channel_name", EncodeMeshChannel),
            ("topic", EncodeTopic),
            ("flow_id", Present)
        ),
        ["spot send"] = new(
            "spot",
            "send",
            host => host.Spots.SendToSpot(EncodeSpotId, Refused()).Async(),
            ("target_rid", Present),
            ("mesh_name", EncodeMesh),
            ("spot_id", EncodeSpotId),
            ("flow_id", Present)
        ),
        ["spot request"] = new(
            "spot",
            "request",
            host => Reply(host.Spots.RequestToSpot(EncodeSpotId, Refused())),
            ("target_rid", Present),
            ("mesh_name", EncodeMesh),
            ("spot_id", EncodeSpotId),
            ("correlation_id", Present)
        ),
        ["instance spot activating send"] = new(
            "instance_spot",
            "send",
            host =>
                host.Spots.SendToSpot("encode-new-instance", Refused())
                    .InstanceSpot(EncodeInstanceType)
                    .InMesh(EncodeMesh)
                    .Async(),
            ("mesh_name", EncodeMesh),
            ("spot_id", "encode-new-instance"),
            ("instance_spot_type", EncodeInstanceType)
        ),
        ["instance spot activating request"] = new(
            "instance_spot",
            "request",
            host =>
                Reply(
                    host.Spots.RequestToSpot("encode-new-instance", Refused())
                        .InstanceSpot(EncodeInstanceType)
                        .InMesh(EncodeMesh)
                ),
            ("mesh_name", EncodeMesh),
            ("spot_id", "encode-new-instance"),
            ("instance_spot_type", EncodeInstanceType),
            ("correlation_id", Present)
        ),
        ["instance spot send"] = new(
            "instance_spot",
            "send",
            host =>
                host.Spots.SendToSpot(EncodeInstanceId, Refused())
                    .InstanceSpot(EncodeInstanceType)
                    .InMesh(EncodeMesh)
                    .Async(),
            ("mesh_name", EncodeMesh),
            ("target_rid", Present),
            ("instance_spot_type", EncodeInstanceType),
            ("spot_id", EncodeInstanceId)
        ),
        ["instance spot request"] = new(
            "instance_spot",
            "request",
            host =>
                Reply(
                    host.Spots.RequestToSpot(EncodeInstanceId, Refused())
                        .InstanceSpot(EncodeInstanceType)
                        .InMesh(EncodeMesh)
                ),
            ("mesh_name", EncodeMesh),
            ("target_rid", Present),
            ("instance_spot_type", EncodeInstanceType),
            ("spot_id", EncodeInstanceId),
            ("correlation_id", Present)
        ),
        ["spot creation"] = new(
            "spot",
            "request",
            async host =>
                await host.Get<IZLinkSpotManager>()
                    .GetOrCreate("encode-new-spot", EncodeSpotType)
                    .InMesh(EncodeMesh)
                    .Request(Refused())
                    .Async(),
            ("mesh_name", EncodeMesh),
            ("spot_id", "encode-new-spot")
        ),
        ["actor creation"] = new(
            "actor",
            "request",
            async host =>
                await host.Get<IZLinkActorManager>()
                    .GetOrCreate("encode-new-actor", EncodeActorType)
                    .InMesh(EncodeMesh)
                    .Request(ZLinkMessage.From(Refused()))
                    .Async(),
            ("mesh_name", EncodeMesh),
            ("actor_id", "encode-new-actor")
        ),
        ["actor send"] = new(
            "actor",
            "send",
            host => host.Actors.SendToActor(EncodeActorId, Refused()).Async(),
            ("mesh_name", EncodeMesh),
            ("target_rid", Present),
            ("flow_id", Present),
            ("actor_id", EncodeActorId),
            ("correlation_id", Present)
        ),
        ["actor request"] = new(
            "actor",
            "request",
            async host =>
                await host.Actors.RequestToActor(EncodeActorId, Refused()).Async<OutboundTrigger>(),
            ("mesh_name", EncodeMesh),
            ("target_rid", Present),
            ("flow_id", Present),
            ("actor_id", EncodeActorId),
            ("correlation_id", Present)
        ),
        ["actor join"] = new(
            "actor",
            "request",
            host =>
                host.InActorAsync(actor =>
                {
                    actor.JoinSpot(EncodeSpotId, Refused()).Defer();
                    return ValueTask.CompletedTask;
                }),
            ("mesh_name", EncodeMesh),
            ("actor_id", EncodeActorId),
            ("spot_id", EncodeSpotId),
            ("flow_id", Present)
        ),
        ["spot context publish"] = new(
            "spot",
            "send",
            host =>
                host.InSpotAsync(spot =>
                    spot.Outbound.Publish(EncodeMeshChannel, EncodeTopic, Refused()).Async()
                ),
            ("channel_name", EncodeMeshChannel),
            ("topic", EncodeTopic),
            ("flow_id", Present)
        ),
        ["spot context mesh channel send"] = new(
            "channel",
            "send",
            host =>
                host.InSpotAsync(spot =>
                    spot.Outbound.SendToChannel(EncodeMeshChannel, Refused()).Async()
                ),
            ("channel_name", EncodeMeshChannel),
            ("channel_route_kind", "route_mesh"),
            ("flow_id", Present)
        ),
        ["spot context mesh channel request"] = new(
            "channel",
            "request",
            host =>
                host.InSpotAsync(spot =>
                    Reply(spot.Outbound.RequestToChannel(EncodeMeshChannel, Refused()))
                ),
            ("channel_name", EncodeMeshChannel),
            ("channel_route_kind", "route_mesh"),
            ("correlation_id", Present),
            ("flow_id", Present)
        ),
        ["spot context client-server request"] = new(
            "channel",
            "request",
            host =>
                host.InSpotAsync(spot =>
                    Reply(spot.Outbound.RequestToChannel(EncodeWork, Refused()))
                ),
            ("channel_name", EncodeWork),
            ("channel_route_kind", "client_server"),
            ("correlation_id", Present),
            ("flow_id", Present)
        ),
        ["session push"] = new(
            "stream",
            "send",
            host => host.InSessionAsync(session => session.Client.Send(Refused()).Async()),
            ("stream_session_id", Present),
            ("flow_id", Present)
        ),
        ["session reply"] = new(
            "stream",
            "response",
            host => host.InSessionAsync(session => session.Client.Reply(Refused()).Async()),
            ("stream_session_id", Present),
            ("correlation_id", Present),
            ("flow_id", Present)
        ),
        // The Actor receives a relayed packet under the name it arrived with.
        ["session relay"] = new(
            "stream",
            "request",
            host =>
                host.InSessionAsync(async session =>
                {
                    var actor = await host.BindActorAsync(session);
                    await actor.RelayAsync(ZLinkMessage.From(Refused()));
                }),
            ("stream_session_id", Present),
            ("actor_id", EncodeActorId),
            ("correlation_id", Present),
            ("flow_id", Present)
        )
        {
            Packet = nameof(OutboundTrigger),
        },
        ["bound session send"] = new(
            "stream",
            "send",
            async host =>
            {
                await host.InSessionAsync(async session => await host.BindActorAsync(session));
                await host.InActorAsync(actor => actor.BoundSession.Send(Refused()).Async());
            },
            ("stream_session_id", Present),
            ("actor_id", EncodeActorId),
            ("flow_id", Present)
        ),
    };

    public static TheoryData<string> EncodeRowNames()
    {
        var names = new TheoryData<string>();
        foreach (var name in EncodeRows.Keys)
            names.Add(name);
        return names;
    }

    [Theory]
    [MemberData(nameof(EncodeRowNames))]
    public async Task An_outbound_encode_failure_is_recorded_once(string name)
    {
        var row = EncodeRows[name];
        await using var host = await EncodeHost.StartAsync();
        using var flow = new FlowObservation(IsEncodePacket);

        var error = await Record.ExceptionAsync(async () => await row.Send(host));

        ProtobufInJsonTests.AssertRefusal(typeof(ListValue), error);
        MessageFlowDeliveryTests.WaitForDelivery();
        var failure = Assert.Single(
            flow.Events,
            activity => activity.OperationName == "zlink.dispatch_error"
        );
        AssertFailure(failure, "encode_error", "fail_caller");
        Assert.Equal(row.Surface, Tag(failure, "surface"));
        Assert.Equal(row.Kind, Tag(failure, "message_kind"));
        Assert.Equal(row.Packet, Tag(failure, "packet_name"));
        Assert.Null(Tag(failure, "phase"));
        Assert.Equal(error!.Message, Tag(failure, "error_message"));
        Assert.Contains(nameof(RefusedOutbound), Tag(failure, "error_message"));
        foreach (var (tag, value) in row.Tags)
        {
            var actual = Tag(failure, tag);
            Assert.False(string.IsNullOrEmpty(actual), tag);
            if (value != Present)
                Assert.Equal(value, actual);
        }
        Assert.DoesNotContain(
            flow.Events,
            activity =>
                activity.OperationName == "zlink.message_flow"
                && Tag(activity, "packet_name") == nameof(RefusedOutbound)
        );
        if (row.Packet != nameof(RefusedOutbound))
            Assert.DoesNotContain(flow.Events, activity => Tag(activity, "phase") == "sent");
    }

    [Fact]
    public async Task An_encode_failure_that_ends_the_handler_is_also_a_handler_failure()
    {
        await using var host = await EncodeHost.StartAsync();
        using var flow = new FlowObservation(IsEncodePacket);

        await host.InSpotAsync(
            spot => spot.Outbound.SendToChannel(EncodeMeshChannel, Refused()).Async(),
            rethrow: true
        );

        await WaitUntilAsync(() =>
            flow.Events.Any(activity => Tag(activity, "reason") == "handler_exception")
        );
        MessageFlowDeliveryTests.WaitForDelivery();
        var failures = flow
            .Events.Where(activity => activity.OperationName == "zlink.dispatch_error")
            .ToArray();
        Assert.Equal(2, failures.Length);
        var encode = Assert.Single(
            failures,
            activity => Tag(activity, "packet_name") == nameof(RefusedOutbound)
        );
        var handler = Assert.Single(
            failures,
            activity => Tag(activity, "packet_name") == nameof(OutboundTrigger)
        );
        AssertFailure(encode, "encode_error", "fail_caller");
        AssertFailure(handler, "handler_exception", "drop");
        Assert.Equal(Tag(encode, "error_message"), Tag(handler, "error_message"));
        var dispatched = Assert.Single(
            flow.Events,
            activity => Tag(activity, "phase") == "dispatched"
        );
        Assert.False(string.IsNullOrEmpty(Tag(dispatched, "flow_id")));
        Assert.Equal(Tag(dispatched, "flow_id"), Tag(encode, "flow_id"));
        Assert.Equal(Tag(dispatched, "flow_id"), Tag(handler, "flow_id"));
    }

    private static bool IsEncodePacket(Activity activity) =>
        Tag(activity, "packet_name") is nameof(RefusedOutbound) or nameof(OutboundTrigger);

    private static RefusedOutbound Refused() => new("refused", ProtobufInJsonTests.Message());

    private static async ValueTask Reply(IZLinkRequestCall call) =>
        await call.Async<OutboundTrigger>();

    private static async ValueTask Reply(IZLinkSpotRequestCall call) =>
        await call.Async<OutboundTrigger>();

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition())
            await Task.Delay(10, timeout.Token);
    }

    private sealed record EncodeRow(
        string Surface,
        string Kind,
        Func<EncodeHost, ValueTask> Send,
        params (string Tag, string Value)[] Tags
    )
    {
        public string Packet { get; init; } = nameof(RefusedOutbound);
    }

    public sealed record RefusedOutbound(string Name, ListValue? Body);

    public sealed record OutboundTrigger(string Name);

    // Runs one test action inside the handler that receives the next trigger.
    public sealed class EncodeProbe
    {
        private Func<object, ValueTask>? _action;
        private bool _rethrow;
        private TaskCompletionSource<Exception?> _outcome = new();

        internal Task<Exception?> Next(Func<object, ValueTask> action, bool rethrow)
        {
            _outcome = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _rethrow = rethrow;
            Volatile.Write(ref _action, action);
            return _outcome.Task;
        }

        internal async ValueTask RunAsync(object context)
        {
            if (Interlocked.Exchange(ref _action, null) is not { } action)
                return;
            try
            {
                await action(context);
                _outcome.SetResult(null);
            }
            catch (Exception failure)
            {
                _outcome.SetResult(failure);
                if (_rethrow)
                    throw;
            }
        }
    }

    private sealed class EncodeHost(IHost host, EncodeProbe probe) : IAsyncDisposable
    {
        private IZlinkStreamConnector? _connector;

        internal IZLinkRouteClient Routes => Get<IZLinkRouteClient>();
        internal IZLinkSpotClient Spots => Get<IZLinkSpotClient>();
        internal IZLinkActorClient Actors => Get<IZLinkActorClient>();
        internal RoutingId NodeRid =>
            Get<ZLinkFrameworkRuntime>().GetMeshNodeRuntime(EncodeMesh).Node.RoutingId;

        internal T Get<T>()
            where T : notnull => host.Services.GetRequiredService<T>();

        internal static async Task<EncodeHost> StartAsync()
        {
            var probe = new EncodeProbe();
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(probe);
            builder.Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
                options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
                options.AddRelocationStore(new InMemoryRelocationStore());
                options.AddClientServerChannel(EncodeWork).Client();
                options.AddFanoutChannel(EncodeEvents).EnablePublisher();
                var mesh = options.AddRouteMesh(EncodeMesh).Listen("tcp://127.0.0.1:0");
                mesh.Channel(EncodeMeshChannel).Client();
                mesh.Objects()
                    .Server()
                    .AddEntrySpot<EncodeEntrySpot>()
                    .AddActorFactory<EncodeActor, EncodeActorFactory>(
                        EncodeActorType,
                        factory => factory.DisableRelocation()
                    )
                    .AddSpotFactory<EncodeSpot>(
                        EncodeSpotType,
                        factory => factory.DisableRelocation()
                    )
                    .AddInstanceSpotFactory<EncodeInstanceSpot>(
                        EncodeInstanceType,
                        factory => factory.DisableRelocation()
                    );
                options
                    .AddStreamNode("encode-stream")
                    .Bind("tcp://127.0.0.1:0")
                    .EnableActorDispatch()
                    .AddSession<EncodeSession>();
            });
            var started = new EncodeHost(builder.Build(), probe);
            try
            {
                await started.PrepareAsync();
                return started;
            }
            catch
            {
                await started.DisposeAsync();
                throw;
            }
        }

        private async Task PrepareAsync()
        {
            await host.StartAsync();
            await Get<IZLinkSpotManager>()
                .GetOrCreate(EncodeSpotId, EncodeSpotType)
                .InMesh(EncodeMesh)
                .Async();
            await Get<IZLinkActorManager>()
                .GetOrCreate(EncodeActorId, EncodeActorType)
                .InMesh(EncodeMesh)
                .Async();
            await RunAsync(
                _ => ValueTask.CompletedTask,
                () =>
                    Spots
                        .SendToSpot(EncodeInstanceId, new OutboundTrigger("activate"))
                        .InstanceSpot(EncodeInstanceType)
                        .InMesh(EncodeMesh)
                        .Async()
            );
        }

        internal ValueTask InSpotAsync(
            Func<IZLinkSpotContext, ValueTask> action,
            bool rethrow = false
        ) =>
            RunAsync(
                context => action((IZLinkSpotContext)context),
                () => Spots.SendToSpot(EncodeSpotId, new OutboundTrigger("spot")).Async(),
                rethrow
            );

        internal ValueTask InActorAsync(Func<IZLinkActorContext, ValueTask> action) =>
            RunAsync(
                context => action((IZLinkActorContext)context),
                () => Actors.SendToActor(EncodeActorId, new OutboundTrigger("actor")).Async()
            );

        internal ValueTask InSessionAsync(Func<IZLinkSessionContext, ValueTask> action) =>
            RunAsync(
                context => action((IZLinkSessionContext)context),
                async () =>
                {
                    var connector = await ConnectAsync();
                    // The session answers after the action or not at all.
                    _ = Record.ExceptionAsync(async () =>
                        await connector
                            .Request(new OutboundTrigger("session"))
                            .Async<OutboundTrigger>()
                    );
                }
            );

        internal async ValueTask<IZLinkSessionActor> BindActorAsync(IZLinkSessionContext session)
        {
            var found = await Get<IZLinkActorManager>()
                .GetOrCreate(EncodeActorId, EncodeActorType)
                .InMesh(EncodeMesh)
                .Async();
            return await session.Actors.BindAsync(
                Assert.IsType<ZLinkActorCreateResult.Existing>(found).Actor
            );
        }

        // Throws what the action threw; with `rethrow` the handler fails with it instead.
        private async ValueTask RunAsync(
            Func<object, ValueTask> action,
            Func<ValueTask> trigger,
            bool rethrow = false
        )
        {
            var outcome = probe.Next(action, rethrow);
            await trigger();
            var failure = await outcome.WaitAsync(TimeSpan.FromSeconds(10));
            if (failure is not null && !rethrow)
                throw failure;
        }

        private async ValueTask<IZlinkStreamConnector> ConnectAsync()
        {
            if (_connector is not null)
                return _connector;
            var endpoint = Get<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "encode-stream")
                .Endpoint;
            _connector = ZlinkStreamConnectorFactory.Create(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = new Uri(endpoint),
                    DispatchMode = ZlinkStreamDispatchMode.Immediate,
                    Reconnect = new() { Enabled = false },
                    Heartbeat = new() { Enabled = false },
                }
            );
            await _connector.Connect.Async();
            return _connector;
        }

        public async ValueTask DisposeAsync()
        {
            if (_connector is not null)
                await _connector.DisposeAsync();
            await host.StopAsync();
            host.Dispose();
        }
    }

    public sealed class EncodeSession(IZLinkSessionContext context, EncodeProbe probe)
        : IZLinkSession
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

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        ) => probe.RunAsync(Context);
    }

    public sealed class EncodeActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class EncodeActorFactory : IZLinkActorFactory<EncodeActor>
    {
        public ValueTask<EncodeActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new EncodeActor(context));
    }

    public sealed class EncodeEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<EncodeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<EncodeActorHandler, EncodeActor>();

        public ValueTask OnJoinedActorAsync(
            EncodeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            EncodeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    public sealed class EncodeActorHandler(EncodeProbe probe)
        : IZLinkEntrySpotActorSendHandler<EncodeEntrySpot, EncodeActor, OutboundTrigger>
    {
        public ValueTask HandleAsync(
            EncodeEntrySpot spot,
            EncodeActor actor,
            IZLinkMessageContext context,
            OutboundTrigger message,
            CancellationToken cancellationToken
        ) => probe.RunAsync(actor.Context);
    }

    public sealed class EncodeSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<EncodeSpotHandler>();
    }

    public sealed class EncodeSpotHandler(EncodeProbe probe)
        : IZLinkSpotPacketHandler<EncodeSpot, OutboundTrigger>
    {
        public ValueTask HandleAsync(
            EncodeSpot spot,
            IZLinkMessageContext context,
            OutboundTrigger message,
            CancellationToken cancellationToken
        ) => probe.RunAsync(spot.Context);
    }

    public sealed class EncodeInstanceSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<EncodeInstanceHandler>();
    }

    public sealed class EncodeInstanceHandler(EncodeProbe probe)
        : IZLinkSpotPacketHandler<EncodeInstanceSpot, OutboundTrigger>
    {
        public ValueTask HandleAsync(
            EncodeInstanceSpot spot,
            IZLinkMessageContext context,
            OutboundTrigger message,
            CancellationToken cancellationToken
        ) => probe.RunAsync(spot.Context);
    }
}
