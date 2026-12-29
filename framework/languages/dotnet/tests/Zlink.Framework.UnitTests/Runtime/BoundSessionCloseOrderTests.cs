using System.Buffers.Binary;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.BoundSessionDisconnect;

public sealed class BoundSessionCloseOrderTests
{
    [Fact]
    [Trait("native", "true")]
    public async Task ConnectTokenStreamBindConcurrentAndReplay()
    {
        var key = "test-only UDP issuer fixture key"u8.ToArray();
        const ulong protocol = 0x11223344556677;
        const string spot = "127.0.0.1:4000";
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            var objects = options
                .AddRouteMesh("token-bind")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<DEntry>();
            objects.AddActorFactory<DActor, DFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
            var stream = options.AddStreamNode("token-clients");
            stream.AuthenticationPacketName = nameof(DTokenLogin);
            stream.ConnectTokenVerification = new(true, key, null, protocol, spot);
            stream.Bind("tcp://127.0.0.1:0").EnableActorDispatch().AddSession<DTokenSession>();
        });
        using var app = builder.Build();
        await app.StartAsync();
        try
        {
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await app
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .Create("token-player", "actor")
                    .InMesh("token-bind")
                    .Async()
            );
            DTokenSession.Actor = created.Actor;
            DTokenSession.BindCount = 0;
            var token = ZLinkUdpConnectTokenIssuer.Issue(
                new ZLinkUdpConnectTokenKeys(key),
                protocol,
                42,
                spot,
                "match"u8,
                60
            );
            var endpoint = new Uri(
                app.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .GetListenerStatus(ZLinkListenerKind.Stream, "token-clients")
                    .Endpoint
            );
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            async Task<(TcpClient Peer, ZlinkStreamMessageKind Kind)> AttemptAsync()
            {
                var peer = new TcpClient();
                await peer.ConnectAsync(endpoint.Host, endpoint.Port, deadline.Token);
                await SendRawRequestAsync(
                    peer.GetStream(),
                    new DTokenLogin(token, 42),
                    1,
                    deadline.Token
                );
                while (await ReadRawFrameAsync(peer.GetStream(), deadline.Token) is { } frame)
                    if (frame.Header.Kind != ZlinkStreamMessageKind.Control)
                        return (peer, frame.Header.Kind);
                peer.Dispose();
                throw new InvalidOperationException("Authentication ended without a response.");
            }
            var results = await Task.WhenAll(AttemptAsync(), AttemptAsync());
            try
            {
                Assert.Single(results, result => result.Kind == ZlinkStreamMessageKind.Response);
                Assert.Single(results, result => result.Kind == ZlinkStreamMessageKind.Error);
                Assert.Equal(1, Volatile.Read(ref DTokenSession.BindCount));
                var replay = await AttemptAsync();
                try
                {
                    Assert.Equal(ZlinkStreamMessageKind.Error, replay.Kind);
                    Assert.Equal(1, Volatile.Read(ref DTokenSession.BindCount));
                }
                finally
                {
                    replay.Peer.Dispose();
                }
            }
            finally
            {
                foreach (var result in results)
                    result.Peer.Dispose();
            }
        }
        finally
        {
            await app.StopAsync();
        }
    }

    public static IEnumerable<object[]> TokenNodePairs()
    {
        yield return ["tcp", "ws"];
        if (Systems.Zlink.Zlink.Has("tls"))
            yield return ["tls", "wss"];
    }

    // 02-udp-transport.md:87,115: one consumption record per server instance, so a token
    // committed on one STREAM node is spent on every node of the same Spot address and key.
    [Theory]
    [MemberData(nameof(TokenNodePairs))]
    [Trait("native", "true")]
    public async Task ConnectTokenSpentAcrossStreamNodesOfOneRuntime(string first, string second)
    {
        var key = "test-only UDP issuer fixture key"u8.ToArray();
        const ulong protocol = 0x11223344556677;
        const string spot = "127.0.0.1:4000";
        var certs = Path.Combine(
            Zlink.Framework.Tests.Common.FrameworkTestEnvironment.GetRepoRoot(),
            "bindings",
            "dotnet",
            "tests",
            "certs"
        );
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            var objects = options
                .AddRouteMesh("token-nodes")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<DEntry>();
            objects.AddActorFactory<DActor, DFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
            // Each STREAM node needs its own session type.
            void AddNode<TSession>(string transport)
                where TSession : DTokenNodeSession
            {
                var stream = options.AddStreamNode("token-" + transport);
                stream.AuthenticationPacketName = nameof(DTokenNodeLogin);
                stream.ConnectTokenVerification = new(true, key, null, protocol, spot);
                stream
                    .Bind($"{transport}://127.0.0.1:0")
                    .EnableActorDispatch()
                    .AddSession<TSession>();
                if (transport is "tls" or "wss")
                    stream.SetTlsServer(
                        Path.Combine(certs, "server.crt"),
                        Path.Combine(certs, "server.key")
                    );
            }
            AddNode<DTokenFirstSession>(first);
            AddNode<DTokenSecondSession>(second);
        });
        using var app = builder.Build();
        await app.StartAsync();
        var opened =
            new List<Systems.Zlink.Stream.Connector.Runtime.Transport.IZlinkStreamConnection>();
        try
        {
            var actors = app.Services.GetRequiredService<IZLinkActorManager>();
            foreach (var transport in new[] { first, second })
            {
                var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                    await actors.Create("token-" + transport, "actor").InMesh("token-nodes").Async()
                );
                DTokenNodeSession.Actors[transport] = created.Actor;
            }
            DTokenNodeSession.Accepted = 0;
            var token = ZLinkUdpConnectTokenIssuer.Issue(
                new ZLinkUdpConnectTokenKeys(key),
                protocol,
                42,
                spot,
                "match"u8,
                60
            );
            var runtime = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            // A stalled login reports which phase stalled and the pool state, so a
            // slow machine (starved thread pool) is told apart from a listener
            // that never answers. The deadline and what is asserted are unchanged.
            async Task<ZlinkStreamMessageKind> LoginAsync(string transport)
            {
                var phase = "locate";
                var clock = System.Diagnostics.Stopwatch.StartNew();
                var endpoint = new Uri(
                    runtime
                        .GetListenerStatus(ZLinkListenerKind.Stream, "token-" + transport)
                        .Endpoint
                );
                try
                {
                    phase = "connect";
                    var connection = await ZlinkStreamTransportFactory.ConnectAsync(
                        new ZlinkStreamConnectorOptions
                        {
                            Endpoint = endpoint,
                            SkipServerCertificateValidation = true,
                        },
                        deadline.Token
                    );
                    opened.Add(connection);
                    phase = "send login";
                    var header = new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Request,
                        ZlinkStreamCodec.Json,
                        ZlinkStreamHeaderFlags.HasRequestSeq,
                        new ZlinkStreamRequestSeq(1),
                        nameof(DTokenNodeLogin),
                        ZlinkStreamMetadata.Empty
                    );
                    await connection.WriteAsync(
                        ZLinkStreamFrameCodec.Encode(
                            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                            ZLinkFrameworkJsonPayloadCodec.Serialize(
                                new DTokenNodeLogin(token, 42, transport)
                            )
                        ),
                        deadline.Token
                    );
                    phase = "read reply";
                    while (true)
                    {
                        var frame = await connection.ReadFrameAsync(deadline.Token);
                        var kind = ZLinkStreamProtocolDefaults.DecodeHeader(frame.Header).Kind;
                        if (kind != ZlinkStreamMessageKind.Control)
                            return kind;
                    }
                }
                catch (OperationCanceledException canceled) when (deadline.IsCancellationRequested)
                {
                    throw new TimeoutException(
                        $"{transport} login stalled in '{phase}' for {clock.ElapsedMilliseconds} ms at {endpoint}; "
                            + $"thread pool: {ThreadPool.ThreadCount} threads, "
                            + $"{ThreadPool.PendingWorkItemCount} queued work items, "
                            + $"{Environment.ProcessorCount} processors",
                        canceled
                    );
                }
            }

            // The spec confirms a token only after the authentication handler returns, and a disconnect
            // before that releases it. The handler replies before it returns, so the first connection
            // stays open until the second login is decided; closing it on the first response races
            // with the confirmation and would release the token.
            Assert.Equal(ZlinkStreamMessageKind.Response, await LoginAsync(first));
            Assert.Equal(ZlinkStreamMessageKind.Error, await LoginAsync(second));
            Assert.Equal(1, Volatile.Read(ref DTokenNodeSession.Accepted));
        }
        finally
        {
            foreach (var connection in opened)
                await connection.CloseAsync(CancellationToken.None);
            await app.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Earlier_reply_or_push_precedes_close(bool push)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            o.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            var objects = o.AddRouteMesh("disconnect")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<DEntry>();
            objects.AddActorFactory<DActor, DFactory>("actor", f => f.DisableRelocation());
            o.AddStreamNode("clients")
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<DOrderedSession>();
        });
        using var app = builder.Build();
        await app.StartAsync();
        var traceDirectory = Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY");
        using var flow = traceDirectory is null
            ? null
            : new TestHostMessageFlowListener(Path.Combine(traceDirectory, $"ordered-{push}.flow"));
        var failures = new List<string>();
        try
        {
            var endpoint = app
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                .Endpoint;
            var actors = app.Services.GetRequiredService<IZLinkActorClient>();
            var actorManager = app.Services.GetRequiredService<IZLinkActorManager>();
            for (var iteration = 0; iteration < 40; iteration++)
            {
                var actor = "ordered:" + Guid.NewGuid();
                var created = await actorManager
                    .Create(actor, "actor")
                    .InMesh("disconnect")
                    .Async();
                var createdActor = Assert.IsType<ZLinkActorCreateResult.Created>(created);
                DOrderedSession.Actors[actor] = createdActor.Actor;
                using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                using var peer = new TcpClient();
                var address = new Uri(endpoint);
                await peer.ConnectAsync(address.Host, address.Port, deadline.Token);
                var stream = peer.GetStream();
                await SendRawRequestAsync(stream, new DLogin(actor), 1, deadline.Token);
                while (true)
                {
                    var login = await ReadRawFrameAsync(stream, deadline.Token);
                    Assert.NotNull(login);
                    if (login.Value.Header.Kind == ZlinkStreamMessageKind.Control)
                        continue;
                    Assert.True(
                        login.Value.Header.Kind == ZlinkStreamMessageKind.Response,
                        $"Unexpected login reply {login.Value.Header.Kind}: {System.Text.Encoding.UTF8.GetString(login.Value.Payload)}"
                    );
                    Assert.Equal(new ZlinkStreamRequestSeq(1), login.Value.Header.RequestSeq);
                    break;
                }
                // Raw reads measure frame/EOF order independently of connector callbacks.
                var pushSubmission = new TaskCompletionSource<Task>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var disconnectSubmission = new TaskCompletionSource<Task>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var handlerReached = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var continueHandler = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                DOrderedHandler.PushSubmitted = push
                    ? task => pushSubmission.TrySetResult(task)
                    : null;
                DOrderedHandler.DisconnectSubmitted = push
                    ? task => disconnectSubmission.TrySetResult(task)
                    : null;
                DOrderedHandler.BeforeReplyOrPush = async cancellationToken =>
                {
                    handlerReached.TrySetResult();
                    await continueHandler.Task.WaitAsync(cancellationToken);
                };
                try
                {
                    await SendRawRequestAsync(stream, new DOrdered(push), 2, deadline.Token);
                    await handlerReached.Task.WaitAsync(deadline.Token);
                    Task<Pong>? closeReply = null;
                    if (!push)
                    {
                        var close = actors.RequestToActor(actor, new DDrop()).Async<Pong>();
                        closeReply = close.AsTask();
                        await close.Admitted.AsTask().WaitAsync(deadline.Token);
                    }
                    continueHandler.TrySetResult();
                    var events = new List<string>();
                    while (await ReadRawFrameAsync(stream, deadline.Token) is { } received)
                    {
                        if (received.Header.Kind == ZlinkStreamMessageKind.Control)
                            continue;
                        if (
                            received.Header.Kind == ZlinkStreamMessageKind.Send
                            && received.Header.Name == nameof(Pong)
                        )
                        {
                            Assert.NotNull(
                                ZLinkFrameworkJsonPayloadCodec.Deserialize<Pong>(received.Payload)
                            );
                            events.Add("push");
                        }
                        else if (
                            received.Header.Kind == ZlinkStreamMessageKind.Response
                            && received.Header.RequestSeq == new ZlinkStreamRequestSeq(2)
                        )
                        {
                            Assert.NotNull(
                                ZLinkFrameworkJsonPayloadCodec.Deserialize<Pong>(received.Payload)
                            );
                            events.Add("reply");
                        }
                        else
                            events.Add(received.Header.Kind.ToString());
                    }
                    events.Add("eof");
                    var expected = push ? "push" : "reply";
                    var expectedPosition = events.IndexOf(expected);
                    var eofPosition = events.IndexOf("eof");
                    if (expectedPosition < 0 || eofPosition < 0 || expectedPosition >= eofPosition)
                        failures.Add(
                            $"iteration={iteration} expected={expected} before eof actual={string.Join(',', events)}"
                        );
                    if (closeReply is not null)
                        await closeReply.WaitAsync(deadline.Token);
                    if (push)
                    {
                        try
                        {
                            var send = await pushSubmission.Task.WaitAsync(deadline.Token);
                            await send.WaitAsync(deadline.Token);
                            var disconnect = await disconnectSubmission.Task.WaitAsync(
                                deadline.Token
                            );
                            await disconnect.WaitAsync(deadline.Token);
                        }
                        catch (Exception error)
                        {
                            failures.Add(
                                $"iteration={iteration} push/disconnect terminal: {error.GetType().Name}: {error.Message}"
                            );
                        }
                    }
                }
                finally
                {
                    continueHandler.TrySetResult();
                }
                DOrderedHandler.BeforeReplyOrPush = null;
                DOrderedHandler.PushSubmitted = null;
                DOrderedHandler.DisconnectSubmitted = null;
            }
        }
        finally
        {
            DOrderedHandler.BeforeReplyOrPush = null;
            DOrderedHandler.PushSubmitted = null;
            DOrderedHandler.DisconnectSubmitted = null;
            await app.StopAsync();
        }
        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    // Spec 04 §3: a packet that its session relays to an Actor on the same host is still a
    // job of the STREAM, so an Actor that falls behind stops the STREAM at the job count.
    // Each running handler has returned its permit at its first instruction.
    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task Relays_that_wait_for_an_Actor_stop_the_stream_at_the_job_count(
        ZLinkUserSpotExecutionMode? room
    )
    {
        const int limit = 2;
        const int packets = 12;
        var probe = DHoldProbe.Current = new DHoldProbe();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.ConfigureInboundDispatch().MaxQueuedApplicationJobs = limit;
            o.AddLocationStore(new ZLinkInMemoryProviderLocationStore());
            if (room == ZLinkUserSpotExecutionMode.PerActor)
                o.AddRelocationStore(new InMemoryRelocationStore());
            var objects = o.AddRouteMesh("disconnect")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<DEntry>();
            objects.AddActorFactory<DActor, DFactory>("actor", f => f.DisableRelocation());
            if (room is { } mode)
                objects.AddSpotFactory<DRoom>(
                    "room",
                    f =>
                    {
                        f.ExecutionMode(mode);
                        if (mode == ZLinkUserSpotExecutionMode.PerActor)
                            f.RecreateOnRelocation();
                        else
                            f.DisableRelocation();
                    }
                );
            o.AddStreamNode("clients")
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<DHoldSession>();
        });
        using var app = builder.Build();
        await app.StartAsync();
        try
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var actors = app.Services.GetRequiredService<IZLinkActorClient>();
            var manager = app.Services.GetRequiredService<IZLinkActorManager>();
            var actor = "relay:" + Guid.NewGuid();
            var created = await manager.Create(actor, "actor").InMesh("disconnect").Async();
            probe.Actor = Assert.IsType<ZLinkActorCreateResult.Created>(created).Actor;
            var idle = "idle:" + Guid.NewGuid();
            await manager.Create(idle, "actor").InMesh("disconnect").Async();
            var runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            var jobs = (await runtime.EnsureStartedStateAsync(deadline.Token)).ApplicationJobQueue;

            var endpoint = new Uri(
                app.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .GetListenerStatus(ZLinkListenerKind.Stream, "clients")
                    .Endpoint
            );
            using var peer = new TcpClient();
            await peer.ConnectAsync(endpoint.Host, endpoint.Port, deadline.Token);
            var stream = peer.GetStream();
            await SendRawRequestAsync(stream, new DLogin(actor), 1, deadline.Token);
            await ReadRawResponseAsync(stream, 1, deadline.Token);
            if (room is not null)
            {
                var name = "room:" + Guid.NewGuid();
                await app
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(name, "room")
                    .InMesh("disconnect")
                    .Async();
                await SendRawRequestAsync(stream, new DMove(name), 2, deadline.Token);
                await ReadRawResponseAsync(stream, 2, deadline.Token);
                while (
                    (await actors.RequestToActor(actor, new DWhere()).Async<DLocation>()).Spot
                    != name
                )
                    await Task.Delay(5, deadline.Token);
            }
            await UntilAsync(() => jobs.GetStatus().PermitsInUse == 0);

            for (var index = 0; index < packets; index++)
                await SendRawAsync(stream, new DHold(index), deadline.Token);
            // One handler runs and every other packet that the session relayed waits for it.
            // A relay never waits for a permit (spec 04 §3), so a packet the session has
            // already admitted could still be dispatched during the freeze assertions
            // below. The session holds dispatches past the stopped count behind a gate
            // instead, so the freeze is decided by the gate, not by timing.
            await UntilAsync(() =>
            {
                var now = jobs.GetStatus();
                return now.CapacityWaiters == 1
                    && probe.Started == 1
                    && now.QueuedApplicationJobs >= limit
                    && now.QueuedApplicationJobs == (ulong)(probe.Dispatched - probe.Started);
            });
            var stopped = jobs.GetStatus();
            Assert.InRange(stopped.QueuedApplicationJobs, (ulong)limit, (ulong)limit + 1);
            var dispatched = probe.Dispatched;
            // A call on this host is not a job of the STREAM.
            await actors.RequestToActor(idle, new DWhere()).Async<DLocation>();
            Assert.Equal(dispatched, probe.Dispatched);
            Assert.Equal(stopped.QueuedApplicationJobs, jobs.GetStatus().QueuedApplicationJobs);

            probe.Release.TrySetResult();
            probe.DispatchGate.TrySetResult();
            await UntilAsync(() => probe.Finished.Count == packets);
            Assert.Equal(Enumerable.Range(0, packets), probe.Finished);
            await UntilAsync(() => jobs.GetStatus().PermitsInUse == 0);
            Assert.Equal(0UL, jobs.JobMemoryBytes);

            async Task UntilAsync(Func<bool> condition)
            {
                while (!condition())
                {
                    if (deadline.IsCancellationRequested)
                        Assert.Fail(
                            $"dispatched={probe.Dispatched} started={probe.Started} "
                                + $"finished={probe.Finished.Count} {jobs.GetStatus()}"
                        );
                    await Task.Delay(5);
                }
            }
        }
        finally
        {
            probe.Release.TrySetResult();
            probe.DispatchGate.TrySetResult();
            await app.StopAsync();
        }
    }

    private static async Task ReadRawResponseAsync(
        NetworkStream stream,
        ulong sequence,
        CancellationToken ct
    )
    {
        while (true)
        {
            var frame = await ReadRawFrameAsync(stream, ct);
            Assert.NotNull(frame);
            if (frame.Value.Header.Kind is ZlinkStreamMessageKind.Control)
                continue;
            Assert.Equal(ZlinkStreamMessageKind.Response, frame.Value.Header.Kind);
            Assert.Equal(new ZlinkStreamRequestSeq(sequence), frame.Value.Header.RequestSeq);
            return;
        }
    }

    private static async Task SendRawAsync<T>(NetworkStream stream, T message, CancellationToken ct)
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            typeof(T).Name,
            ZlinkStreamMetadata.Empty
        );
        await stream.WriteAsync(
            ZLinkStreamFrameCodec.Encode(
                ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                ZLinkFrameworkJsonPayloadCodec.Serialize(message)
            ),
            ct
        );
    }

    private static async Task SendRawRequestAsync<T>(
        NetworkStream stream,
        T message,
        ulong sequence,
        CancellationToken ct
    )
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(sequence),
            typeof(T).Name,
            ZlinkStreamMetadata.Empty
        );
        var frame = ZLinkStreamFrameCodec.Encode(
            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
            ZLinkFrameworkJsonPayloadCodec.Serialize(message)
        );
        await stream.WriteAsync(frame, ct);
    }

    private static async Task<(ZlinkStreamHeader Header, byte[] Payload)?> ReadRawFrameAsync(
        NetworkStream stream,
        CancellationToken ct
    )
    {
        var prefix = new byte[ZLinkStreamFrameCodec.PrefixSize];
        if (await stream.ReadAsync(prefix.AsMemory(0, 1), ct) == 0)
            return null;
        await stream.ReadExactlyAsync(prefix.AsMemory(1), ct);
        var length = checked(
            prefix.Length
            + BinaryPrimitives.ReadUInt16BigEndian(prefix)
            + (int)BinaryPrimitives.ReadUInt32BigEndian(prefix.AsSpan(2))
        );
        Assert.InRange(length, prefix.Length, 65536);
        var frame = new byte[length];
        prefix.CopyTo(frame, 0);
        await stream.ReadExactlyAsync(frame.AsMemory(prefix.Length), ct);
        return DecodeRawFrame(frame);
    }

    private static (ZlinkStreamHeader Header, byte[] Payload) DecodeRawFrame(byte[] frame)
    {
        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var header, out var payload));
        return (ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()), payload.ToArray());
    }
}

public sealed record DTokenLogin(byte[] Token, ulong ClientId);

public sealed class DTokenSession(IZLinkSessionContext context) : IZLinkSession
{
    internal static ActorRef Actor;
    internal static int BindCount;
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
        var login = message.Decode<DTokenLogin>();
        if (!Context.ConnectTokens.TryVerify(login.Token, login.ClientId, out _))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                "Authentication failed."
            );
        await Context.Actors.BindAsync(Actor, ct);
        Interlocked.Increment(ref BindCount);
        await Context.Client.Reply(new Pong()).Async();
    }
}

public sealed record DTokenNodeLogin(byte[] Token, ulong ClientId, string Actor);

public sealed class DTokenFirstSession(IZLinkSessionContext context) : DTokenNodeSession(context);

public sealed class DTokenSecondSession(IZLinkSessionContext context) : DTokenNodeSession(context);

public abstract class DTokenNodeSession(IZLinkSessionContext context) : IZLinkSession
{
    internal static readonly System.Collections.Concurrent.ConcurrentDictionary<
        string,
        ActorRef
    > Actors = new();
    internal static int Accepted;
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
        var login = message.Decode<DTokenNodeLogin>();
        if (!Context.ConnectTokens.TryVerify(login.Token, login.ClientId, out _))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                "Authentication failed."
            );
        Interlocked.Increment(ref Accepted);
        await Context.Actors.BindAsync(Actors[login.Actor], ct);
        await Context.Client.Reply(new Pong()).Async();
    }
}

public sealed class DOrderedSession(IZLinkSessionContext context) : IZLinkSession
{
    internal static readonly System.Collections.Concurrent.ConcurrentDictionary<
        string,
        Systems.Zlink.ActorRef
    > Actors = new();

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
        if (dispatch.PacketName == nameof(DLogin))
        {
            var actor = message.Decode<DLogin>().Actor;
            if (!Actors.TryRemove(actor, out var actorRef))
                throw new InvalidOperationException($"No pre-created Actor ref for '{actor}'");
            await Context.Actors.BindAsync(actorRef, ct);
            await Context.Client.Reply(new Pong()).Async();
        }
        else
            await Context.Actors.Bound.Single().RelayAsync(message);
    }
}

public sealed record DOrdered(bool Push);

public sealed class DOrderedHandler
    : IZLinkEntrySpotActorRequestHandler<DEntry, DActor, DOrdered, Pong>
{
    public static Func<CancellationToken, ValueTask>? BeforeReplyOrPush { get; set; }
    public static Action<Task>? PushSubmitted { get; set; }
    public static Action<Task>? DisconnectSubmitted { get; set; }

    public async ValueTask<Pong> HandleAsync(
        DEntry spot,
        DActor actor,
        IZLinkMessageContext context,
        DOrdered request,
        CancellationToken ct
    )
    {
        if (BeforeReplyOrPush is { } beforeReplyOrPush)
            await beforeReplyOrPush(ct);
        if (request.Push)
        {
            var send = actor.Context.BoundSession.Send(new Pong()).Async().AsTask();
            PushSubmitted?.Invoke(send);
            var disconnect = actor.Context.BoundSession.DisconnectAsync(ct).AsTask();
            DisconnectSubmitted?.Invoke(disconnect);
        }
        return new();
    }
}

public sealed record DHold(int Index);

public sealed class DHoldProbe
{
    public static DHoldProbe Current { get; set; } = null!;
    private int _dispatched;
    private int _started;
    public ActorRef Actor { get; set; }
    public int Dispatched => Volatile.Read(ref _dispatched);
    public int Started => Volatile.Read(ref _started);
    public System.Collections.Concurrent.ConcurrentQueue<int> Finished { get; } = new();
    public TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Opened by the test after the freeze assertions. Dispatches past the
    // stopped count wait here (see DHoldSession.OnDispatchAsync).
    public TaskCompletionSource DispatchGate { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void CountDispatched() => Interlocked.Increment(ref _dispatched);

    public async ValueTask HoldAsync(int index)
    {
        Interlocked.Increment(ref _started);
        await Release.Task;
        Finished.Enqueue(index);
    }
}

public sealed class DHoldSession(IZLinkSessionContext context) : IZLinkSession
{
    private readonly DHoldProbe _probe = DHoldProbe.Current;
    private int _holdDispatches;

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
        if (dispatch.PacketName == nameof(DLogin))
        {
            await Context.Actors.BindAsync(_probe.Actor, ct);
            await Context.Client.Reply(new Pong()).Async();
            return;
        }
        if (dispatch.PacketName == nameof(DHold))
        {
            // The first three dispatches are the running handler plus the two
            // queued jobs at the limit; later ones wait for the gate so the
            // freeze assertions observe a fixed count.
            if (Interlocked.Increment(ref _holdDispatches) > 3)
                await _probe.DispatchGate.Task;
            _probe.CountDispatched();
        }
        await Context.Actors.Bound.Single().RelayAsync(message);
    }
}

public sealed class DEntryHoldHandler : IZLinkEntrySpotActorSendHandler<DEntry, DActor, DHold>
{
    public ValueTask HandleAsync(
        DEntry entrySpot,
        DActor actor,
        IZLinkMessageContext context,
        DHold message,
        CancellationToken cancellationToken
    ) => DHoldProbe.Current.HoldAsync(message.Index);
}

public sealed class DRoomHoldHandler : IZLinkSpotActorSendHandler<DRoom, DActor, DHold>
{
    public ValueTask HandleAsync(
        DRoom spot,
        DActor actor,
        IZLinkMessageContext context,
        DHold message,
        CancellationToken cancellationToken
    ) => DHoldProbe.Current.HoldAsync(message.Index);
}
