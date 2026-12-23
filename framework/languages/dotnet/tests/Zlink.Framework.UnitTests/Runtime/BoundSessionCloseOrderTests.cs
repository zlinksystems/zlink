using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;
using Systems.Zlink.Stream.Connector.Runtime.Transport;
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

    public static IEnumerable<object[]> ByteStreamTransports()
    {
        yield return ["tcp"];
        if (Systems.Zlink.Zlink.Has("tls"))
            yield return ["tls"];
    }

    // The byte stream delivers frames in order, so each reliable reply proves what happened to the
    // unreliable packet written before its request.
    [Theory]
    [MemberData(nameof(ByteStreamTransports))]
    [Trait("native", "true")]
    public async Task ConnectTokenDropsUnreliableMessagesUntilActorBind(string transport)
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
                .AddRouteMesh("token-unreliable")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<DEntry>();
            objects.AddActorFactory<DActor, DFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
            var stream = options.AddStreamNode("token-unreliable-clients");
            stream.AuthenticationPacketName = nameof(DTokenLogin);
            stream.ConnectTokenVerification = new(true, key, null, protocol, spot);
            stream
                .Bind($"{transport}://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<DUnreliableTokenSession>();
            if (transport == "tls")
                stream.SetTlsServer(
                    Path.Combine(certs, "server.crt"),
                    Path.Combine(certs, "server.key")
                );
        });
        var drops = 0;
        using var metrics = new MeterListener();
        metrics.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Name == "zlink.stream.unreliable.dropped")
                listener.EnableMeasurementEvents(instrument);
        };
        metrics.SetMeasurementEventCallback<long>(
            (_, count, _, _) => Interlocked.Add(ref drops, checked((int)count))
        );
        metrics.Start();
        using var app = builder.Build();
        await app.StartAsync();
        IZlinkStreamConnection? connection = null;
        try
        {
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await app
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .Create("unreliable-" + transport, "actor")
                    .InMesh("token-unreliable")
                    .Async()
            );
            DUnreliableTokenSession.Actor = created.Actor;
            DUnreliableTokenSession.Received.Clear();
            var token = ZLinkUdpConnectTokenIssuer.Issue(
                new ZLinkUdpConnectTokenKeys(key),
                protocol,
                42,
                spot,
                "match"u8,
                60
            );
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            connection = await ZlinkStreamTransportFactory.ConnectAsync(
                new ZlinkStreamConnectorOptions
                {
                    Endpoint = new Uri(
                        app.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                            .GetListenerStatus(ZLinkListenerKind.Stream, "token-unreliable-clients")
                            .Endpoint
                    ),
                    SkipServerCertificateValidation = true,
                },
                deadline.Token
            );
            var pushes = new List<int>();

            await WriteUnreliableAsync("Early");
            await RequestAsync("Barrier", 1, new Pong());
            Assert.Equal(new[] { "Barrier" }, DUnreliableTokenSession.Received.ToArray());
            Assert.Equal(1, Volatile.Read(ref drops));

            // The login handler pushes 1 before it binds and 2 after.
            await RequestAsync(nameof(DTokenLogin), 2, new DTokenLogin(token, 42));
            Assert.Equal(2, Volatile.Read(ref drops));

            await WriteUnreliableAsync("Late");
            await RequestAsync("Barrier", 3, new Pong());
            Assert.Equal(
                new[] { "Barrier", nameof(DTokenLogin), "Late", "Barrier" },
                DUnreliableTokenSession.Received.ToArray()
            );

            // The connection stays authenticated without a bound Actor. The handler pushes 3.
            await RequestAsync("Unbind", 4, new Pong());
            DUnreliableTokenSession.Received.Clear();
            await WriteUnreliableAsync("Unbound");
            await RequestAsync("Barrier", 5, new Pong());
            Assert.Equal(
                new[] { "Unbound", "Barrier" },
                DUnreliableTokenSession.Received.ToArray()
            );
            while (pushes.Count < 2)
                await ReadAsync();
            Assert.Equal(new[] { 2, 3 }, pushes.Order());
            Assert.Equal(2, Volatile.Read(ref drops));

            async Task WriteAsync(ZlinkStreamHeader header, byte[] payload) =>
                await connection!.WriteAsync(
                    ZLinkStreamFrameCodec.Encode(
                        ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                        payload
                    ),
                    deadline.Token
                );

            Task WriteUnreliableAsync(string name) =>
                WriteAsync(
                    new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Unreliable,
                        ZlinkStreamCodec.Json,
                        ZlinkStreamHeaderFlags.None,
                        null,
                        name,
                        ZlinkStreamMetadata.Empty,
                        Channel: 7,
                        BindingGeneration: 0
                    ),
                    "{}"u8.ToArray()
                );

            async Task RequestAsync<T>(string name, ulong sequence, T body)
            {
                await WriteAsync(
                    new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Request,
                        ZlinkStreamCodec.Json,
                        ZlinkStreamHeaderFlags.HasRequestSeq,
                        new ZlinkStreamRequestSeq(sequence),
                        name,
                        ZlinkStreamMetadata.Empty
                    ),
                    ZLinkFrameworkJsonPayloadCodec.Serialize(body)
                );
                ZlinkStreamMessageKind kind;
                do
                    kind = await ReadAsync();
                while (kind is ZlinkStreamMessageKind.Control or ZlinkStreamMessageKind.Unreliable);
                Assert.Equal(ZlinkStreamMessageKind.Response, kind);
            }

            async Task<ZlinkStreamMessageKind> ReadAsync()
            {
                var frame = await connection!.ReadFrameAsync(deadline.Token);
                var kind = ZLinkStreamProtocolDefaults.DecodeHeader(frame.Header).Kind;
                if (kind == ZlinkStreamMessageKind.Unreliable)
                    pushes.Add(
                        JsonDocument
                            .Parse(frame.Payload)
                            .RootElement.EnumerateObject()
                            .Single()
                            .Value.GetInt32()
                    );
                return kind;
            }
        }
        finally
        {
            if (connection is not null)
                await connection.CloseAsync(CancellationToken.None);
            await app.StopAsync();
        }
    }

    // How the handler ends decides the authentication. The first connection binds the Actor and its
    // handler then throws. With replaced, another connection binds the same Actor before that.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("native", "true")]
    public async Task ConnectTokenAuthenticationFollowsItsHandler(bool replaced)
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
                .AddRouteMesh("token-failure")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<DEntry>();
            objects.AddActorFactory<DActor, DFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
            var stream = options.AddStreamNode("token-failure-clients");
            stream.AuthenticationPacketName = nameof(DTokenAttempt);
            stream.ConnectTokenVerification = new(true, key, null, protocol, spot);
            stream
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<DFailedTokenSession>();
        });
        using var app = builder.Build();
        await app.StartAsync();
        try
        {
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await app
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .Create("failed-token-player", "actor")
                    .InMesh("token-failure")
                    .Async()
            );
            var actor = DFactory.CurrentActor;
            DFailedTokenSession.Reset(created.Actor);
            var endpoint = new Uri(
                app.Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .GetListenerStatus(ZLinkListenerKind.Stream, "token-failure-clients")
                    .Endpoint
            );
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            using var first = new TcpClient();
            await first.ConnectAsync(endpoint.Host, endpoint.Port, deadline.Token);
            var token = Issue();
            await SendRawRequestAsync(
                first.GetStream(),
                new DTokenAttempt(token, Fail: true),
                1,
                deadline.Token
            );
            await DFailedTokenSession.Bound.Task.WaitAsync(deadline.Token);

            if (replaced)
            {
                using var second = new TcpClient();
                await second.ConnectAsync(endpoint.Host, endpoint.Port, deadline.Token);
                await SendRawRequestAsync(
                    second.GetStream(),
                    new DTokenAttempt(Issue(), Fail: false),
                    1,
                    deadline.Token
                );
                await ReadUntilAsync(second, ZlinkStreamMessageKind.Response);
                DFailedTokenSession.Continue.TrySetResult();
                // The replacement callback runs after the failed handler of the same session.
                await DFailedTokenSession.Replaced.Task.WaitAsync(deadline.Token);
                await AssertPushArrivesAsync(second);
                return;
            }

            DFailedTokenSession.Continue.TrySetResult();
            Assert.Equal(
                [ZlinkStreamMessageKind.Error],
                await ReadUntilAsync(first, ZlinkStreamMessageKind.Error)
            );
            Assert.Equal(1, Volatile.Read(ref actor.DisconnectCount));
            // The Actor has no bound session, so both pushes fail or are dropped before the wire.
            _ = await Record.ExceptionAsync(() => PushAsync(unreliable: false));
            _ = await Record.ExceptionAsync(() => PushAsync(unreliable: true));
            await SendRawRequestAsync(first.GetStream(), new Pong(), 2, deadline.Token);
            Assert.Equal(
                [ZlinkStreamMessageKind.Response],
                await ReadUntilAsync(first, ZlinkStreamMessageKind.Response)
            );

            await SendRawRequestAsync(
                first.GetStream(),
                new DTokenAttempt(token, Fail: false, CatchFailedBind: true),
                3,
                deadline.Token
            );
            Assert.Equal(
                [ZlinkStreamMessageKind.Response],
                await ReadUntilAsync(first, ZlinkStreamMessageKind.Response)
            );
            await AssertPushArrivesAsync(first);

            // The caught bind failure did not decide the authentication: its token is spent.
            await AssertSpentAsync(token);

            // The Actor has no handler for the relayed request, so its Error reply answers the
            // client. The session handler still ends normally and the authentication succeeds.
            var relayedToken = Issue();
            using var relayed = new TcpClient();
            await relayed.ConnectAsync(endpoint.Host, endpoint.Port, deadline.Token);
            await SendRawRequestAsync(
                relayed.GetStream(),
                new DTokenAttempt(relayedToken, Fail: false, Relay: true),
                1,
                deadline.Token
            );
            await ReadUntilAsync(relayed, ZlinkStreamMessageKind.Error);
            // The session handles this request after the authentication has ended.
            await SendRawRequestAsync(relayed.GetStream(), new Pong(), 2, deadline.Token);
            await ReadUntilAsync(relayed, ZlinkStreamMessageKind.Response);
            await AssertPushArrivesAsync(relayed);
            await AssertSpentAsync(relayedToken);

            async Task AssertSpentAsync(byte[] used)
            {
                using var replay = new TcpClient();
                await replay.ConnectAsync(endpoint.Host, endpoint.Port, deadline.Token);
                await SendRawRequestAsync(
                    replay.GetStream(),
                    new DTokenAttempt(used, Fail: false),
                    1,
                    deadline.Token
                );
                Assert.Equal(
                    [ZlinkStreamMessageKind.Error],
                    await ReadUntilAsync(replay, ZlinkStreamMessageKind.Error)
                );
            }

            byte[] Issue() =>
                ZLinkUdpConnectTokenIssuer.Issue(
                    new ZLinkUdpConnectTokenKeys(key),
                    protocol,
                    42,
                    spot,
                    "match"u8,
                    60
                );

            Task PushAsync(bool unreliable)
            {
                var send = actor.Context.BoundSession.Send(new Pong());
                return (unreliable ? send.Unreliable(4) : send).Async().AsTask();
            }

            async Task AssertPushArrivesAsync(TcpClient peer)
            {
                await PushAsync(unreliable: true);
                await ReadUntilAsync(peer, ZlinkStreamMessageKind.Unreliable);
                await PushAsync(unreliable: false);
                await ReadUntilAsync(peer, ZlinkStreamMessageKind.Send);
            }

            // Returns the kinds received up to the wanted one, without Framework control frames.
            async Task<List<ZlinkStreamMessageKind>> ReadUntilAsync(
                TcpClient peer,
                ZlinkStreamMessageKind wanted
            )
            {
                var kinds = new List<ZlinkStreamMessageKind>();
                do
                {
                    var frame = await ReadRawFrameAsync(peer.GetStream(), deadline.Token);
                    Assert.NotNull(frame);
                    if (frame.Value.Header.Kind != ZlinkStreamMessageKind.Control)
                        kinds.Add(frame.Value.Header.Kind);
                } while (kinds.Count == 0 || kinds[^1] != wanted);
                return kinds;
            }
        }
        finally
        {
            DFailedTokenSession.Continue.TrySetResult();
            await app.StopAsync();
        }
    }

    public static IEnumerable<object[]> TokenNodePairs()
    {
        yield return ["tcp", "ws"];
        if (Systems.Zlink.Zlink.Has("tls"))
            yield return ["tls", "wss"];
        yield return ["udp", "wss"];
    }

    // One consumption record per server instance, so a token
    // committed on one STREAM node is spent on every node of the same Spot address and key.
    [SkippableTheory]
    [MemberData(nameof(TokenNodePairs))]
    [Trait("native", "true")]
    public async Task ConnectTokenSpentAcrossStreamNodesOfOneRuntime(string first, string second)
    {
        Skip.If(
            first == "udp" && Environment.GetEnvironmentVariable("ZLINK_STREAM_QUIC_TEST") != "1",
            "Set ZLINK_STREAM_QUIC_TEST=1 with the QUIC Core and client libraries."
        );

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
        Uri? fallbackEndpoint = null;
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
                if (transport == "udp")
                {
                    using var fallbackSocket = new TcpListener(IPAddress.Loopback, 0);
                    fallbackSocket.Start();
                    var port = ((IPEndPoint)fallbackSocket.LocalEndpoint).Port;
                    fallbackEndpoint = new Uri($"tls://127.0.0.1:{port}");
                    stream.SetFallbackEndpoint(fallbackEndpoint.ToString());
                }
                if (transport is "udp" or "tls" or "wss")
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
        var opened = new List<IZlinkStreamConnection>();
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
            async Task<ZlinkStreamMessageKind> LoginAsync(string transport, Uri? alternate = null)
            {
                var phase = "locate";
                var clock = System.Diagnostics.Stopwatch.StartNew();
                var endpoint =
                    alternate
                    ?? new Uri(
                        runtime
                            .GetListenerStatus(ZLinkListenerKind.Stream, "token-" + transport)
                            .Endpoint
                    );
                Assert.Equal(transport, endpoint.Scheme);
                try
                {
                    phase = "connect";
                    var connection =
                        transport == "udp"
                            ? await UdpStreamConnection.ConnectAsync(
                                ZlinkUdpNativeClient.Create(
                                    endpoint,
                                    Path.Combine(certs, "ca.crt"),
                                    "localhost"
                                ),
                                deadline.Token
                            )
                            : await ZlinkStreamTransportFactory.ConnectAsync(
                                new ZlinkStreamConnectorOptions
                                {
                                    Endpoint = endpoint,
                                    SkipServerCertificateValidation = true,
                                },
                                deadline.Token
                            );
                    opened.Add(connection);
                    async Task<ZlinkStreamMessageKind> RequestAsync(string name, ulong sequence)
                    {
                        phase = sequence == 1 ? "send login" : "send " + name;
                        var header = new ZlinkStreamHeader(
                            ZlinkStreamMessageKind.Request,
                            ZlinkStreamCodec.Json,
                            ZlinkStreamHeaderFlags.HasRequestSeq,
                            new ZlinkStreamRequestSeq(sequence),
                            name,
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
                        phase = sequence == 1 ? "read reply" : "read " + name;
                        while (true)
                        {
                            var frame = await connection.ReadFrameAsync(deadline.Token);
                            var kind = ZLinkStreamProtocolDefaults.DecodeHeader(frame.Header).Kind;
                            if (kind != ZlinkStreamMessageKind.Control)
                                return kind;
                        }
                    }

                    var login = await RequestAsync(nameof(DTokenNodeLogin), 1);
                    if (transport == "udp" && login == ZlinkStreamMessageKind.Response)
                        Assert.Equal(
                            ZlinkStreamMessageKind.Response,
                            await RequestAsync("Barrier", 2)
                        );
                    return login;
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
            if (fallbackEndpoint is not null)
                Assert.Equal(
                    ZlinkStreamMessageKind.Error,
                    await LoginAsync("tls", fallbackEndpoint)
                );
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

public sealed record DTokenAttempt(
    byte[] Token,
    bool Fail,
    bool CatchFailedBind = false,
    bool Relay = false
);

public sealed class DFailedTokenSession(IZLinkSessionContext context) : IZLinkSession
{
    private static ActorRef _actor;
    internal static TaskCompletionSource Bound { get; private set; } = new();
    internal static TaskCompletionSource Continue { get; private set; } = new();
    internal static TaskCompletionSource Replaced { get; private set; } = new();
    public IZLinkSessionContext Context { get; } = context;

    internal static void Reset(ActorRef actor)
    {
        _actor = actor;
        Bound = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Continue = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Replaced = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnActorBindingReplacedAsync(string actorId, CancellationToken ct)
    {
        Replaced.TrySetResult();
        return ValueTask.CompletedTask;
    }

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage message,
        CancellationToken ct
    )
    {
        if (dispatch.PacketName == nameof(DTokenAttempt))
        {
            var attempt = message.Decode<DTokenAttempt>();
            if (!Context.ConnectTokens.TryVerify(attempt.Token, 42, out _))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "Authentication failed."
                );
            if (attempt.CatchFailedBind)
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    Context.Actors.BindAsync(_actor, new CancellationToken(canceled: true)).AsTask()
                );
            var bound = await Context.Actors.BindAsync(_actor, ct);
            if (attempt.Relay)
            {
                await bound.RelayAsync(message);
                return;
            }
            if (attempt.Fail)
            {
                Bound.TrySetResult();
                await Continue.Task;
                throw new InvalidOperationException("Authentication handler failed.");
            }
        }
        await Context.Client.Reply(new Pong()).Async();
    }
}

public sealed record DUnreliablePush(int Value);

public sealed class DUnreliableTokenSession(IZLinkSessionContext context) : IZLinkSession
{
    internal static ActorRef Actor;
    internal static readonly System.Collections.Concurrent.ConcurrentQueue<string> Received = new();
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
        Received.Enqueue(dispatch.PacketName);
        if (dispatch.PacketName == nameof(DTokenLogin))
        {
            var login = message.Decode<DTokenLogin>();
            await Context.Client.Send(new DUnreliablePush(1)).Unreliable(1).Async();
            if (!Context.ConnectTokens.TryVerify(login.Token, login.ClientId, out _))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "Authentication failed."
                );
            await Context.Actors.BindAsync(Actor, ct);
            await Context.Client.Send(new DUnreliablePush(2)).Unreliable(2).Async();
        }
        if (dispatch.PacketName == "Unbind")
        {
            await Context.Actors.Bound.Single().NotifyDisconnectedAsync(ct);
            if (Context.Actors.Bound.Count != 0)
                throw new InvalidOperationException("The Actor is still bound.");
            await Context.Client.Send(new DUnreliablePush(3)).Unreliable(3).Async();
        }
        if (dispatch.CanReply)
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
        if (dispatch.PacketName == "Barrier")
        {
            await Context.Client.Reply(new Pong()).Async();
            return;
        }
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
