using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed partial class StreamSessionForcedCleanupTests
{
    [Theory]
    [InlineData("rejected", "valid")]
    [InlineData("rejected", "wrong_client")]
    [InlineData("rejected", "wrong_server")]
    [InlineData("rejected", "invalid")]
    [InlineData("exception", "valid")]
    [InlineData("no_bind", "valid")]
    [InlineData("bind_failure", "valid")]
    [InlineData("cancel", "valid")]
    [InlineData("disconnect", "valid")]
    [Trait("native", "true")]
    public async Task ConnectTokenStreamDispatchReleasesUncommittedReservation(
        string outcome,
        string tokenCase
    )
    {
        var key = "test-only UDP issuer fixture key"u8.ToArray();
        var protocol = 0x11223344556677UL;
        var spot = "127.0.0.1:4000";
        var verification = new ZLinkConnectTokenVerificationRuntime(
            new ZLinkConnectTokenVerificationOptions(true, key, null, protocol, spot),
            new ZLinkUdpConnectTokenRegistry(spot, DateTimeOffset.UtcNow.AddSeconds(-1))
        );
        var token = ZLinkUdpConnectTokenIssuer.Issue(
            new ZLinkUdpConnectTokenKeys(key),
            protocol,
            tokenCase == "wrong_client" ? 43UL : 42UL,
            tokenCase == "wrong_server" ? "127.0.0.1:4001" : spot,
            "match"u8,
            60
        );
        if (tokenCase == "invalid")
            token[100] ^= 1;
        var registration = new ZLinkFrameworkRegistration();
        var state = new ConnectTokenDispatchState(outcome);
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(state)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket();
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            socket,
            RoutingId.From("connect-token-stream"),
            typeof(ConnectTokenDispatchSession),
            static _ => { },
            "test",
            TimeProvider.System,
            connectTokenVerification: verification
        );
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            session.EnqueueConnected("tcp://local", "remote")
        );
        var admission = new ZLinkAuthenticationAdmission(
            new ZLinkAuthenticationAdmissionOptions("Login", 1, TimeSpan.Zero)
        ).TryAcquire(0)!;
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            "Login",
            ZlinkStreamMetadata.Empty
        );
        session.EnqueuePacket(
            Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
            Message.From(
                ZLinkStreamPacketPayloadCodec.EncodeJson(
                    new ConnectTokenRequest(token, 42),
                    typeof(ConnectTokenRequest)
                )
            ),
            decoded: header,
            authentication: admission
        );
        Assert.Equal(
            tokenCase == "valid",
            await state.Verified.Task.WaitAsync(TimeSpan.FromSeconds(2))
        );
        if (outcome == "rejected")
        {
            var frame = await socket.SentFrame.Task.WaitAsync(TimeSpan.FromSeconds(2));
            AssertGenericAuthenticationError(frame);
        }
        if (outcome == "cancel")
            await session.RequestForceStopForDrainAsync(CancellationToken.None);
        if (outcome == "disconnect")
        {
            var disposal = session.DisposeAsync().AsTask();
            try
            {
                await WaitUntilAsync(() => verification.Registry.Count == 0);
            }
            finally
            {
                state.Resume.TrySetResult();
                await disposal.WaitAsync(TimeSpan.FromSeconds(2));
            }
        }
        await WaitUntilAsync(() => verification.Registry.Count == 0);
        Assert.Equal(0, verification.Registry.Count);
    }

    [Theory]
    [InlineData("udp://127.0.0.1:4000", true)]
    [InlineData("udp://127.0.0.1:4000", false)]
    [InlineData("tls://127.0.0.1:4000", true)]
    [InlineData("tls://127.0.0.1:4000", false)]
    [Trait("native", "true")]
    public async Task ConnectTokenDropsUnreliableMessagesBeforeBind(string localAddr, bool verify)
    {
        var run = await RunUnreliableSessionAsync(
            localAddr,
            verify,
            ("Early", true),
            ("Hello", false),
            ("Login", false),
            ("Late", true),
            ("Barrier", false)
        );

        string[] expected = verify
            ? ["Hello", "Login", "Late", "Barrier"]
            : ["Early", "Hello", "Login", "Late", "Barrier"];
        Assert.Equal(expected, run.Received);
        // The handler sends update 1 before it binds and update 2 after.
        int[] sent = verify ? [2] : [1, 2];
        Assert.Equal(sent, run.Sent);
        Assert.Equal(verify ? 2 : 0, run.Drops);
    }

    [Fact]
    [Trait("native", "true")]
    public async Task ConnectTokenDropsUnreliableMessagesAgainAfterFailedAuthentication()
    {
        // FailedLogin binds and then throws. Push sends update 3.
        var run = await RunUnreliableSessionAsync(
            "tls://127.0.0.1:4000",
            true,
            ("FailedLogin", false),
            ("Dropped", true),
            ("Push", false),
            ("Login", false),
            ("Late", true),
            ("Push", false),
            ("Barrier", false)
        );

        Assert.Equal(
            new[] { "FailedLogin", "Push", "Login", "Late", "Push", "Barrier" },
            run.Received
        );
        Assert.Equal(new[] { 2, 2, 3 }, run.Sent);
        // Update 1 of both logins, the Dropped packet and the first Push.
        Assert.Equal(4, run.Drops);
    }

    private sealed record UnreliableRun(List<string> Received, int[] Sent, int Drops);

    // Every packet goes through the session's serial queue, so the Barrier packet arriving proves
    // that an unreliable packet queued before it was dropped rather than late.
    private static async Task<UnreliableRun> RunUnreliableSessionAsync(
        string localAddr,
        bool verify,
        params (string Name, bool Unreliable)[] packets
    )
    {
        var key = "test-only UDP issuer fixture key"u8.ToArray();
        const ulong protocol = 0x11223344556677;
        const string spot = "127.0.0.1:4000";
        var token = ZLinkUdpConnectTokenIssuer.Issue(
            new ZLinkUdpConnectTokenKeys(key),
            protocol,
            42,
            spot,
            "match"u8,
            60
        );
        var datagram = localAddr.StartsWith("udp:", StringComparison.Ordinal);
        var registration = new ZLinkFrameworkRegistration();
        var observed = new UdpReceiveObservation();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(observed)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var wire = new FakeUdpStream
        {
            ExpectedKind = datagram
                ? ZlinkStreamMessageKind.Send
                : ZlinkStreamMessageKind.Unreliable,
        };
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
        await using var session = await ZLinkStreamSessionRuntime.CreateAsync(
            provider,
            new TestStreamSocket { Udp = wire },
            RoutingId.From("connect-token-unreliable"),
            typeof(ConnectTokenUnreliableSession),
            static _ => { },
            "test",
            TimeProvider.System,
            connectTokenVerification: verify
                ? new ZLinkConnectTokenVerificationRuntime(
                    new ZLinkConnectTokenVerificationOptions(true, key, null, protocol, spot),
                    new ZLinkUdpConnectTokenRegistry(spot, DateTimeOffset.UtcNow.AddSeconds(-1))
                )
                : null
        );
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            session.EnqueueConnected(localAddr, "remote")
        );

        foreach (var (name, unreliable) in packets)
            Enqueue(name, unreliable);

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var received = new List<string>();
        do
            received.Add((await observed.Packets.Reader.ReadAsync(deadline.Token)).PacketName);
        while (received[^1] != "Barrier");
        return new(
            received,
            wire.Submissions.Select(static submission => submission.Update).ToArray(),
            Volatile.Read(ref drops)
        );

        void Enqueue(string name, bool unreliable)
        {
            var login = name.EndsWith("Login", StringComparison.Ordinal);
            var header = new ZlinkStreamHeader(
                login ? ZlinkStreamMessageKind.Request : ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Json,
                login ? ZlinkStreamHeaderFlags.HasRequestSeq : ZlinkStreamHeaderFlags.None,
                login ? new ZlinkStreamRequestSeq(1) : null,
                name,
                ZlinkStreamMetadata.Empty
            );
            session.EnqueuePacket(
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                Message.From(
                    ZLinkStreamPacketPayloadCodec.EncodeJson(
                        new ConnectTokenRequest(token, 42),
                        typeof(ConnectTokenRequest)
                    )
                ),
                decoded: header,
                authentication: login
                    ? new ZLinkAuthenticationAdmission(
                        new ZLinkAuthenticationAdmissionOptions("Login", 1, TimeSpan.Zero)
                    ).TryAcquire(0)
                    : null,
                unreliable: unreliable
                    ? new ZLinkStreamUnreliableMetadata(7, 0, FromUnreliableKind: !datagram)
                    : null
            );
        }
    }

    private static void AssertGenericAuthenticationError(byte[] frame)
    {
        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var headerBytes, out var body));
        Assert.Equal(
            ZlinkStreamMessageKind.Error,
            ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes.ToArray()).Kind
        );
        Assert.Contains("Authentication failed.", System.Text.Encoding.UTF8.GetString(body));
    }

    private sealed record ConnectTokenRequest(byte[] Token, ulong ClientId);

    private sealed class ConnectTokenDispatchState(string outcome)
    {
        internal string Outcome { get; } = outcome;
        internal TaskCompletionSource<bool> Verified { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Resume { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ConnectTokenDispatchSession(
        IZLinkSessionContext context,
        ConnectTokenDispatchState state
    ) : IZLinkSession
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

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            var request = payload.Decode<ConnectTokenRequest>();
            state.Verified.TrySetResult(
                Context.ConnectTokens.TryVerify(request.Token, request.ClientId, out _)
            );
            switch (state.Outcome)
            {
                case "rejected":
                    Assert.True(dispatch.TryClaimReply());
                    await ((ZLinkSessionContext)Context).ReplyErrorAsync(
                        Assert.IsType<ZlinkStreamHeader>(dispatch.RuntimeState),
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Rejected,
                            "Authentication failed."
                        ),
                        cancellationToken
                    );
                    break;
                case "exception":
                    throw new InvalidOperationException("Authentication handler failed.");
                case "no_bind":
                    break;
                case "bind_failure":
                    await Context.Actors.BindAsync(default, cancellationToken);
                    break;
                case "cancel":
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                    break;
                case "disconnect":
                    await state.Resume.Task.WaitAsync(cancellationToken);
                    break;
            }
        }
    }

    private sealed class ConnectTokenUnreliableSession(
        IZLinkSessionContext context,
        UdpReceiveObservation observation
    ) : IZLinkSession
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

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            if (dispatch.PacketName.EndsWith("Login", StringComparison.Ordinal))
            {
                var request = payload.Decode<ConnectTokenRequest>();
                await Context.Client.Send(new UdpUpdate(1)).Unreliable(3).Async();
                if (Context.ConnectTokens.TryVerify(request.Token, request.ClientId, out _))
                {
                    var tokens = ((ZLinkSessionContext)Context).TokenLifecycle;
                    Assert.True(tokens.TryAuthorizeBind(out var reservation));
                    Assert.True(tokens.TryBound(reservation));
                }
                await Context.Client.Send(new UdpUpdate(2)).Unreliable(4).Async();
            }
            if (dispatch.PacketName == "Push")
                await Context.Client.Send(new UdpUpdate(3)).Unreliable(5).Async();
            await observation.Packets.Writer.WriteAsync(
                (dispatch.Actor?.ActorId, dispatch.PacketName),
                cancellationToken
            );
            if (dispatch.PacketName == "FailedLogin")
                throw new InvalidOperationException("Authentication handler failed.");
        }
    }
}
