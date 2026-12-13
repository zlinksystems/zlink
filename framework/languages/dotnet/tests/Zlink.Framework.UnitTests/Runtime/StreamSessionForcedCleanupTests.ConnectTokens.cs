using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Systems.Zlink.Framework.Runtime.Protocol;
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
}
