using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed partial class SessionActorCoordinatorTests
{
    private const ulong ConnectTokenProtocol = 0x11223344556677;
    private const ulong ConnectTokenClient = 42;
    private const string ConnectTokenSpot = "127.0.0.1:4000";
    private static readonly byte[] ConnectTokenKey = "test-only UDP issuer fixture key"u8.ToArray();

    [Fact]
    public void ConnectTokenDisabledSessionReturnsFalse()
    {
        var context = CreateSessionContext(CreateRuntime(), "token-disabled");
        var admission = StartConnectTokenAuthentication(context);
        Assert.False(context.ConnectTokens.TryVerify(new byte[2048], ConnectTokenClient, out _));
        Assert.False(context.TokenLifecycle.Enabled);
        Assert.False(context.TokenLifecycle.AwaitingBind);
        Assert.True(context.TokenLifecycle.TryAuthorizeBind(out var reservation));
        Assert.Null(reservation);
        Assert.True(context.TokenLifecycle.TryBound(reservation));
        context.TokenLifecycle.Close();
        Assert.True(context.TokenLifecycle.TryAuthorizeBind(out reservation));
        Assert.True(context.TokenLifecycle.TryBound(reservation));
        context.ExitDispatch();
        admission.Release();
    }

    [Fact]
    [Trait("native", "true")]
    public void ConnectTokenSessionCommitsOnlyAfterSuccessfulBindAndRejectsReplay()
    {
        var clock = new TestClock();
        var node = ConnectTokenNode(clock);
        var token = IssueConnectToken(clock);
        Assert.True(
            ZLinkUdpConnectTokenOpener.TryOpen(
                node.Keys,
                node.ProtocolId,
                token,
                out var openedClient,
                out var openedSpot,
                out var openedIssued,
                out var openedExpires,
                out _
            )
        );
        Assert.Equal(ConnectTokenClient, openedClient);
        Assert.Equal(ConnectTokenSpot, openedSpot);
        Assert.Equal(clock.Now, openedIssued);
        Assert.InRange(
            openedExpires,
            DateTimeOffset.UtcNow.AddSeconds(50),
            DateTimeOffset.UtcNow.AddSeconds(61)
        );
        var context = ConnectTokenContext(node);
        var admission = StartConnectTokenAuthentication(context);
        Assert.True(context.IsAuthenticationDispatch);

        Assert.True(context.ConnectTokens.TryVerify(token, ConnectTokenClient, out var claims));
        Assert.Equal(ConnectTokenClient, claims.ClientId);
        Assert.Equal(ConnectTokenSpot, claims.SpotAddress);
        Assert.Equal("match"u8.ToArray(), claims.ApplicationData.ToArray());
        Assert.False(context.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenBind(context);
        FinishConnectTokenAuthentication(context, true);
        context.ExitDispatch();
        admission.Release();

        var retry = ConnectTokenContext(node);
        var retryAdmission = StartConnectTokenAuthentication(retry);
        Assert.False(retry.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        retry.ExitDispatch();
        retryAdmission.Release();
    }

    // Offsets in the 2048-byte netcode token (core/connect-token/src/netcode_token.c layout).
    // 21 create_timestamp, 1085 timeout_seconds, 1164 and 2047 padding are not covered by the AEAD tag.
    [Theory]
    [InlineData(21)]
    [InlineData(1085)]
    [InlineData(1164)]
    [InlineData(2047)]
    [Trait("native", "true")]
    public void ConnectTokenReplayWithUnauthenticatedByteChangedIsSpent(int offset)
    {
        var clock = new TestClock();
        var node = ConnectTokenNode(clock);
        var token = IssueConnectToken(clock);
        var altered = (byte[])token.Clone();
        altered[offset] ^= 1;
        Assert.True(
            ZLinkUdpConnectTokenOpener.TryOpen(
                node.Keys,
                node.ProtocolId,
                altered,
                out _,
                out _,
                out _,
                out _,
                out _
            )
        );

        var first = ConnectTokenContext(node);
        var firstAdmission = StartConnectTokenAuthentication(first);
        Assert.True(first.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenBind(first);
        FinishConnectTokenAuthentication(first, true);
        first.ExitDispatch();
        firstAdmission.Release();

        var replay = ConnectTokenContext(node);
        var replayAdmission = StartConnectTokenAuthentication(replay);
        Assert.False(replay.ConnectTokens.TryVerify(altered, ConnectTokenClient, out _));
        replay.ExitDispatch();
        replayAdmission.Release();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(13)]
    [InlineData(29)]
    [InlineData(37)]
    [InlineData(61)]
    [InlineData(1084)]
    [Trait("native", "true")]
    public void ConnectTokenAuthenticatedByteChangeFailsOpen(int offset)
    {
        var clock = new TestClock();
        var node = ConnectTokenNode(clock);
        var altered = IssueConnectToken(clock);
        altered[offset] ^= 1;
        Assert.False(
            ZLinkUdpConnectTokenOpener.TryOpen(
                node.Keys,
                node.ProtocolId,
                altered,
                out _,
                out _,
                out _,
                out _,
                out _
            )
        );
    }

    [Fact]
    [Trait("native", "true")]
    public void ConnectTokenSessionReleasesRejectedAndClosedReservations()
    {
        var clock = new TestClock();
        var node = ConnectTokenNode(clock);
        var token = IssueConnectToken(clock);
        var first = ConnectTokenContext(node);
        var firstAdmission = StartConnectTokenAuthentication(first);
        Assert.True(first.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenAuthentication(first, false);
        first.ExitDispatch();
        firstAdmission.Release();

        var second = ConnectTokenContext(node);
        var secondAdmission = StartConnectTokenAuthentication(second);
        Assert.True(second.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        Assert.True(second.TokenLifecycle.AwaitingBind);
        FinishConnectTokenBind(second);
        Assert.False(second.TokenLifecycle.AwaitingBind);
        FinishConnectTokenAuthentication(second, false);
        Assert.True(second.TokenLifecycle.AwaitingBind);
        second.ExitDispatch();
        secondAdmission.Release();

        var third = ConnectTokenContext(node);
        var thirdAdmission = StartConnectTokenAuthentication(third);
        Assert.True(third.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        third.TokenLifecycle.Close();
        FinishConnectTokenAuthentication(third, true);
        third.ExitDispatch();
        thirdAdmission.Release();

        // A bind of the closed connection is undone before its token can be used again.
        var closing = ConnectTokenContext(node);
        var closingAdmission = StartConnectTokenAuthentication(closing);
        Assert.True(closing.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenBind(closing);
        closing.TokenLifecycle.Close();
        Assert.True(closing.TokenLifecycle.AwaitingBind);
        Assert.Equal(1, node.Registry.Count);
        Assert.True(closing.CleanupAsync(CancellationToken.None).IsCompletedSuccessfully);
        Assert.Equal(0, node.Registry.Count);
        closing.ExitDispatch();
        closingAdmission.Release();

        var fourth = ConnectTokenContext(node);
        var fourthAdmission = StartConnectTokenAuthentication(fourth);
        Assert.True(fourth.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenAuthentication(fourth, false);
        fourth.ExitDispatch();
        fourthAdmission.Release();
    }

    [Fact]
    [Trait("native", "true")]
    public void ConnectTokenBindFinishedAfterItsAuthenticationIsIgnored()
    {
        var clock = new TestClock();
        var node = ConnectTokenNode(clock);
        var context = ConnectTokenContext(node);
        var firstAdmission = StartConnectTokenAuthentication(context);
        Assert.True(
            context.ConnectTokens.TryVerify(IssueConnectToken(clock), ConnectTokenClient, out _)
        );
        Assert.True(context.TokenLifecycle.TryAuthorizeBind(out var late));
        FinishConnectTokenAuthentication(context, false);
        context.ExitDispatch();
        firstAdmission.Release();

        Assert.False(context.TokenLifecycle.TryBound(late));
        Assert.True(context.TokenLifecycle.AwaitingBind);
        Assert.False(context.TokenLifecycle.TryAuthorizeBind(out _));

        var next = IssueConnectToken(clock);
        var nextAdmission = StartConnectTokenAuthentication(context);
        Assert.True(context.ConnectTokens.TryVerify(next, ConnectTokenClient, out _));
        Assert.False(context.TokenLifecycle.TryBound(late));
        Assert.True(context.TokenLifecycle.AwaitingBind);
        FinishConnectTokenAuthentication(context, true);
        context.ExitDispatch();
        nextAdmission.Release();

        // The second authentication bound nothing itself, so its token is free again.
        var other = ConnectTokenContext(node);
        var otherAdmission = StartConnectTokenAuthentication(other);
        Assert.True(other.ConnectTokens.TryVerify(next, ConnectTokenClient, out _));
        FinishConnectTokenAuthentication(other, false);
        other.ExitDispatch();
        otherAdmission.Release();
    }

    [Fact]
    [Trait("native", "true")]
    public void ConnectTokenSecondBindMayFinishAfterItsSuccessfulAuthentication()
    {
        var clock = new TestClock();
        var context = ConnectTokenContext(ConnectTokenNode(clock));
        var accepted = StartConnectTokenAuthentication(context);
        Assert.True(
            context.ConnectTokens.TryVerify(IssueConnectToken(clock), ConnectTokenClient, out _)
        );
        Assert.True(context.TokenLifecycle.TryAuthorizeBind(out var late));
        FinishConnectTokenBind(context);
        FinishConnectTokenAuthentication(context, true);
        context.ExitDispatch();
        accepted.Release();
        Assert.False(context.TokenLifecycle.AwaitingBind);
        Assert.True(context.TokenLifecycle.TryBound(late));
    }

    // The binding is in the table before the finished bind is recorded, so an Actor push can already
    // find the session.
    [Fact]
    [Trait("native", "true")]
    public async Task ConnectTokenDropsUnreliableActorPushBeforeTheBindIsRecorded()
    {
        var clock = new TestClock();
        var runtime = CreateRuntime();
        var socket = new UnreliableRecordingStreamSocket();
        var stream = new ZLinkManagedStream(
            socket,
            RoutingId.From("early-push-session"),
            new ZLinkCodecRegistryBuilder()
        );
        stream.UpdateAddresses("tcp://127.0.0.1:41001", "tcp://127.0.0.1:41002");
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask,
            connectTokenVerification: ConnectTokenNode(clock),
            streamNodeName: "token-test"
        );
        var admission = StartConnectTokenAuthentication(context);
        Assert.True(
            context.ConnectTokens.TryVerify(IssueConnectToken(clock), ConnectTokenClient, out _)
        );
        Assert.True(context.TokenLifecycle.TryAuthorizeBind(out var reservation));
        var actor = new ActorRef("actor-early-push", 7, "actors", RoutingId.From("actor-node"));
        _ = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));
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

        await PushAsync(4);
        Assert.Empty(socket.Submissions);
        Assert.Equal(1, Volatile.Read(ref drops));
        await PushAsync(null);
        Assert.False(Assert.Single(socket.Submissions).Unreliable);

        Assert.True(context.TokenLifecycle.TryBound(reservation));
        await PushAsync(4);
        Assert.Equal(
            new[] { false, true },
            socket.Submissions.Select(static submission => submission.Unreliable)
        );
        Assert.Equal(1, Volatile.Read(ref drops));
        context.ExitDispatch();
        admission.Release();

        async Task PushAsync(byte? channel) =>
            await runtime.AdmitBoundSessionSendAsync(
                actor.NodeRid,
                BoundSessionSendFixture.Record(
                    actor.ActorId,
                    actor.ObjectGeneration,
                    actor.NodeRid,
                    1,
                    binding.AuthorityOwnerGeneration,
                    binding.OwnerLeaseGeneration,
                    binding.BindingGeneration,
                    channel
                ),
                ActorFrame([1])
            );
    }

    [Fact]
    [Trait("native", "true")]
    public void ConnectTokenSessionSeparatesNodesAndRejectsExpiredOrInvalidClaims()
    {
        var observed = new ConcurrentDictionary<string, int>();
        using var meter = new MeterListener();
        meter.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Name == "zlink.stream.connect_token.validations")
                listener.EnableMeasurementEvents(instrument);
        };
        meter.SetMeasurementEventCallback<long>(
            (_, _, tags, _) =>
            {
                foreach (var tag in tags)
                    if (tag.Key == "result" && tag.Value is string result)
                        observed.AddOrUpdate(result, 1, static (_, count) => count + 1);
            }
        );
        meter.Start();
        var clock = new TestClock();
        var firstNode = ConnectTokenNode(clock);
        var secondNode = ConnectTokenNode(clock);
        var token = IssueConnectToken(clock);
        var first = ConnectTokenContext(firstNode);
        var firstAdmission = StartConnectTokenAuthentication(first);
        Assert.False(first.ConnectTokens.TryVerify(token, ConnectTokenClient + 1, out _));
        var otherSpotToken = ZLinkUdpConnectTokenIssuer.Issue(
            new ZLinkUdpConnectTokenKeys(ConnectTokenKey),
            ConnectTokenProtocol,
            ConnectTokenClient,
            "127.0.0.1:4001",
            "match"u8,
            60,
            clock
        );
        Assert.True(
            ZLinkUdpConnectTokenOpener.TryOpen(
                firstNode.Keys,
                firstNode.ProtocolId,
                otherSpotToken,
                out var otherClient,
                out var otherSpot,
                out _,
                out _,
                out _
            )
        );
        Assert.Equal(ConnectTokenClient, otherClient);
        Assert.Equal("127.0.0.1:4001", otherSpot);
        Assert.False(first.ConnectTokens.TryVerify(otherSpotToken, ConnectTokenClient, out _));
        var bad = token.ToArray();
        bad[100] ^= 1;
        Assert.False(first.ConnectTokens.TryVerify(bad, ConnectTokenClient, out _));
        Assert.True(first.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenBind(first);
        FinishConnectTokenAuthentication(first, true);
        first.ExitDispatch();
        firstAdmission.Release();

        var replay = ConnectTokenContext(firstNode);
        var replayAdmission = StartConnectTokenAuthentication(replay);
        Assert.False(replay.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        replay.ExitDispatch();
        replayAdmission.Release();

        var second = ConnectTokenContext(secondNode);
        var secondAdmission = StartConnectTokenAuthentication(second);
        Assert.True(second.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenAuthentication(second, false);
        second.ExitDispatch();
        secondAdmission.Release();

        clock.Now = clock.Now.AddSeconds(61);
        Assert.Equal(1, firstNode.Registry.Prune());
        var expired = ConnectTokenContext(firstNode);
        var expiredAdmission = StartConnectTokenAuthentication(expired);
        Assert.False(expired.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        expired.ExitDispatch();
        expiredAdmission.Release();
        Assert.Contains("accepted", observed.Keys);
        Assert.Contains("wrong_client", observed.Keys);
        Assert.Contains("wrong_server", observed.Keys);
        Assert.Contains("invalid_or_expired", observed.Keys);
        Assert.Contains("spent", observed.Keys);
    }

    [Fact]
    [Trait("native", "true")]
    public async Task ConnectTokenConcurrentSessionsReserveOnce()
    {
        var clock = new TestClock();
        var node = ConnectTokenNode(clock);
        var token = IssueConnectToken(clock);
        var contexts = Enumerable.Range(0, 2).Select(_ => ConnectTokenContext(node)).ToArray();
        var admissions = contexts.Select(StartConnectTokenAuthentication).ToArray();
        var results = await Task.WhenAll(
            contexts.Select(context =>
                Task.Run(() => context.ConnectTokens.TryVerify(token, ConnectTokenClient, out _))
            )
        );
        Assert.Single(results.Where(static result => result));
        for (var index = 0; index < contexts.Length; index++)
        {
            FinishConnectTokenAuthentication(contexts[index], false);
            contexts[index].ExitDispatch();
            admissions[index].Release();
        }
    }

    [Fact]
    [Trait("native", "true")]
    public void ConnectTokenPreviousKeyIsAccepted()
    {
        var clock = new TestClock();
        var rotated = new ZLinkConnectTokenVerificationRuntime(
            new ZLinkConnectTokenVerificationOptions(
                true,
                new byte[32],
                ConnectTokenKey,
                ConnectTokenProtocol,
                ConnectTokenSpot
            ),
            new ZLinkUdpConnectTokenRegistry(ConnectTokenSpot, clock.Now, clock)
        );
        var token = IssueConnectToken(clock);
        var context = ConnectTokenContext(rotated);
        var admission = StartConnectTokenAuthentication(context);
        Assert.True(context.ConnectTokens.TryVerify(token, ConnectTokenClient, out _));
        FinishConnectTokenAuthentication(context, false);
        context.ExitDispatch();
        admission.Release();
    }

    private static ZLinkConnectTokenVerificationRuntime ConnectTokenNode(TestClock clock) =>
        new(
            new ZLinkConnectTokenVerificationOptions(
                true,
                ConnectTokenKey,
                null,
                ConnectTokenProtocol,
                ConnectTokenSpot
            ),
            new ZLinkUdpConnectTokenRegistry(ConnectTokenSpot, clock.Now, clock)
        );

    private static byte[] IssueConnectToken(TestClock clock) =>
        ZLinkUdpConnectTokenIssuer.Issue(
            new ZLinkUdpConnectTokenKeys(ConnectTokenKey),
            ConnectTokenProtocol,
            ConnectTokenClient,
            ConnectTokenSpot,
            "match"u8,
            60,
            clock
        );

    private static ZLinkSessionContext ConnectTokenContext(
        ZLinkConnectTokenVerificationRuntime node
    ) =>
        new(
            CreateRuntime(),
            new TestStream(RoutingId.From(Guid.NewGuid().ToString("N"))),
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask,
            connectTokenVerification: node,
            streamNodeName: "token-test"
        );

    private static void FinishConnectTokenBind(ZLinkSessionContext context)
    {
        Assert.True(context.TokenLifecycle.TryAuthorizeBind(out var reservation));
        Assert.True(context.TokenLifecycle.TryBound(reservation));
    }

    // Nothing is bound in the binding table here, so the end of an authentication never waits.
    private static void FinishConnectTokenAuthentication(ZLinkSessionContext context, bool success)
    {
        var finishing = context.FinishAuthenticationAsync(success);
        Assert.True(finishing.IsCompletedSuccessfully);
    }

    private static ZLinkAuthenticationAdmission.Lease StartConnectTokenAuthentication(
        ZLinkSessionContext context
    )
    {
        var admission = new ZLinkAuthenticationAdmission(
            new ZLinkAuthenticationAdmissionOptions("Login", 1, TimeSpan.Zero)
        ).TryAcquire(0)!;
        _ = context.EnterDispatch(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(1),
                "Login",
                ZlinkStreamMetadata.Empty
            ),
            admission
        );
        return admission;
    }
}
