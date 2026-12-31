using System.Collections.Concurrent;
using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed partial class SessionActorCoordinatorTests
{
    /// <summary>
    /// Actor owner node to Session owner node over a real mesh connection:
    /// a boundSessionSend(36) reaches the Session owner's binding lane, which
    /// submits it on the physical TCP session (kind 6 with the channel when
    /// the record carries 0x10, a reliable Send otherwise) and drops a record
    /// whose expected binding generation is not the current one.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData((byte)0)]
    [InlineData((byte)9)]
    [InlineData((byte)255)]
    public async Task Remote_bound_session_push_is_submitted_by_the_session_owner_binding_lane(
        byte? channel
    )
    {
        var runtime = CreateRuntime();
        var socket = new UnreliableRecordingStreamSocket();
        var sessionRid = RoutingId.From("remote-push-session");
        var managed = new ZLinkManagedStream(socket, sessionRid, new ZLinkCodecRegistryBuilder());
        managed.UpdateAddresses("tcp://127.0.0.1:41001", "tcp://127.0.0.1:41002");
        var context = new ZLinkSessionContext(
            runtime,
            managed,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var source = new ActorRef("actor-remote-push", 7, "actors", RoutingId.From("actor-node-a"));
        _ = await BindWithDescriptorFixtureAsync(context, source, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(source.ActorId, context, out var identity));

        await using var native = Systems.Zlink.Zlink.CreateContext();
        await using var sessionOwner = new ZLinkManagedMeshNode(native, "remote-push");
        await using var actorOwner = new ZLinkManagedMeshNode(native, "remote-push");
        var suffix = Guid.NewGuid().ToString("N");
        sessionOwner.SetRoutingId(RoutingId.From("remote-push-session-owner"));
        actorOwner.SetRoutingId(RoutingId.From("remote-push-actor-owner"));
        var endpoint = $"inproc://remote-push-session-owner-{suffix}";
        sessionOwner.SetBind(endpoint);
        actorOwner.SetBind($"inproc://remote-push-actor-owner-{suffix}");
        Exception? admissionFailure = null;
        sessionOwner.SetBoundSessionSendHandler(
            async (sourceRid, record, frame) =>
            {
                try
                {
                    await runtime.AdmitBoundSessionSendAsync(sourceRid, record, frame);
                }
                catch (Exception failure)
                {
                    admissionFailure = failure;
                    throw;
                }
            }
        );
        sessionOwner.Start();
        actorOwner.Start();
        actorOwner.ConnectPeer(endpoint, sessionOwner.RoutingId);
        await WaitUntilAsync(() =>
            sessionOwner.Status().AdmittedPeerCount == 1
            && actorOwner.Status().AdmittedPeerCount == 1
        );

        async Task PushAsync(ulong bindingGeneration, byte payload) =>
            await actorOwner
                .SendBoundSessionDirectAsync(
                    sessionOwner.RoutingId,
                    BoundSessionSendFixture.Record(
                        source.ActorId,
                        source.ObjectGeneration,
                        actorOwner.RoutingId,
                        actorOwner.Status().LifecycleGeneration,
                        identity.AuthorityOwnerGeneration,
                        identity.OwnerLeaseGeneration,
                        bindingGeneration,
                        channel
                    ),
                    ActorFrame([payload]),
                    CancellationToken.None,
                    sessionRid
                )
                .ConfigureAwait(false);

        // A stale expected binding generation is dropped, current or not.
        await PushAsync(identity.BindingGeneration + 1, 1);
        await PushAsync(identity.BindingGeneration, 2);
        // Ingress is ordered: once the current-generation push is on the
        // physical session, the stale one before it has been judged.
        await WaitUntilAsync(() => socket.Submissions.Count >= 1 || admissionFailure is not null);
        Assert.Null(admissionFailure);

        var submission = Assert.Single(socket.Submissions);
        Assert.Equal(sessionRid, submission.RoutingId);
        var header = ZLinkStreamProtocolDefaults.DecodeHeader(submission.Header);
        if (channel is { } expectedChannel)
        {
            Assert.Equal(ZlinkStreamMessageKind.Unreliable, header.Kind);
            Assert.Equal(expectedChannel, header.Channel);
            Assert.Equal(expectedChannel, submission.Channel);
            // docs#92: the wire binding generation is fixed (ZLinkSessionActorBindingTable.cs:297).
            Assert.Equal(
                ZLinkSessionActorBindingTable.FixedWireBindingGeneration,
                submission.BindingGeneration
            );
            Assert.True(submission.Unreliable);
            Assert.Equal(new byte[] { 2 }, submission.Body);
        }
        else
        {
            Assert.Equal(ZlinkStreamMessageKind.Send, header.Kind);
            Assert.False(submission.Unreliable);
            Assert.Equal(new byte[] { 2 }, submission.Body);
        }
    }

    private sealed record PhysicalSubmission(
        bool Unreliable,
        RoutingId RoutingId,
        byte Channel,
        ushort BindingGeneration,
        byte[] Header,
        byte[] Body
    );

    private sealed class UnreliableRecordingStreamSocket : IZLinkBackendStreamSocket
    {
        internal ConcurrentQueue<PhysicalSubmission> Submissions { get; } = new();

        public void Bind(string endpoint) { }

        public bool TrySendUnreliable(
            RoutingId routingId,
            byte channel,
            ushort bindingGeneration,
            ushort headerLength,
            ReadOnlySpan<byte> body
        )
        {
            Submissions.Enqueue(
                new PhysicalSubmission(
                    true,
                    routingId,
                    channel,
                    bindingGeneration,
                    body[..headerLength].ToArray(),
                    body[headerLength..].ToArray()
                )
            );
            return true;
        }

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) { }

        public bool RecvPacket(
            out ZLinkBackendStreamReceive? received,
            RecvFlags flags = RecvFlags.None
        )
        {
            received = null;
            return false;
        }

        public Task SendAsync(
            RoutingId routingId,
            Message payload,
            CancellationToken cancellationToken = default
        )
        {
            using (payload)
            {
                var frame = payload.AsReadOnlyMemory().ToArray();
                Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var header, out var body));
                var headerBytes = header.ToArray();
                // Binding control frames are not pushes.
                if (
                    ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes).Kind
                    != ZlinkStreamMessageKind.Control
                )
                    Submissions.Enqueue(
                        new PhysicalSubmission(false, routingId, 0, 0, headerBytes, body.ToArray())
                    );
            }
            return Task.CompletedTask;
        }

        public void DisconnectPeer(RoutingId routingId) { }

        public ValueTask BindActorAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask UnbindActorAsync(
            RoutingId sessionRid,
            string actorId,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public bool SendBoundActor(
            RoutingId sessionRid,
            string actorId,
            IReadOnlyList<Message> parts,
            SendFlags flags
        ) => true;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
