using Google.Protobuf;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Wire = Zlink.Framework.Runtime.Service.ZLinkServiceWireCodec;

namespace Zlink.Framework.UnitTests;

public sealed partial class SessionActorCoordinatorTests
{
    private const int DuplicateRelay = 2;

    [Theory]
    [InlineData(36)]
    [InlineData(54)]
    [InlineData(56)]
    [InlineData(3654)]
    public Task Held_relay_precedes_later_session_records(int command) => RunRelayAsync(command);

    [Fact]
    public Task Seal_waits_for_the_preceding_relay_submission() => RunRelayAsync(42);

    [Fact]
    public Task Blocked_stream_allows_other_seals_routes_and_preparations() => RunRelayAsync(44);

    [Theory]
    [InlineData(33)]
    [InlineData(56)]
    [InlineData(36)]
    [InlineData(DuplicateRelay)]
    public Task Rejected_or_duplicate_relay_preserves_delivery(int next) =>
        RunRelayAsync(next, reject: next != DuplicateRelay);

    private sealed class GatedRelay(
        IRelocationReplyRelayTarget inner,
        TaskCompletionSource entered,
        TaskCompletionSource resume,
        TaskCompletionSource backpressured,
        bool reject,
        CancellationToken deadline
    ) : IRelocationReplyRelayTarget
    {
        public async ValueTask<Wire.ReplyRelayAckRecord?> RelayAsync(
            Wire.ReplyRelayRecord relay,
            RoutingId rid,
            ulong generation,
            IReadOnlyList<Message> parts,
            CancellationToken token
        )
        {
            if (entered.TrySetResult())
            {
                if (!reject)
                    await resume.Task.WaitAsync(deadline);
            }
            else if (!reject)
            {
                // Both records must enter before the first removes the wire operation.
                resume.TrySetResult();
                await backpressured.Task.WaitAsync(deadline);
            }
            return await inner.RelayAsync(relay, rid, generation, parts, token);
        }
    }

    private sealed class RelayBarrier(ZLinkFrameworkRuntime runtime)
        : ISessionRelocationBarrierTarget
    {
        internal readonly TaskCompletionSource Installed = Signal();
        internal readonly TaskCompletionSource Routed = Signal();

        public ValueTask<Wire.SessionRelocationSealedRecord?> SealAsync(
            Wire.SessionRelocationSealRecord seal,
            RoutingId source,
            CancellationToken token
        ) =>
            runtime._actorBoundSessionCoordinator.SealCanonicalSessionRouteAsync(
                seal,
                token,
                seal.Actor.Actor.ActorId == "first" ? () => Installed.TrySetResult() : null
            );

        public async ValueTask RouteAsync(
            Wire.SessionRelocationRouteRecord route,
            ZLinkSessionRelocationAuthenticatedRoute authenticated,
            CancellationToken token
        )
        {
            await runtime.RouteCanonicalSessionActorAsync(route, authenticated, token);
            Routed.TrySetResult();
        }
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task RunRelayAsync(int command, bool reject = false)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        var timeout = TimeSpan.FromSeconds(10);
        await using var native = Systems.Zlink.Zlink.CreateContext();
        await using var session = new ZLinkManagedMeshNode(native, "actors");
        await using var owner = new ZLinkManagedMeshNode(native, "actors");
        session.SetRoutingId(RoutingId.From("session-owner"));
        owner.SetRoutingId(RoutingId.From("actor-node"));
        var suffix = Guid.NewGuid().ToString("N");
        var address = $"inproc://session-{suffix}";
        session.SetBind(address);
        owner.SetBind($"inproc://owner-{suffix}");
        var source = new Wire.RequestSourceFence(
            "session-owner",
            11,
            session.RoutingId,
            session.LifecycleGeneration
        );
        var runtime = CreateRuntime();
        var coordinator = runtime._actorBoundSessionCoordinator;
        var table = coordinator._sessionBindings;
        var stream = new TestStream(RoutingId.From("client"));
        var closed = Signal();
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            () =>
            {
                closed.TrySetResult();
                return ValueTask.CompletedTask;
            },
            static _ => ValueTask.CompletedTask
        );
        var seal = BindingAbsentSeal("first", context);
        seal = seal with
        {
            Coordinator = seal.Coordinator with { NodeGeneration = owner.LifecycleGeneration },
            Actor = seal.Actor with { TargetNodeGeneration = owner.LifecycleGeneration },
            Session = seal.Session with { SessionOwnerNodeGeneration = source.NodeGeneration },
        };
        var other = seal with
        {
            RelocationId = new(2, 4),
            Actor = seal.Actor with { Actor = new("second", 11) },
            Session = seal.Session with { SessionRid = RoutingId.From("other-client") },
        };
        await BindSealParticipantAsync(table, runtime, seal, context);
        await BindSealParticipantAsync(table, runtime, other);
        var barrier = new RelayBarrier(runtime);
        session.SetSessionRelocationBarrierTarget(barrier);
        var preparation = new CanonicalActorJoinIngressReplyTests.CountingRelocationTarget();
        session.SetCanonicalRelocationTarget(preparation);
        var later = Signal();
        var finished = Signal();
        session.SetBoundSessionSendHandler(
            async (rid, record, bytes) =>
            {
                var admission = runtime.AdmitBoundSessionSendAsync(rid, record, bytes);
                later.TrySetResult();
                await admission;
                finished.TrySetResult();
            }
        );
        session.SetBoundSessionCloseHandler(
            (record, ct) =>
            {
                var close = runtime.CloseSessionBindingAsync(source, record, ct);
                later.TrySetResult();
                return close;
            }
        );
        var held = Signal();
        var resume = Signal();
        var refused = Signal();
        var writable = Signal();
        var delivered = Signal();
        var rejected = Signal();
        var reply = session.AllocateOperationId();
        var second = session.AllocateOperationId();
        var relay = new Wire.ReplyRelayRecord(
            reply,
            reply.Low,
            new(4, 7),
            owner.LifecycleGeneration,
            seal.Coordinator,
            1,
            1,
            (uint)RequestResult.Ok,
            default
        );
        var terminal = new ZLinkRelocationReplyTarget(
            (record, parts) => session.TryCompleteRelocationReply(record, parts, source)
        );
        session.SetRelocationReplyRelayTarget(
            new GatedRelay(terminal, held, resume, refused, reject, token)
        );
        session.Start();
        owner.Start();
        session.SetLocalRequestSourceFence(source);
        owner.ConnectPeer(address, session.RoutingId);
        await WaitUntilAsync(() =>
            session.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        Pb.ActorRequest Register(MeshOperationId operation, ulong sequence)
        {
            var request = new Pb.ActorRequest
            {
                Operation = new() { High = operation.High, Low = operation.Low },
                BoundSessionTail = new()
                {
                    SourceBindingGeneration = 5,
                    SourceSessionSequence = sequence,
                },
            };
            var capability = runtime.TrackRemoteSessionActorRequest("first", sequence, "binding-5");
            var bound = coordinator.BoundRequestCallbacks(
                "first",
                sequence,
                capability,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                owner.RoutingId
            );
            var release = bound.Release;
            if (reject)
                release += () => rejected.TrySetResult();
            session.RegisterBoundRequest(
                request,
                async (frame, failure) =>
                {
                    Assert.Null(failure);
                    var delivery = runtime.DeliverRemoteActorReplyAsync(
                        "first",
                        sequence,
                        ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                        capability,
                        owner.RoutingId,
                        owner.RoutingId,
                        frame!,
                        token
                    );
                    if (sequence == 2)
                        later.TrySetResult();
                    await delivery;
                    if (sequence == 2)
                        finished.TrySetResult();
                    else
                        delivered.TrySetResult();
                },
                bound.Lifetime,
                bound.Reserve,
                release
            );
            return request;
        }

        var request = Register(reply, 1);
        if (command == 56 && !reject)
            request = Register(second, 2);
        stream.Writes.Clear();
        stream.Submit = () =>
        {
            if ((command is DuplicateRelay or 44) && !writable.Task.IsCompleted)
            {
                refused.TrySetResult();
                return false;
            }
            return true;
        };

        using var initial = CancellationTokenSource.CreateLinkedTokenSource(token);

        async Task<Wire.ReplyRelayAckRecord> Relay(CancellationToken ct, bool stale = false)
        {
            var record = relay;
            if (stale)
                record = record with
                {
                    Coordinator = seal.Coordinator with
                    {
                        NodeGeneration = owner.LifecycleGeneration + 1,
                    },
                };
            using var frame = Message.From(ActorFrame([33]));
            return await owner.RelayRelocationReplyAsync(
                session.RoutingId,
                record,
                source,
                [frame],
                timeout,
                ct
            );
        }

        Task<Wire.SessionRelocationSealedRecord> Seal(Wire.SessionRelocationSealRecord record) =>
            owner.SealSessionRelocationAsync(session.RoutingId, record, timeout, token).AsTask();

        async Task OtherBindingAsync()
        {
            var ack = await Seal(other).WaitAsync(token);
            Assert.Equal(Pb.SessionSealResult.Sealed, ack.SealResult);
            await owner.RouteSessionRelocationAsync(
                session.RoutingId,
                BindingAbsentAbort(other),
                token
            );
            await barrier.Routed.Task.WaitAsync(token);
        }

        byte[] Order() => stream.Writes.Select(write => write.Payload.Single()).ToArray();

        try
        {
            var first = Relay(initial.Token, stale: reject);
            await held.Task.WaitAsync(token);
            if (reject || command == DuplicateRelay)
            {
                if (reject)
                    await rejected.Task.WaitAsync(token);
                // Stop the sender waiting for this ACK. The receiver keeps its in-flight turn.
                initial.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
            }
            if (reject && command == 33)
            {
                await Relay(token).WaitAsync(token);
                await delivered.Task.WaitAsync(token);
                Assert.Equal(new byte[] { 33 }, Order());
                return;
            }
            if (command is DuplicateRelay or 44)
            {
                var retry = command == DuplicateRelay ? Relay(token) : null;
                if (retry is null)
                    resume.TrySetResult();
                await refused.Task.WaitAsync(token);
                if (command == DuplicateRelay)
                {
                    var duplicate = await retry!.WaitAsync(token);
                    Assert.Equal(
                        (byte)ZLinkRelocationReplyCompletionState.AlreadyTerminal,
                        duplicate.Status
                    );
                    Assert.Empty(Order());
                    writable.TrySetResult();
                }
                else
                {
                    var waiting = Seal(seal);
                    await barrier.Installed.Task.WaitAsync(token);
                    await OtherBindingAsync();
                    owner.SetPeerExpectation(
                        session.RoutingId,
                        address,
                        ZLinkServiceSecurityIdentity.Plaintext,
                        session.LifecycleGeneration
                    );
                    var (payload, prepare) =
                        CanonicalActorJoinIngressReplyTests.CreateActorPreparation(
                            owner,
                            session.RoutingId,
                            session.LifecycleGeneration
                        );
                    var ready = await owner.PrepareCanonicalRelocationAsync(
                        session.RoutingId,
                        prepare,
                        payload,
                        timeout,
                        token
                    );
                    Assert.Equal(prepare.RelocationId, ready.RelocationId);
                    Assert.Equal(prepare.Object, ready.Object);
                    Assert.Equal(ZLinkRelocationRole.Target, ready.SenderRole);
                    Assert.Equal(1, preparation.PrepareCount);
                    Assert.False(waiting.IsCompleted, "43 before the blocked write of 33");
                    writable.TrySetResult();
                    var ack = await waiting.WaitAsync(token);
                    Assert.Equal(Pb.SessionSealResult.Sealed, ack.SealResult);
                    Assert.Equal(new byte[] { 33 }, Order());
                }
            }
            else if (command == 42)
            {
                var sealing = Seal(seal);
                await barrier.Installed.Task.WaitAsync(token);
                await OtherBindingAsync();
                Assert.False(
                    sealing.IsCompleted,
                    $"43 before 33. Received [{string.Join(", ", Order())}]"
                );
                resume.TrySetResult();
                var ack = await sealing.WaitAsync(token);
                Assert.Equal(Pb.SessionSealResult.Sealed, ack.SealResult);
                Assert.Equal(new byte[] { 33 }, Order());
            }
            else
            {
                Task? closing = null;
                Task? pushing = null;
                if (command == 36)
                    pushing = owner
                        .SendBoundSessionDirectAsync(
                            session.RoutingId,
                            BoundSessionSendFixture.Record(
                                "first",
                                11,
                                owner.RoutingId,
                                owner.LifecycleGeneration,
                                13,
                                17,
                                5
                            ),
                            ActorFrame([36]),
                            token,
                            seal.Session.SessionRid
                        )
                        .AsTask();
                else if (command == 54)
                    closing = owner
                        .CloseBoundSessionAsync(
                            new Pb.BoundSessionClose
                            {
                                Correlation = 1,
                                ActorId = "first",
                                ActorObjectGeneration = 11,
                                Session = new()
                                {
                                    SessionOwnerNodeRid = ByteString.CopyFrom(
                                        source.NodeRid.ToBytes()
                                    ),
                                    SessionOwnerNodeGeneration = source.NodeGeneration,
                                    SessionOwnerId = source.OwnerId,
                                    SessionOwnerLeaseGeneration = source.LeaseGeneration,
                                    SessionRid = ByteString.CopyFrom(
                                        seal.Session.SessionRid.ToBytes()
                                    ),
                                    RetiredBindingGeneration = 5,
                                },
                            },
                            timeout,
                            token
                        )
                        .AsTask();
                else if (command == 3654)
                {
                    pushing = owner
                        .SendBoundSessionDirectAsync(
                            session.RoutingId,
                            BoundSessionSendFixture.Record(
                                "first",
                                11,
                                owner.RoutingId,
                                owner.LifecycleGeneration,
                                13,
                                17,
                                5
                            ),
                            ActorFrame([36]),
                            token,
                            seal.Session.SessionRid
                        )
                        .AsTask();
                    closing = owner
                        .CloseBoundSessionAsync(
                            new Pb.BoundSessionClose
                            {
                                Correlation = 1,
                                ActorId = "first",
                                ActorObjectGeneration = 11,
                                Session = new()
                                {
                                    SessionOwnerNodeRid = ByteString.CopyFrom(
                                        source.NodeRid.ToBytes()
                                    ),
                                    SessionOwnerNodeGeneration = source.NodeGeneration,
                                    SessionOwnerId = source.OwnerId,
                                    SessionOwnerLeaseGeneration = source.LeaseGeneration,
                                    SessionRid = ByteString.CopyFrom(
                                        seal.Session.SessionRid.ToBytes()
                                    ),
                                    RetiredBindingGeneration = 5,
                                },
                            },
                            timeout,
                            token
                        )
                        .AsTask();
                }
                else
                {
                    var operation = reject ? reply : second;
                    Assert.Equal(
                        SubmitResult.Ok,
                        owner.SubmitBoundReply(
                            session.RoutingId,
                            source.NodeGeneration,
                            "first",
                            operation,
                            request.BoundSessionTail!,
                            () => ActorFrame([56]),
                            _ => SubmitResult.Ok,
                            token
                        )
                    );
                    if (reject)
                    {
                        await delivered.Task.WaitAsync(token);
                        Assert.Equal(new byte[] { 56 }, Order());
                        return;
                    }
                }
                await later.Task.WaitAsync(token);
                await OtherBindingAsync();
                if (!reject)
                {
                    Assert.Empty(Order());
                    Assert.False(closed.Task.IsCompleted);
                    if (command == 3654)
                    {
                        await pushing!.WaitAsync(token);
                        Assert.Empty(Order());
                        Assert.False(closing!.IsCompleted);
                    }
                    resume.TrySetResult();
                }
                if (closing is not null)
                {
                    await closing.WaitAsync(token);
                    await closed.Task.WaitAsync(token);
                    Assert.Equal(
                        command == 3654 ? new byte[] { 33, 36 } : new byte[] { 33 },
                        Order()
                    );
                    if (pushing is not null)
                        await pushing.WaitAsync(token);
                }
                else
                {
                    await finished.Task.WaitAsync(token);
                    Assert.Equal(reject ? new byte[] { 36 } : [33, (byte)command], Order());
                }
            }
            if (!reject)
            {
                if (command != DuplicateRelay)
                    await first.WaitAsync(token);
                await delivered.Task.WaitAsync(token);
                Assert.Single(Order(), value => value == 33);
            }
        }
        catch (OperationCanceledException failure) when (token.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Waiting for {command}. STREAM received [{string.Join(", ", Order())}]",
                failure
            );
        }
        finally
        {
            resume.TrySetResult();
            writable.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
