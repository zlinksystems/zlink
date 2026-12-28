using System.Collections.Concurrent;
using System.Diagnostics;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.Runtime;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed partial class CanonicalActorJoinIngressReplyTests
{
    [Fact]
    public async Task Lost_command_42_expires_and_aborts_the_confirmed_seal_once()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "mesh");
        await using var owner = new ZLinkManagedMeshNode(context, "mesh");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetRoutingId(RoutingId.From("seal-source"));
        owner.SetRoutingId(RoutingId.From("seal-owner"));
        source.SetBind($"inproc://seal-source-{suffix}");
        var endpoint = $"inproc://seal-owner-{suffix}";
        owner.SetBind(endpoint);
        var order = new ConcurrentQueue<string>();
        var receiver = new DropFirstSessionSeal(order);
        owner.SetSessionRelocationBarrierTarget(receiver);
        source.Start();
        owner.Start();
        var sourceGeneration = source.Status().LifecycleGeneration;
        var ownerGeneration = owner.Status().LifecycleGeneration;
        owner.SetLocalRequestSourceFence(new("session-owner", 8, owner.RoutingId, ownerGeneration));
        source.ConnectPeer(endpoint, owner.RoutingId);
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && owner.Status().AdmittedPeerCount == 1
        );

        var seal = new ZLinkServiceWireCodec.SessionRelocationSealRecord(
            new(7, 9),
            new("coordinator", 3, source.RoutingId, sourceGeneration, "store-v17"),
            ZLinkRelocationRole.Source,
            new(new("lost-actor", 5), source.RoutingId, sourceGeneration, 11, 13),
            new(owner.RoutingId, ownerGeneration, "session-owner", 8, RoutingId.From("session"), 6),
            RoutingId.From("seal-target"),
            3
        );
        var confirmed = seal with
        {
            Actor = seal.Actor with { Actor = new("confirmed-actor", 5) },
            Session = seal.Session with { SessionRid = RoutingId.From("confirmed-session") },
        };
        var deadline = TimeSpan.FromMilliseconds(650);
        var response = await source.SealSessionRelocationAsync(
            owner.RoutingId,
            confirmed,
            deadline,
            CancellationToken.None
        );
        Assert.Equal(Pb.SessionSealResult.Sealed, response.SealResult);

        var elapsed = Stopwatch.StartNew();
        var outcome = await Record.ExceptionAsync(async () =>
            await source.SealSessionRelocationAsync(
                owner.RoutingId,
                seal,
                deadline,
                CancellationToken.None
            )
        );

        Assert.Equal(1, receiver.Submissions);
        Assert.Equal(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            Assert.IsType<ZLinkFrameworkException>(outcome).Kind
        );
        Assert.True(elapsed.Elapsed >= deadline - TimeSpan.FromMilliseconds(15));
        Assert.Empty(order);

        var abort = new ZLinkServiceWireCodec.SessionRelocationRouteRecord(
            confirmed.RelocationId,
            confirmed.Coordinator,
            confirmed.SenderRole,
            confirmed.Actor.Actor,
            confirmed.Session,
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Abort(
                confirmed.Actor.AuthorityOwnerGeneration
            )
        );
        await ZLinkSpotRetireScheduler.ExecutePrecommitAbortAsync(
            () =>
            {
                order.Enqueue("durable abort");
                return ValueTask.CompletedTask;
            },
            static () => ValueTask.CompletedTask,
            static () => ValueTask.CompletedTask,
            () =>
            {
                order.Enqueue("source restored");
                return ValueTask.CompletedTask;
            },
            () => source.RouteSessionRelocationAsync(owner.RoutingId, abort, CancellationToken.None)
        );
        Assert.Equal(abort, await receiver.AbortReceived.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(new[] { "durable abort", "source restored", "command 44" }, order);
    }

    private sealed class DropFirstSessionSeal(ConcurrentQueue<string> order)
        : ISessionRelocationBarrierTarget
    {
        private int _submissions;

        internal int Submissions => Volatile.Read(ref _submissions);

        internal TaskCompletionSource<ZLinkServiceWireCodec.SessionRelocationRouteRecord> AbortReceived { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord?> SealAsync(
            ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
            RoutingId authenticatedSourceNodeRid,
            CancellationToken cancellationToken
        )
        {
            ZLinkServiceWireCodec.SessionRelocationSealedRecord? response =
                seal.Actor.Actor.ActorId == "lost-actor"
                && Interlocked.Increment(ref _submissions) == 1
                    ? null
                    : new(seal.RelocationId, seal.Coordinator, seal.Actor, seal.Session);
            return ValueTask.FromResult(response);
        }

        public ValueTask RouteAsync(
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            ZLinkSessionRelocationAuthenticatedRoute authenticatedRoute,
            CancellationToken cancellationToken
        )
        {
            order.Enqueue("command 44");
            AbortReceived.TrySetResult(route);
            return ValueTask.CompletedTask;
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Relocation_prepare_stops_when_the_target_intent_ends(
        bool targetReady,
        bool prepareOnWorker
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "mesh");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetRoutingId(RoutingId.From($"prepare-source-{suffix}"));
        source.SetBind($"inproc://prepare-source-{suffix}");
        source.Start();
        var targetRid = RoutingId.From("prepare-target");
        var targetEndpoint = $"inproc://prepare-target-{suffix}";
        var replyWithheld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var target = targetReady
            ? new ZLinkManagedMeshNode(
                context,
                "mesh",
                nativeTerminalReplySubmitOverride: _ =>
                {
                    replyWithheld.TrySetResult();
                    return SubmitResult.Ok;
                }
            )
            : null;
        if (target is not null)
        {
            target.SetRoutingId(targetRid);
            target.SetBind(targetEndpoint);
            target.SetCanonicalRelocationTarget(new CountingRelocationTarget());
            target.Start();
            source.ConnectPeer(targetEndpoint, targetRid);
            await WaitUntilAsync(() => source.Status().AdmittedPeerCount == 1);
        }
        var targetGeneration = target?.Status().LifecycleGeneration ?? 1;
        source.SetPeerExpectation(
            targetRid,
            targetEndpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            targetGeneration
        );
        var (payload, prepare) = CreateActorPreparation(source, targetRid, targetGeneration);
        var preparationStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Task StartPreparation()
        {
            var request = source
                .PrepareCanonicalRelocationAsync(
                    targetRid,
                    prepare,
                    payload,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
                .AsTask();
            preparationStarted.SetResult();
            return request;
        }
        var pending = prepareOnWorker ? Task.Run(StartPreparation) : StartPreparation();
        await preparationStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
        if (targetReady)
            await replyWithheld.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.False(pending.IsCompleted);
        source.RemovePeerExpectation(targetRid, targetEndpoint);
        if (targetReady)
            source.DisconnectPeer(targetRid);
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await pending.WaitAsync(TimeSpan.FromSeconds(3))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
    }

    [Fact]
    public async Task RelocationPrepare_DuplicateRepliesShareRestoreAndManifestConflictRepliesFailed()
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(null);
        var target = new CountingRelocationTarget();
        runtime.Target.SetCanonicalRelocationTarget(target);
        var inventory = new ZLinkRelocationEnvelope(
            Guid.ParseExact("00000000000000010000000000000001", "N"),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor"),
                    ZLinkPlacementObjectKind.Actor,
                    1,
                    1,
                    new byte[] { 1 },
                    [],
                    []
                ),
            ]
        );
        var payload = ZLinkRelocationTransferPayload.Create(
            ZLinkCanonicalActorRelocationWriter.CreateInitial(inventory, applicationVersion: 1),
            64 * 1024
        );
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(1, 1),
            1,
            new("source-owner", 1, runtime.SourceRid, 1, "v-source"),
            new(runtime.TargetRid, runtime.Target.Status().LifecycleGeneration, "target-owner", 1),
            ZLinkRelocationRole.Source,
            new(1, "actor", "actor", 1, 1),
            runtime.SourceRid,
            1,
            (ulong)payload.TotalLength,
            (uint)payload.ChunkCount,
            payload.ChecksumCrc32c,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds())
        );
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                ZLinkServiceWireCodec.EncodeRelocationPrepare(prepare),
                out var wirePrepare,
                out var prepareError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, prepareError);
        prepare = wirePrepare;
        await using var otherSource = runtime.Context.CreateDealerSocket();
        using var otherCompletionOwner = new TestCompletionPollerDriver(otherSource);
        otherSource.SetRoutingId(RoutingId.From($"other-source-{Guid.NewGuid():N}"));
        otherSource.Connect(runtime.Target.Status().LocalEndpoint);
        var otherEndpoint = $"inproc://other-source-{Guid.NewGuid():N}";
        await SendHelloAsync(otherSource, otherEndpoint);
        using var otherAdmission = await RawMeshPeerAdmission.CompleteAsync(
            otherSource,
            "mesh",
            otherEndpoint
        );
        await WaitUntilAsync(() => runtime.Target.Status().AdmittedPeerCount == 2);
        Task<IReadOnlyList<Message>> Request(ZLinkServiceWireCodec.RelocationPrepareRecord record)
        {
            using var message = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRelocationPrepare(record)
            );
            return runtime
                .Source.Request()
                .Message(message)
                .Timeout(TimeSpan.FromSeconds(2))
                .Async(CancellationToken.None)
                .Reply;
        }
        var first = Request(prepare);
        var duplicate = Request(prepare);
        using var otherMessage = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRelocationPrepare(prepare)
        );
        var otherConnectionReply = otherSource
            .Request()
            .Message(otherMessage)
            .Timeout(TimeSpan.FromSeconds(2))
            .Async(CancellationToken.None)
            .Reply;
        var differentIdentityReplies = new[]
        {
            prepare with
            {
                SourceNodeRid = RoutingId.From("other-source"),
            },
            prepare with
            {
                SourceNodeGeneration = prepare.SourceNodeGeneration + 1,
            },
            prepare with
            {
                Coordinator = prepare.Coordinator with
                {
                    ExpectedAuthorityStoreVersion = "other-version",
                },
            },
            prepare with
            {
                Target = prepare.Target with { OwnerId = "other-owner" },
            },
            prepare with
            {
                Object = prepare.Object with { ObjectId = "other-actor" },
            },
        }
            .Select(Request)
            .ToArray();
        foreach (
            var other in new[]
            {
                (
                    prepare.Coordinator with
                    {
                        ExpectedAuthorityStoreVersion = "other-version",
                    },
                    prepare.Object
                ),
                (prepare.Coordinator, prepare.Object with { ObjectId = "other-actor" }),
            }
        )
        {
            using var chunk = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRelocationState(
                    new(
                        prepare.RelocationId,
                        prepare.TargetAttemptGeneration,
                        other.Item1,
                        ZLinkRelocationRole.Source,
                        other.Item2,
                        0,
                        payload.Chunk(0)
                    )
                )
            );
            await runtime.Source.Send().Message(chunk).Async(CancellationToken.None).Admitted;
        }
        var conflict = prepare with { PayloadChecksumCrc32c = prepare.PayloadChecksumCrc32c ^ 1 };
        var failedParts = await Request(conflict);
        try
        {
            Assert.Single(failedParts);
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeRelocationFailed(
                    RawMeshPeerAdmission.ServiceHead(failedParts),
                    out var failed,
                    out var error
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
            Assert.Equal(
                new ZLinkServiceWireCodec.RelocationFailedRecord(
                    conflict.RelocationId,
                    conflict.TargetAttemptGeneration,
                    conflict.Coordinator,
                    conflict.Target,
                    conflict.Object,
                    ZLinkRelocationRole.Target,
                    Pb.FrameworkErrorCode.RelocationDataLost
                ),
                failed
            );
            Assert.Equal(0, target.PrepareCount);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(failedParts);
        }
        for (var ordinal = 0; ordinal < payload.ChunkCount; ordinal++)
        {
            using var chunk = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRelocationState(
                    new(
                        prepare.RelocationId,
                        prepare.TargetAttemptGeneration,
                        prepare.Coordinator,
                        ZLinkRelocationRole.Source,
                        prepare.Object,
                        (uint)ordinal,
                        payload.Chunk(ordinal)
                    )
                )
            );
            await runtime.Source.Send().Message(chunk).Async(CancellationToken.None).Admitted;
        }
        foreach (var reply in await Task.WhenAll(first, duplicate))
        {
            try
            {
                Assert.Single(reply);
                Assert.True(
                    ServiceWireIngressTestDecoders.TryDecodeRelocationReady(
                        RawMeshPeerAdmission.ServiceHead(reply),
                        out var ready,
                        out var error
                    )
                );
                Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
                Assert.Equal(
                    new ZLinkServiceWireCodec.RelocationReadyRecord(
                        prepare.RelocationId,
                        prepare.TargetAttemptGeneration,
                        prepare.Coordinator,
                        prepare.Target,
                        prepare.Object,
                        ZLinkRelocationRole.Target
                    ),
                    ready
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(reply);
            }
        }
        Assert.Equal(1, target.PrepareCount);
        foreach (var ignored in differentIdentityReplies)
        {
            var timeout = await Assert.ThrowsAsync<ZlinkRequestException>(() => ignored);
            Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, timeout.Result);
        }
        var otherTimeout = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
            otherConnectionReply
        );
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, otherTimeout.Result);
    }

    [Fact]
    public async Task ActorJoin_claimed_prepare_assembly_ends_at_source_deadline()
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(null);
        var claimedAt = new TaskCompletionSource<DateTimeOffset>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var target = new CountingRelocationTarget
        {
            ClaimJoinPreparation = () =>
            {
                claimedAt.SetResult(DateTimeOffset.UtcNow);
                return () =>
                {
                    released.SetResult();
                    return ValueTask.CompletedTask;
                };
            },
        };
        runtime.Target.SetCanonicalRelocationTarget(target);
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(1, 1),
            1,
            new("source-owner", 1, runtime.SourceRid, 1, "v-source"),
            new(runtime.TargetRid, runtime.Target.Status().LifecycleGeneration, "target-owner", 1),
            ZLinkRelocationRole.Source,
            new(1, "actor", "actor", 1, 1),
            runtime.SourceRid,
            1,
            1,
            1,
            0,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddSeconds(2).ToUnixTimeMilliseconds())
        );
        var deadline = DateTimeOffset.FromUnixTimeMilliseconds(
            checked((long)prepare.DeadlineUnixMs)
        );
        using var message = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRelocationPrepare(prepare)
        );
        // Send only command 40. The missing chunk keeps assembly pending past the
        // wire deadline while the native request can still receive the target's reply.
        var reply = await runtime
            .Source.Request()
            .Message(message)
            .Timeout(TimeSpan.FromSeconds(6))
            .Async(CancellationToken.None)
            .Reply;
        try
        {
            Assert.True(claimedAt.Task.IsCompletedSuccessfully);
            Assert.True(await claimedAt.Task < deadline);
            Assert.True(released.Task.IsCompletedSuccessfully);
            Assert.Equal(0, target.PrepareCount);
            Assert.Single(reply);
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeRelocationFailed(
                    RawMeshPeerAdmission.ServiceHead(reply),
                    out var failed,
                    out var error
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
            Assert.Equal(prepare.RelocationId, failed.RelocationId);
            Assert.Equal(prepare.TargetAttemptGeneration, failed.TargetAttemptGeneration);
            Assert.Equal(Pb.FrameworkErrorCode.WorkerTimedOut, failed.FailureCode);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(reply);
        }
    }

    internal static (
        ZLinkRelocationTransferPayload Payload,
        ZLinkServiceWireCodec.RelocationPrepareRecord Prepare
    ) CreateActorPreparation(
        ZLinkManagedMeshNode source,
        RoutingId targetRid,
        ulong targetGeneration
    )
    {
        var inventory = new ZLinkRelocationEnvelope(
            Guid.ParseExact("00000000000000010000000000000001", "N"),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor"),
                    ZLinkPlacementObjectKind.Actor,
                    1,
                    1,
                    new byte[] { 1 },
                    [],
                    []
                ),
            ]
        );
        var payload = ZLinkRelocationTransferPayload.Create(
            ZLinkCanonicalActorRelocationWriter.CreateInitial(inventory, applicationVersion: 1),
            64 * 1024
        );
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(1, 1),
            1,
            new(
                "source-owner",
                1,
                source.RoutingId,
                source.Status().LifecycleGeneration,
                "v-source"
            ),
            new(targetRid, targetGeneration, "target-owner", 1),
            ZLinkRelocationRole.Source,
            new(1, string.Empty, "actor", 1, 1),
            source.RoutingId,
            source.Status().LifecycleGeneration,
            (ulong)payload.TotalLength,
            (uint)payload.ChunkCount,
            payload.ChecksumCrc32c,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds())
        );
        return (payload, prepare);
    }

    internal sealed class CountingRelocationTarget : ICanonicalRelocationTarget
    {
        internal int PrepareCount;
        internal Func<Func<ValueTask>>? ClaimJoinPreparation { get; init; }

        public ValueTask<Func<ValueTask>?> ClaimJoinPreparationAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid,
            Func<TimeProvider, TimeSpan> captureArrival
        ) => ValueTask.FromResult(ClaimJoinPreparation?.Invoke());

        public void RetireSourceMembershipNotices(RoutingId sender, ulong senderGeneration) { }

        public bool TrySubmitSourceMembershipLeave(
            RoutingId sender,
            ulong senderGeneration,
            Pb.ActorLeft command
        ) => throw new InvalidOperationException("Unexpected ActorLeft in the Join ingress test.");

        public ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            ZLinkRelocationEnvelope envelope,
            RoutingId source,
            ZLinkCanonicalRelocationPreparationLease lease,
            CancellationToken token
        )
        {
            Interlocked.Increment(ref PrepareCount);
            lease.MarkPrepared();
            return ValueTask.FromResult(
                new ZLinkServiceWireCodec.RelocationReadyRecord(
                    prepare.RelocationId,
                    prepare.TargetAttemptGeneration,
                    prepare.Coordinator,
                    prepare.Target,
                    prepare.Object,
                    ZLinkRelocationRole.Target
                )
            );
        }

        public void ReadySubmitted(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId source
        ) { }

        public void ReadySubmissionFailed(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId source
        ) { }

        public ValueTask AbortPreparedAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId source
        ) => ValueTask.CompletedTask;

        public ValueTask StageDataAsync(
            ZLinkServiceWireCodec.RelocationDataRecord data,
            RoutingId source,
            CancellationToken token
        ) => throw new NotSupportedException();

        public ValueTask CutoverAsync(
            ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
            RoutingId source,
            CancellationToken token
        ) => throw new NotSupportedException();
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, true, true)]
    public async Task ManagedSource_Command28Request_ConsumesCommand20TailAndApplicationReply(
        bool targetDialsSource,
        bool targetSpotUnavailable,
        bool retainInactiveSpot
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "mesh");
        await using var target = new ZLinkManagedMeshNode(context, "mesh");
        await using var targetMonitor = target.OpenMonitor();
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"actor-join-source-{suffix}");
        var targetRid = RoutingId.From($"actor-join-target-{suffix}");
        const string targetSpotId = "target-spot";

        source.SetRoutingId(sourceRid);
        source.SetBind("tcp://127.0.0.1:*");
        target.SetRoutingId(targetRid);
        target.SetBind("tcp://127.0.0.1:*");
        var targetSpot = (ZLinkManagedSpot)target.GetOrCreateSpot(targetSpotId, out var created);
        Assert.True(created);
        source.ObserveSpotAuthority(
            targetRid,
            targetSpotId,
            targetSpot.LifecycleGeneration,
            target.Status().LifecycleGeneration,
            targetSpot.AuthorityOwnerGeneration,
            ownerLeaseGeneration: 7
        );
        target.Start();
        source.Start();
        if (targetDialsSource)
            target.ConnectPeer(source.Status().LocalEndpoint, sourceRid);
        else
            source.ConnectPeer(target.Status().LocalEndpoint, targetRid);

        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        if (retainInactiveSpot)
            targetSpot.AddActor();
        if (targetSpotUnavailable)
            targetSpot.Dispose();

        var operationId = source.AllocateOperationId();
        var request = new ZLinkBackendCanonicalActorJoinRequest(
            new ZLinkBackendActorRef(sourceRid, "actor-1", 11),
            source.Status().LifecycleGeneration,
            ActorAuthorityOwnerGeneration: 3,
            ActorOwnerLeaseGeneration: 5,
            Entry: false,
            targetRid,
            targetSpotId,
            targetSpot.LifecycleGeneration,
            target.Status().LifecycleGeneration,
            targetSpot.AuthorityOwnerGeneration,
            TargetOwnerLeaseGeneration: 7,
            "ZLinkFrameworkActorJoinRequest",
            "application/json",
            "{\"request\":true}"u8.ToArray()
        );

        Assert.Equal(
            SubmitResult.Ok,
            source.TryRequestCanonicalActorJoin(request, operationId, TimeSpan.FromSeconds(2))
        );

        if (targetSpotUnavailable)
        {
            var (failure, failureParts) = await ReceiveCompletionAsync(source, operationId);
            try
            {
                Assert.Equal((int)RequestResult.InternalError, failure.TerminalResult);
                Assert.Equal((int)Pb.FrameworkErrorCode.RouteNotConnected, failure.FailureErrno);
                var error = Assert.IsType<ZLinkFrameworkException>(
                    ZLinkRequestFailureMapper.CreateCompletionException(
                        RequestResult.InternalError,
                        failure.FailureErrno,
                        "Actor Join"
                    )
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(failureParts);
            }
            return;
        }

        // The target queues command 28 only when Core delivered a Request with
        // a request sequence. A one-way command 28 is rejected before this
        // record can be observed.
        var ingress = await ReceiveActorJoinAsync(target);
        using var applicationReply = Message.From(
            ZLinkApplicationPayloadEnvelopeCodec.Encode(
                "ActorJoinReply",
                "application/json",
                "{\"accepted\":true}"u8
            )
        );
        Assert.Equal(
            SubmitResult.Ok,
            ingress.ReplyJoin(ActorJoinResult.Accepted, [applicationReply])
        );

        var (completion, replyParts) = await ReceiveCompletionAsync(source, operationId);
        try
        {
            Assert.Equal(MeshRecordKind.Completion, completion.Kind);
            Assert.Equal(MeshOperationKind.ActorJoin, completion.OperationKind);
            Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
            Assert.Equal(0, completion.FailureErrno);
            var join = Assert.IsType<ActorJoinCompletion>(completion.JoinCompletion);
            Assert.Equal(ActorJoinResult.Accepted, join.JoinResult);
            Assert.Equal(targetRid, join.Actor.NodeRid);
            Assert.Equal(targetSpotId, join.Location.SpotId);
            Assert.Equal(targetSpot.LifecycleGeneration, join.Location.SpotGeneration);
            Assert.Equal(
                checked((uint)ZLinkRemoteActorJoinPackets.ConservativeReceiveChunkLimitBytes),
                join.ReceiveChunkLimitBytes
            );
            Assert.Equal("application/json", join.ReplyContentType);

            var applicationFrame = Assert.Single(replyParts);
            Assert.True(
                ZLinkApplicationPayloadEnvelopeCodec.TryDecode(
                    applicationFrame.AsReadOnlyMemory(),
                    out var application
                )
            );
            Assert.Equal("ActorJoinReply", application.PacketName);
            Assert.Equal("application/json", application.ContentType);
            Assert.Equal("{\"accepted\":true}"u8.ToArray(), application.Payload.ToArray());
            Assert.Equal(0UL, targetMonitor.Status().ProtocolErrors);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replyParts);
        }
    }

    [Fact]
    public async Task ManagedSource_Command28Request_LostReplyEndsWithoutResubmission()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        ReplySubmitOperation? firstReplyRoute = null;
        var replySubmits = 0;
        await using var source = new ZLinkManagedMeshNode(context, "mesh");
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            nativeTerminalReplySubmitOverride: reply =>
            {
                firstReplyRoute ??= reply;
                if (ReferenceEquals(firstReplyRoute, reply))
                    return SubmitResult.Ok;
                reply.Submit();
                Interlocked.Increment(ref replySubmits);
                return SubmitResult.Ok;
            }
        );
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"actor-join-source-{suffix}");
        var targetRid = RoutingId.From($"actor-join-target-{suffix}");
        const string targetSpotId = "target-spot";

        source.SetRoutingId(sourceRid);
        source.SetBind("tcp://127.0.0.1:*");
        target.SetRoutingId(targetRid);
        target.SetBind("tcp://127.0.0.1:*");
        var targetSpot = (ZLinkManagedSpot)target.GetOrCreateSpot(targetSpotId, out var created);
        Assert.True(created);
        source.ObserveSpotAuthority(
            targetRid,
            targetSpotId,
            targetSpot.LifecycleGeneration,
            target.Status().LifecycleGeneration,
            targetSpot.AuthorityOwnerGeneration,
            ownerLeaseGeneration: 7
        );
        source.Start();
        target.Start();
        target.ConnectPeer(source.Status().LocalEndpoint, sourceRid);

        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var operationId = source.AllocateOperationId();
        var completionDeliveries = 0;
        source.SetCompletionHandlerCore(
            (record, _) =>
            {
                if (record.Kind == MeshRecordKind.Completion && record.OperationId == operationId)
                    Interlocked.Increment(ref completionDeliveries);
                return false;
            }
        );
        var request = new ZLinkBackendCanonicalActorJoinRequest(
            new ZLinkBackendActorRef(sourceRid, "actor-lost-reply", 11),
            source.Status().LifecycleGeneration,
            ActorAuthorityOwnerGeneration: 3,
            ActorOwnerLeaseGeneration: 5,
            Entry: false,
            targetRid,
            targetSpotId,
            targetSpot.LifecycleGeneration,
            target.Status().LifecycleGeneration,
            targetSpot.AuthorityOwnerGeneration,
            TargetOwnerLeaseGeneration: 7,
            "ZLinkFrameworkActorJoinRequest",
            "application/json",
            "{}"u8.ToArray()
        );

        var admissionDeadline = DateTimeOffset.UtcNow.AddSeconds(8).ToUnixTimeMilliseconds();
        Assert.Equal(
            SubmitResult.Ok,
            source.TryRequestCanonicalActorJoin(request, operationId, TimeSpan.FromSeconds(8))
        );

        var firstIngress = await ReceiveActorJoinAsync(target);
        Assert.Equal(new MeshOperationId(0, operationId.Low), firstIngress.OperationId);
        var admissions = new ZLinkActorHandoffAdmissions();
        var executions = 0;
        ValueTask<ZLinkRemoteActorAdmissionReply> AdmitAsync(MeshReceiveRecord ingress) =>
            admissions.AdmitAsync(
                new ZLinkRemoteActorAdmissionRequest(
                    request.Actor.ActorId,
                    "Sample.Actor",
                    "source-spot",
                    sourceRid.ToBytes().ToArray(),
                    request.ContentType,
                    request.ApplicationPayload.ToArray(),
                    ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(
                        sourceRid,
                        request.Actor.ActorId,
                        request.Actor.Generation,
                        request.ActorNodeGeneration,
                        ingress.OperationId.Low
                    ),
                    admissionDeadline
                ),
                targetSpotId,
                _ =>
                {
                    Interlocked.Increment(ref executions);
                    return ValueTask.FromResult(
                        new ZLinkRemoteActorAdmissionReply(
                            false,
                            "application/json",
                            "{\"reason\":\"ZoneMaintenance\"}"u8.ToArray(),
                            admissionDeadline
                        )
                    );
                },
                CancellationToken.None
            );
        var firstDecision = await AdmitAsync(firstIngress);
        Assert.False(firstDecision.Accepted);
        var duplicateDecision = await AdmitAsync(firstIngress);
        Assert.Same(firstDecision, duplicateDecision);
        Assert.Equal(1, Volatile.Read(ref executions));
        using var firstReply = Message.From(firstDecision.Reply);
        Assert.Equal(
            SubmitResult.Ok,
            firstIngress.ReplyJoin(ActorJoinResult.Rejected, [firstReply])
        );
        Assert.NotNull(firstReplyRoute);
        Assert.Equal(0, Volatile.Read(ref replySubmits));

        // The lower source RID's outbound direction wins reciprocal HANDOVER.
        // The binding's physical-loss result ends this started operation.
        source.ConnectPeer(target.Status().LocalEndpoint, targetRid);

        var (completion, replyParts) = await ReceiveCompletionAsync(source, operationId);
        try
        {
            Assert.Equal(operationId, completion.OperationId);
            Assert.Equal((int)RequestResult.NotConnected, completion.TerminalResult);
            Assert.Null(completion.JoinCompletion);
            Assert.Empty(replyParts);
            Assert.Equal(1, Volatile.Read(ref completionDeliveries));
            Assert.Equal(1, Volatile.Read(ref executions));
            Assert.Equal(0, Volatile.Read(ref replySubmits));
            await WaitUntilAsync(() =>
                source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
            );
            foreach (
                var (node, domain) in new[]
                {
                    (target, MeshReadyDomains.Application),
                    (source, MeshReadyDomains.Infrastructure),
                }
            )
            {
                using var ready = new MeshReadyBatch();
                node.DrainReady(domain, ready, RecvFlags.DontWait);
                for (var index = 0; index < ready.Count; index++)
                {
                    using var claim = ready.TakeClaim(index);
                    using var received = new MeshReceiveBatch();
                    while (claim.Receive(received, RecvFlags.DontWait))
                    {
                        for (var recordIndex = 0; recordIndex < received.Count; recordIndex++)
                        {
                            var record = received[recordIndex];
                            Assert.False(
                                record.OperationKind == MeshOperationKind.ActorJoin
                                    && record.OperationId.Low == operationId.Low
                            );
                        }
                        received.Reset();
                    }
                }
            }
            Assert.Equal(1, Volatile.Read(ref completionDeliveries));
            Assert.Equal(0, Volatile.Read(ref replySubmits));
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replyParts);
            await admissions.ResetGenerationAsync();
        }
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_TerminatesOnNativeReplyChannelExactlyOnce()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, "mesh");
        await using var monitor = target.OpenMonitor();
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"actor-join-source-{suffix}");
        var targetRid = RoutingId.From($"actor-join-target-{suffix}");
        var targetEndpoint = $"inproc://actor-join-target-{suffix}";
        var sourceEndpoint = $"inproc://actor-join-source-{suffix}";
        const string targetSpotId = "target-spot";

        target.SetRoutingId(targetRid);
        target.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        target.SetBind(targetEndpoint);
        var targetSpot = target.GetOrCreateSpot(targetSpotId, out var created);
        Assert.True(created);
        target.Start();

        await using var source = context.CreateDealerSocket();
        using var sourceCompletionOwner = new TestCompletionPollerDriver(source);
        source.SetRoutingId(sourceRid);
        source.Connect(targetEndpoint);
        await SendHelloAsync(source, sourceEndpoint);
        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            source,
            "mesh",
            sourceEndpoint
        );
        await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 1);
        await ReceiveAdmissionProbeAsync(source);

        var acceptedRequest = CreateRequest(
            correlation: 41,
            sourceRid,
            targetRid,
            target.Status().LifecycleGeneration,
            targetSpotId,
            targetSpot.LifecycleGeneration
        );
        var acceptedReplyTask = SendRequestAsync(source, acceptedRequest);
        var acceptedIngress = await ReceiveActorJoinAsync(target);
        Assert.Equal(
            SubmitResult.Ok,
            acceptedIngress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );
        Assert.Equal(
            SubmitResult.InvalidState,
            acceptedIngress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );

        var acceptedReply = await acceptedReplyTask.WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            _ = DecodeJoinReply(acceptedReply, acceptedRequest.Correlation, out var completion);
            Assert.Equal(ActorJoinResult.Accepted, completion!.JoinResult);
            Assert.Equal(targetSpotId, completion.Spot!.Value.SpotId);
            Assert.Equal(targetSpot.LifecycleGeneration, completion.Spot.Value.SpotGeneration);
            Assert.Equal(
                checked((uint)ZLinkRemoteActorJoinPackets.ConservativeReceiveChunkLimitBytes),
                completion.ReceiveChunkLimitBytes
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(acceptedReply);
        }

        var errorRequest = acceptedRequest with { Correlation = 42 };
        var errorReplyTask = SendRequestAsync(source, errorRequest);
        var errorIngress = await ReceiveActorJoinAsync(target);
        Assert.Equal(
            SubmitResult.Ok,
            errorIngress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );
        Assert.Equal(
            SubmitResult.InvalidState,
            errorIngress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );

        var errorReply = await errorReplyTask.WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            var reply = DecodeJoinReply(errorReply, errorRequest.Correlation, out var completion);
            Assert.Equal((int)RequestResult.InternalError, reply.TerminalResult);
            Assert.Equal((uint)Pb.FrameworkErrorCode.RequestFailed, reply.FailureCode);
            Assert.Null(completion);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(errorReply);
        }

        var rejectedRequest = acceptedRequest with
        {
            Correlation = 43,
            TargetNodeGeneration = checked(target.Status().LifecycleGeneration + 1),
        };
        var rejectedReply = await SendRequestAsync(source, rejectedRequest)
            .WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            var reply = DecodeJoinReply(
                rejectedReply,
                rejectedRequest.Correlation,
                out var completion
            );
            Assert.Equal((int)RequestResult.ProtocolError, reply.TerminalResult);
            Assert.Equal((uint)Pb.FrameworkErrorCode.RequestProtocolError, reply.FailureCode);
            Assert.Null(completion);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(rejectedReply);
        }

        var protocolErrors = monitor.Status().ProtocolErrors;
        var oneWayRequest = acceptedRequest with { Correlation = 44 };
        var application = new ZLinkApplicationPayloadEnvelope(
            "ZLinkFrameworkActorJoinRequest",
            "application/json",
            "{}"u8.ToArray()
        );
        using (
            var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(oneWayRequest, application),
                application.Payload.Span
            )
        )
            await source.Send().Message(record).Async(CancellationToken.None).Admitted;
        await WaitUntilAsync(() => monitor.Status().ProtocolErrors > protocolErrors);
        Assert.Equal(0UL, target.Status().PendingApplicationMessages);
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_BackpressureConsumesReplyGate()
    {
        var attempts = 0;
        var wireSubmits = 0;
        await using var runtime = await ConnectedRuntime.CreateAsync(reply =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
                return SubmitResult.Backpressured;
            reply.Submit();
            Interlocked.Increment(ref wireSubmits);
            return SubmitResult.Ok;
        });
        var request = CreateRequest(
            correlation: 51,
            runtime.SourceRid,
            runtime.TargetRid,
            runtime.Target.Status().LifecycleGeneration,
            runtime.TargetSpotId,
            runtime.TargetSpotGeneration
        );

        var replyTask = SendRequestAsync(runtime.Source, request);
        var ingress = await ReceiveActorJoinAsync(runtime.Target);
        Assert.Equal(
            SubmitResult.Backpressured,
            ingress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );

        Assert.Equal(
            SubmitResult.InvalidState,
            ingress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );
        var timeout = await Assert.ThrowsAsync<ZlinkRequestException>(() => replyTask);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, timeout.Result);
        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.Equal(0, Volatile.Read(ref wireSubmits));
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_TerminatedAdmissionConsumesReplyGate()
    {
        var attempts = 0;
        await using var runtime = await ConnectedRuntime.CreateAsync(_ =>
        {
            Interlocked.Increment(ref attempts);
            return SubmitResult.Terminated;
        });
        await using var monitor = runtime.Target.OpenMonitor();
        var request = CreateRequest(
            correlation: 53,
            runtime.SourceRid,
            runtime.TargetRid,
            runtime.Target.Status().LifecycleGeneration,
            runtime.TargetSpotId,
            runtime.TargetSpotGeneration
        );

        var replyTask = SendRequestAsync(runtime.Source, request);
        var ingress = await ReceiveActorJoinAsync(runtime.Target);
        Assert.Equal(
            SubmitResult.Terminated,
            ingress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );

        await WaitUntilAsync(() => monitor.Status().ProtocolErrors != 0);
        Assert.Equal(
            SubmitResult.InvalidState,
            ingress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );
        var timeout = await Assert.ThrowsAsync<ZlinkRequestException>(() => replyTask);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, timeout.Result);
        Assert.Equal(1, Volatile.Read(ref attempts));
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_ReconnectDoesNotReopenConsumedReply()
    {
        var attempts = 0;
        var currentResult = (int)SubmitResult.Backpressured;
        await using var runtime = await ConnectedRuntime.CreateAsync(reply =>
        {
            Interlocked.Increment(ref attempts);
            var result = (SubmitResult)Volatile.Read(ref currentResult);
            if (result == SubmitResult.Ok)
                reply.Submit();
            return result;
        });
        await using var monitor = runtime.Target.OpenMonitor();
        var staleRequest = CreateRequest(
            correlation: 54,
            runtime.SourceRid,
            runtime.TargetRid,
            runtime.Target.Status().LifecycleGeneration,
            runtime.TargetSpotId,
            runtime.TargetSpotGeneration
        );
        var staleReplyTask = SendRequestAsync(runtime.Source, staleRequest);
        var staleIngress = await ReceiveActorJoinAsync(runtime.Target);
        var pendingRequest = staleRequest with { Correlation = 55 };

        var pendingReplyTask = SendRequestAsync(runtime.Source, pendingRequest);
        var pendingIngress = await ReceiveActorJoinAsync(runtime.Target);
        Assert.Equal(
            SubmitResult.Backpressured,
            pendingIngress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );

        var timeout = await Assert.ThrowsAsync<ZlinkRequestException>(() => pendingReplyTask);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, timeout.Result);
        Assert.Equal(1, Volatile.Read(ref attempts));
        var staleTimeout = await Assert.ThrowsAsync<ZlinkRequestException>(() => staleReplyTask);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, staleTimeout.Result);
        Assert.True(monitor.Status().ProtocolErrors > 0);
        await runtime.DisconnectSourceAsync();
        Volatile.Write(ref currentResult, (int)SubmitResult.Terminated);
        await runtime.ReconnectAsync();
        Assert.Equal(
            SubmitResult.Terminated,
            staleIngress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );
        Assert.Equal(2, Volatile.Read(ref attempts));
        Assert.Equal(
            SubmitResult.InvalidState,
            pendingIngress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );
        Assert.Equal(2, Volatile.Read(ref attempts));
        Volatile.Write(ref currentResult, (int)SubmitResult.Ok);
        var nextRequest = staleRequest with { Correlation = 58 };
        var nextReplyTask = SendRequestAsync(runtime.Source, nextRequest);
        var nextIngress = await ReceiveActorJoinAsync(runtime.Target);
        Assert.Equal(
            SubmitResult.Ok,
            nextIngress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );
        var nextReply = await nextReplyTask.WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            _ = DecodeJoinReply(nextReply, nextRequest.Correlation, out var completion);
            Assert.Equal(ActorJoinResult.Accepted, completion!.JoinResult);
            Assert.Equal(3, Volatile.Read(ref attempts));
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(nextReply);
        }
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_HandoverPreservesConsumedReplyAndAdmitsNewRequest()
    {
        var attempts = 0;
        var currentResult = (int)SubmitResult.Backpressured;
        await using var runtime = await ConnectedRuntime.CreateAsync(reply =>
        {
            Interlocked.Increment(ref attempts);
            var result = (SubmitResult)Volatile.Read(ref currentResult);
            if (result == SubmitResult.Ok)
                reply.Submit();
            return result;
        });
        await using var monitor = runtime.Target.OpenMonitor();
        var staleRequest = CreateRequest(
            correlation: 56,
            runtime.SourceRid,
            runtime.TargetRid,
            runtime.Target.Status().LifecycleGeneration,
            runtime.TargetSpotId,
            runtime.TargetSpotGeneration
        );

        var staleReplyTask = SendRequestAsync(runtime.Source, staleRequest);
        var staleIngress = await ReceiveActorJoinAsync(runtime.Target);
        Assert.Equal(
            SubmitResult.Backpressured,
            staleIngress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );

        var timeout = await Assert.ThrowsAsync<ZlinkRequestException>(() => staleReplyTask);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, timeout.Result);
        Assert.Equal(1, Volatile.Read(ref attempts));
        var protocolErrors = monitor.Status().ProtocolErrors;
        await runtime.HandoverAsync();
        Assert.Equal(
            SubmitResult.InvalidState,
            staleIngress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );
        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.Equal(protocolErrors, monitor.Status().ProtocolErrors);
        Assert.Equal(1UL, runtime.Target.Status().AdmittedPeerCount);

        await runtime.SendPriorHelloAsync();
        await runtime.DisconnectPriorSourceAsync();
        Assert.Equal(
            SubmitResult.InvalidState,
            staleIngress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );
        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.Equal(protocolErrors, monitor.Status().ProtocolErrors);
        Assert.Equal(1UL, runtime.Target.Status().AdmittedPeerCount);

        Volatile.Write(ref currentResult, (int)SubmitResult.Ok);
        var replacementRequest = staleRequest with { Correlation = 57 };
        var replacementReplyTask = SendRequestAsync(runtime.Source, replacementRequest);
        var replacementIngress = await ReceiveActorJoinAsync(runtime.Target);
        Assert.Equal(
            SubmitResult.Ok,
            replacementIngress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );

        var replacementReply = await replacementReplyTask.WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            _ = DecodeJoinReply(
                replacementReply,
                replacementRequest.Correlation,
                out var completion
            );
            Assert.Equal(ActorJoinResult.Accepted, completion!.JoinResult);
            Assert.Equal(2, Volatile.Read(ref attempts));
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(replacementReply);
        }
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_IdempotentHelloThenDisconnect_RemovesAdmittedPeerPromptly()
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(_ => SubmitResult.Ok);

        Assert.Equal(1UL, runtime.Target.Status().AdmittedPeerCount);
        await runtime.SendIdempotentHelloAsync();
        Assert.Equal(1UL, runtime.Target.Status().AdmittedPeerCount);

        await runtime.DisconnectSourceAsync();
        await WaitUntilAsync(() => runtime.Target.Status().AdmittedPeerCount == 0);
    }

    [Fact]
    public async Task RouteAdmission_PriorHelloThenExactDisconnect_DoesNotReplaceCurrentPeer()
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(_ => SubmitResult.Ok);

        for (var iteration = 0; iteration < 6; iteration++)
        {
            await runtime.HandoverAsync();
            await runtime.SendPriorHelloAndDisconnectAsync();

            // The old Hello may either be rejected or be discarded with its
            // closing transport. In both cases it must never steal the logical
            // RID: the current pair still has to receive its exact Admit reply.
            await Task.Delay(50);
            await runtime.SendIdempotentHelloAsync();
            Assert.Equal(1UL, runtime.Target.Status().AdmittedPeerCount);
        }
    }

    [Fact]
    public async Task HandoverAdmissionFailure_DisposeClosesUnpublishedReplacement()
    {
        var runtime = await ConnectedRuntime.CreateAsync(_ => SubmitResult.Ok);
        try
        {
            await Assert.ThrowsAsync<TimeoutException>(() =>
                runtime.HandoverAsync(
                    admitReplacement: static (_, _) =>
                        Task.FromException<Received>(
                            new TimeoutException("Route admission reply was not received.")
                        )
                )
            );
        }
        finally
        {
            await runtime.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Fact]
    public async Task RouteAdmission_ReplacedSelectedRouteEndsAdmissionUntilNewHandshake()
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(_ => SubmitResult.Ok);
        Assert.Equal(1UL, runtime.Target.Status().AdmittedPeerCount);

        await runtime.HandoverAsync(
            admitReplacement: async (replacement, sourceEndpoint) =>
            {
                // Core selected a new route for the same RID (Core ROUTER
                // §10.1). The admission of the replaced route does not carry
                // over: readiness ends before the new route's handshake.
                await WaitUntilAsync(() => runtime.Target.Status().AdmittedPeerCount == 0);
                await SendHelloAsync(replacement, sourceEndpoint);
                return await RawMeshPeerAdmission.CompleteAsync(
                    replacement,
                    "mesh",
                    sourceEndpoint
                );
            }
        );

        await WaitUntilAsync(() => runtime.Target.Status().AdmittedPeerCount == 1);
    }

    [Fact]
    public async Task RouteAdmission_HandoverStartsFreshLivenessDeadline()
    {
        var time = new ControllableTimeProvider();
        await using var runtime = await ConnectedRuntime.CreateAsync(_ => SubmitResult.Ok, time);
        // An ACK renews the deadline from the time the node applies it, so each one is
        // applied before the clock moves.
        async Task ProbeAcknowledgedAsync()
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (
                await runtime.Target._lane.RunAsync(() =>
                    runtime.Target._peersByRid[runtime.SourceRid].Liveness?.OutstandingProbeId
                ) != 0
            )
                await Task.Delay(TimeSpan.FromMilliseconds(10), timeout.Token);
        }

        await ProbeAcknowledgedAsync();
        time.AdvanceMonotonic(ZLinkServiceLiveness.PeerTimeout - TimeSpan.FromSeconds(2));
        await runtime.HandoverAsync();
        await ProbeAcknowledgedAsync();
        time.AdvanceMonotonic(TimeSpan.FromSeconds(3));
        runtime.Target.ProcessInfrastructure(time.GetTimestamp());

        Assert.Equal(1UL, runtime.Target.Status().AdmittedPeerCount);

        // The replacement stays silent, so its own deadline ends the admission.
        time.AdvanceMonotonic(ZLinkServiceLiveness.PeerTimeout);
        runtime.Target.SignalReceiveOwner();
        await WaitUntilAsync(() => runtime.Target.Status().AdmittedPeerCount == 0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PumpCloseRejectsNewImmediateSendsBeforeNodeDisposal(
        bool publishDrainingAfterClose
    )
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(_ => SubmitResult.Ok);
        var pump = new Zlink.Framework.Runtime.Backend.DotNet.ZLinkMeshDispatchPump(
            runtime.Target,
            runtime.Target.Completions
        );
        await pump.DisposeAsync();
        if (publishDrainingAfterClose)
            runtime.Target.PublishDraining();
        Assert.Equal(MeshNodeState.Stopped, runtime.Target.Status().State);
        using var payload = Message.From(new byte[] { 1 });
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await runtime.Target.SendToNodeDirectAsync(
                runtime.SourceRid,
                [payload],
                SendFlags.None,
                default,
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
    }

    [Fact]
    public async Task ImmediatelyAdmittedSend_CompletesFromTheSubmitResultWithoutACompletionEntry()
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(_ => SubmitResult.Ok);
        // Spec 01-submit-and-completion §10: an immediately admitted send completes
        // from its submit result and makes no completion-table entry, so the
        // submitter holds a completed send and a closed table cannot reject it.
        runtime.Target.Completions.FailAll(RequestResult.Terminated);
        for (var index = 0; index < 16; index++)
        {
            using var payload = Message.From(new byte[] { 1 });
            var send = runtime.Target.SendToNodeDirectAsync(
                runtime.SourceRid,
                [payload],
                SendFlags.None,
                default,
                CancellationToken.None
            );
            Assert.True(send.IsCompletedSuccessfully);
            await send;
        }
    }

    [Fact]
    public async Task WritableRouteWithoutInboundRecords_DoesNotCreateReceivePressure()
    {
        const int capacity = ZLinkReceiveBatchBudget.MaximumRecords * 2;
        using var queue = new ZLinkApplicationJobQueue(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: capacity,
                EffectiveProcessorCount: 1,
                EffectiveMaxQueuedApplicationJobs: capacity
            )
        );
        await using var runtime = await ConnectedRuntime.CreateAsync(
            _ => SubmitResult.Ok,
            applicationJobQueue: queue
        );
        runtime.Source.SetReceiveFlowState(ReceiveFlowState.Paused);
        Task? pending = null;
        var started = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(2))
        {
            using var payload = Message.From(new byte[] { 1 });
            var send = runtime
                .Target.SendToNodeDirectAsync(
                    runtime.SourceRid,
                    [payload],
                    SendFlags.None,
                    default,
                    CancellationToken.None
                )
                .AsTask();
            await Task.WhenAny(send, Task.Delay(50));
            if (!send.IsCompleted)
            {
                pending = send;
                break;
            }
            await send;
            await Task.Delay(10);
        }
        Assert.NotNull(pending);
        var occupied = new List<ZLinkApplicationJobQueueLease>();
        try
        {
            // Existing jobs stay below the pause boundary. A receive batch
            // reserved on WRITABLE alone would cross that boundary.
            var heldCount = checked((int)queue.GetStatus().ResumePermitCount);
            for (var index = 0; index < heldCount; index++)
            {
                var lease = await queue.AcquireAsync(
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.Local
                );
                lease.MarkQueued();
                occupied.Add(lease);
            }
            queue.ResetMetrics();
            runtime.Source.SetReceiveFlowState(ReceiveFlowState.Running);
            await pending.WaitAsync(TimeSpan.FromSeconds(2));
            await Task.Delay(200);
            Assert.Equal(0UL, queue.GetPressureMetrics().PausedTransitionCount);
            Assert.Equal(
                ZLinkApplicationJobQueuePressureState.Running,
                queue.GetStatus().PressureState
            );
        }
        finally
        {
            foreach (var lease in occupied)
                lease.Dispose();
        }
    }

    [Fact]
    public async Task RouterMonitor_HandoverReportsCurrentConnectionIdentity()
    {
        Assert.Null(typeof(MonitorEvent).GetProperty("TransportPairId"));
        Assert.Null(typeof(MonitorEvent).GetProperty("TransportPairGeneration"));
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var router = context.CreateRouterSocket();
        router.Options.Handover = true;
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"monitor-source-{suffix}");
        router.SetRoutingId(RoutingId.From($"monitor-target-{suffix}"));
        router.Bind("tcp://127.0.0.1:*");
        var endpoint = router.Options.LastEndpoint;
        using var monitor = router.MonitorOpen(
            SocketEvent.ConnectionReady | SocketEvent.Disconnected
        );

        await using var first = context.CreateDealerSocket();
        first.SetRoutingId(sourceRid);
        first.Connect(endpoint);
        var firstReady = await ReceiveMonitorEventAsync(monitor, MonitorEventType.ConnectionReady);

        await using var replacement = context.CreateDealerSocket();
        replacement.SetRoutingId(sourceRid);
        replacement.Connect(endpoint);
        var replacementReady = await ReceiveMonitorEventAsync(
            monitor,
            MonitorEventType.ConnectionReady
        );

        Assert.Equal(sourceRid, firstReady.RoutingId);
        Assert.Equal(sourceRid, replacementReady.RoutingId);
        Assert.NotEqual(0UL, firstReady.ConnectionId);
        Assert.NotEqual(
            (firstReady.ConnectionId, firstReady.TransportLane),
            (replacementReady.ConnectionId, replacementReady.TransportLane)
        );

        await first.DisposeAsync();
        var disconnected = await ReceiveMonitorEventAsync(monitor, MonitorEventType.Disconnected);
        Assert.Equal(firstReady.ConnectionId, disconnected.ConnectionId);
        Assert.Equal(firstReady.TransportLane, disconnected.TransportLane);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorCreateCompletion_AfterHandover_ReplaysOnCurrentRoute(
        bool requestConnectionEnded
    )
    {
        await using var runtime = await ConnectedRuntime.CreateAsync(submit: null);
        var operationTarget = new DeferredActorCreateOperationTarget();
        runtime.Target.SetActorCreateOperationTarget(operationTarget);
        const ulong correlation = 58;
        var targetGeneration = runtime.Target.Status().LifecycleGeneration;
        var operation = new ActorCreateOperation(
            correlation,
            new MeshOperationId(83, 89),
            runtime.SourceRid,
            1,
            "remote-actor",
            "Sample.RemoteActor",
            checked((ulong)DateTimeOffset.UtcNow.AddSeconds(30).ToUnixTimeMilliseconds()),
            runtime.TargetRid,
            targetGeneration,
            ZLinkEnvelopeCodec.DefaultContentType,
            ReadOnlyMemory<byte>.Empty
        );

        var replyTask = SendActorCreateRequestAsync(runtime.Source, operation);
        await operationTarget.Started.WaitAsync(TimeSpan.FromSeconds(2));

        // A duplicate/replacement Hello can race with a slow Store commit. The
        // request's captured Core reply operation remains the exact route for
        // the terminal, also after that connection yielded its route. Once the
        // connection has ended, only a replay on the current route can answer.
        await runtime.HandoverAsync();
        if (requestConnectionEnded)
            await runtime.EndPriorSourceAsync();
        else
            Assert.False(replyTask.IsCompleted);
        var currentRouteReplyTask = SendActorCreateRequestAsync(runtime.Source, operation);
        await Task.Delay(50);
        operationTarget.Complete(
            new ActorCreateOperationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(
                    ActorCreateResult.Created,
                    new ActorRef(operation.ActorId, 71, "mesh", runtime.TargetRid)
                )
            )
        );

        if (!requestConnectionEnded)
            await AssertCreatedAsync(replyTask);
        await AssertCreatedAsync(currentRouteReplyTask);
        Assert.Equal(1, operationTarget.Calls);
        if (requestConnectionEnded)
            Assert.False(replyTask.IsCompletedSuccessfully);

        async Task AssertCreatedAsync(Task<IReadOnlyList<Message>> request)
        {
            var parts = await request;
            try
            {
                Assert.Single(parts);
                Assert.True(
                    ZLinkServiceWireCodec.TryDecodeCreationReply(
                        parts,
                        MeshOperationKind.ActorCreate,
                        "mesh",
                        runtime.TargetRid,
                        out var reply,
                        out var completion,
                        out var error
                    )
                );
                Assert.Equal(correlation, reply.Correlation);
                Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
                var created = Assert.IsType<ActorCreateCompletion>(completion);
                Assert.Equal(ActorCreateResult.Created, created.Result);
                Assert.Equal("remote-actor", created.Actor.ActorId);
                Assert.Equal(71UL, created.Actor.ObjectGeneration);
                Assert.Equal(runtime.TargetRid, created.Actor.NodeRid);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_ClockAdvanceDoesNotReopenConsumedReply()
    {
        var attempts = 0;
        var time = new ManualTimeProvider();
        await using var runtime = await ConnectedRuntime.CreateAsync(
            _ =>
            {
                Interlocked.Increment(ref attempts);
                return SubmitResult.Backpressured;
            },
            time
        );
        await using var monitor = runtime.Target.OpenMonitor();
        var request = CreateRequest(
            correlation: 55,
            runtime.SourceRid,
            runtime.TargetRid,
            runtime.Target.Status().LifecycleGeneration,
            runtime.TargetSpotId,
            runtime.TargetSpotGeneration
        );

        var replyTask = SendRequestAsync(runtime.Source, request);
        var ingress = await ReceiveActorJoinAsync(runtime.Target);
        Assert.Equal(
            SubmitResult.Backpressured,
            ingress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            )
        );

        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.Equal(
            SubmitResult.InvalidState,
            ingress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );
        await WaitUntilAsync(() => monitor.Status().ProtocolErrors != 0);
        time.Advance(TimeSpan.FromSeconds(6));
        var timeout = await Assert.ThrowsAsync<ZlinkRequestException>(() => replyTask);
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, timeout.Result);
        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.Equal(
            SubmitResult.InvalidState,
            ingress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
        );
    }

    [Fact]
    public async Task CanonicalActorJoinRequest_ConcurrentAcceptedAndErrorSubmitOneWire()
    {
        var wireSubmits = 0;
        await using var runtime = await ConnectedRuntime.CreateAsync(reply =>
        {
            reply.Submit();
            Interlocked.Increment(ref wireSubmits);
            return SubmitResult.Ok;
        });
        var request = CreateRequest(
            correlation: 52,
            runtime.SourceRid,
            runtime.TargetRid,
            runtime.Target.Status().LifecycleGeneration,
            runtime.TargetSpotId,
            runtime.TargetSpotGeneration
        );
        var replyTask = SendRequestAsync(runtime.Source, request);
        var ingress = await ReceiveActorJoinAsync(runtime.Target);
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var accepted = Task.Run(async () =>
        {
            await start.Task;
            return ingress.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>());
        });
        var error = Task.Run(async () =>
        {
            await start.Task;
            return ingress.ReplyTerminal(
                RequestResult.InternalError,
                (uint)Pb.FrameworkErrorCode.RequestFailed
            );
        });

        start.SetResult();
        var acceptedResult = await accepted;
        var errorResult = await error;
        var results = new[] { acceptedResult, errorResult };
        Assert.Contains(SubmitResult.Ok, results);
        Assert.Contains(SubmitResult.InvalidState, results);
        Assert.Equal(1, Volatile.Read(ref wireSubmits));

        var parts = await replyTask.WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            var reply = DecodeJoinReply(parts, request.Correlation, out var completion);
            if (acceptedResult == SubmitResult.Ok)
            {
                Assert.Equal(ActorJoinResult.Accepted, completion!.JoinResult);
            }
            else
            {
                Assert.Equal((int)RequestResult.InternalError, reply.TerminalResult);
                Assert.Equal((uint)Pb.FrameworkErrorCode.RequestFailed, reply.FailureCode);
            }
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static ActorJoinRequest CreateRequest(
        ulong correlation,
        RoutingId sourceRid,
        RoutingId targetRid,
        ulong targetNodeGeneration,
        string targetSpotId,
        ulong targetSpotGeneration
    ) =>
        new(
            correlation,
            new ActorRef("actor-1", 7, "mesh", sourceRid),
            ActorNodeGeneration: 1,
            ActorAuthorityOwnerGeneration: 3,
            ActorOwnerLeaseGeneration: 5,
            Entry: false,
            targetSpotId,
            targetSpotGeneration,
            targetRid,
            targetNodeGeneration,
            TargetAuthorityOwnerGeneration: 4,
            TargetOwnerLeaseGeneration: 6
        );

    private static Task<IReadOnlyList<Message>> SendRequestAsync(
        IDealerSocket source,
        ActorJoinRequest request
    )
    {
        var application = new ZLinkApplicationPayloadEnvelope(
            "ZLinkFrameworkActorJoinRequest",
            "application/json",
            "{}"u8.ToArray()
        );
        using var record = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request, application),
            application.Payload.Span
        );
        return source
            .Request()
            .Message(record)
            .Timeout(TimeSpan.FromSeconds(2))
            .Async(CancellationToken.None)
            .Reply;
    }

    private static Task<IReadOnlyList<Message>> SendActorCreateRequestAsync(
        IDealerSocket source,
        ActorCreateOperation operation
    )
    {
        using var head = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeActorCreate(operation),
            operation.Payload.Span
        );
        return source
            .Request()
            .Message(head)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async(CancellationToken.None)
            .Reply;
    }

    private static ZLinkServiceWireCodec.ReplyRecord DecodeJoinReply(
        IReadOnlyList<Message> parts,
        ulong correlation,
        out ActorJoinReplyCompletion? completion
    )
    {
        Assert.Single(parts);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                parts,
                out var reply,
                out completion,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(correlation, reply.Correlation);
        return reply;
    }

    private static async Task<MeshReceiveRecord> ReceiveActorJoinAsync(
        ZLinkManagedMeshNode target,
        TimeSpan? timeout = null
    )
    {
        var deadlineTimeout = timeout ?? TimeSpan.FromSeconds(2);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
        {
            using var ready = new MeshReadyBatch();
            target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                while (claim.Receive(received, RecvFlags.DontWait))
                {
                    for (var recordIndex = 0; recordIndex < received.Count; recordIndex++)
                    {
                        var record = received[recordIndex];
                        if (record.OperationKind == MeshOperationKind.ActorJoin)
                            return record;
                    }
                    received.Reset();
                }
            }
            await Task.Delay(10);
        }
        throw new TimeoutException("Canonical actorJoin ingress was not queued.");
    }

    private static async Task<(
        MeshReceiveRecord Record,
        IReadOnlyList<Message> Parts
    )> ReceiveCompletionAsync(ZLinkManagedMeshNode source, MeshOperationId operationId)
    {
        var deadlineTimeout = TimeSpan.FromSeconds(2);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
        {
            using var ready = new MeshReadyBatch();
            source.DrainReady(MeshReadyDomains.Infrastructure, ready, RecvFlags.DontWait);
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                while (claim.Receive(received, RecvFlags.DontWait))
                {
                    for (var recordIndex = 0; recordIndex < received.Count; recordIndex++)
                    {
                        var record = received[recordIndex];
                        if (
                            record.Kind == MeshRecordKind.Completion
                            && record.OperationId == operationId
                        )
                            return (record, received.RetainMessage(recordIndex));
                    }
                    received.Reset();
                }
            }
            await Task.Delay(10);
        }
        throw new TimeoutException("Canonical actorJoin completion was not queued.");
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var startedAt = Stopwatch.GetTimestamp();
        while (!condition())
        {
            if (Stopwatch.GetElapsedTime(startedAt) >= TimeSpan.FromSeconds(2))
                throw new TimeoutException("Canonical actorJoin setup did not complete.");
            await Task.Delay(10);
        }
    }

    private static async Task<Received> ReceiveAsync(IDealerSocket source)
    {
        var deadlineTimeout = TimeSpan.FromSeconds(2);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
        {
            var received = Received.Create();
            if (source.Recv(received, RecvFlags.DontWait))
                return received;
            received.Dispose();
            await Task.Delay(10);
        }
        throw new TimeoutException("Route admission reply was not received.");
    }

    // Transport liveness §3: a newly admitted raw peer answers its initial probe.
    private static async Task ReceiveAdmissionProbeAsync(IDealerSocket source)
    {
        using var probe = await ReceiveAsync(source);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeLiveness(
                RawMeshPeerAdmission.ServiceHead(probe.Parts),
                out var liveness,
                out _
            )
        );
        Assert.Equal(WireCommand.LivenessProbe, liveness.Command);
        using var ack = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeLiveness(WireCommand.LivenessAck, liveness.ProbeId)
        );
        await source.Send().Message(ack).Async(CancellationToken.None).Admitted;
    }

    private static async Task<MonitorEvent> ReceiveMonitorEventAsync(
        ISocketMonitor monitor,
        MonitorEventType expected
    )
    {
        var deadlineTimeout = TimeSpan.FromSeconds(2);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
        {
            var value = monitor.Recv(RecvFlags.DontWait);
            if (value?.Event == expected)
                return value;
            await Task.Delay(10);
        }
        throw new TimeoutException($"Monitor event '{expected}' was not received.");
    }

    private static async Task SendHelloAsync(IDealerSocket source, string sourceEndpoint)
    {
        var deadlineTimeout = TimeSpan.FromSeconds(2);
        var deadlineStarted = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                using var hello = ZLinkRecordCodec.Encode(
                    ZLinkRecordKind.Service,
                    ZLinkServiceWireCodec.EncodeRouteAdmission(
                        WireCommand.Hello,
                        "mesh",
                        sourceEndpoint,
                        lifecycleGeneration: 1,
                        descriptorRevision: 1,
                        new Dictionary<string, uint>(StringComparer.Ordinal),
                        objectRole: (byte)ZLinkMeshNodeObjectRole.Server
                    )
                );
                await source.Send().Message(hello).Async(CancellationToken.None).Admitted;
                return;
            }
            catch (ZlinkSubmitException)
                when (Stopwatch.GetElapsedTime(deadlineStarted) < deadlineTimeout)
            {
                await Task.Delay(10);
            }
        }
    }

    private sealed class ConnectedRuntime : IAsyncDisposable
    {
        private ConnectedRuntime(
            IContext context,
            ZLinkManagedMeshNode target,
            AppliedConnectionReadyMonitor connectionMonitor,
            IDealerSocket source,
            RoutingId sourceRid,
            RoutingId targetRid,
            string targetSpotId,
            ulong targetSpotGeneration,
            string targetEndpoint,
            string sourceEndpoint,
            TestCompletionPollerDriver sourceCompletionOwner
        )
        {
            Context = context;
            Target = target;
            ConnectionMonitor = connectionMonitor;
            Source = source;
            SourceRid = sourceRid;
            TargetRid = targetRid;
            TargetSpotId = targetSpotId;
            TargetSpotGeneration = targetSpotGeneration;
            TargetEndpoint = targetEndpoint;
            SourceEndpoint = sourceEndpoint;
            _createdSources.Add(source);
            _completionOwners.Add(source, sourceCompletionOwner);
        }

        internal IContext Context { get; }
        internal ZLinkManagedMeshNode Target { get; }
        private AppliedConnectionReadyMonitor ConnectionMonitor { get; }
        internal IDealerSocket Source { get; private set; }
        internal RoutingId SourceRid { get; }
        internal RoutingId TargetRid { get; }
        internal string TargetSpotId { get; }
        internal ulong TargetSpotGeneration { get; }
        private string TargetEndpoint { get; }
        private string SourceEndpoint { get; }
        private IDealerSocket? PriorSource { get; set; }
        private readonly List<IDealerSocket> _createdSources = new();
        private readonly Dictionary<IDealerSocket, TestCompletionPollerDriver> _completionOwners =
            new();

        internal ValueTask DisconnectSourceAsync() => CloseSourceAsync(Source);

        private async ValueTask CloseSourceAsync(IDealerSocket source)
        {
            if (!_completionOwners.Remove(source, out var completionOwner))
            {
                await source.DisposeAsync();
                return;
            }

            try
            {
                completionOwner.Dispose();
            }
            finally
            {
                await source.DisposeAsync();
            }
        }

        internal async Task SendIdempotentHelloAsync()
        {
            await SendHelloAsync(Source, SourceEndpoint);
            using var admission = await ReceiveAsync(Source);
        }

        internal async Task ReconnectAsync()
        {
            var replacement = Context.CreateDealerSocket();
            _createdSources.Add(replacement);
            _completionOwners.Add(replacement, new TestCompletionPollerDriver(replacement));
            replacement.SetRoutingId(SourceRid);
            replacement.Connect(TargetEndpoint);
            await WaitUntilAsync(() =>
                ConnectionMonitor.ReadyAppliedCount >= _createdSources.Count
            );
            Source = replacement;
            await SendHelloAsync(replacement, SourceEndpoint);
            using var admission = await RawMeshPeerAdmission.CompleteAsync(
                replacement,
                "mesh",
                SourceEndpoint
            );
            await ReceiveAdmissionProbeAsync(replacement);
        }

        internal async Task HandoverAsync(
            Func<IDealerSocket, string, Task<Received>>? admitReplacement = null
        )
        {
            var replacement = Context.CreateDealerSocket();
            _createdSources.Add(replacement);
            _completionOwners.Add(replacement, new TestCompletionPollerDriver(replacement));
            replacement.SetRoutingId(SourceRid);
            replacement.Connect(TargetEndpoint);
            await WaitUntilAsync(() =>
                ConnectionMonitor.ReadyAppliedCount >= _createdSources.Count
            );
            if (admitReplacement is null)
            {
                await SendHelloAsync(replacement, SourceEndpoint);
                using var admission = await RawMeshPeerAdmission.CompleteAsync(
                    replacement,
                    "mesh",
                    SourceEndpoint
                );
                await ReceiveAdmissionProbeAsync(replacement);
            }
            else
            {
                using var admission = await admitReplacement(replacement, SourceEndpoint);
                await ReceiveAdmissionProbeAsync(replacement);
            }
            PriorSource = Source;
            Source = replacement;
        }

        internal Task SendPriorHelloAsync()
        {
            if (PriorSource is not { } prior)
                throw new InvalidOperationException("No prior source is available.");
            return SendHelloAsync(prior, SourceEndpoint);
        }

        internal async Task SendPriorHelloAndDisconnectAsync()
        {
            if (PriorSource is not { } prior)
                throw new InvalidOperationException("No prior source is available.");
            PriorSource = null;
            try
            {
                await SendHelloAsync(prior, SourceEndpoint);
            }
            finally
            {
                await CloseSourceAsync(prior);
            }
        }

        internal async ValueTask DisconnectPriorSourceAsync()
        {
            if (PriorSource is not { } prior)
                throw new InvalidOperationException("No prior source is available.");
            PriorSource = null;
            await CloseSourceAsync(prior);
        }

        internal async Task EndPriorSourceAsync()
        {
            var applied = ConnectionMonitor.DisconnectedAppliedCount;
            await DisconnectPriorSourceAsync();
            await WaitUntilAsync(() => ConnectionMonitor.DisconnectedAppliedCount > applied);
        }

        internal static async Task<ConnectedRuntime> CreateAsync(
            Func<ReplySubmitOperation, SubmitResult>? submit,
            TimeProvider? deadlineTimeProvider = null,
            ZLinkApplicationJobQueue? applicationJobQueue = null
        )
        {
            var context = Systems.Zlink.Zlink.CreateContext();
            AppliedConnectionReadyMonitor? connectionMonitor = null;
            var target = new ZLinkManagedMeshNode(
                context,
                "mesh",
                deadlineTimeProvider: deadlineTimeProvider,
                applicationJobQueue: applicationJobQueue,
                nativeTerminalReplySubmitOverride: submit,
                decorateSocketMonitor: monitor =>
                    connectionMonitor = new AppliedConnectionReadyMonitor(monitor)
            );
            var suffix = Guid.NewGuid().ToString("N");
            var sourceRid = RoutingId.From($"actor-join-source-{suffix}");
            var targetRid = RoutingId.From($"actor-join-target-{suffix}");
            var sourceEndpoint = $"inproc://actor-join-source-{suffix}";
            const string targetSpotId = "target-spot";

            target.SetRoutingId(targetRid);
            target.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
            target.SetBind("tcp://127.0.0.1:*");
            var targetSpot = target.GetOrCreateSpot(targetSpotId, out var created);
            Assert.True(created);
            target.Start();
            var targetEndpoint = target.Status().LocalEndpoint;

            var source = context.CreateDealerSocket();
            var sourceCompletionOwner = new TestCompletionPollerDriver(source);
            source.SetRoutingId(sourceRid);
            source.Connect(targetEndpoint);
            await WaitUntilAsync(() => connectionMonitor!.ReadyAppliedCount >= 1);
            await SendHelloAsync(source, sourceEndpoint);

            using var admission = await RawMeshPeerAdmission.CompleteAsync(
                source,
                "mesh",
                sourceEndpoint
            );
            await WaitUntilAsync(() => target.Status().AdmittedPeerCount == 1);
            await ReceiveAdmissionProbeAsync(source);
            return new ConnectedRuntime(
                context,
                target,
                connectionMonitor!,
                source,
                sourceRid,
                targetRid,
                targetSpotId,
                targetSpot.LifecycleGeneration,
                targetEndpoint,
                sourceEndpoint,
                sourceCompletionOwner
            );
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var source in _completionOwners.Keys.ToArray())
                await CloseSourceAsync(source);
            await Target.DisposeAsync();
            await Context.DisposeAsync();
        }
    }

    private sealed class AppliedConnectionReadyMonitor(ISocketMonitor inner) : ISocketMonitor
    {
        private int _readyAppliedCount;
        private int _disconnectedAppliedCount;
        private bool _readyDelivered;
        private bool _disconnectedDelivered;

        internal int ReadyAppliedCount => Volatile.Read(ref _readyAppliedCount);
        internal int DisconnectedAppliedCount => Volatile.Read(ref _disconnectedAppliedCount);

        public MonitorEvent? Recv(RecvFlags flags = RecvFlags.None)
        {
            // The owner applies each returned event before it calls Recv again.
            if (_readyDelivered)
            {
                _readyDelivered = false;
                Interlocked.Increment(ref _readyAppliedCount);
            }
            if (_disconnectedDelivered)
            {
                _disconnectedDelivered = false;
                Interlocked.Increment(ref _disconnectedAppliedCount);
            }

            var value = inner.Recv(flags);
            _disconnectedDelivered = value?.Event == MonitorEventType.Disconnected;
            if (
                value?.Event == MonitorEventType.ConnectionReady
                && (value.Flags & MonitorEventFlags.ConnectionReadyEdge) != 0
            )
                _readyDelivered = true;
            return value;
        }

        public MonitorStatus Status() => inner.Status();

        public void Close() => inner.Close();

        public void Dispose() => inner.Dispose();

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    private sealed class DeferredActorCreateOperationTarget : IActorCreateOperationTarget
    {
        private readonly TaskCompletionSource _started = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<ActorCreateOperationTerminal> _terminal = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        private int _calls;

        internal Task Started => _started.Task;
        internal int Calls => Volatile.Read(ref _calls);

        public async ValueTask<ActorCreateOperationTerminal> CreateAsync(
            ActorCreateOperation operation,
            CancellationToken cancellationToken
        )
        {
            _ = operation;
            Interlocked.Increment(ref _calls);
            _started.TrySetResult();
            return await _terminal.Task.WaitAsync(cancellationToken);
        }

        internal void Complete(ActorCreateOperationTerminal terminal) =>
            _terminal.TrySetResult(terminal);
    }
}
