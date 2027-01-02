// SPDX-License-Identifier: Elastic-2.0

using System.Text.Json.Nodes;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class TargetOwnedCreationTests
{
    private static ZLinkMeshNodeDescriptor CreateTargetDescriptor(
        string meshName,
        RoutingId rid,
        ZLinkLocationOwnerToken owner,
        ulong lifecycleGeneration = 1,
        string stableType = "player",
        int limit = 10
    ) =>
        new(
            meshName,
            rid,
            lifecycleGeneration,
            1,
            "inproc://target",
            new Dictionary<string, int>(StringComparer.Ordinal) { [meshName] = 100 },
            string.Empty,
            owner.OwnerId,
            owner.LeaseGeneration,
            default
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            State = ZLinkFrameworkRuntimeState.Serving,
            EntrySpotId = $"entry:{rid}",
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, limit),
                new ZLinkPopulationCapacity(0, 0, 100),
                []
            ),
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    stableType,
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    limit,
                    EntryAccepted: true
                ),
            ],
        };

    private static ZLinkObjectReservationRequest CreateActorRequest(
        string actorId,
        ZLinkMeshNodeDescriptor target,
        ZLinkLocationOwnerToken owner,
        ZLinkCreationOperationId? operationId = null
    ) =>
        new(
            ZLinkPlacementObjectKind.Actor,
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
            "player",
            ReadOnlyMemory<byte>.Empty,
            new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid),
            target.LifecycleGeneration,
            owner,
            ZLinkActorAuthorityPayloadCodec.Encode(
                new ZLinkActorAuthorityPayload(
                    ZLinkActorAuthorityState.Creating,
                    "player",
                    actorId,
                    target.EntrySpotId!,
                    target.LifecycleGeneration,
                    ZLinkSpotKind.Entry,
                    owner.OwnerId,
                    checked((ulong)owner.LeaseGeneration),
                    target.MeshName,
                    target.Rid,
                    target.LifecycleGeneration
                )
            ),
            new ZLinkCapacityVector(1, 0, null)
        )
        {
            OperationId = operationId,
        };

    private static async ValueTask<(
        ZLinkInMemoryLocationStore Provider,
        ZLinkProviderLocationRepository Repository,
        ZLinkLocationOwnerToken Owner,
        ZLinkMeshNodeDescriptor Target
    )> SetupRepositoryAsync(string ownerId = "owner-1", ManualTimeProvider? clock = null)
    {
        var time = clock ?? new ManualTimeProvider();
        var provider = new ZLinkInMemoryLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(provider, time);
        var claim = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await repository.ClaimOwnerLeaseAsync(ownerId, TimeSpan.FromSeconds(30))
        );
        var target = CreateTargetDescriptor("game", RoutingId.From("target-a"), claim.Token);
        var written = await repository.UpdateMeshNodeAsync(
            target,
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, written.Status);
        return (provider, repository, claim.Token, target);
    }

    [Fact]
    public void RejectedCreationTerminalPreservesObjectIdAndGeneration()
    {
        var targetRid = RoutingId.From("target-a");
        var rejected = new ActorCreateCompletion(
            ActorCreateResult.Rejected,
            new ActorRef("actor-rejected", 19, "game", targetRid)
        );
        var terminal = new ActorCreateOperationTerminal(
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            rejected
        );
        var encoded = ZLinkActorCreationTerminalCodec.Encode(terminal);
        Assert.True(ZLinkActorCreationTerminalCodec.TryDecode(encoded, out var decoded));
        var projected = ZLinkActorCreationTerminalCodec.ProjectCompletion(decoded.Creation);
        Assert.NotNull(projected);
        Assert.Equal(ActorCreateResult.Rejected, projected.Result);
        Assert.Equal("actor-rejected", projected.ActorId);
        Assert.Equal(19UL, projected.ObjectGeneration);

        var wireReply = ZLinkServiceWireCodec.EncodeActorCreateReply(
            42,
            RequestResult.Ok,
            Pb.FrameworkErrorCode.Unspecified,
            rejected
        );
        using var frame = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, wireReply);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeCreationReply(
                [frame],
                MeshOperationKind.ActorCreate,
                "game",
                targetRid,
                out var reply,
                out var completion,
                out _
            )
        );
        Assert.Equal(42UL, reply.Correlation);
        var decodedReply = Assert.IsType<ActorCreateCompletion>(completion);
        Assert.Equal(rejected, decodedReply);
    }

    [Fact]
    public async Task ReserveWritesOnlyReservationIdAndNoCreationRequestRecord()
    {
        var (provider, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 1, 2);
        var request = CreateActorRequest("actor-pending", target, owner, operation);

        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var authorityKey = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
        var raw = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(authorityKey));
        var json = JsonNode.Parse(raw.Value.Bytes.Span)!.AsObject();
        var pending = json["pendingCreation"]!.AsObject();
        Assert.Equal(new[] { "reservationId" }, pending.Select(static pair => pair.Key).ToArray());
        Assert.Equal(
            reserved.Reservation.ReservationVersion,
            pending["reservationId"]!.GetValue<string>()
        );
        var scan = Assert.IsType<ZLinkStoreScanResult.Page>(
            await provider.ScanAsync(new("creation-request\0", null, 10))
        );
        Assert.Empty(scan.Value.Items);
    }

    [Fact]
    public async Task ReserveChecksExistingCreationTerminalAndTargetReturnsStoredResult()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 21, 22);
        var firstRequest = CreateActorRequest("actor-op", target, owner, operation);

        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(firstRequest)
        );
        var rejectedEnvelope = ZLinkActorCreationTerminalCodec.Encode(
            new ActorCreateOperationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(
                    ActorCreateResult.Rejected,
                    new ActorRef(
                        "actor-op",
                        reserved.Reservation.ObjectGeneration,
                        target.MeshName,
                        target.Rid
                    )
                )
            )
        );
        Assert.IsType<ZLinkObjectCreationCompleteResult.Rejected>(
            await repository.CompleteCreationAsync(
                reserved.Reservation,
                new ZLinkObjectCreationCompletion.Rejected(
                    new ZLinkCreationTerminalPublication(
                        operation,
                        rejectedEnvelope,
                        DateTimeOffset.UtcNow.AddMinutes(5)
                    )
                )
            )
        );

        var tracker = new ZLinkTargetReservationTracker(repository, () => true);
        var retryOutcome = await ZLinkTargetReservation.ReserveAsync(
            repository,
            tracker,
            firstRequest,
            () => true,
            CancellationToken.None
        );

        Assert.Equal(ZLinkTargetReservation.ReserveOutcomeKind.TerminalFound, retryOutcome.Kind);
        Assert.NotNull(retryOutcome.Terminal);
        Assert.Equal(rejectedEnvelope, retryOutcome.Terminal.TerminalEnvelope.ToArray());
    }

    [Fact]
    public async Task ReserveRecoversOwnReservationInAuthorityThenTerminalOrder()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 31, 32);
        var request = CreateActorRequest("actor-recover", target, owner, operation);
        var events = new List<string>();
        var dropFirstReserveReply = true;
        var observed = new ObservingRepository(repository)
        {
            OnReadAuthority = () => events.Add("read-authority"),
            OnReadTerminal = () => events.Add("read-terminal"),
            OnReserve = async (inner, req, ct) =>
            {
                var result = await inner.ReserveAsync(req, ct).ConfigureAwait(false);
                if (dropFirstReserveReply)
                {
                    dropFirstReserveReply = false;
                    throw new IOException("simulated dropped response");
                }
                return result;
            },
        };
        var tracker = new ZLinkTargetReservationTracker(observed, () => true);

        var outcome = await ZLinkTargetReservation.ReserveAsync(
            observed,
            tracker,
            request,
            () => true,
            CancellationToken.None
        );

        Assert.Equal(ZLinkTargetReservation.ReserveOutcomeKind.Reserved, outcome.Kind);
        Assert.NotNull(outcome.Reservation);
        Assert.Equal(["read-authority", "read-terminal"], events);
    }

    [Fact]
    public async Task SettleRetriesAfterWriteConflictAndLeavesNoPendingReservation()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 41, 42);
        var request = CreateActorRequest("actor-settle", target, owner, operation);
        var reserved = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        var readyPayload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "player",
                "actor-settle",
                target.EntrySpotId!,
                target.LifecycleGeneration,
                ZLinkSpotKind.Entry,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                target.MeshName,
                target.Rid,
                target.LifecycleGeneration
            )
        );
        var publication = new ZLinkCreationTerminalPublication(
            operation,
            ZLinkActorCreationTerminalCodec.Encode(
                new ActorCreateOperationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    new ActorCreateCompletion(
                        ActorCreateResult.Created,
                        new ActorRef("actor-settle", reserved.ObjectGeneration, "game", target.Rid)
                    )
                )
            ),
            DateTimeOffset.UtcNow.AddMinutes(5)
        );
        var attempts = 0;
        var observed = new ObservingRepository(repository)
        {
            OnCompleteCreation = (inner, res, completion, ct) =>
            {
                if (Interlocked.Increment(ref attempts) == 1)
                    return ValueTask.FromException<ZLinkObjectCreationCompleteResult>(
                        new IOException("write response lost")
                    );
                return inner.CompleteCreationAsync(res, completion, ct);
            },
        };

        var settled = await ZLinkTargetReservation.SettleAsync(
            observed,
            reserved,
            operation,
            () => true,
            (current, ct) =>
                observed.CompleteCreationAsync(
                    current,
                    new ZLinkObjectCreationCompletion.Created(readyPayload, publication),
                    ct
                ),
            static result => result is ZLinkObjectCreationCompleteResult.Created,
            static result =>
                result is ZLinkObjectCreationCompleteResult.AlreadyCompleted existing
                    ? existing.Terminal
                    : null,
            static result =>
                result is ZLinkObjectCreationCompleteResult.Created created
                    ? created.Snapshot
                    : null
        );

        Assert.Equal(ZLinkTargetReservation.SettleOutcomeKind.Applied, settled.Kind);
        Assert.Equal(2, attempts);
        Assert.NotNull(settled.Committed);
        Assert.Null(settled.Committed.ReservedCreation);
        Assert.Equal(ZLinkPlacementAllocationState.Active, settled.Committed.Allocation.State);
    }

    [Fact]
    public async Task SettleReportsLeaseEndedWhenOwnerEndsBeforeConfirmation()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 51, 52);
        var request = CreateActorRequest("actor-lease-end", target, owner, operation);
        var reserved = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        var live = true;
        var observed = new ObservingRepository(repository)
        {
            OnCompleteCreation = (_, _, _, _) =>
            {
                live = false;
                return ValueTask.FromException<ZLinkObjectCreationCompleteResult>(
                    new IOException("write response lost")
                );
            },
        };

        var settled = await ZLinkTargetReservation.SettleAsync(
            observed,
            reserved,
            operation,
            () => live,
            (current, ct) =>
                observed.CompleteCreationAsync(
                    current,
                    new ZLinkObjectCreationCompletion.Failed(
                        new ZLinkCreationTerminalPublication(
                            operation,
                            ZLinkActorCreationTerminalCodec.Encode(
                                new ActorCreateOperationTerminal(
                                    RequestResult.InternalError,
                                    Pb.FrameworkErrorCode.ActorCreateFailed
                                )
                            ),
                            DateTimeOffset.UtcNow.AddMinutes(5)
                        )
                    ),
                    ct
                ),
            static result => result is ZLinkObjectCreationCompleteResult.Failed,
            static result =>
                result is ZLinkObjectCreationCompleteResult.AlreadyCompleted existing
                    ? existing.Terminal
                    : null,
            static _ => null
        );

        Assert.Equal(ZLinkTargetReservation.SettleOutcomeKind.LeaseEnded, settled.Kind);
    }

    [Fact]
    public async Task DelayedReserveIsCleanedUpOnOwnerLeaseRenewal()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var request = CreateActorRequest("actor-delayed", target, owner);
        var tracker = new ZLinkTargetReservationTracker(repository, () => true);
        var submission = tracker.Track(request.Key, "delayed-res-id", owner, null);
        var reserved = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(request with { ReservationId = "delayed-res-id" })
            )
            .Reservation;
        submission.SubmittedObjectGeneration = reserved.ObjectGeneration;
        submission.AnswerLost = true;
        tracker.MarkUnsettled(submission);

        await tracker.SettleUnsettledAsync(() => owner);

        Assert.False(tracker.HasUnsettled);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(request.Key)
        );
    }

    [Fact]
    public async Task CompleteCreationWithExpiredRetentionCommitsWithoutWritingTerminal()
    {
        var clock = new ManualTimeProvider();
        var (_, repository, owner, target) = await SetupRepositoryAsync(clock: clock);
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 61, 62);
        var request = CreateActorRequest("actor-expired-retention", target, owner, operation);
        var reserved = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        var expiredAt = clock.GetUtcNow();
        var readyPayload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "player",
                "actor-expired-retention",
                target.EntrySpotId!,
                target.LifecycleGeneration,
                ZLinkSpotKind.Entry,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                target.MeshName,
                target.Rid,
                target.LifecycleGeneration
            )
        );
        var terminalEnvelope = ZLinkActorCreationTerminalCodec.Encode(
            new ActorCreateOperationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(
                    ActorCreateResult.Created,
                    new ActorRef(
                        "actor-expired-retention",
                        reserved.ObjectGeneration,
                        "game",
                        target.Rid
                    )
                )
            )
        );

        var completed = await repository.CompleteCreationAsync(
            reserved,
            new ZLinkObjectCreationCompletion.Created(
                readyPayload,
                new ZLinkCreationTerminalPublication(operation, terminalEnvelope, expiredAt)
            )
        );

        Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(completed);
        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(request.Key)
        );
        Assert.Equal(ZLinkPlacementAllocationState.Active, authority.Snapshot.Allocation.State);
        Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
            await repository.ReadCreationTerminalAsync(operation)
        );
    }

    [Fact]
    public async Task ReserveRecoversOwnReservationWhenRetrySeesAlreadyExists()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 71, 72);
        var request = CreateActorRequest("actor-own-existing", target, owner, operation);
        var reserveCalls = 0;
        var authorityReads = 0;
        var observed = new ObservingRepository(repository)
        {
            OnReserve = async (inner, req, ct) =>
            {
                var call = Interlocked.Increment(ref reserveCalls);
                if (call == 1)
                {
                    req.OnReserving?.Invoke(1);
                    throw new IOException("first reserve response lost");
                }
                return await inner.ReserveAsync(req, ct).ConfigureAwait(false);
            },
            OnReadAuthority = () => Interlocked.Increment(ref authorityReads),
        };
        // Simulate the first write landing right after the recovery read sees Missing.
        var landing = new DelayedLandingRepository(repository, observed, request);
        var tracker = new ZLinkTargetReservationTracker(landing, () => true);

        var outcome = await ZLinkTargetReservation.ReserveAsync(
            landing,
            tracker,
            request,
            () => true,
            CancellationToken.None
        );

        Assert.Equal(ZLinkTargetReservation.ReserveOutcomeKind.Reserved, outcome.Kind);
        Assert.NotNull(outcome.Reservation);
        Assert.False(tracker.HasUnsettled);
    }

    [Fact]
    public async Task ReserveThrowsOutcomeUnconfirmedWhenLeaseEndsAndAbortFails()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 73, 74);
        var request = CreateActorRequest("actor-lease-abort-fail", target, owner, operation);
        var live = true;
        var observed = new ObservingRepository(repository)
        {
            OnReserve = async (inner, req, ct) =>
            {
                var res = await inner.ReserveAsync(req, ct).ConfigureAwait(false);
                live = false;
                return res;
            },
            OnAbort = (_, _, _) =>
                ValueTask.FromException<ZLinkObjectAbortResult>(
                    new IOException("abort answer lost")
                ),
        };
        var tracker = new ZLinkTargetReservationTracker(observed, () => true);

        await Assert.ThrowsAsync<ZLinkTargetReservation.OutcomeUnconfirmedException>(async () =>
            await ZLinkTargetReservation.ReserveAsync(
                observed,
                tracker,
                request,
                () => live,
                CancellationToken.None
            )
        );
        Assert.True(tracker.HasUnsettled);
    }

    [Fact]
    public async Task ReserveKeepsUnsettledSubmissionWhenLaterIterationReturnsCapacityExhausted()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 75, 76);
        var request = CreateActorRequest("actor-sticky-unsettled", target, owner, operation);
        var calls = 0;
        var observed = new ObservingRepository(repository)
        {
            OnReserve = (_, req, _) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    req.OnReserving?.Invoke(5);
                    return ValueTask.FromException<ZLinkObjectReserveResult>(
                        new IOException("write response lost")
                    );
                }
                return ValueTask.FromResult<ZLinkObjectReserveResult>(
                    new ZLinkObjectReserveResult.PlacementCapacityExhausted()
                );
            },
        };
        var tracker = new ZLinkTargetReservationTracker(observed, () => true);

        var outcome = await ZLinkTargetReservation.ReserveAsync(
            observed,
            tracker,
            request,
            () => true,
            CancellationToken.None
        );

        Assert.Equal(ZLinkTargetReservation.ReserveOutcomeKind.CapacityExhausted, outcome.Kind);
        Assert.True(tracker.HasUnsettled);
    }

    [Fact]
    public async Task SettleCreatedConfirmsActiveAuthorityWhenTerminalWasNotRetained()
    {
        var clock = new ManualTimeProvider();
        var (_, repository, owner, target) = await SetupRepositoryAsync(clock: clock);
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 77, 78);
        var request = CreateActorRequest("actor-expired-lost-reply", target, owner, operation);
        var reserved = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        var readyPayload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "player",
                "actor-expired-lost-reply",
                target.EntrySpotId!,
                target.LifecycleGeneration,
                ZLinkSpotKind.Entry,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                target.MeshName,
                target.Rid,
                target.LifecycleGeneration
            )
        );
        var publication = new ZLinkCreationTerminalPublication(
            operation,
            ZLinkActorCreationTerminalCodec.Encode(
                new ActorCreateOperationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    new ActorCreateCompletion(
                        ActorCreateResult.Created,
                        new ActorRef(
                            "actor-expired-lost-reply",
                            reserved.ObjectGeneration,
                            "game",
                            target.Rid
                        )
                    )
                )
            ),
            clock.GetUtcNow()
        );
        var observed = new ObservingRepository(repository)
        {
            OnCompleteCreation = async (inner, res, completion, ct) =>
            {
                _ = await inner.CompleteCreationAsync(res, completion, ct).ConfigureAwait(false);
                throw new IOException("complete response lost after apply");
            },
        };

        var settled = await ZLinkTargetReservation.SettleAsync(
            observed,
            reserved,
            operation,
            () => true,
            (current, ct) =>
                observed.CompleteCreationAsync(
                    current,
                    new ZLinkObjectCreationCompletion.Created(readyPayload, publication),
                    ct
                ),
            static result => result is ZLinkObjectCreationCompleteResult.Created,
            static result =>
                result is ZLinkObjectCreationCompleteResult.AlreadyCompleted existing
                    ? existing.Terminal
                    : null,
            static result =>
                result is ZLinkObjectCreationCompleteResult.Created created
                    ? created.Snapshot
                    : null,
            expectActiveOnApply: true
        );

        Assert.Equal(ZLinkTargetReservation.SettleOutcomeKind.Applied, settled.Kind);
        Assert.NotNull(settled.Committed);
        Assert.Equal(ZLinkPlacementAllocationState.Active, settled.Committed.Allocation.State);
    }

    [Fact]
    public async Task ReserveBacksOffRetriesWhenStoreFailsImmediately()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 79, 80);
        var request = CreateActorRequest("actor-backoff", target, owner, operation);
        var window = TimeSpan.FromMilliseconds(250);
        var clock = new ControllableTimeProvider();
        using var deadline = new CancellationTokenSource(window, clock);
        var elapsed = new System.Diagnostics.Stopwatch();
        var attempts = 0;
        var observed = new ObservingRepository(repository)
        {
            OnReserve = (_, req, token) =>
            {
                // Sample at the store boundary. A late timer callback must not count
                // retries outside the window, even when the test thread is stalled.
                if (!elapsed.IsRunning)
                    elapsed.Start();
                else if (elapsed.Elapsed >= window)
                {
                    clock.AdvanceMonotonic(window);
                    token.ThrowIfCancellationRequested();
                }
                Interlocked.Increment(ref attempts);
                req.OnReserving?.Invoke(1);
                return ValueTask.FromException<ZLinkObjectReserveResult>(
                    new IOException("store transient failure")
                );
            },
        };
        var tracker = new ZLinkTargetReservationTracker(observed, () => true);

        var reservation = ZLinkTargetReservation
            .ReserveAsync(observed, tracker, request, () => true, deadline.Token)
            .AsTask();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            reservation.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.True(deadline.IsCancellationRequested);
        Assert.InRange(attempts, 1, 10);
    }

    private sealed class DelayedLandingRepository(
        IZLinkLocationRepository backing,
        ObservingRepository observing,
        ZLinkObjectReservationRequest template
    ) : ZLinkLocationStoreTestDouble
    {
        private string? _firstReservationId;
        private int _landed;

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) => observing.ReadAuthorityAsync(key, cancellationToken);

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) => observing.ReadCreationTerminalAsync(operation, cancellationToken);

        public override async ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (_firstReservationId is null)
            {
                _firstReservationId = request.ReservationId;
                return await observing
                    .ReserveAsync(request, cancellationToken)
                    .ConfigureAwait(false);
            }
            if (Interlocked.CompareExchange(ref _landed, 1, 0) == 0)
                _ = await backing
                    .ReserveAsync(
                        template with
                        {
                            ReservationId = _firstReservationId,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            return await backing.ReserveAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) => backing.AbortAsync(reservation, cancellationToken);
    }

    private sealed class ObservingRepository(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        internal Action? OnReadAuthority { get; init; }
        internal Action? OnReadTerminal { get; init; }
        internal Func<
            IZLinkLocationRepository,
            ZLinkObjectReservationRequest,
            CancellationToken,
            ValueTask<ZLinkObjectReserveResult>
        >? OnReserve { get; init; }
        internal Func<
            IZLinkLocationRepository,
            ZLinkObjectReservation,
            ZLinkObjectCreationCompletion,
            CancellationToken,
            ValueTask<ZLinkObjectCreationCompleteResult>
        >? OnCompleteCreation { get; init; }
        internal Func<
            IZLinkLocationRepository,
            ZLinkObjectReservation,
            CancellationToken,
            ValueTask<ZLinkObjectAbortResult>
        >? OnAbort { get; init; }

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            OnReadAuthority?.Invoke();
            return inner.ReadAuthorityAsync(key, cancellationToken);
        }

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        )
        {
            OnReadTerminal?.Invoke();
            return inner.ReadCreationTerminalAsync(operation, cancellationToken);
        }

        public override ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        ) =>
            OnReserve is not null
                ? OnReserve(inner, request, cancellationToken)
                : inner.ReserveAsync(request, cancellationToken);

        public override ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
            ZLinkObjectReservation reservation,
            ZLinkObjectCreationCompletion completion,
            CancellationToken cancellationToken = default
        ) =>
            OnCompleteCreation is not null
                ? OnCompleteCreation(inner, reservation, completion, cancellationToken)
                : inner.CompleteCreationAsync(reservation, completion, cancellationToken);

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) =>
            OnAbort is not null
                ? OnAbort(inner, reservation, cancellationToken)
                : inner.AbortAsync(reservation, cancellationToken);
    }

    [Fact]
    public async Task SettleStopsImmediatelyOnNonIndeterminateWriteFailure()
    {
        var (_, repository, owner, target) = await SetupRepositoryAsync();
        var operation = new ZLinkCreationOperationId(RoutingId.From("src"), 1, 77, 78);
        var reserved = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    CreateActorRequest("actor-non-indeterminate", target, owner, operation)
                )
            )
            .Reservation;
        var attempts = 0;

        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            ZLinkTargetReservation
                .SettleAsync<ZLinkObjectCreationCompleteResult>(
                    repository,
                    reserved,
                    operation,
                    () => true,
                    (_, _) =>
                    {
                        attempts++;
                        return ValueTask.FromException<ZLinkObjectCreationCompleteResult>(
                            new ArgumentException("invalid terminal")
                        );
                    },
                    static _ => false,
                    static _ => null,
                    static _ => null,
                    stop.Token
                )
                .AsTask()
        );
        Assert.Equal(1, attempts);
    }
}
