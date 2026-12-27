using System.Text.Json;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PreserveAggregateParticipantStoresActorApplicationPayload(bool inMemory)
    {
        var provider = new ApplyThenThrowLocationStore(new ZLinkInMemoryProviderLocationStore());
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore()
            : new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "source-owner");
        var source = Descriptor("source", owner);
        await PublishAsync(repository, source, ZLinkLocationWriteIntent.NewClaim);

        const string actorId = "preserved-actor";
        var create = Reservation(actorId, source, owner);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var applicationPayload = ActorPayload(
            actorId,
            source,
            owner,
            ZLinkActorAuthorityState.Ready
        );
        var ready = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reservation.Reservation, applicationPayload)
            )
            .Snapshot;
        var wrappedPayload = ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
            applicationPayload,
            new ZLinkCanonicalRelocationAuthorityState(
                RelocationHigh: 1,
                RelocationLow: 2,
                TargetAttemptGeneration: 0,
                SourceNodeRid: source.Rid.ToHex(),
                SourceNodeGeneration: source.LifecycleGeneration,
                SourceOwnerId: owner.OwnerId,
                SourceOwnerLeaseGeneration: (ulong)owner.LeaseGeneration,
                TargetNodeRid: "",
                TargetNodeGeneration: 0,
                TargetOwnerId: "",
                TargetOwnerLeaseGeneration: 0,
                CoordinatorOwnerId: owner.OwnerId,
                CoordinatorLeaseGeneration: (ulong)owner.LeaseGeneration,
                CoordinatorNodeRid: source.Rid.ToHex(),
                CoordinatorNodeGeneration: source.LifecycleGeneration,
                Phase: (byte)ServiceWireCodec.RelocationPhase.Preparing,
                ApplicationVersion: 1
            )
            {
                RelocationReference = "previous-relocation",
            },
            root: null
        );
        var request = AggregateRequest(
            [
                new ZLinkAggregateParticipant(
                    create.Key,
                    ready.StoreVersion,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    wrappedPayload,
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            source,
            owner
        ) with
        {
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );
        if (inMemory)
        {
            Assert.Equal(
                ZLinkAggregateCommitResult.Committed,
                await repository.CommitAggregateAsync(prepared.Fence)
            );
            var stored = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(create.Key)
            );
            Assert.Equal(applicationPayload, stored.Snapshot.Payload.ToArray());
        }
        else
        {
            provider.ThrowAfterNextWrite = true;
            provider.BlockWritesAfterThrownResponse = true;
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.CommitAggregateAsync(prepared.Fence)
            );
            provider.BlockWrites = false;
            var published = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(create.Key)
                )
                .Snapshot;
            Assert.Equal(ready.AuthorityOwnerGeneration, published.AuthorityOwnerGeneration);
            Assert.True(
                (
                    await Assert
                        .IsType<ZLinkProviderLocationRepository>(repository)
                        .NormalizeParticipantAsync(
                            create.Key,
                            prepared.Fence,
                            published,
                            static () => true,
                            CancellationToken.None
                        )
                ).Ready
            );
            var key = new ZLinkStoreKey($"authority\0actor\0{actorId}");
            var stored = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));
            using var record = JsonDocument.Parse(stored.Value.Bytes);
            Assert.Equal(
                applicationPayload,
                record.RootElement.GetProperty("payload").GetBytesFromBase64()
            );
        }
    }

    [Theory]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, false, "current", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, false, "current", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, true, "current", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, true, "current", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, false, "publication", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, true, "publication", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, false, "phase", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, true, "phase", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, false, "canonical", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, true, "canonical", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, false, "canonical", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, true, "canonical", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, false, "canonical", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, true, "canonical", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, false, "publication", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, true, "publication", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, false, "publication", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, true, "publication", false)]
    [InlineData((int)ZLinkPlacementObjectKind.Actor, false, "current", true)]
    public async Task AggregateParticipantSealsSourceAndCommitsTarget(
        int participantKind,
        bool inMemory,
        string authorityFormat,
        bool retryParticipant
    )
    {
        var kind = (ZLinkPlacementObjectKind)participantKind;
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore()
            : new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var spotKind =
            kind == ZLinkPlacementObjectKind.InstanceSpot
                ? kind
                : ZLinkPlacementObjectKind.UserSpot;
        var source = SpotReclaimDescriptor("source", sourceOwner, spotKind);
        var target = SpotReclaimDescriptor("target", targetOwner, spotKind) with
        {
            MeshName = "target-mesh",
            LifecycleGeneration = 7,
        };
        await PublishAsync(repository, source, ZLinkLocationWriteIntent.NewClaim);
        await PublishAsync(repository, target, ZLinkLocationWriteIntent.NewClaim);

        const string objectId = "aggregate-participant";
        var create = Reservation(objectId, source, sourceOwner, kind);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var sourceFields = (
            sourceOwner.OwnerId,
            OwnerLeaseGeneration: (ulong)sourceOwner.LeaseGeneration,
            source.MeshName,
            source.Rid,
            source.LifecycleGeneration
        );
        var targetFields = (
            targetOwner.OwnerId,
            (ulong)targetOwner.LeaseGeneration,
            target.MeshName,
            target.Rid,
            target.LifecycleGeneration
        );
        var sourcePayload = kind switch
        {
            ZLinkPlacementObjectKind.Actor => ActorPayload(
                objectId,
                source,
                sourceOwner,
                ZLinkActorAuthorityState.Ready
            ),
            ZLinkPlacementObjectKind.UserSpot => ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    "player",
                    objectId,
                    sourceFields.OwnerId,
                    sourceFields.OwnerLeaseGeneration,
                    sourceFields.MeshName,
                    sourceFields.Rid,
                    sourceFields.LifecycleGeneration
                )
            ),
            ZLinkPlacementObjectKind.InstanceSpot => ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                new ZLinkInstanceSpotAuthorityPayload(
                    ZLinkInstanceSpotAuthorityState.Ready,
                    objectId,
                    "player",
                    sourceFields.MeshName,
                    sourceFields.Rid,
                    sourceFields.LifecycleGeneration,
                    sourceFields.OwnerId,
                    sourceFields.OwnerLeaseGeneration
                )
            ),
            _ => throw new InvalidOperationException($"Unexpected participant kind '{kind}'."),
        };
        var relocationId = Guid.NewGuid();
        var sealedPayload = authorityFormat switch
        {
            "publication" => ZLinkRelocationAuthorityPayloadCodec.Encode(
                new ZLinkRelocationAuthorityPayload(
                    "previous-relocation",
                    0,
                    relocationId,
                    1,
                    new byte[32],
                    sourceOwner.OwnerId,
                    sourceOwner.LeaseGeneration,
                    kind == ZLinkPlacementObjectKind.Actor ? PhasePayload() : sourcePayload
                )
            ),
            "phase" => PhasePayload(),
            "canonical" => ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
                sourcePayload,
                new ZLinkCanonicalRelocationAuthorityState(
                    RelocationHigh: 1,
                    RelocationLow: 2,
                    TargetAttemptGeneration: 0,
                    SourceNodeRid: source.Rid.ToHex(),
                    SourceNodeGeneration: source.LifecycleGeneration,
                    SourceOwnerId: sourceOwner.OwnerId,
                    SourceOwnerLeaseGeneration: sourceFields.OwnerLeaseGeneration,
                    TargetNodeRid: "",
                    TargetNodeGeneration: 0,
                    TargetOwnerId: "",
                    TargetOwnerLeaseGeneration: 0,
                    CoordinatorOwnerId: sourceOwner.OwnerId,
                    CoordinatorLeaseGeneration: sourceFields.OwnerLeaseGeneration,
                    CoordinatorNodeRid: source.Rid.ToHex(),
                    CoordinatorNodeGeneration: source.LifecycleGeneration,
                    Phase: (byte)ServiceWireCodec.RelocationPhase.Preparing,
                    ApplicationVersion: 1
                )
                {
                    RelocationReference = "previous-relocation",
                },
                root: null
            ),
            "current" => sourcePayload,
            _ => throw new InvalidOperationException(authorityFormat),
        };
        var ready = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reservation.Reservation, sealedPayload)
            )
            .Snapshot;
        var participant = new ZLinkRelocationParticipantEnvelope(
            create.Key,
            kind,
            ready.ObjectGeneration,
            ready.AuthorityOwnerGeneration,
            ReadOnlyMemory<byte>.Empty,
            [],
            [],
            RecoveryPayload: ZLinkCanonicalParticipantRecoveryCodec.Encode(
                new ZLinkCanonicalParticipantRecovery(
                    create.Key,
                    kind,
                    ready.ObjectGeneration,
                    ready.AuthorityOwnerGeneration,
                    ready.StoreVersion,
                    ready.Allocation.StableType,
                    sealedPayload,
                    ReadOnlyMemory<byte>.Empty
                )
            )
        );
        var request = AggregateRequest(
            [
                new ZLinkAggregateParticipant(
                    create.Key,
                    ready.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    sealedPayload,
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            target,
            targetOwner
        ) with
        {
            Capacity = ready.Allocation.Capacity,
        };
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );
        Assert.Equal(
            sourceFields,
            await ReadPublishedFieldsAsync(repository, requireCurrentFormat: false)
        );

        if (inMemory)
        {
            Assert.Equal(
                ZLinkAggregateCommitResult.Committed,
                await repository.CommitAggregateAsync(prepared.Fence)
            );
            Assert.Equal(targetFields, await ReadPublishedFieldsAsync(repository));
            return;
        }

        var participantKey = new ZLinkStoreKey(
            InventoryPrefix(AggregatePrefix(prepared.Fence)) + "participant:0:authorityPayload"
        );
        var sealedRecord = Assert
            .IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(participantKey))
            .Value;
        Assert.Equal(
            sourceFields,
            DecodeFields(sealedRecord.Bytes.Span, requireCurrentFormat: false)
        );
        Assert.Equal(sealedPayload, sealedRecord.Bytes.ToArray());

        provider.ThrowAfterNextWrite = true;
        provider.BlockWritesAfterThrownResponse = true;
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.IsType<IOException>(failure.InnerException);
        var stillSealed = Assert
            .IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(participantKey))
            .Value;
        Assert.Equal(sealedPayload, stillSealed.Bytes.ToArray());
        Assert.Equal(targetFields, await ReadPublishedFieldsAsync(repository));

        if (retryParticipant)
        {
            var targetRepository = Assert.IsType<ZLinkProviderLocationRepository>(repository);
            var published = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(create.Key)
                )
                .Snapshot;
            async ValueTask<bool> NormalizeAsync(
                ZLinkAuthoritySnapshot expected,
                ZLinkAggregateFence fence
            ) =>
                (
                    await targetRepository.NormalizeParticipantAsync(
                        create.Key,
                        fence,
                        expected,
                        static () => true,
                        CancellationToken.None
                    )
                ).Ready;

            var retryFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                NormalizeAsync(published, prepared.Fence).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, retryFailure.Kind);
            Assert.IsType<IOException>(retryFailure.InnerException);
            provider.BlockWrites = false;
            Assert.False(
                (
                    await targetRepository.NormalizeParticipantAsync(
                        create.Key,
                        prepared.Fence,
                        published,
                        static () => false,
                        CancellationToken.None
                    )
                ).Ready
            );
            var attempts = 0;
            provider.BeforeWrite = _ =>
            {
                attempts++;
                return Task.CompletedTask;
            };
            Assert.True(
                await NormalizeAsync(
                    published,
                    prepared.Fence with
                    {
                        AggregateGeneration = prepared.Fence.AggregateGeneration + 1,
                    }
                )
            );
            Assert.True(
                await NormalizeAsync(
                    published with
                    {
                        AuthorityOwnerGeneration = published.AuthorityOwnerGeneration + 1,
                    },
                    prepared.Fence
                )
            );
            Assert.Equal(0, attempts);
            provider.BeforeWrite = null;
            provider.RemainingWriteConflicts = 12;
            for (var attempt = 0; attempt < 12; attempt++)
                Assert.False(await NormalizeAsync(published, prepared.Fence));
            provider.ThrowAfterNextWrite = true;
            var lostResponse = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                NormalizeAsync(published, prepared.Fence).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, lostResponse.Kind);
            Assert.IsType<IOException>(lostResponse.InnerException);
            provider.BlockWrites = false;
            Assert.True(await NormalizeAsync(published, prepared.Fence));
            Assert.Equal(targetFields, await ReadPublishedFieldsAsync(repository));
            var aggregateKey = new ZLinkStoreKey(AggregatePrefix(prepared.Fence));
            Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(aggregateKey));
            await targetRepository.CleanupCommittedInventoryAsync(prepared.Fence, default);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(participantKey));
            Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(aggregateKey));
            Assert.Equal(targetFields, await ReadPublishedFieldsAsync(repository));
            return;
        }
        provider.BlockWrites = false;
        provider.ThrowAfterNextWrite = true;
        var normalizationFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, normalizationFailure.Kind);
        Assert.IsType<IOException>(normalizationFailure.InnerException);
        Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(participantKey));
        Assert.Equal(targetFields, await ReadPublishedFieldsAsync(repository));

        provider.BlockWrites = false;
        var recovered = new ZLinkProviderLocationRepository(provider);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await recovered.PrepareAggregateAsync(request)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await recovered.CommitAggregateAsync(prepared.Fence)
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(participantKey));
        Assert.Equal(targetFields, await ReadPublishedFieldsAsync(repository));
        Assert.Equal(targetFields, await ReadPublishedFieldsAsync(recovered));

        byte[] PhasePayload() =>
            ZLinkActorRelocationAuthorityPayloadCodec.Encode(
                new ZLinkActorRelocationAuthorityPayload(
                    relocationId,
                    ZLinkActorRelocationAuthorityPhase.Steady,
                    default,
                    sourcePayload
                )
            );

        async Task<(string, ulong, string, RoutingId, ulong)> ReadPublishedFieldsAsync(
            IZLinkLocationRepository store,
            bool requireCurrentFormat = true
        )
        {
            var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(create.Key)
            );
            var fields = DecodeFields(read.Snapshot.Payload.Span, requireCurrentFormat);
            if (requireCurrentFormat)
            {
                Assert.Equal(
                    read.Snapshot.Payload.ToArray(),
                    ZLinkSpotRetireTargetRuntime
                        .BuildSteadyAuthorityPayload(kind, read.Snapshot.Payload)
                        .ToArray()
                );
                Assert.True(
                    ZLinkAggregateRelocationCoordinator.IsExactNormalizedTargetAuthority(
                        read.Snapshot,
                        participant,
                        request.TargetDescriptor,
                        request.TargetDescriptorLifecycleGeneration,
                        targetOwner
                    )
                );
            }
            return fields;
        }

        (string, ulong, string, RoutingId, ulong) DecodeFields(
            ReadOnlySpan<byte> payload,
            bool requireCurrentFormat
        )
        {
            if (kind == ZLinkPlacementObjectKind.Actor)
            {
                ZLinkActorAuthorityPayload actor;
                Assert.True(
                    requireCurrentFormat
                        ? ZLinkActorAuthorityPayloadCodec.TryDecodeDirect(payload, out actor)
                        : ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(payload, out actor),
                    $"Actor authority did not decode (format: {authorityFormat}, current required: {requireCurrentFormat})."
                );
                Assert.Equal(source.EntrySpotId, actor.CurrentSpotId);
                Assert.Equal(1UL, actor.CurrentSpotGeneration);
                Assert.Equal(ZLinkSpotKind.Entry, actor.CurrentSpotKind);
                Assert.Equal(objectId, actor.ActorId);
                Assert.Equal(ZLinkActorAuthorityState.Ready, actor.State);
                return (
                    actor.OwnerId,
                    actor.OwnerLeaseGeneration,
                    actor.MeshName,
                    actor.NodeRid,
                    actor.NodeGeneration
                );
            }
            if (!requireCurrentFormat)
                payload = ZLinkRelocationAuthorityPayloadCodec.ApplicationPayloadOrOriginal(
                    payload
                );
            if (kind == ZLinkPlacementObjectKind.InstanceSpot)
            {
                Assert.True(
                    ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(payload, out var instance),
                    $"Instance Spot authority did not decode (format: {authorityFormat}, current required: {requireCurrentFormat})."
                );
                Assert.Equal(objectId, instance.SpotId);
                Assert.Equal(ZLinkInstanceSpotAuthorityState.Ready, instance.State);
                return (
                    instance.OwnerId,
                    instance.OwnerLeaseGeneration,
                    instance.MeshName,
                    instance.NodeRid,
                    instance.NodeGeneration
                );
            }
            Assert.True(
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(payload, out var spot),
                $"User Spot authority did not decode (format: {authorityFormat}, current required: {requireCurrentFormat})."
            );
            Assert.Equal(objectId, spot.SpotId);
            Assert.Equal(ZLinkUserSpotAuthorityState.Ready, spot.State);
            return (
                spot.OwnerId,
                spot.OwnerLeaseGeneration,
                spot.MeshName,
                spot.NodeRid,
                spot.NodeGeneration
            );
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AggregateCommitRejectsInvalidAuthorityBeforePublishing(bool inMemory)
    {
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore()
            : new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var source = Descriptor("source", sourceOwner);
        var target = Descriptor("target", targetOwner);
        await PublishAsync(repository, source, ZLinkLocationWriteIntent.NewClaim);
        await PublishAsync(repository, target, ZLinkLocationWriteIntent.NewClaim);

        var firstPayload = ActorPayload(
            "first",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var secondPayload = ActorPayload(
            "second",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var first = await SeedAsync("first", firstPayload, firstPayload);
        var second = await SeedAsync("second", secondPayload, new byte[] { 2 });
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                AggregateRequest([first, second], target, targetOwner)
            )
        );

        var firstBefore = await ReadAsync(first);
        var secondBefore = await ReadAsync(second);
        var commitWrites = 0;
        if (!inMemory)
            provider.Inspect = _ =>
            {
                commitWrites++;
                return Task.CompletedTask;
            };
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        if (!inMemory)
            Assert.Equal(0, commitWrites);
        await AssertSourceAsync(first, firstBefore, firstPayload);
        await AssertSourceAsync(second, secondBefore, secondPayload);
        Assert.Equal(
            ZLinkAggregateAbortResult.Aborted,
            await repository.AbortAggregateAsync(prepared.Fence)
        );

        async Task<ZLinkAuthoritySnapshot> ReadAsync(ZLinkAggregateParticipant participant) =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participant.Key)
                )
                .Snapshot;

        async Task AssertSourceAsync(
            ZLinkAggregateParticipant participant,
            ZLinkAuthoritySnapshot before,
            byte[] payload
        )
        {
            var after = await ReadAsync(participant);
            Assert.Equal(sourceOwner.OwnerId, after.OwnerId);
            Assert.Equal(before.AuthorityOwnerGeneration, after.AuthorityOwnerGeneration);
            Assert.Equal(before.StoreVersion, after.StoreVersion);
            Assert.Equal(payload, after.Payload.ToArray());
        }

        async Task<ZLinkAggregateParticipant> SeedAsync(
            string actorId,
            byte[] readyPayload,
            byte[] sealedPayload
        )
        {
            var create = Reservation(actorId, source, sourceOwner);
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(create)
            );
            var ready = Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, readyPayload)
            );
            return new ZLinkAggregateParticipant(
                create.Key,
                ready.Snapshot.StoreVersion,
                ZLinkAuthorityGenerationTransition.NewOwner,
                sealedPayload,
                ReadOnlyMemory<byte>.Empty
            );
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task AggregateCommitDistinguishesInternalDeadlineFromCallerCancellation(
        bool loseCommitReply,
        bool stallBeforeConfirmation
    )
    {
        var fixture = await PrepareInventoryFixtureAsync(1);
        var time = new ControllableTimeProvider();
        using var caller = new CancellationTokenSource();
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var inspect = new InspectAuthorityBatchLocationStore(fixture.Provider);
        var aggregateKey = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        inspect.Inspect = request =>
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key == aggregateKey)
            )
                inspect.BeforeRead = (key, _) =>
                {
                    var shouldStall = stallBeforeConfirmation
                        ? key == aggregateKey
                        : key.Value.Contains(":page:", StringComparison.Ordinal);
                    if (!shouldStall)
                        return Task.CompletedTask;
                    readStarted.TrySetResult();
                    return releaseRead.Task.WaitAsync(caller.Token);
                };
            return Task.CompletedTask;
        };
        var provider = new ApplyThenThrowLocationStore(inspect)
        {
            ThrowAfterNextWrite = loseCommitReply,
        };
        var repository = new ZLinkProviderLocationRepository(provider, time);
        var commit = repository.CommitAggregateAsync(fixture.Prepared.Fence, caller.Token).AsTask();
        var testLimit = TimeSpan.FromSeconds(15);

        try
        {
            await readStarted.Task.WaitAsync(testLimit);
            if (loseCommitReply)
            {
                var timeout = TimeSpan.FromSeconds(5);
                var deadlineScheduled = time.HasTimerDueIn(timeout);
                time.AdvanceMonotonic(timeout);

                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await commit.WaitAsync(testLimit)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
                var cause = Assert.IsAssignableFrom<OperationCanceledException>(
                    failure.InnerException
                );
                Assert.True(cause.CancellationToken.IsCancellationRequested);
                Assert.False(caller.IsCancellationRequested);
                Assert.True(deadlineScheduled);
            }
            else
            {
                caller.Cancel();

                var cancellation = await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    async () =>
                        await commit.WaitAsync(testLimit)
                );
                Assert.Equal(caller.Token, cancellation.CancellationToken);
            }
        }
        finally
        {
            releaseRead.TrySetResult();
        }
    }
}
