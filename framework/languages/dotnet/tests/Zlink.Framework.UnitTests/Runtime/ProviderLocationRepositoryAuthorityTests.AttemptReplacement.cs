using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PreparedAggregateAcceptsNextAttemptForSameTarget(bool provider)
    {
        var backing = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(backing)
            : new ZLinkInMemoryLocationStore();
        var sourceOwner = await ClaimAsync(repository, "attempt-source");
        var targetOwner = await ClaimAsync(repository, "attempt-target");
        var source = Descriptor("attempt-source", sourceOwner);
        var target = Descriptor("attempt-target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("attempt-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var payload = ActorPayload(
            "attempt-actor",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, payload)
        );
        var participant = new ZLinkAggregateParticipant(
            create.Key,
            created.Snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            payload,
            new byte[] { 3 }
        );
        var member = Reservation("attempt-other", source, sourceOwner);
        var memberReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(member)
        );
        var memberPayload = ActorPayload(
            "attempt-other",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var memberCreated = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(memberReservation.Reservation, memberPayload)
        );
        var other = participant with
        {
            Key = member.Key,
            ExpectedStoreVersion = memberCreated.Snapshot.StoreVersion,
            AuthorityPayload = memberPayload,
        };
        var request = AggregateRequest([participant, other], target, targetOwner);
        var sourceFence = new ZLinkAuthorityRelocation.Fence(
            source.Rid.ToHex(),
            source.LifecycleGeneration,
            sourceOwner.OwnerId,
            checked((ulong)sourceOwner.LeaseGeneration)
        );
        var coordinator = new ZLinkAuthorityRelocation.CoordinatorFence(
            sourceFence.NodeRid,
            sourceFence.NodeGeneration,
            sourceFence.OwnerId,
            sourceFence.OwnerLeaseGeneration,
            created.Snapshot.StoreVersion
        );
        ZLinkAuthorityRelocation Relocation(ulong attempt) =>
            new(
                request.AggregateId,
                Pb.RelocationPhase.Prepared,
                sourceFence,
                new(
                    target.Rid.ToHex(),
                    target.LifecycleGeneration,
                    targetOwner.OwnerId,
                    checked((ulong)targetOwner.LeaseGeneration),
                    attempt
                ),
                coordinator,
                Convert.ToHexString(request.InventoryDigest.Span).ToLowerInvariant(),
                1
            );
        var first = request with { Relocation = Relocation(1) };
        var firstPrepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(first)
        );
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(first)
        );
        var memberBefore = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(member.Key))
            .Snapshot;
        var writes = new List<ZLinkStoreWriteRequest>();
        backing.Inspect = write =>
        {
            writes.Add(write);
            return Task.CompletedTask;
        };
        var second = first with { Relocation = Relocation(2) };
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(second)
        );
        if (provider)
        {
            var replacement = Assert.Single(writes);
            var changed = Assert.IsType<ZLinkStoreMutation.Put>(
                Assert.Single(replacement.Mutations)
            );
            Assert.Equal(ZLinkProviderLocationRepository.AuthorityMetaKey(create.Key), changed.Key);
            Assert.Contains(
                replacement.Conditions,
                condition =>
                    condition is ZLinkStoreCondition.Version version && version.Key == changed.Key
            );
        }
        var memberAfter = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(member.Key))
            .Snapshot;
        Assert.Equal(memberBefore.StoreVersion, memberAfter.StoreVersion);
        Assert.Equal(memberBefore.Relocation, memberAfter.Relocation);
        var prepared = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        Assert.Equal(2UL, prepared.Relocation?.Target?.AttemptGeneration);
        Assert.Equal(sourceOwner.OwnerId, prepared.OwnerId);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(second)
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(first)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 1)
            )
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(firstPrepared.Fence)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 2)
            )
        );
        var committed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        Assert.Equal(2UL, committed.Relocation?.Target?.AttemptGeneration);
        Assert.Equal(targetOwner.OwnerId, committed.OwnerId);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(second)
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(
                second with
                {
                    Relocation = Relocation(2) with { ApplicationVersion = 2 },
                }
            )
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 1)
            )
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 2)
            )
        );
        var (ready, row) = await repository.NormalizeParticipantAsync(
            create.Key,
            firstPrepared.Fence,
            committed,
            static () => true,
            default
        );
        Assert.True(ready);
        var current = Assert.IsType<ZLinkAuthoritySnapshot>(row);
        Assert.Equal(committed.Relocation, current.Relocation);
        var steady = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                create.Key,
                current.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    current.Payload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
                {
                    ClearRelocation = true,
                }
            )
        );
        Assert.Null(steady.Snapshot.Relocation);
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 2)
            )
        );
    }

    [Fact]
    public async Task AbortedAggregateClearsMatchingRelocationAndInventory()
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(backing);
        var (createKey, _, _, firstPrepared, _) = await PrepareAttemptReplacementFixtureAsync(
            repository
        );

        var aggregateKey = new ZLinkStoreKey(AggregatePrefix(firstPrepared.Fence));
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(
            await backing.ReadAsync(aggregateKey, default)
        );
        var abortedBytes = System.Text.Encoding.UTF8.GetBytes(
            System
                .Text.Encoding.UTF8.GetString(found.Value.Bytes.Span)
                .Replace(
                    "\"state\":\"prepared\"",
                    "\"state\":\"aborted\"",
                    StringComparison.Ordinal
                )
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await backing.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(aggregateKey, found.Value.Version)],
                    [new ZLinkStoreMutation.Put(aggregateKey, abortedBytes, null)]
                ),
                default
            )
        );

        // §8.2: aborted aggregate hides both marker and matching aggregate.relocation.
        var projected = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(createKey))
            .Snapshot;
        Assert.Null(projected.Relocation);

        // Cleanup removes marker + matching relocation in the same write, then inventory and
        // aggregate record.
        _ = await repository.AbortAggregateAsync(firstPrepared.Fence);

        var rawPrimary = Assert.IsType<ZLinkStoreReadResult.Found>(
            await backing.ReadAsync(
                ZLinkProviderLocationRepository.AuthorityMetaKey(createKey),
                default
            )
        );
        var rawJson = System.Text.Encoding.UTF8.GetString(rawPrimary.Value.Bytes.Span);
        Assert.DoesNotContain("\"aggregateId\"", rawJson, StringComparison.Ordinal);
        Assert.DoesNotContain("\"relocation\"", rawJson, StringComparison.Ordinal);
        var inventory = Assert.IsType<ZLinkStoreScanResult.Page>(
            await backing.ScanAsync(
                new ZLinkStoreScanRequest(
                    InventoryPrefix(AggregatePrefix(firstPrepared.Fence)),
                    null,
                    1_000
                ),
                default
            )
        );
        Assert.Empty(inventory.Value.Items);
        // Recovery deletes the retired aborted aggregate record once its inventory is gone.
        var recoveredRepo = new ZLinkProviderLocationRepository(backing);
        var recoveryOwner = await ClaimAsync(recoveredRepo, "recovery-trigger");
        var recoveryTarget = Descriptor("recovery-target", recoveryOwner);
        _ = await recoveredRepo.PrepareAggregateAsync(
            AggregateRequest([], recoveryTarget, recoveryOwner)
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await backing.ReadAsync(aggregateKey, default));
    }

    [Fact]
    public async Task CommitAndAttemptReplacementConvergeWhenCleanupRetiresInventory()
    {
        // 1. Concurrent cleanup during commit -> Stale (not DataLost).
        {
            var backing = new ZLinkInMemoryProviderLocationStore();
            var setupRepo = new ZLinkProviderLocationRepository(backing);
            var (createKey, _, _, firstPrepared, _) = await PrepareAttemptReplacementFixtureAsync(
                setupRepo
            );
            var rootKey = ZLinkAggregateInventory.RootKey("zlink:v11:", firstPrepared.Fence);
            var triggered = false;
            var inspect = new InspectAuthorityBatchLocationStore(backing)
            {
                BeforeRead = async (key, token) =>
                {
                    if (key == rootKey && !triggered)
                    {
                        triggered = true;
                        _ = await setupRepo.AbortAggregateAsync(firstPrepared.Fence, token);
                    }
                },
            };
            var interceptedRepo = new ZLinkProviderLocationRepository(inspect);
            var commit = await interceptedRepo.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(createKey, 1)
            );
            Assert.Equal(ZLinkAggregateCommitResult.Stale, commit);
            Assert.True(triggered);
        }

        // 2. Concurrent cleanup during attempt replacement -> Conflict (not DataLost).
        {
            var backing = new ZLinkInMemoryProviderLocationStore();
            var setupRepo = new ZLinkProviderLocationRepository(backing);
            var (_, _, _, firstPrepared, second) = await PrepareAttemptReplacementFixtureAsync(
                setupRepo
            );
            var rootKey = ZLinkAggregateInventory.RootKey("zlink:v11:", firstPrepared.Fence);
            var triggered = false;
            var inspect = new InspectAuthorityBatchLocationStore(backing)
            {
                BeforeRead = async (key, token) =>
                {
                    if (key == rootKey && !triggered)
                    {
                        triggered = true;
                        _ = await setupRepo.AbortAggregateAsync(firstPrepared.Fence, token);
                    }
                },
            };
            var interceptedRepo = new ZLinkProviderLocationRepository(inspect);
            var replace = await interceptedRepo.PrepareAggregateAsync(second);
            Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(replace);
            Assert.True(triggered);
        }

        // 3. True corruption (prepared aggregate intact, root missing) -> DataLost for both.
        {
            var backing = new ZLinkInMemoryProviderLocationStore();
            var repo = new ZLinkProviderLocationRepository(backing);
            var (createKey, _, _, firstPrepared, second) =
                await PrepareAttemptReplacementFixtureAsync(repo);
            var rootKey = ZLinkAggregateInventory.RootKey("zlink:v11:", firstPrepared.Fence);
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await backing.WriteAsync(
                    new ZLinkStoreWriteRequest([], [new ZLinkStoreMutation.Delete(rootKey)]),
                    default
                )
            );
            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await repo.CommitAggregateAsync(firstPrepared.Fence, [], default, new(createKey, 1))
            );
            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await repo.PrepareAggregateAsync(second)
            );
        }
    }

    [Fact]
    public async Task CommitStaleAfterNormalizedTargetCleanupAdoptsPublishedWithoutAbort()
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(backing);
        var sourceOwner = await ClaimAsync(repository, "retry-source");
        var targetOwner = await ClaimAsync(repository, "retry-target");
        var source = Descriptor("retry-source", sourceOwner);
        var target = Descriptor("retry-target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("retry-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var payload = ActorPayload(
            "retry-actor",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, payload)
        );
        var envelope = new ZLinkRelocationParticipantEnvelope(
            create.Key,
            ZLinkPlacementObjectKind.Actor,
            created.Snapshot.ObjectGeneration,
            created.Snapshot.AuthorityOwnerGeneration,
            ReadOnlyMemory<byte>.Empty,
            [],
            [],
            RecoveryPayload: ZLinkCanonicalParticipantRecoveryCodec.Encode(
                new ZLinkCanonicalParticipantRecovery(
                    create.Key,
                    ZLinkPlacementObjectKind.Actor,
                    created.Snapshot.ObjectGeneration,
                    created.Snapshot.AuthorityOwnerGeneration,
                    created.Snapshot.StoreVersion,
                    created.Snapshot.Allocation.StableType,
                    payload,
                    ReadOnlyMemory<byte>.Empty
                )
            )
        );
        var relocationId = Guid.NewGuid();
        var request = new ZLinkAggregateRelocationRequest(
            relocationId,
            1,
            1,
            [
                new ZLinkAggregateRelocationParticipant(
                    envelope,
                    created.Snapshot.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    payload,
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid),
            target.LifecycleGeneration,
            created.Snapshot.Allocation.Capacity,
            targetOwner,
            new ZLinkAuthorityRelocation.CoordinatorFence(
                source.Rid.ToHex(),
                source.LifecycleGeneration,
                sourceOwner.OwnerId,
                checked((ulong)sourceOwner.LeaseGeneration),
                created.Snapshot.StoreVersion
            )
        );
        var coordinator = new ZLinkAggregateRelocationCoordinator(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            repository
        );

        var published = await coordinator.PublishAsync(request);
        var committed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        var (ready, normalized) = await repository.NormalizeParticipantAsync(
            create.Key,
            published.Fence,
            committed,
            static () => true,
            default
        );
        Assert.True(ready);
        var current = Assert.IsType<ZLinkAuthoritySnapshot>(normalized);
        var steadyPayload = ZLinkSpotRetireTargetRuntime.BuildSteadyAuthorityPayload(
            ZLinkPlacementObjectKind.Actor,
            current.Payload
        );
        _ = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                create.Key,
                current.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    steadyPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
                {
                    ClearRelocation = true,
                }
            )
        );
        await repository.CleanupCommittedInventoryAsync(published.Fence, default);
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await backing.ReadAsync(new ZLinkStoreKey(AggregatePrefix(published.Fence)), default)
        );

        // Retried PublishAsync after target already committed & normalized must adopt Published
        // without rolling back the target authority.
        var retried = await coordinator.PublishAsync(request);
        Assert.Equal(published.Fence, retried.Fence);
        var after = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        Assert.Equal(targetOwner.OwnerId, after.OwnerId);
        Assert.Null(after.Relocation);
    }

    [Fact]
    public async Task AbortedRelocationRetryDoesNotAdoptHigherGenerationNormalizedTarget()
    {
        var backing = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(backing);
        var sourceOwner = await ClaimAsync(repository, "aba-source");
        var targetOwner = await ClaimAsync(repository, "aba-target");
        var source = Descriptor("aba-source", sourceOwner);
        var target = Descriptor("aba-target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("aba-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var payload = ActorPayload(
            "aba-actor",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, payload)
        );
        var envelope = new ZLinkRelocationParticipantEnvelope(
            create.Key,
            ZLinkPlacementObjectKind.Actor,
            created.Snapshot.ObjectGeneration,
            created.Snapshot.AuthorityOwnerGeneration,
            ReadOnlyMemory<byte>.Empty,
            [],
            [],
            RecoveryPayload: ZLinkCanonicalParticipantRecoveryCodec.Encode(
                new ZLinkCanonicalParticipantRecovery(
                    create.Key,
                    ZLinkPlacementObjectKind.Actor,
                    created.Snapshot.ObjectGeneration,
                    created.Snapshot.AuthorityOwnerGeneration,
                    created.Snapshot.StoreVersion,
                    created.Snapshot.Allocation.StableType,
                    payload,
                    ReadOnlyMemory<byte>.Empty
                )
            )
        );
        var targetKey = new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid);
        var committedPayload = ZLinkAggregateParticipantPayload.Commit(
            ZLinkPlacementObjectKind.Actor,
            ZLinkAuthorityGenerationTransition.NewOwner,
            payload,
            targetOwner,
            targetKey,
            target.LifecycleGeneration
        );
        var steadyPayload = ZLinkSpotRetireTargetRuntime.BuildSteadyAuthorityPayload(
            ZLinkPlacementObjectKind.Actor,
            committedPayload
        );
        // Simulate a normalized target authority whose owner generation is source + 2 (e.g. a later round-trip).
        var higherGenSnapshot = created.Snapshot with
        {
            OwnerId = targetOwner.OwnerId,
            OwnerLeaseGeneration = targetOwner.LeaseGeneration,
            AuthorityOwnerGeneration = created.Snapshot.AuthorityOwnerGeneration + 2,
            Allocation = created.Snapshot.Allocation with
            {
                Descriptor = targetKey,
                DescriptorLifecycleGeneration = target.LifecycleGeneration,
            },
            Payload = steadyPayload,
            Relocation = null,
        };
        Assert.False(
            ZLinkAggregateRelocationCoordinator.IsExactNormalizedTargetAuthority(
                higherGenSnapshot,
                envelope,
                targetKey,
                target.LifecycleGeneration,
                targetOwner,
                expectedAuthorityOwnerGeneration: created.Snapshot.AuthorityOwnerGeneration + 1
            )
        );

        // Signal-gated ABA: A's commit retry is paused while A is aborted & its stage retires,
        // and relocation B commits + normalizes on the same target. Releasing A must NOT adopt B.
        var holdRead = false;
        var reachedRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var inspect = new InspectAuthorityBatchLocationStore(backing)
        {
            BeforeRead = async (key, _) =>
            {
                if (holdRead && key == ZLinkProviderLocationRepository.AuthorityMetaKey(create.Key))
                {
                    holdRead = false;
                    reachedRead.TrySetResult();
                    await releaseRead.Task.ConfigureAwait(false);
                }
            },
        };
        var gatedRepository = new ZLinkProviderLocationRepository(inspect);
        var relocationIdA = Guid.NewGuid();
        var requestA = new ZLinkAggregateRelocationRequest(
            relocationIdA,
            1,
            1,
            [
                new ZLinkAggregateRelocationParticipant(
                    envelope,
                    created.Snapshot.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    payload,
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            targetKey,
            target.LifecycleGeneration,
            created.Snapshot.Allocation.Capacity,
            targetOwner,
            new ZLinkAuthorityRelocation.CoordinatorFence(
                source.Rid.ToHex(),
                source.LifecycleGeneration,
                sourceOwner.OwnerId,
                checked((ulong)sourceOwner.LeaseGeneration),
                created.Snapshot.StoreVersion
            )
        );
        var stageActiveA = true;
        var coordinatorA = new ZLinkAggregateRelocationCoordinator(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            gatedRepository
        );
        var coordinatorB = new ZLinkAggregateRelocationCoordinator(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            repository
        );

        // Prepare A, then abort A in Store so A's commit receives Stale and probes authority.
        var participantsA = new[]
        {
            new ZLinkAggregateParticipant(
                create.Key,
                created.Snapshot.StoreVersion,
                ZLinkAuthorityGenerationTransition.NewOwner,
                payload,
                ReadOnlyMemory<byte>.Empty
            ),
        };
        var prepareA = await repository.PrepareAggregateAsync(
            new ZLinkAggregatePrepareRequest(
                relocationIdA,
                1,
                participantsA,
                new byte[32],
                targetKey,
                target.LifecycleGeneration,
                created.Snapshot.Allocation.Capacity,
                targetOwner
            )
        );
        var preparedFenceA = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(prepareA).Fence;
        _ = await repository.AbortAggregateAsync(preparedFenceA);

        holdRead = true;
        var pendingA = coordinatorA
            .PublishAsync(requestA, canAdoptNormalizedTarget: () => Volatile.Read(ref stageActiveA))
            .AsTask();
        await reachedRead.Task;

        // While A is held: A's target stage retires, and B commits + normalizes on the same target.
        Volatile.Write(ref stageActiveA, false);
        var sourceAfterAbort = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        var requestB = requestA with
        {
            AggregateId = Guid.NewGuid(),
            Participants =
            [
                requestA.Participants[0] with
                {
                    ExpectedStoreVersion = sourceAfterAbort.StoreVersion,
                },
            ],
            Source = requestA.Source with { ExpectedStoreVersion = sourceAfterAbort.StoreVersion },
        };
        var publishedB = await coordinatorB.PublishAsync(requestB);
        var committedB = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        var (readyB, normalizedB) = await repository.NormalizeParticipantAsync(
            create.Key,
            publishedB.Fence,
            committedB,
            static () => true,
            default
        );
        Assert.True(readyB);
        var currentB = Assert.IsType<ZLinkAuthoritySnapshot>(normalizedB);
        _ = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                create.Key,
                currentB.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    steadyPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
                {
                    ClearRelocation = true,
                }
            )
        );
        await repository.CleanupCommittedInventoryAsync(publishedB.Fence, default);

        // Release A: must fail (not adopt B), and B remains active and untouched on target.
        releaseRead.TrySetResult();
        await Assert.ThrowsAsync<ZLinkRelocationTargetSettledException>(async () => await pendingA);
        var afterB = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        Assert.Equal(targetOwner.OwnerId, afterB.OwnerId);
        Assert.Equal(
            created.Snapshot.AuthorityOwnerGeneration + 2,
            afterB.AuthorityOwnerGeneration
        );
        Assert.Null(afterB.Relocation);
    }

    private static async Task<(
        ZLinkAuthorityKey CreateKey,
        ZLinkAuthorityKey MemberKey,
        ZLinkAggregatePrepareRequest First,
        ZLinkAggregatePrepareResult.Prepared Prepared,
        ZLinkAggregatePrepareRequest Second
    )> PrepareAttemptReplacementFixtureAsync(IZLinkLocationRepository repository)
    {
        var sourceOwner = await ClaimAsync(repository, "attempt-source");
        var targetOwner = await ClaimAsync(repository, "attempt-target");
        var source = Descriptor("attempt-source", sourceOwner);
        var target = Descriptor("attempt-target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("attempt-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var payload = ActorPayload(
            "attempt-actor",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, payload)
        );
        var participant = new ZLinkAggregateParticipant(
            create.Key,
            created.Snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            payload,
            new byte[] { 3 }
        );
        var member = Reservation("attempt-other", source, sourceOwner);
        var memberReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(member)
        );
        var memberPayload = ActorPayload(
            "attempt-other",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var memberCreated = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(memberReservation.Reservation, memberPayload)
        );
        var other = participant with
        {
            Key = member.Key,
            ExpectedStoreVersion = memberCreated.Snapshot.StoreVersion,
            AuthorityPayload = memberPayload,
        };
        var request = AggregateRequest([participant, other], target, targetOwner);
        var sourceFence = new ZLinkAuthorityRelocation.Fence(
            source.Rid.ToHex(),
            source.LifecycleGeneration,
            sourceOwner.OwnerId,
            checked((ulong)sourceOwner.LeaseGeneration)
        );
        var coordinator = new ZLinkAuthorityRelocation.CoordinatorFence(
            sourceFence.NodeRid,
            sourceFence.NodeGeneration,
            sourceFence.OwnerId,
            sourceFence.OwnerLeaseGeneration,
            created.Snapshot.StoreVersion
        );
        ZLinkAuthorityRelocation Relocation(ulong attempt) =>
            new(
                request.AggregateId,
                Pb.RelocationPhase.Prepared,
                sourceFence,
                new(
                    target.Rid.ToHex(),
                    target.LifecycleGeneration,
                    targetOwner.OwnerId,
                    checked((ulong)targetOwner.LeaseGeneration),
                    attempt
                ),
                coordinator,
                Convert.ToHexString(request.InventoryDigest.Span).ToLowerInvariant(),
                1
            );
        var first = request with { Relocation = Relocation(1) };
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(first)
        );
        var second = first with { Relocation = Relocation(2) };
        return (create.Key, member.Key, first, prepared, second);
    }
}
