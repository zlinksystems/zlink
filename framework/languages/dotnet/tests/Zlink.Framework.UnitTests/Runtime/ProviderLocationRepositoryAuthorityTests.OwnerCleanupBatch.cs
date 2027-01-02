using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    private sealed class RecordingOwnerCleanupStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        public List<ZLinkStoreWriteRequest> Writes { get; } = [];
        public List<ZLinkStoreKey> Reads { get; } = [];
        public Func<
            ZLinkStoreWriteRequest,
            CancellationToken,
            ValueTask<ZLinkStoreWriteResult>
        >? OnWrite { get; set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            Reads.Add(key);
            return inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            Writes.Add(request);
            if (OnWrite is not null)
                return await OnWrite(request, cancellationToken).ConfigureAwait(false);
            return await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task<ZLinkAuthorityKey> CreateActiveActorAsync(
        ZLinkProviderLocationRepository repository,
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationOwnerToken owner,
        string actorId
    )
    {
        var request = Reservation(actorId, descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var payload = ActorPayload(actorId, descriptor, owner, ZLinkActorAuthorityState.Ready);
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, payload)
        );
        return request.Key;
    }

    private static int CountUniqueBatchKeys(ZLinkStoreWriteRequest request)
    {
        var conditionKeys = request.Conditions.SelectMany(ZLinkStoreBatchKeys.ForCondition);
        var mutationKeys = request.Mutations.Select(ZLinkStoreBatchKeys.ForMutation);
        return conditionKeys.Union(mutationKeys).Count();
    }

    [Fact]
    public async Task RemoveAllByOwnerBatchesActiveAuthoritiesWithinBatchLimits()
    {
        var time = new ControllableTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(time);
        var recording = new RecordingOwnerCleanupStore(inner);
        var repository = new ZLinkProviderLocationRepository(recording, time);
        var owner = await ClaimAsync(repository, "batch-owner");
        var descriptor = Descriptor("batch-node", owner);
        descriptor = descriptor with
        {
            Capacity = descriptor.Capacity with
            {
                Actors = descriptor.Capacity.Actors with { Limit = 1000 },
            },
        };
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        const int totalActors = 600;
        for (var i = 0; i < totalActors; i++)
            await CreateActiveActorAsync(repository, descriptor, owner, $"batch-actor-{i:D4}");

        var activeCounterKey = ZLinkProviderLocationRepository.CapacityCounterKey(
            descriptor.MeshName,
            descriptor.Rid.ToHex(),
            "actors",
            false
        );
        var descriptorKey = ZLinkProviderLocationRepository.MeshKey(
            descriptor.MeshName,
            descriptor.Rid
        );
        Assert.Equal(totalActors.ToString(), await ReadCounterAsync(inner, activeCounterKey));

        recording.Writes.Clear();
        var removed = await repository.RemoveAllByOwnerAsync(owner);

        Assert.Equal(totalActors, removed);
        Assert.Equal(2, recording.Writes.Count);
        foreach (var write in recording.Writes)
        {
            Assert.True(
                CountUniqueBatchKeys(write) <= ZLinkLocationStoreLimits.MaximumUniqueKeys,
                $"Batch exceeded 2048 unique keys: {CountUniqueBatchKeys(write)}"
            );
            var addMutations = write.Mutations.OfType<ZLinkStoreMutation.Add>().ToArray();
            var add = Assert.Single(addMutations);
            Assert.Equal(activeCounterKey, add.Key);
            Assert.DoesNotContain(
                write.Conditions,
                c => ZLinkStoreBatchKeys.ForCondition(c).Contains(descriptorKey)
            );
            var deleteCount = write.Mutations.OfType<ZLinkStoreMutation.Delete>().Count();
            Assert.True(deleteCount is 512 or 88, $"Unexpected batch delete count: {deleteCount}");
            Assert.Equal(-deleteCount, add.Delta);
        }
        Assert.Equal("0", await ReadCounterAsync(inner, activeCounterKey));
    }

    [Fact]
    public async Task RemoveAllByOwnerBisectsAroundIsolatedAndConflictingRecords()
    {
        var time = new ControllableTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(time);
        var recording = new RecordingOwnerCleanupStore(inner);
        var repository = new ZLinkProviderLocationRepository(recording, time);
        var owner = await ClaimAsync(repository, "bisect-owner");
        var descriptor = Descriptor("bisect-node", owner);
        descriptor = descriptor with
        {
            Capacity = descriptor.Capacity with
            {
                Actors = descriptor.Capacity.Actors with { Limit = 100 },
            },
        };
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        var keys = new List<ZLinkAuthorityKey>();
        for (var i = 0; i < 8; i++)
            keys.Add(
                await CreateActiveActorAsync(repository, descriptor, owner, $"bisect-actor-{i}")
            );

        // Corrupt and isolate actor 2 so its isolation marker exists.
        var isolatedMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(keys[2]);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await inner.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(isolatedMetaKey, "{bad"u8.ToArray(), null)])
            )
        );
        var dataLost = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadAuthorityAsync(keys[2]).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, dataLost.Kind);

        // Simulate a concurrent version bump on actor 5 right before the first batch write executes.
        var conflictKey = keys[5];
        var bumped = false;
        recording.OnWrite = async (request, ct) =>
        {
            if (!bumped && request.Mutations.OfType<ZLinkStoreMutation.Delete>().Count() > 1)
            {
                bumped = true;
                var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(conflictKey, ct)
                );
                var updatedPayload = ActorPayload(
                    "bisect-actor-5",
                    descriptor,
                    owner,
                    ZLinkActorAuthorityState.Ready
                );
                Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                    await repository.CompareExchangeAuthorityAsync(
                        conflictKey,
                        current.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            updatedPayload,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null,
                            0
                        ),
                        ct
                    )
                );
            }
            return await inner.WriteAsync(request, ct).ConfigureAwait(false);
        };

        var removed = await repository.RemoveAllByOwnerAsync(owner);

        // 8 created: actor 2 isolated, actor 5 concurrently modified -> 6 removed.
        Assert.Equal(6, removed);
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(conflictKey)
        );
        var activeCounterKey = ZLinkProviderLocationRepository.CapacityCounterKey(
            descriptor.MeshName,
            descriptor.Rid.ToHex(),
            "actors",
            false
        );
        Assert.Equal("2", await ReadCounterAsync(inner, activeCounterKey));
    }

    [Fact]
    public async Task RemoveAllByOwnerLostResponseRetryDoesNotDoubleDecrementCounter()
    {
        var time = new ControllableTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(time);
        var recording = new RecordingOwnerCleanupStore(inner);
        var repository = new ZLinkProviderLocationRepository(recording, time);
        var owner = await ClaimAsync(repository, "lost-reply-owner");
        var descriptor = Descriptor("lost-reply-node", owner);
        descriptor = descriptor with
        {
            Capacity = descriptor.Capacity with
            {
                Actors = descriptor.Capacity.Actors with { Limit = 100 },
            },
        };
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        for (var i = 0; i < 6; i++)
            await CreateActiveActorAsync(repository, descriptor, owner, $"lost-reply-actor-{i}");

        var activeCounterKey = ZLinkProviderLocationRepository.CapacityCounterKey(
            descriptor.MeshName,
            descriptor.Rid.ToHex(),
            "actors",
            false
        );
        Assert.Equal("6", await ReadCounterAsync(inner, activeCounterKey));

        ZLinkStoreWriteRequest? lostBatch = null;
        recording.OnWrite = async (request, ct) =>
        {
            if (
                lostBatch is null
                && request.Mutations.OfType<ZLinkStoreMutation.Delete>().Count() > 1
            )
            {
                lostBatch = request;
                // Apply to the underlying store, then lose the response.
                var applied = await inner.WriteAsync(request, ct).ConfigureAwait(false);
                Assert.IsType<ZLinkStoreWriteResult.Applied>(applied);
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "simulated lost write response"
                );
            }
            return await inner.WriteAsync(request, ct).ConfigureAwait(false);
        };

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.RemoveAllByOwnerAsync(owner).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.NotNull(lostBatch);
        Assert.Equal("0", await ReadCounterAsync(inner, activeCounterKey));

        // Re-submitting the exact same batch must conflict on version conditions and not decrement twice.
        var replayResult = await inner.WriteAsync(lostBatch!);
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(replayResult);
        Assert.Equal("0", await ReadCounterAsync(inner, activeCounterKey));

        // Retrying RemoveAllByOwnerAsync must also be idempotent.
        recording.OnWrite = null;
        var retryRemoved = await repository.RemoveAllByOwnerAsync(owner);
        Assert.Equal(0, retryRemoved);
        Assert.Equal("0", await ReadCounterAsync(inner, activeCounterKey));
    }

    [Fact]
    public async Task RemoveAllByOwnerStopsWhenOwnerLeaseBecomesInvalid()
    {
        var time = new ControllableTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(inner, time);
        var owner = await ClaimAsync(repository, "expired-owner");
        var descriptor = Descriptor("expired-node", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        for (var i = 0; i < 4; i++)
            await CreateActiveActorAsync(repository, descriptor, owner, $"expired-actor-{i}");

        await repository.ReleaseOwnerLeaseAsync(owner);

        var removed = await repository.RemoveAllByOwnerAsync(owner);
        Assert.Equal(0, removed);
        var activeCounterKey = ZLinkProviderLocationRepository.CapacityCounterKey(
            descriptor.MeshName,
            descriptor.Rid.ToHex(),
            "actors",
            false
        );
        Assert.Equal("4", await ReadCounterAsync(inner, activeCounterKey));
    }

    [Fact]
    public async Task RemoveAllByOwnerRechecksCorruptedRecordAndPreservesPendingAbort()
    {
        var time = new ControllableTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(time);
        var recording = new RecordingOwnerCleanupStore(inner);
        var repository = new ZLinkProviderLocationRepository(recording, time);
        var owner = await ClaimAsync(repository, "corrupt-owner");
        var descriptor = Descriptor("corrupt-node", owner);
        descriptor = descriptor with
        {
            Capacity = descriptor.Capacity with
            {
                Actors = descriptor.Capacity.Actors with { Limit = 100 },
            },
        };
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        for (var i = 0; i < 4; i++)
            await CreateActiveActorAsync(repository, descriptor, owner, $"good-actor-{i}");

        var pendingRequest = Reservation("pending-actor", descriptor, owner);
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(pendingRequest)
        );

        var corruptKey = Reservation("corrupt-actor", descriptor, owner).Key;
        var corruptMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(corruptKey);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await inner.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(corruptMetaKey, "{corrupt"u8.ToArray(), null)])
            )
        );

        recording.Reads.Clear();
        var removed = await repository.RemoveAllByOwnerAsync(owner);

        // 4 active + 1 pending aborted = 5 removed; corrupt row re-read from provider and skipped.
        Assert.Equal(5, removed);
        Assert.Contains(corruptMetaKey, recording.Reads);

        var activeCounterKey = ZLinkProviderLocationRepository.CapacityCounterKey(
            descriptor.MeshName,
            descriptor.Rid.ToHex(),
            "actors",
            false
        );
        var pendingCounterKey = ZLinkProviderLocationRepository.CapacityCounterKey(
            descriptor.MeshName,
            descriptor.Rid.ToHex(),
            "actors",
            true
        );
        Assert.Equal("0", await ReadCounterAsync(inner, activeCounterKey));
        Assert.Equal("0", await ReadCounterAsync(inner, pendingCounterKey));
    }

    [Fact]
    public async Task RemoveAllByOwnerStopsBeforeStartingNewStoreCallWhenCancelled()
    {
        var time = new ControllableTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(time);
        var recording = new RecordingOwnerCleanupStore(inner);
        var repository = new ZLinkProviderLocationRepository(recording, time);
        var owner = await ClaimAsync(repository, "cancel-owner");
        var descriptor = Descriptor("cancel-node", owner);
        descriptor = descriptor with
        {
            Capacity = descriptor.Capacity with
            {
                Actors = descriptor.Capacity.Actors with { Limit = 700 },
            },
        };
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        for (var i = 0; i < 600; i++)
            await CreateActiveActorAsync(repository, descriptor, owner, $"cancel-actor-{i:D4}");

        // Already-cancelled token must not start any Store read or write.
        recording.Reads.Clear();
        recording.Writes.Clear();
        using (var preCancelled = new CancellationTokenSource())
        {
            preCancelled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await repository.RemoveAllByOwnerAsync(owner, preCancelled.Token)
            );
        }
        Assert.Empty(recording.Reads);
        Assert.Empty(recording.Writes);

        // Cancelling after the first 512-item batch must stop before starting the second batch write.
        using var midCancel = new CancellationTokenSource();
        recording.OnWrite = async (request, ct) =>
        {
            var result = await inner.WriteAsync(request, ct).ConfigureAwait(false);
            midCancel.Cancel();
            return result;
        };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await repository.RemoveAllByOwnerAsync(owner, midCancel.Token)
        );
        Assert.Single(recording.Writes);

        var activeCounterKey = ZLinkProviderLocationRepository.CapacityCounterKey(
            descriptor.MeshName,
            descriptor.Rid.ToHex(),
            "actors",
            false
        );
        Assert.Equal("88", await ReadCounterAsync(inner, activeCounterKey));
    }
}
