using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Tests;

namespace Zlink.Framework.UnitTests;

public sealed class InMemoryLocationStoreTests
{
    private const string OwnerA = "owner-a";
    private const string OwnerB = "owner-b";
    private static readonly TimeSpan LeaseTtl = TimeSpan.FromSeconds(15);

    [Fact]
    public Task ProviderScanReturnsKeysInUtf8ByteOrder() =>
        ProviderSpiContract.VerifyScanKeyOrderAsync(new ZLinkInMemoryProviderLocationStore());

    [Fact]
    public async Task ScanPagesKeepTheSnapshotClockAndExpiredItems()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var prefix = "spi.snapshot-clock/" + Guid.NewGuid().ToString("N") + "/";
        var first = new ZLinkStoreKey(prefix + "a");
        var second = new ZLinkStoreKey(prefix + "b");
        var third = new ZLinkStoreKey(prefix + "c");
        await store.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Put(first, "first"u8.ToArray(), null),
                    new ZLinkStoreMutation.Put(second, "second"u8.ToArray(), null),
                    new ZLinkStoreMutation.Put(third, "third"u8.ToArray(), TimeSpan.FromSeconds(1)),
                ]
            )
        );

        var page1 = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.Equal(first, Assert.Single(page1.Items).Key);
        var snapshotNow = page1.StoreNow;

        time.Advance(TimeSpan.FromSeconds(2));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(third));

        var page2 = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, page1.NextCursor, 1))
            )
            .Value;
        var page3 = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, page2.NextCursor, 1))
            )
            .Value;
        Assert.Equal(second, Assert.Single(page2.Items).Key);
        Assert.Equal(third, Assert.Single(page3.Items).Key);
        Assert.Equal(snapshotNow, page2.StoreNow);
        Assert.Equal(snapshotNow, page3.StoreNow);
    }

    [Fact]
    public async Task EmptyCreationRequestExistsUntilAbort()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await ReserveAuthorityAsync(
                    store,
                    OwnerA,
                    "empty-request",
                    ReadOnlyMemory<byte>.Empty
                )
            )
            .Reservation;
        var empty = await store.ReadCreationRequestAsync(reservation.ReservationVersion);
        Assert.True(empty.HasValue);
        Assert.True(empty.Value.IsEmpty);

        Assert.IsType<ZLinkObjectAbortResult.Aborted>(await store.AbortAsync(reservation));
        Assert.Null(await store.ReadCreationRequestAsync(reservation.ReservationVersion));
    }

    /// <summary>
    /// Location runtime section 7: every batch that clears pendingCreation also deletes the
    /// creation request record (Actor and User Spot), whichever way the reservation ends.
    /// </summary>
    [Theory]
    [InlineData("commit")]
    [InlineData("created")]
    [InlineData("rejected")]
    [InlineData("failed")]
    [InlineData("abort")]
    [InlineData("reclaim")]
    [InlineData("owner")]
    public async Task CreationRequestIsDeletedByEachReservationExit(string exit)
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await ReserveAuthorityAsync(store, OwnerA, "exit-actor")
            )
            .Reservation;
        var owner = Assert
            .IsType<ZLinkOwnerLeaseReadResult.Found>(await store.ReadOwnerLeaseAsync(OwnerA))
            .Token;
        Assert.NotNull(await store.ReadCreationRequestAsync(reservation.ReservationVersion));
        var ready = new byte[] { 0x22 };
        var terminal = new ZLinkCreationTerminalPublication(
            new ZLinkCreationOperationId(RoutingId.From("node-1"), 1, 0, 1),
            new byte[] { 1 },
            DateTimeOffset.UtcNow.AddMinutes(5)
        );

        switch (exit)
        {
            case "commit":
                Assert.IsType<ZLinkObjectCommitResult.Committed>(
                    await store.CommitAsync(reservation, ready)
                );
                break;
            case "created":
                Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(
                    await store.CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Created(ready, terminal)
                    )
                );
                break;
            case "rejected":
                Assert.IsType<ZLinkObjectCreationCompleteResult.Rejected>(
                    await store.CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Rejected(terminal)
                    )
                );
                break;
            case "failed":
                Assert.IsType<ZLinkObjectCreationCompleteResult.Failed>(
                    await store.CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Failed(terminal)
                    )
                );
                break;
            case "abort":
                Assert.IsType<ZLinkObjectAbortResult.Aborted>(await store.AbortAsync(reservation));
                break;
            case "reclaim":
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    await store.RemoveMeshNodeAsync(
                        new ZLinkMeshNodeDescriptorKey("play", RoutingId.From("node-1")),
                        owner
                    )
                );
                Assert.True(
                    await store.ReleaseEndedReservationAsync(
                        AuthorityKey("exit-actor"),
                        reservation.StoreVersion
                    )
                );
                break;
            case "owner":
                Assert.Equal(1, await store.RemoveAllByOwnerAsync(owner));
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(exit));
        }

        Assert.Null(await store.ReadCreationRequestAsync(reservation.ReservationVersion));
    }

    /// <summary>
    /// Location runtime section 4: the whole encoded authority record (base64 payload
    /// included) must fit the Store value limit; otherwise the request is a caller error and
    /// nothing is written.
    /// </summary>
    [Fact]
    public async Task ReserveRejectsAuthorityPayloadWhoseEncodedRecordExceedsStoreLimit()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);

        var fits = await ReserveAuthorityAsync(store, OwnerA, "fits", payload: new byte[700_000]);
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(fits);

        // 800,000 payload bytes are under 1 MiB, but base64 makes the record exceed it.
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await ReserveAuthorityAsync(store, OwnerA, "too-big", payload: new byte[800_000])
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(AuthorityKey("too-big"))
        );
        // The rejected request consumed no generation: the next reserve is still generation 2.
        var next = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await ReserveAuthorityAsync(store, OwnerA, "after")
        );
        Assert.Equal(2UL, next.Reservation.ObjectGeneration);
    }

    [Theory]
    [InlineData("commit")]
    [InlineData("complete")]
    [InlineData("put")]
    [InlineData("restore")]
    public async Task AuthorityWritesRejectOversizeEncodedRecords(string write)
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);
        var key = AuthorityKey("oversize-write");
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await ReserveAuthorityAsync(store, OwnerA, "oversize-write")
            )
            .Reservation;
        var payload = new byte[800_000];
        var operation = new ZLinkCreationOperationId(RoutingId.From("node-1"), 1, 0, 1);
        var terminal = new ZLinkCreationTerminalPublication(
            operation,
            new byte[] { 1 },
            DateTimeOffset.UtcNow.AddMinutes(5)
        );
        var before = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        if (write is "put" or "restore")
            before = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await store.CommitAsync(reservation, new byte[] { 0x22 })
                )
                .Snapshot;

        await Assert.ThrowsAsync<ArgumentException>(async () =>
        {
            switch (write)
            {
                case "commit":
                    await store.CommitAsync(reservation, payload);
                    break;
                case "complete":
                    await store.CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Created(payload, terminal)
                    );
                    break;
                case "put":
                    await store.CompareExchangeAuthorityAsync(
                        key,
                        before.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            payload,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null
                        )
                    );
                    break;
                case "restore":
                    await store.CompareExchangeAuthorityAsync(
                        key,
                        before.StoreVersion,
                        new ZLinkAuthorityMutation.Restore(
                            payload,
                            new(before.OwnerId, before.OwnerLeaseGeneration)
                        )
                    );
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(write));
            }
        });

        var after = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        Assert.Equal(before.StoreVersion, after.StoreVersion);
        Assert.Equal(before.Payload.ToArray(), after.Payload.ToArray());
        Assert.Equal(
            before.ReservedCreation is not null,
            (await store.ReadCreationRequestAsync(reservation.ReservationVersion)).HasValue
        );
        Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
            await store.ReadCreationTerminalAsync(operation)
        );
    }

    [Fact]
    public async Task OversizeAggregatePrepareLeavesAllAuthorityRecordsUnchanged()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);
        var first = await CreateAuthorityAsync(store, OwnerA, "aggregate-first");
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await ReserveAuthorityAsync(store, OwnerA, "aggregate-second")
            )
            .Reservation;
        // This record fits without a participant marker. Preparation adds one.
        var second = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(reservation, new byte[786_050])
            )
            .Snapshot;
        var firstKey = AuthorityKey("aggregate-first");
        var secondKey = AuthorityKey("aggregate-second");
        var prepare = new ZLinkAggregatePrepareRequest(
            Guid.NewGuid(),
            1,
            [
                new(
                    firstKey,
                    first.StoreVersion,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    new byte[] { 0x33 },
                    ReadOnlyMemory<byte>.Empty
                ),
                new(
                    secondKey,
                    second.StoreVersion,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    new byte[] { 0x33 },
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            new byte[32],
            first.Allocation.Descriptor,
            first.Allocation.DescriptorLifecycleGeneration,
            new(0, 0, null),
            new(first.OwnerId, first.OwnerLeaseGeneration)
        );

        await Assert.ThrowsAsync<ArgumentException>(() =>
            store.PrepareAggregateAsync(prepare).AsTask()
        );

        foreach (var (key, before) in new[] { (firstKey, first), (secondKey, second) })
        {
            var after = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            Assert.Equal(before.StoreVersion, after.StoreVersion);
            Assert.Equal(before.Payload.ToArray(), after.Payload.ToArray());
        }
        Assert.Equal(
            ZLinkAggregateAbortResult.Stale,
            await store.AbortAggregateAsync(new(prepare.AggregateId, prepare.AggregateGeneration))
        );
    }

    [Fact]
    public async Task Authority_Reserve_Issues_Monotonic_Generations_And_Rejects_Live_Key()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA, OwnerB);

        var first = await CreateAuthorityAsync(store, OwnerA, "actor-1");
        Assert.Equal(1UL, first.ObjectGeneration);
        var existing = Assert.IsType<ZLinkObjectReserveResult.AlreadyExists>(
            await ReserveAuthorityAsync(store, OwnerB, "actor-1")
        );
        Assert.Equal(first.StoreVersion, existing.Current.StoreVersion);

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await store.CompareExchangeAuthorityAsync(
                AuthorityKey("actor-1"),
                first.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );

        // Generation counters survive removal so a re-claim can never reuse
        // an old fencing token.
        var reclaimed = await CreateAuthorityAsync(store, OwnerB, "actor-1");
        Assert.True(reclaimed.ObjectGeneration > first.ObjectGeneration);
    }

    [Fact]
    public async Task Authority_Does_Not_Silently_Replace_An_Expired_Owner()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        await store.ClaimLiveOwnerAsync(OwnerA, LeaseTtl);
        await store.ClaimLiveOwnerAsync(OwnerB, TimeSpan.FromMinutes(5));

        var first = await CreateAuthorityAsync(store, OwnerA, "actor-1");

        // Location runtime §6.1 requires Disabled on the creating node before
        // releasing an ended Active Actor. This request carries no such policy.
        time.Advance(LeaseTtl + TimeSpan.FromSeconds(1));

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await ReserveAuthorityAsync(store, OwnerB, "actor-1")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        var existing = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(AuthorityKey("actor-1"))
        );
        Assert.Equal(first.StoreVersion, existing.Snapshot.StoreVersion);
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await store.CompareExchangeAuthorityAsync(
                AuthorityKey("actor-1"),
                first.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
    }

    [Fact]
    public async Task Authority_Preserve_Requires_Exact_Version_And_Keeps_Generations()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA, OwnerB);
        var claimed = await CreateAuthorityAsync(store, OwnerA, "actor-1");

        var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await store.CompareExchangeAuthorityAsync(
                AuthorityKey("actor-1"),
                claimed.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x33 },
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        Assert.Equal(claimed.ObjectGeneration, stored.Snapshot.ObjectGeneration);
        Assert.Equal(claimed.AuthorityOwnerGeneration, stored.Snapshot.AuthorityOwnerGeneration);
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await store.CompareExchangeAuthorityAsync(
                AuthorityKey("actor-1"),
                claimed.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
    }

    [Fact]
    public async Task Recreated_Authority_Fences_The_Previous_Version()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA, OwnerB);
        var claimed = await CreateAuthorityAsync(store, OwnerA, "actor-1");
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await store.CompareExchangeAuthorityAsync(
                AuthorityKey("actor-1"),
                claimed.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        var recreated = await CreateAuthorityAsync(store, OwnerB, "actor-1");

        Assert.True(recreated.ObjectGeneration > claimed.ObjectGeneration);
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await store.CompareExchangeAuthorityAsync(
                AuthorityKey("actor-1"),
                claimed.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
    }

    [Fact]
    public async Task RemoveByOwner_Bulk_Removes_Only_Exact_Owner_Rows()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA, OwnerB);
        await CreateAuthorityAsync(store, OwnerA, "actor-1");
        await CreateAuthorityAsync(store, OwnerA, "actor-2");
        await CreateAuthorityAsync(store, OwnerB, "actor-3");

        var ownerAToken = Assert
            .IsType<ZLinkOwnerLeaseReadResult.Found>(await store.ReadOwnerLeaseAsync(OwnerA))
            .Token;
        Assert.Equal(
            0,
            await store.RemoveAllByOwnerAsync(
                ownerAToken with
                {
                    LeaseGeneration = ownerAToken.LeaseGeneration + 1,
                }
            )
        );
        var removed = await store.RemoveAllByOwnerAsync(ownerAToken);

        Assert.Equal(2, removed);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(AuthorityKey("actor-1"))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(AuthorityKey("actor-2"))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(AuthorityKey("actor-3"))
        );
    }

    [Fact]
    public async Task ForceStop2646_Sweep_Removes_Authority_And_Preserves_Publisher_Descriptors()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA, OwnerB);
        var descriptorA = MeshNode(OwnerA, endpoint: "tcp://127.0.0.1:5001", nodeRid: "node-a");
        var descriptorB = MeshNode(
            OwnerB,
            endpoint: "tcp://127.0.0.1:5002",
            nodeRid: "node-b",
            leaseGeneration: 2
        );
        var ownerAToken = Assert
            .IsType<ZLinkOwnerLeaseReadResult.Found>(await store.ReadOwnerLeaseAsync(OwnerA))
            .Token;

        await store.UpdateMeshNodeAsync(descriptorA, ZLinkLocationWriteIntent.NewClaim);
        await store.UpdateMeshNodeAsync(descriptorB, ZLinkLocationWriteIntent.NewClaim);
        await store.UpdateClientServerAsync(
            new ZLinkClientServerServerDescriptor(
                "orders",
                RoutingId.From("server-a"),
                1,
                1,
                "tcp://127.0.0.1:5101",
                100,
                ZLinkFrameworkRuntimeState.Serving,
                "test",
                OwnerA,
                ownerAToken.LeaseGeneration,
                default
            ),
            ZLinkLocationWriteIntent.NewClaim
        );
        await store.UpdateFanoutPublisherAsync(
            new ZLinkFanoutPublisherDescriptor(
                "events",
                RoutingId.From("publisher-a"),
                1,
                1,
                "tcp://127.0.0.1:5201",
                ZLinkFrameworkRuntimeState.Serving,
                "test",
                OwnerA,
                ownerAToken.LeaseGeneration,
                default
            ),
            ZLinkLocationWriteIntent.NewClaim
        );
        await CreateAuthorityAsync(store, OwnerA, "actor-a");
        await CreateAuthorityAsync(store, OwnerB, "actor-b");

        var removed = await store.RemoveAllByOwnerAsync(ownerAToken);

        Assert.Equal(1, removed);
        Assert.Contains(
            (await store.ListMeshNodesAsync("play", default)).Items,
            row => row.OwnerId == OwnerA
        );
        Assert.Contains(
            (await store.ListMeshNodesAsync("play", default)).Items,
            row => row.OwnerId == OwnerB
        );
        Assert.Single((await store.ListClientServersAsync("orders", default)).Items);
        Assert.Single((await store.ListFanoutPublishersAsync("events", default)).Items);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(AuthorityKey("actor-a"))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(AuthorityKey("actor-b"))
        );
    }

    [Fact]
    public async Task OwnerLease_Claim_And_Renew_Use_Store_Clock()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var ttl = TimeSpan.FromSeconds(42);
        var expectedStoreNow = time.GetUtcNow();

        var claimed = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync(OwnerA, ttl)
        );
        Assert.Equal(expectedStoreNow, claimed.StoreNow);
        Assert.Equal(expectedStoreNow + ttl, claimed.LeaseExpiresAt);
        var read = Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(OwnerA)
        );
        Assert.Equal(claimed.Token, read.Token);
        Assert.Equal(claimed.LeaseExpiresAt, read.LeaseExpiresAt);
        time.AdvanceWallClockOnly(TimeSpan.FromMinutes(10));
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(await store.ReadOwnerLeaseAsync(OwnerA));
    }

    [Fact]
    public async Task Mesh_List_Returns_Only_The_Requested_Mesh_Snapshot()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);
        await store.UpdateMeshNodeAsync(
            MeshNode(OwnerA, nodeRid: "node-a"),
            ZLinkLocationWriteIntent.NewClaim
        );
        await store.UpdateMeshNodeAsync(
            MeshNode(OwnerA, nodeRid: "node-b", meshName: "world"),
            ZLinkLocationWriteIntent.NewClaim
        );

        var play = (await store.ListMeshNodesAsync("play", default)).Items;

        Assert.Equal(RoutingId.From("node-a"), Assert.Single(play).Rid);
    }

    [Fact]
    public async Task Mesh_List_Uses_Stable_Rid_Order_And_Continuation()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);
        await store.UpdateMeshNodeAsync(
            MeshNode(OwnerA, nodeRid: "node-b"),
            ZLinkLocationWriteIntent.NewClaim
        );
        await store.UpdateMeshNodeAsync(
            MeshNode(OwnerA, nodeRid: "node-a"),
            ZLinkLocationWriteIntent.NewClaim
        );

        var first = await store.ListMeshNodesAsync("play", new ZLinkPageRequest(PageSize: 1));
        var second = await store.ListMeshNodesAsync(
            "play",
            new ZLinkPageRequest(PageSize: 1, ContinuationToken: first.ContinuationToken)
        );

        Assert.Equal(RoutingId.From("node-a"), Assert.Single(first.Items).Rid);
        Assert.NotNull(first.ContinuationToken);
        Assert.Equal(RoutingId.From("node-b"), Assert.Single(second.Items).Rid);
        Assert.Null(second.ContinuationToken);
    }

    [Fact]
    public async Task Change_Stamp_Increments_On_Writes_And_Is_Stable_On_Reads()
    {
        var (store, _) = await CreateStoreWithLiveOwnersAsync(OwnerA);
        var before = await store.GetMeshNodeChangeStampAsync("play");
        await store.UpdateMeshNodeAsync(MeshNode(OwnerA), ZLinkLocationWriteIntent.NewClaim);
        var afterWrite = await store.GetMeshNodeChangeStampAsync("play");
        await store.ListMeshNodesAsync("play", default);
        var afterRead = await store.GetMeshNodeChangeStampAsync("play");

        Assert.True(afterWrite > before);
        Assert.Equal(afterWrite, afterRead);
    }

    private static async Task<(
        ZLinkInMemoryLocationStore Store,
        ManualTimeProvider Time
    )> CreateStoreWithLiveOwnersAsync(params string[] owners)
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        foreach (var owner in owners)
            await store.ClaimLiveOwnerAsync(owner, LeaseTtl);

        return (store, time);
    }

    private static ZLinkAuthorityKey AuthorityKey(string objectId) => new($"test:actor:{objectId}");

    private static async ValueTask<ZLinkObjectReserveResult> ReserveAuthorityAsync(
        IZLinkLocationRepository store,
        string ownerId,
        string objectId,
        ReadOnlyMemory<byte>? creationRequest = null,
        ReadOnlyMemory<byte>? payload = null
    )
    {
        var owner = Assert
            .IsType<ZLinkOwnerLeaseReadResult.Found>(await store.ReadOwnerLeaseAsync(ownerId))
            .Token;
        var nodeName = ownerId == OwnerB ? "node-2" : "node-1";
        var nodeRid = RoutingId.From(nodeName);
        var descriptor = MeshNode(
            ownerId,
            nodeRid: nodeName,
            leaseGeneration: owner.LeaseGeneration
        ) with
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId =
                nodeName == "node-2"
                    ? "play-entry-00000000-0000-4000-a000-000000000002"
                    : "play-entry-00000000-0000-4000-a000-000000000001",
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
            ],
        };
        _ = await store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var intent = creationRequest ?? System.Text.Encoding.UTF8.GetBytes($"create:{objectId}");
        return await store.ReserveAsync(
            new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.Actor,
                AuthorityKey(objectId),
                "player",
                intent,
                new ZLinkMeshNodeDescriptorKey("play", nodeRid),
                descriptor.LifecycleGeneration,
                owner,
                payload ?? new byte[] { 0x11 },
                new ZLinkCapacityVector(1, 0, null)
            )
        );
    }

    private static async ValueTask<ZLinkAuthoritySnapshot> CreateAuthorityAsync(
        IZLinkLocationRepository store,
        string ownerId,
        string objectId
    )
    {
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await ReserveAuthorityAsync(store, ownerId, objectId)
        );
        return Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(reserved.Reservation, new byte[] { 0x22 })
            )
            .Snapshot;
    }

    internal static ZLinkResolvedActorLocation Actor(string ownerId, string actorId = "actor-1") =>
        new(
            "play",
            actorId,
            "player",
            new ActorRef(actorId, 1, "play", RoutingId.From("node-1")),
            OwnerNodeRid: RoutingId.From("node-1"),
            OwnerNodeGeneration: 0,
            SpotId: string.Empty,
            SpotGeneration: 0,
            SpotKind: ZLinkSpotKind.Entry,
            MembershipEpoch: 0,
            OwnerId: ownerId,
            LeaseGeneration: 1,
            UpdatedAt: default,
            AuthorityOwnerGeneration: 1
        );

    internal static ZLinkResolvedSpotLocation Spot(string ownerId, string spotId) =>
        new(
            "play",
            spotId,
            SpotGeneration: 0,
            OwnerNodeRid: RoutingId.From("node-1"),
            OwnerNodeGeneration: 0,
            SpotKind: ZLinkSpotKind.User,
            SpotType: "game",
            OwnerId: ownerId,
            LeaseGeneration: 1,
            UpdatedAt: default,
            AuthorityOwnerGeneration: 1
        );

    internal static ZLinkMeshNodeDescriptor MeshNode(
        string ownerId,
        string endpoint = "tcp://127.0.0.1:5001",
        string nodeRid = "node-1",
        string meshName = "play",
        long leaseGeneration = 1
    ) =>
        new(
            meshName,
            RoutingId.From(nodeRid),
            LifecycleGeneration: 1,
            DescriptorRevision: 1,
            endpoint,
            new Dictionary<string, int>(StringComparer.Ordinal) { [meshName] = 100 },
            SecurityIdentity: string.Empty,
            OwnerId: ownerId,
            LeaseGeneration: leaseGeneration,
            UpdatedAt: default
        )
        {
            State = ZLinkFrameworkRuntimeState.Serving,
        };
}

internal static class AuthorityLocationTestFixture
{
    internal static async ValueTask<ZLinkAuthoritySnapshot?> PublishActorAsync(
        IZLinkLocationRepository store,
        ZLinkResolvedActorLocation row,
        bool replace = false,
        Func<ZLinkMeshNodeDescriptor, ZLinkMeshNodeDescriptor>? configureDescriptor = null
    )
    {
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(row.ActorId);
        var current = await store.ReadAuthorityAsync(key);
        if (current is ZLinkAuthorityReadResult.Found found)
        {
            if (!replace)
                return null;
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await store.CompareExchangeAuthorityAsync(
                    key,
                    found.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );
        }

        var owner = await RequireOwnerAsync(store, row.OwnerId);
        var nodeGeneration = row.OwnerNodeGeneration == 0 ? 1UL : row.OwnerNodeGeneration;
        await PublishDescriptorAsync(
            store,
            row.MeshName,
            row.OwnerNodeRid,
            nodeGeneration,
            owner,
            ZLinkPlacementObjectKind.Actor,
            row.ActorType,
            configureDescriptor
        );
        var payload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                row.ActorType,
                row.ActorId,
                string.IsNullOrEmpty(row.SpotId) ? "entry:test" : row.SpotId,
                row.SpotGeneration == 0 ? 1UL : row.SpotGeneration,
                row.SpotKind,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                row.MeshName,
                row.OwnerNodeRid,
                nodeGeneration
            )
        );
        return await ReserveAndCommitAsync(
            store,
            key,
            ZLinkPlacementObjectKind.Actor,
            row.ActorType,
            new ZLinkMeshNodeDescriptorKey(row.MeshName, row.OwnerNodeRid),
            nodeGeneration,
            owner,
            payload,
            new ZLinkCapacityVector(1, 0, null)
        );
    }

    internal static async ValueTask<ZLinkAuthoritySnapshot?> PublishSpotAsync(
        IZLinkLocationRepository store,
        ZLinkResolvedSpotLocation row,
        bool replace = false
    )
    {
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(row.SpotId);
        var current = await store.ReadAuthorityAsync(key);
        if (current is ZLinkAuthorityReadResult.Found found)
        {
            if (!replace)
                return null;
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await store.CompareExchangeAuthorityAsync(
                    key,
                    found.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );
        }

        var owner = await RequireOwnerAsync(store, row.OwnerId);
        var nodeGeneration = row.OwnerNodeGeneration == 0 ? 1UL : row.OwnerNodeGeneration;
        var stableType = row.SpotType ?? "test-spot";
        await PublishDescriptorAsync(
            store,
            row.MeshName,
            row.OwnerNodeRid,
            nodeGeneration,
            owner,
            ZLinkPlacementObjectKind.UserSpot,
            stableType
        );
        var payload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                stableType,
                row.SpotId,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                row.MeshName,
                row.OwnerNodeRid,
                nodeGeneration
            )
        );
        return await ReserveAndCommitAsync(
            store,
            key,
            ZLinkPlacementObjectKind.UserSpot,
            stableType,
            new ZLinkMeshNodeDescriptorKey(row.MeshName, row.OwnerNodeRid),
            nodeGeneration,
            owner,
            payload,
            new ZLinkCapacityVector(
                0,
                1,
                new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, stableType, 1)
            )
        );
    }

    internal static ValueTask<ZLinkAuthorityReadResult> ReadActorAsync(
        IZLinkLocationRepository store,
        string actorId
    ) => store.ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId));

    internal static ValueTask<ZLinkAuthorityReadResult> ReadSpotAsync(
        IZLinkLocationRepository store,
        string spotId
    ) => store.ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId));

    private static async ValueTask<ZLinkLocationOwnerToken> RequireOwnerAsync(
        IZLinkLocationRepository store,
        string ownerId
    )
    {
        return Assert
            .IsType<ZLinkOwnerLeaseReadResult.Found>(await store.ReadOwnerLeaseAsync(ownerId))
            .Token;
    }

    private static async ValueTask PublishDescriptorAsync(
        IZLinkLocationRepository store,
        string meshName,
        RoutingId nodeRid,
        ulong nodeGeneration,
        ZLinkLocationOwnerToken owner,
        ZLinkPlacementObjectKind objectKind,
        string stableType,
        Func<ZLinkMeshNodeDescriptor, ZLinkMeshNodeDescriptor>? configureDescriptor = null
    )
    {
        var descriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            nodeRid,
            nodeGeneration,
            1,
            "tcp://127.0.0.1:5001",
            new Dictionary<string, int>(StringComparer.Ordinal) { [meshName] = 100 },
            string.Empty,
            owner.OwnerId,
            owner.LeaseGeneration,
            default
        )
        {
            State = ZLinkFrameworkRuntimeState.Serving,
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    objectKind == ZLinkPlacementObjectKind.Actor ? stableType : "player",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.UserSpot,
                    objectKind == ZLinkPlacementObjectKind.UserSpot ? stableType : "game",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 0),
                new ZLinkPopulationCapacity(0, 0, 0),
                [
                    new ZLinkSpotTypeCapacity(
                        ZLinkPlacementObjectKind.UserSpot,
                        objectKind == ZLinkPlacementObjectKind.UserSpot ? stableType : "game",
                        0,
                        0,
                        0
                    ),
                ]
            ),
            EntrySpotId = CreateEntrySpotId(meshName, nodeRid),
        };
        if (configureDescriptor is not null)
            descriptor = configureDescriptor(descriptor);
        var current = await store.ListMeshNodesAsync(meshName, default);
        var existing = current.Items.SingleOrDefault(item => item.Rid == nodeRid);
        if (
            existing is not null
            && (
                existing.OwnerId != owner.OwnerId
                || existing.LeaseGeneration != owner.LeaseGeneration
            )
        )
        {
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await store.RemoveMeshNodeAsync(
                    new ZLinkMeshNodeDescriptorKey(meshName, nodeRid),
                    new ZLinkLocationOwnerToken(existing.OwnerId, existing.LeaseGeneration)
                )
            );
            existing = null;
        }
        var intent = existing is null
            ? ZLinkLocationWriteIntent.NewClaim
            : ZLinkLocationWriteIntent.Renew;
        if (existing is not null)
            descriptor = descriptor with
            {
                DescriptorRevision = checked(existing.DescriptorRevision + 1),
            };
        var written = await store.UpdateMeshNodeAsync(descriptor, intent);
        Assert.Equal(ZLinkLocationWriteStatus.Stored, written.Status);
    }

    private static string CreateEntrySpotId(string meshName, RoutingId nodeRid)
    {
        var hex = Convert
            .ToHexString(System.Security.Cryptography.SHA256.HashData(nodeRid.ToBytes()))
            .ToLowerInvariant();
        return $"{meshName}-entry-{hex[..8]}-{hex[8..12]}"
            + $"-4{hex[13..16]}-a{hex[17..20]}-{hex[20..32]}";
    }

    private static async ValueTask<ZLinkAuthoritySnapshot> ReserveAndCommitAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        ZLinkPlacementObjectKind objectKind,
        string stableType,
        ZLinkMeshNodeDescriptorKey descriptor,
        ulong nodeGeneration,
        ZLinkLocationOwnerToken owner,
        byte[] payload,
        ZLinkCapacityVector capacity
    )
    {
        var intent = System.Text.Encoding.UTF8.GetBytes($"create:{key.Value}");
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    objectKind,
                    key,
                    stableType,
                    objectKind == ZLinkPlacementObjectKind.InstanceSpot
                        ? ReadOnlyMemory<byte>.Empty
                        : intent,
                    descriptor,
                    nodeGeneration,
                    owner,
                    payload,
                    capacity
                )
                {
                    ActivationRecovery =
                        objectKind == ZLinkPlacementObjectKind.InstanceSpot
                            ? new(
                                $"inline:{key.Value}",
                                System.Security.Cryptography.SHA256.HashData(intent),
                                intent.Length
                            )
                            : null,
                }
            )
        );
        return Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(reserved.Reservation, payload)
            )
            .Snapshot;
    }
}

/// <summary>
/// Deterministic clock for lease and cache TTL tests. Wall time and the
/// monotonic timestamp advance together.
/// </summary>
internal sealed class ManualTimeProvider : TimeProvider
{
    private DateTimeOffset _utcNow = new(2026, 7, 2, 0, 0, 0, TimeSpan.Zero);
    private long _timestamp;
    private long _timestampReadCount;

    internal long TimestampReadCount => Interlocked.Read(ref _timestampReadCount);

    public override DateTimeOffset GetUtcNow() => _utcNow;

    public override long GetTimestamp()
    {
        Interlocked.Increment(ref _timestampReadCount);
        return _timestamp;
    }

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    public void Advance(TimeSpan delta)
    {
        _utcNow += delta;
        _timestamp += delta.Ticks;
    }

    /// <summary>A wall-clock jump without monotonic progress, for asserting
    /// that lease expiry never compares application wall clocks (draft 6.6).</summary>
    public void AdvanceWallClockOnly(TimeSpan delta)
    {
        _utcNow += delta;
    }

    public void AdvanceMonotonicOnly(TimeSpan delta)
    {
        _timestamp += delta.Ticks;
    }
}
