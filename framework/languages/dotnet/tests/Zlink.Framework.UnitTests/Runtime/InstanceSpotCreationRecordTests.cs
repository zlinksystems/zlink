using System.Buffers.Binary;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §3.4: what the Store keeps while an Instance Spot is being created. Every
/// language reads and writes the same records, and none of them holds the first message.
/// </summary>
public sealed class InstanceSpotCreationRecordTests
{
    // The Java framework wrote these records for this Spot, node and owner.
    private const string JavaRecord =
        """{"recordVersion":1,"payload":"WkxBVQEAAAAAAE0BAgAVAwASAQAPBHJvb20JamF2YS1zcG90CmphdmEtb3duZXIAAAAAAAAAAQRnYW1lCWphdmEtbm9kZQAAAAAAAAABAAAAAAAAAAAAADGmy7I=","objectGeneration":"1","authorityOwnerGeneration":"1","ownerId":"java-owner","ownerLeaseGeneration":"1","allocation":{"state":"reserved","objectKind":"instanceSpot","stableType":"room","descriptor":{"meshName":"game","routingIdHex":"6a6176612d6e6f6465"},"descriptorLifecycleGeneration":"1","capacity":{"actors":0,"spots":1,"spotType":{"objectKind":"instanceSpot","stableType":"room","count":1}}},"pendingCreation":{"reservationId":"3d387c15-1340-445e-8782-28f8d56d341b"}}""";
    private const string JavaReservationId = "3d387c15-1340-445e-8782-28f8d56d341b";
    private const string JavaReadyRecord =
        """{"recordVersion":1,"payload":"WkxBVQEAAAAAAE0AAgAVAwASAgAPBHJvb20JamF2YS1zcG90CmphdmEtb3duZXIAAAAAAAAAAQRnYW1lCWphdmEtbm9kZQAAAAAAAAABAAAAAAAAAAAAAJhf1nw=","objectGeneration":"1","authorityOwnerGeneration":"1","ownerId":"java-owner","ownerLeaseGeneration":"1","allocation":{"state":"active","objectKind":"instanceSpot","stableType":"room","descriptor":{"meshName":"game","routingIdHex":"6a6176612d6e6f6465"},"descriptorLifecycleGeneration":"1","capacity":{"actors":0,"spots":1,"spotType":{"objectKind":"instanceSpot","stableType":"room","count":1}}},"pendingCreation":null}""";

    [Fact]
    public async Task A_request_that_ends_before_its_reservation_is_written_leaves_nothing_to_settle()
    {
        using var ended = new CancellationTokenSource();
        var records = new ZLinkInMemoryProviderLocationStore();
        var store = new ReadyCommitStore(records)
        {
            // Reserve reads this counter last.
            OnRead = key =>
            {
                if (key.Value.Contains("authority-owner-counter\0", StringComparison.Ordinal))
                    ended.Cancel();
            },
        };
        var submitted = false;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ReserveAsync(
                new ZLinkProviderLocationRepository(store),
                "spot",
                "node",
                1,
                "owner",
                onReserving: _ => submitted = true,
                cancellationToken: ended.Token
            )
        );

        Assert.False(submitted);
    }

    [Fact]
    public async Task An_unconfirmed_reservation_is_watched_only_during_its_owner_generation()
    {
        var store = new ReadyCommitStore(new ZLinkInMemoryProviderLocationStore());
        var repository = new ZLinkProviderLocationRepository(store);
        var reservation = await ReserveAsync(repository, "spot", "node", 1, "owner");
        var owner = reservation.TargetOwner;
        var reservations = new ZLinkInstanceSpotReservations(repository, () => owner);
        var reads = 0;
        store.BeforeAuthorityRead = () =>
        {
            reads++;
            return Task.FromException(new TimeoutException());
        };
        await reservations.ReleaseAsync(reservation);
        Assert.True(reservations.HasUnsettled);
        await reservations.SettleAsync();
        Assert.Equal(2, reads);
        Assert.True(reservations.HasUnsettled);

        owner = new ZLinkLocationOwnerToken(owner.OwnerId, owner.LeaseGeneration + 1);
        await reservations.SettleAsync();
        Assert.False(reservations.HasUnsettled);
        Assert.Equal(2, reads);
        store.BeforeAuthorityRead = null;
        Assert.Equal(
            reservation.ReservationVersion,
            (await ReadAsync(repository, reservation.Key)).ReservedCreation!.ReservationId
        );
    }

    /// <summary>
    /// Location runtime §7.1: the owner lease renewal asks again for the reservations that are not
    /// settled. A renewal during a slow answer adds no second reader.
    /// </summary>
    [Fact]
    public async Task A_renewal_during_a_settlement_starts_no_other()
    {
        var store = new ReadyCommitStore(new ZLinkInMemoryProviderLocationStore());
        var repository = new ZLinkProviderLocationRepository(store);
        var reservation = await ReserveAsync(repository, "spot", "node", 1, "owner");
        var reservations = new ZLinkInstanceSpotReservations(
            repository,
            () => reservation.TargetOwner
        );
        using var reads = new SemaphoreSlim(0);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.BeforeAuthorityRead = () =>
        {
            reads.Release();
            return answer.Task;
        };
        var release = reservations.ReleaseAsync(reservation).AsTask();
        Assert.True(await reads.WaitAsync(TestTimeouts.Hang));
        var settlement = reservations.SettleAsync().AsTask();
        Assert.True(await reads.WaitAsync(TestTimeouts.Hang));

        await reservations.SettleAsync().AsTask().WaitAsync(TestTimeouts.Hang);

        Assert.Equal(0, reads.CurrentCount);
        answer.SetResult();
        await Task.WhenAll(release, settlement).WaitAsync(TestTimeouts.Hang);
        Assert.False(reservations.HasUnsettled);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(reservation.Key)
        );
    }

    [Fact]
    public async Task The_record_of_the_java_framework_is_read_as_this_reservation()
    {
        var snapshot = await ReadJavaAsync(JavaRecord);

        Assert.Equal(new ZLinkReservedObjectCreation(JavaReservationId), snapshot.ReservedCreation);
        Assert.Equal(ZLinkPlacementAllocationState.Reserved, snapshot.Allocation.State);
        AssertJavaAuthority(ZLinkInstanceSpotAuthorityState.Creating, snapshot);
    }

    [Fact]
    public async Task The_ready_record_of_the_java_framework_is_read_while_its_first_handler_runs()
    {
        var snapshot = await ReadJavaAsync(JavaReadyRecord);

        Assert.Null(snapshot.ReservedCreation);
        Assert.Equal(ZLinkPlacementAllocationState.Active, snapshot.Allocation.State);
        AssertJavaAuthority(ZLinkInstanceSpotAuthorityState.Ready, snapshot);
    }

    /// <summary>
    /// The Store holds the reservation ID and nothing else of the creation, and after Ready, while
    /// the first handler runs, not even that.
    /// </summary>
    [Fact]
    public async Task The_same_creation_writes_the_records_of_the_java_framework()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var reservation = await ReserveAsync(
            repository,
            "java-spot",
            "java-node",
            1,
            "java-owner",
            JavaReservationId
        );
        Assert.Equal(JavaRecord, await WrittenAsync());

        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reservation,
                ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                    JavaAuthority(ZLinkInstanceSpotAuthorityState.Ready)
                )
            )
        );
        Assert.Equal(JavaReadyRecord, await WrittenAsync());

        async Task<string> WrittenAsync() =>
            Encoding.UTF8.GetString(
                Assert
                    .IsType<ZLinkStoreReadResult.Found>(
                        await provider.ReadAsync(
                            ZLinkProviderLocationRepository.AuthorityMetaKey(reservation.Key)
                        )
                    )
                    .Value.Bytes.Span
            );
    }

    [Theory]
    [InlineData("requestContentReference")]
    [InlineData("requestSha256")]
    [InlineData("requestEncodedSize")]
    [InlineData("other")]
    [InlineData("whole request description")]
    [InlineData("no reservation ID")]
    [InlineData("empty reservation ID")]
    [InlineData("numeric reservation ID")]
    public async Task A_reservation_with_anything_but_its_id_is_lost_data(string scenario)
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var reservation = await ReserveAsync(repository, "spot", "node", 1, "owner");
        var raw = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(
                ZLinkProviderLocationRepository.AuthorityMetaKey(reservation.Key)
            )
        );
        var record = JsonNode.Parse(raw.Value.Bytes.Span)!.AsObject();
        var creation = record["pendingCreation"]!.AsObject();
        switch (scenario)
        {
            case "whole request description":
                creation["requestContentReference"] = "record-v1";
                creation["requestSha256"] = new string('0', 64);
                creation["requestEncodedSize"] = 0;
                break;
            case "no reservation ID":
                creation.Remove("reservationId");
                break;
            case "empty reservation ID":
                creation["reservationId"] = "";
                break;
            case "numeric reservation ID":
                creation["reservationId"] = 1;
                break;
            default:
                creation[scenario] = "value";
                break;
        }
        await PutAsync(provider, reservation.Key, JsonSerializer.SerializeToUtf8Bytes(record));

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReadAuthorityAsync(reservation.Key)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
    }

    [Theory]
    [InlineData(5)]
    [InlineData(1)]
    public void A_payload_with_an_activation_recovery_section_is_invalid(int offsetFromChecksum)
    {
        foreach (var state in Enum.GetValues<ZLinkInstanceSpotAuthorityState>())
        {
            var encoded = ZLinkInstanceSpotAuthorityPayloadCodec.Encode(JavaAuthority(state));
            Assert.True(ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(encoded, out _));
            encoded[^(4 + offsetFromChecksum)] = 1;
            BinaryPrimitives.WriteUInt32BigEndian(
                encoded.AsSpan(encoded.Length - 4),
                ZLinkCrc32C.Compute(encoded.AsSpan(0, encoded.Length - 4))
            );

            Assert.False(ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(encoded, out _));
        }
    }

    [Fact]
    public void A_payload_that_points_at_a_stored_first_message_is_invalid()
    {
        using var fixture = JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath("golden/durable-authority-v1.json")
            )
        );
        var encoded = Convert.FromHexString(
            fixture.RootElement.GetProperty("encodedHex").GetString()!
        );

        Assert.False(ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(encoded, out _));
    }

    [Fact]
    public async Task A_reservation_rebuilt_from_its_authority_commits_ready()
    {
        var store = new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore());
        var reservation = await ReserveAsync(store, "spot", "node", 1, "owner");
        var found = await ReadAsync(store, reservation.Key);
        var rebuilt = new ZLinkObjectReservation(
            reservation.Key,
            found.StoreVersion,
            found.ObjectGeneration,
            found.AuthorityOwnerGeneration,
            found.ReservedCreation!.ReservationId,
            found.Allocation.Descriptor,
            found.Allocation.DescriptorLifecycleGeneration,
            new ZLinkLocationOwnerToken(found.OwnerId, found.OwnerLeaseGeneration)
        );

        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(rebuilt, found.Payload)
        );

        Assert.Equal(ZLinkPlacementAllocationState.Active, committed.Snapshot.Allocation.State);
        Assert.Equal(reservation.ObjectGeneration, committed.Snapshot.ObjectGeneration);
        Assert.Null(committed.Snapshot.ReservedCreation);
    }

    /// <summary>
    /// Location runtime §6.1: a starting node releases the creations of ended runs, its own and
    /// those of other nodes, and leaves the ones that a live owner still makes.
    /// </summary>
    [Fact]
    public async Task A_starting_node_releases_the_creations_of_ended_runs_only()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore(time),
            time
        );
        var other = await ReserveAsync(store, "other", "ended-node", 1, "ended-owner");
        time.Advance(TimeSpan.FromHours(1));
        var own = await ReserveAsync(store, "own", "starting-node", 1, "starting-owner");
        var live = await ReserveAsync(store, "live", "live-node", 1, "live-owner");
        // The next run of the same node.
        var node = Assert.Single(
            await store.ListAllMeshNodesAsync("game", CancellationToken.None),
            row => row.Rid == own.TargetDescriptor.Rid
        );
        await store.RemoveMeshNodeAsync(own.TargetDescriptor, own.TargetOwner);
        await store.UpdateMeshNodeAsync(
            node with
            {
                LifecycleGeneration = 2,
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        var target = new ZLinkInstanceSpotActivationTarget(
            store,
            null!,
            StartingNode.Create(own.TargetDescriptor.Rid, 2),
            null!,
            () => own.TargetOwner
        );

        await target.ReleaseEndedCreationsAsync(CancellationToken.None);
        // §6.1: the release wait of an ended lease starts when its end is first seen.
        time.Advance(TimeSpan.FromMinutes(1));
        await target.ReleaseEndedCreationsAsync(CancellationToken.None);

        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(own.Key));
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(other.Key));
        Assert.Equal(
            live.ReservationVersion,
            (await ReadAsync(store, live.Key)).ReservedCreation!.ReservationId
        );
        Assert.Equal(
            0,
            Assert
                .Single(
                    await store.ListAllMeshNodesAsync("game", CancellationToken.None),
                    row => row.Rid == own.TargetDescriptor.Rid
                )
                .Capacity.Spots.Reserved
        );
    }

    [Fact]
    public void ExactSpotIdFluentSurfaceExposesInstanceIntentAndMeshSelection()
    {
        Assert.Equal(
            typeof(IZLinkSpotSendCall),
            typeof(IZLinkSpotClient)
                .GetMethods()
                .Single(method =>
                    method.Name == nameof(IZLinkSpotClient.SendToSpot)
                    && method.GetParameters()[0].ParameterType == typeof(string)
                )
                .ReturnType
        );
        Assert.NotNull(
            typeof(IZLinkSpotSendCall).GetMethod(
                nameof(IZLinkSpotSendCall.InstanceSpot),
                Type.EmptyTypes
            )
        );
        Assert.NotNull(
            typeof(IZLinkSpotRequestCall).GetMethod(
                nameof(IZLinkSpotRequestCall.InMesh),
                [typeof(string)]
            )
        );
    }

    private static async Task<ZLinkAuthoritySnapshot> ReadJavaAsync(string record)
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("java-spot");
        await PutAsync(provider, key, Encoding.UTF8.GetBytes(record));
        return await ReadAsync(new ZLinkProviderLocationRepository(provider), key);
    }

    private static void AssertJavaAuthority(
        ZLinkInstanceSpotAuthorityState state,
        ZLinkAuthoritySnapshot snapshot
    )
    {
        Assert.Equal(ZLinkPlacementObjectKind.InstanceSpot, snapshot.Allocation.ObjectKind);
        Assert.Equal("java-owner", snapshot.OwnerId);
        Assert.True(
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var authority
            )
        );
        Assert.Equal(JavaAuthority(state), authority);
    }

    private static ZLinkInstanceSpotAuthorityPayload JavaAuthority(
        ZLinkInstanceSpotAuthorityState state
    ) => new(state, "java-spot", "room", "game", RoutingId.From("java-node"), 1, "java-owner", 1);

    private static async Task<ZLinkAuthoritySnapshot> ReadAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key
    ) =>
        Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key)).Snapshot;

    private static async Task PutAsync(
        ZLinkInMemoryProviderLocationStore provider,
        ZLinkAuthorityKey key,
        byte[] record
    ) =>
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            ZLinkProviderLocationRepository.AuthorityMetaKey(key),
                            record,
                            null
                        ),
                    ]
                )
            )
        );

    private static async Task<ZLinkObjectReservation> ReserveAsync(
        IZLinkLocationRepository store,
        string spotId,
        string nodeId,
        ulong nodeGeneration,
        string ownerId,
        string? reservationId = null,
        Action<ulong>? onReserving = null,
        CancellationToken cancellationToken = default
    )
    {
        var owner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync(ownerId, TimeSpan.FromMinutes(30))
            )
            .Token;
        var node = RoutingId.From(nodeId);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await store.UpdateMeshNodeAsync(
                    new ZLinkMeshNodeDescriptor(
                        "game",
                        node,
                        nodeGeneration,
                        1,
                        $"inproc://{nodeId}",
                        new Dictionary<string, int> { ["game"] = 100 },
                        string.Empty,
                        owner.OwnerId,
                        owner.LeaseGeneration,
                        DateTimeOffset.UnixEpoch
                    )
                    {
                        ObjectRole = ZLinkMeshNodeObjectRole.Server,
                        EntrySpotId = $"entry-{nodeId}",
                        State = ZLinkFrameworkRuntimeState.Serving,
                        ObjectCapabilities =
                        [
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.InstanceSpot,
                                "room",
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
                                    ZLinkPlacementObjectKind.InstanceSpot,
                                    "room",
                                    0,
                                    0,
                                    0
                                ),
                            ]
                        ),
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        return Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await store.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.InstanceSpot,
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
                        "room",
                        ReadOnlyMemory<byte>.Empty,
                        new ZLinkMeshNodeDescriptorKey("game", node),
                        nodeGeneration,
                        owner,
                        ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                            new ZLinkInstanceSpotAuthorityPayload(
                                ZLinkInstanceSpotAuthorityState.Creating,
                                spotId,
                                "room",
                                "game",
                                node,
                                nodeGeneration,
                                owner.OwnerId,
                                checked((ulong)owner.LeaseGeneration)
                            )
                        ),
                        new ZLinkCapacityVector(
                            0,
                            1,
                            new ZLinkSpotTypeCapacityDelta(
                                ZLinkPlacementObjectKind.InstanceSpot,
                                "room",
                                1
                            )
                        )
                    )
                    {
                        ReservationId = reservationId,
                        OnReserving = onReserving,
                    },
                    cancellationToken
                )
            )
            .Reservation;
    }

    private class StartingNode : DispatchProxy
    {
        private RoutingId _routingId;
        private ulong _generation;

        internal static IZLinkBackendSpotNode Create(RoutingId routingId, ulong generation)
        {
            var proxy = Create<IZLinkBackendSpotNode, StartingNode>();
            var state = (StartingNode)(object)proxy;
            state._routingId = routingId;
            state._generation = generation;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name switch
            {
                "get_RoutingId" => _routingId,
                nameof(IZLinkBackendSpotNode.MeshStatus) => new MeshNodeStatus(
                    MeshNodeState.Ready,
                    _routingId,
                    "game",
                    string.Empty,
                    _generation,
                    1,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0
                ),
                _ => throw new NotSupportedException(targetMethod?.Name),
            };
    }
}
