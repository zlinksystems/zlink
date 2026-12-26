using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    public enum LocalCreateClosedState
    {
        Relocation,
        RelocationRollback,
        Relocated,
        Shutdown,
    }

    [Theory]
    [InlineData(LocalCreateClosedState.Relocation, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(LocalCreateClosedState.RelocationRollback, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(LocalCreateClosedState.Relocated, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(LocalCreateClosedState.Shutdown, ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task LocalActorAndUserSpotCreateRefuseBeforeStoreReadWhenAdmissionClosed(
        LocalCreateClosedState closedState,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        CountingLocationStore? counting = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            locationStoreWrapper: inner => counting = new CountingLocationStore(inner)
        );
        try
        {
            Assert.NotNull(counting);
            var actors = new ZLinkActorManagerService(runtime);
            ApplyLocalCreateClosedState(runtime.DrainAdmission, closedState);
            counting!.Reset();

            var actorCreateEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await actors.Create("new-actor", "probe").InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, actorCreateEx.Kind);

            var actorGetOrCreateEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await actors.GetOrCreate("existing-actor", "probe").InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, actorGetOrCreateEx.Kind);

            var spotCreateEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.Create("room").InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, spotCreateEx.Kind);

            var spotGetOrCreateEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.GetOrCreate("existing-spot", "room").InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, spotGetOrCreateEx.Kind);

            var typedSpotCreateEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.CreateAsync<BlockingCreateSpot>()
            );
            Assert.Equal(expectedKind, typedSpotCreateEx.Kind);

            var typedSpotGetOrCreateEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(
                async () =>
                    await runtime.GetOrCreateAsync<BlockingCreateSpot>("existing-spot")
            );
            Assert.Equal(expectedKind, typedSpotGetOrCreateEx.Kind);

            Assert.Equal(0, counting.ReadCount);
            Assert.Equal(0, counting.ScanCount);
        }
        finally
        {
            runtime.DrainAdmission.Reset();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(LocalCreateClosedState.Relocation, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(LocalCreateClosedState.Relocated, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(LocalCreateClosedState.Shutdown, ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task LocalActorAndUserSpotGetOrCreateForExistingObjectsRefuseBeforeStoreReadWhenAdmissionClosed(
        LocalCreateClosedState closedState,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        CountingLocationStore? counting = null;
        IZLinkLocationRepository store = null!;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            locationStoreWrapper: inner => counting = new CountingLocationStore(inner),
            locationStoreCapture: repository => store = repository
        );
        try
        {
            Assert.NotNull(counting);
            const string existingActorId = "existing-local-actor";
            const string existingSpotId = "existing-local-spot";
            var spotType = typeof(BlockingCreateSpot);
            var spotStableType = spotType.FullName!;
            var descriptor = Assert.Single(
                (await store.ListMeshNodesAsync("entry", default)).Items
            );
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            var updated = await store.UpdateMeshNodeAsync(
                descriptor with
                {
                    DescriptorRevision = descriptor.DescriptorRevision + 1,
                    ObjectCapabilities = descriptor
                        .ObjectCapabilities.Where(c =>
                            c.ObjectKind != ZLinkPlacementObjectKind.UserSpot
                        )
                        .Append(
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.UserSpot,
                                spotStableType,
                                ZLinkObjectMaintenancePolicyKind.Disabled,
                                false,
                                1
                            )
                        )
                        .ToArray(),
                },
                ZLinkLocationWriteIntent.Renew
            );
            Assert.Equal(ZLinkLocationWriteStatus.Stored, updated.Status);

            var actorReserve = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await store.ReserveAsync(
                        new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.Actor,
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(existingActorId),
                            "probe",
                            ZLinkApplicationPayloadEnvelopeCodec.Encode(
                                ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                                ZLinkEnvelopeCodec.DefaultContentType,
                                "{}"u8
                            ),
                            new("entry", node.RoutingId),
                            descriptor.LifecycleGeneration,
                            owner,
                            ZLinkActorAuthorityPayloadCodec.Encode(
                                new(
                                    ZLinkActorAuthorityState.Creating,
                                    "probe",
                                    existingActorId,
                                    descriptor.EntrySpotId!,
                                    descriptor.LifecycleGeneration,
                                    ZLinkSpotKind.Entry,
                                    owner.OwnerId,
                                    checked((ulong)owner.LeaseGeneration),
                                    "entry",
                                    node.RoutingId,
                                    descriptor.LifecycleGeneration
                                )
                            ),
                            new(1, 0, null)
                        )
                    )
                )
                .Reservation;
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(
                    actorReserve,
                    ZLinkActorAuthorityPayloadCodec.Encode(
                        new(
                            ZLinkActorAuthorityState.Ready,
                            "probe",
                            existingActorId,
                            descriptor.EntrySpotId!,
                            descriptor.LifecycleGeneration,
                            ZLinkSpotKind.Entry,
                            owner.OwnerId,
                            checked((ulong)owner.LeaseGeneration),
                            "entry",
                            node.RoutingId,
                            descriptor.LifecycleGeneration
                        )
                    ),
                    DateTimeOffset.UtcNow.AddSeconds(5)
                )
            );

            var spotReserve = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await store.ReserveAsync(
                        new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.UserSpot,
                            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(existingSpotId),
                            spotStableType,
                            ZLinkApplicationPayloadEnvelopeCodec.Encode(
                                ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                                ZLinkEnvelopeCodec.DefaultContentType,
                                "{}"u8
                            ),
                            new("entry", node.RoutingId),
                            descriptor.LifecycleGeneration,
                            owner,
                            ZLinkUserSpotAuthorityPayloadCodec.Encode(
                                new(
                                    ZLinkUserSpotAuthorityState.Creating,
                                    spotStableType,
                                    existingSpotId,
                                    owner.OwnerId,
                                    checked((ulong)owner.LeaseGeneration),
                                    "entry",
                                    node.RoutingId,
                                    descriptor.LifecycleGeneration
                                )
                            ),
                            new(0, 1, new(ZLinkPlacementObjectKind.UserSpot, spotStableType, 1))
                        )
                    )
                )
                .Reservation;
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(
                    spotReserve,
                    ZLinkUserSpotAuthorityPayloadCodec.Encode(
                        new(
                            ZLinkUserSpotAuthorityState.Ready,
                            spotStableType,
                            existingSpotId,
                            owner.OwnerId,
                            checked((ulong)owner.LeaseGeneration),
                            "entry",
                            node.RoutingId,
                            descriptor.LifecycleGeneration
                        )
                    ),
                    DateTimeOffset.UtcNow.AddSeconds(5)
                )
            );

            var actors = new ZLinkActorManagerService(runtime);
            ApplyLocalCreateClosedState(runtime.DrainAdmission, closedState);
            counting!.Reset();

            var actorEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await actors.GetOrCreate(existingActorId, "probe").InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, actorEx.Kind);

            var spotEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.GetOrCreate(existingSpotId, spotStableType).InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, spotEx.Kind);

            var typedSpotEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.GetOrCreateAsync<BlockingCreateSpot>(existingSpotId)
            );
            Assert.Equal(expectedKind, typedSpotEx.Kind);

            Assert.Equal(0, counting.ReadCount);
            Assert.Equal(0, counting.ScanCount);
        }
        finally
        {
            runtime.DrainAdmission.Reset();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(LocalCreateClosedState.Relocation, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(LocalCreateClosedState.Shutdown, ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task LocalCreateRefusalTakesPrecedenceOverPausedExecutionRight(
        LocalCreateClosedState closedState,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        var time = new ManualTimeProvider();
        ZLinkLocationRuntime? locations = null;
        CountingLocationStore? counting = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(BlockingCreateSpot),
            locationTimeProvider: time,
            locationRuntimeCapture: captured => locations = captured,
            locationStoreWrapper: inner => counting = new CountingLocationStore(inner)
        );
        try
        {
            Assert.NotNull(counting);
            time.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));
            Assert.False(Assert.IsType<ZLinkLocationRuntime>(locations).IsOwnerAdmissionOpen);

            var actors = new ZLinkActorManagerService(runtime);
            ApplyLocalCreateClosedState(runtime.DrainAdmission, closedState);
            counting!.Reset();

            var actorEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await actors.Create("paused-actor", "probe").InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, actorEx.Kind);

            var spotEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.Create("room").InMesh("entry").Async()
            );
            Assert.Equal(expectedKind, spotEx.Kind);

            var typedSpotEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.CreateAsync<BlockingCreateSpot>()
            );
            Assert.Equal(expectedKind, typedSpotEx.Kind);

            Assert.Equal(0, counting.ReadCount);
            Assert.Equal(0, counting.ScanCount);
        }
        finally
        {
            runtime.DrainAdmission.Reset();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalCreateRefusalChecksValidationBeforeAdmissionGate()
    {
        CountingLocationStore? counting = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            locationStoreWrapper: inner => counting = new CountingLocationStore(inner)
        );
        try
        {
            Assert.NotNull(counting);
            var actors = new ZLinkActorManagerService(runtime);
            ApplyLocalCreateClosedState(runtime.DrainAdmission, LocalCreateClosedState.Relocation);
            counting!.Reset();

            var emptySpotTypeEx = Assert.Throws<ZLinkFrameworkException>(() => runtime.Create(""));
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, emptySpotTypeEx.Kind);

            Assert.Throws<ArgumentException>(() => runtime.GetOrCreate("", "room"));

            await Assert.ThrowsAsync<ArgumentException>(async () =>
                await runtime.GetOrCreateAsync<BlockingCreateSpot>("")
            );

            var closedActorEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await actors.Create("priority-actor", "probe").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, closedActorEx.Kind);

            var closedSpotEx = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.Create("room").InMesh("entry").Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, closedSpotEx.Kind);

            Assert.Equal(0, counting.ReadCount);
            Assert.Equal(0, counting.ScanCount);
        }
        finally
        {
            runtime.DrainAdmission.Reset();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(LocalCreateClosedState.Relocation)]
    [InlineData(LocalCreateClosedState.RelocationRollback)]
    [InlineData(LocalCreateClosedState.Relocated)]
    [InlineData(LocalCreateClosedState.Shutdown)]
    public void DrainAdmissionGateMapsClosedStatesWithoutReturningRejected(
        LocalCreateClosedState closedState
    )
    {
        var gate = new ZLinkDrainAdmissionGate();
        ApplyLocalCreateClosedState(gate, closedState);
        var expected =
            closedState == LocalCreateClosedState.Shutdown
                ? ZLinkFrameworkErrorKind.ShuttingDown
                : ZLinkFrameworkErrorKind.Unavailable;

        var actorEx = Assert.Throws<ZLinkFrameworkException>(() => gate.RequireActorAdmission());
        Assert.Equal(expected, actorEx.Kind);

        var spotEx = Assert.Throws<ZLinkFrameworkException>(() => gate.RequireSpotAdmission());
        Assert.Equal(expected, spotEx.Kind);

        Assert.NotEqual(ZLinkFrameworkErrorKind.Rejected, actorEx.Kind);
        Assert.NotEqual(ZLinkFrameworkErrorKind.Rejected, spotEx.Kind);
    }

    private static void ApplyLocalCreateClosedState(
        ZLinkDrainAdmissionGate gate,
        LocalCreateClosedState state
    )
    {
        switch (state)
        {
            case LocalCreateClosedState.Relocation:
                Assert.True(gate.BeginDrain(ZLinkDrainOwner.Relocation));
                break;
            case LocalCreateClosedState.RelocationRollback:
                Assert.True(gate.BeginDrain(ZLinkDrainOwner.Relocation));
                Assert.True(
                    gate.TryAcquireRelocationRollbackLease(static () => true, out var lease)
                );
                Assert.NotNull(lease);
                break;
            case LocalCreateClosedState.Relocated:
                gate.ClaimRelocated();
                break;
            case LocalCreateClosedState.Shutdown:
                gate.ClaimShutdown();
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(state), state, null);
        }
    }

    private sealed class CountingLocationStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _reads;
        private int _scans;

        public int ReadCount => Volatile.Read(ref _reads);
        public int ScanCount => Volatile.Read(ref _scans);

        public void Reset()
        {
            Volatile.Write(ref _reads, 0);
            Volatile.Write(ref _scans, 0);
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _reads);
            return inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _scans);
            return inner.ScanAsync(request, cancellationToken);
        }
    }
}
