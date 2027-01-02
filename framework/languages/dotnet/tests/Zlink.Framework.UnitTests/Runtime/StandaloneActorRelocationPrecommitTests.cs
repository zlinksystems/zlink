using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using LegacyPhase = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec.RelocationPhase;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class StandaloneActorRelocationPrecommitTests
{
    private static readonly TimeSpan ReadBarrierTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Target_disposal_follows_location_runtime_section_ten()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new LostStoredResponseAuthorityStore(inner);
        var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store);
        var prepared = await coordinator.PrepareTargetAsync(
            source.Captured,
            source.Envelope,
            source.Prepare,
            CancellationToken.None
        );
        using var stop = new CancellationTokenSource();
        stop.Cancel();
        var submitted = store.CompareExchangeCount;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await coordinator.AbortTargetAsync(
                prepared,
                source.Envelope,
                source.Prepare,
                static () => true,
                TimeSpan.Zero,
                stop.Token
            )
        );
        Assert.Equal(submitted, store.CompareExchangeCount);
        store.ReturnAuxiliaryConflictNext();
        store.LoseNextResponse();
        await coordinator.AbortTargetAsync(
            prepared,
            source.Envelope,
            source.Prepare,
            static () => true,
            TimeSpan.Zero,
            CancellationToken.None
        );
        var current = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await inner.ReadAuthorityAsync(source.Key))
            .Snapshot;
        Assert.Equal(Pb.RelocationPhase.Aborted, current.Relocation!.Phase);
        Assert.Equal(prepared.Relocation!.Target, current.Relocation.Target);
        Assert.Equal(prepared.OwnerId, current.OwnerId);

        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                current.Payload.Span,
                out var authority
            )
        );
        Assert.False(
            ZLinkStandaloneActorRelocationPrecommitCoordinator.CanBeginPreparing(
                prepared,
                authority
            )
        );
        Assert.False(
            ZLinkStandaloneActorRelocationPrecommitCoordinator.CanBeginPreparing(
                current with
                {
                    OwnerId = "another-owner",
                },
                authority
            )
        );
        Assert.False(
            ZLinkStandaloneActorRelocationPrecommitCoordinator.CanBeginPreparing(
                current with
                {
                    OwnerLeaseGeneration = current.OwnerLeaseGeneration + 1,
                },
                authority
            )
        );
        var nextId = Guid.NewGuid();
        var next = await coordinator.BeginPreparingAsync(
            current,
            authority,
            nextId,
            applicationVersion: 1,
            CancellationToken.None
        );
        Assert.Equal(nextId, next.Relocation!.RelocationId);
        Assert.Equal(Pb.RelocationPhase.Preparing, next.Relocation.Phase);
        await CheckPreviousAttemptAsync(next);
        var (captured, envelope, prepare) = await CapturePreparingSourceAsync(
            coordinator,
            current,
            next,
            authority,
            source.Target,
            nextId
        );
        var ready = await coordinator.PrepareTargetAsync(
            captured,
            envelope,
            prepare,
            CancellationToken.None
        );
        Assert.Equal(Pb.RelocationPhase.Prepared, ready.Relocation!.Phase);
        await CheckPreviousAttemptAsync(ready);

        async Task CheckPreviousAttemptAsync(ZLinkAuthoritySnapshot expected)
        {
            Assert.Null(
                await coordinator.TryPreserveSourceAsync(
                    source.Key,
                    prepared,
                    source.RelocationId,
                    CancellationToken.None
                )
            );
            await coordinator.AbortPreparingAsync(
                source.Key,
                source.RelocationId,
                CancellationToken.None
            );
            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await coordinator.AbortSourceAsync(
                    source.Key,
                    source.RelocationId,
                    CancellationToken.None
                )
            );
            Assert.Null(
                await coordinator.AbortTargetAsync(
                    prepared,
                    source.Envelope,
                    source.Prepare,
                    static () => true,
                    TimeSpan.Zero,
                    CancellationToken.None
                )
            );
            Assert.Equal(
                expected.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await inner.ReadAuthorityAsync(source.Key)
                    )
                    .Snapshot.StoreVersion
            );
        }
    }

    [Fact]
    public async Task Precommit_commits_through_owner_lease_heartbeat()
    {
        var provider = new OwnerLeaseHeartbeatLocationStore(
            new ZLinkInMemoryLocationStore(),
            "heartbeat-source"
        );
        var store = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync("heartbeat-source", TimeSpan.FromMinutes(1))
            )
            .Token;
        var source = Descriptor(RoutingId.From("heartbeat-source"), sourceOwner);
        await store.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        var actorId = $"actor-{Guid.NewGuid():N}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    key,
                    "Game.Actor",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", source.Rid),
                    source.LifecycleGeneration,
                    sourceOwner,
                    new byte[] { 1 },
                    new ZLinkCapacityVector(1, 0, null)
                )
            )
        );
        var sourceAuthority = Authority(actorId, source, sourceOwner);
        var ready = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(
                reservation.Reservation,
                ZLinkActorAuthorityPayloadCodec.Encode(sourceAuthority)
            )
        );
        provider.ArmHeartbeatBeforeAuthorityWrite();
        var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store);

        var preparing = await coordinator.BeginPreparingAsync(
            ready.Snapshot,
            sourceAuthority,
            Guid.NewGuid(),
            applicationVersion: 1,
            CancellationToken.None
        );

        Assert.Equal(1, Projection(preparing).Phase);
        Assert.Equal(sourceOwner.OwnerId, preparing.OwnerId);
        Assert.Equal(1, provider.HeartbeatWriteCount);
        Assert.Equal(1, provider.AuthorityWriteCount);
    }

    [Fact]
    public async Task Preparing_Captured_and_target_cutover_are_durable()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var sourceOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync("precommit-source", TimeSpan.FromMinutes(1))
            )
            .Token;
        var targetOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync("precommit-target", TimeSpan.FromMinutes(1))
            )
            .Token;
        var alternateTargetOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync(
                    "precommit-alternate-target",
                    TimeSpan.FromMinutes(1)
                )
            )
            .Token;
        var alternateTarget = Descriptor(
            RoutingId.From("precommit-alternate-target"),
            alternateTargetOwner
        );
        await store.UpdateMeshNodeAsync(alternateTarget, ZLinkLocationWriteIntent.NewClaim);
        var source = Descriptor(RoutingId.From("precommit-source"), sourceOwner);
        var target = Descriptor(RoutingId.From("precommit-target"), targetOwner);
        await store.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        await store.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var actorId = $"actor-{Guid.NewGuid():N}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    key,
                    "Game.Actor",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", source.Rid),
                    source.LifecycleGeneration,
                    sourceOwner,
                    new byte[] { 1 },
                    new ZLinkCapacityVector(1, 0, null)
                )
            )
        );
        var sourceAuthority = Authority(actorId, source, sourceOwner);
        var ready = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(
                reservation.Reservation,
                ZLinkActorAuthorityPayloadCodec.Encode(sourceAuthority)
            )
        );
        var relocationId = Guid.NewGuid();
        var lossyStore = new LostStoredResponseAuthorityStore(store);
        var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(lossyStore);

        lossyStore.LoseNextResponse();
        var preparing = await coordinator.BeginPreparingAsync(
            ready.Snapshot,
            sourceAuthority,
            relocationId,
            applicationVersion: 1,
            CancellationToken.None
        );
        var preparingState = Projection(preparing);
        Assert.Equal(1, preparingState.Phase);
        Assert.Equal("pending", preparingState.RelocationReference);
        Assert.Equal(
            ready.Snapshot.StoreVersion,
            preparingState.State.CoordinatorExpectedAuthorityStoreVersion
        );
        Assert.Equal(0UL, preparingState.TargetAttemptGeneration);
        Assert.Equal(sourceOwner.OwnerId, preparing.OwnerId);

        var abandoned = await coordinator.AbortPreparingAsync(
            key,
            relocationId,
            CancellationToken.None
        );
        Assert.False(ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(abandoned, out _));

        relocationId = Guid.NewGuid();
        var targetAuthority = Authority(actorId, target, targetOwner);
        lossyStore.LoseNextResponse();
        preparing = await coordinator.BeginPreparingAsync(
            abandoned,
            sourceAuthority,
            relocationId,
            applicationVersion: 1,
            CancellationToken.None
        );

        var alternateRoot = ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
            abandoned,
            sourceAuthority,
            alternateTarget,
            relocationId,
            ReadOnlyMemory<byte>.Empty,
            [],
            default
        );
        var envelope = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                preparing,
                sourceAuthority,
                target,
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [],
                default
            ),
            applicationVersion: 1
        );
        Assert.Equal(
            Convert.ToHexString(envelope.InventoryDigest.Span).ToLowerInvariant(),
            preparing.Relocation!.SourceInventorySha256
        );
        Assert.Equal(envelope.InventoryDigest.ToArray(), alternateRoot.InventoryDigest.ToArray());
        lossyStore.LoseNextResponse();
        var captured = await coordinator.CaptureAsync(preparing, envelope, CancellationToken.None);
        var capturedState = Projection(captured);
        Assert.Equal(2, capturedState.Phase);
        Assert.Equal("pending", capturedState.RelocationReference);
        Assert.Equal(0UL, capturedState.AggregateGeneration);
        Assert.Equal(0UL, capturedState.TargetAttemptGeneration);

        var prepare = ZLinkStandaloneActorRelocationRuntime.CreatePrepare(
            abandoned,
            sourceAuthority,
            target,
            envelope,
            ZLinkRelocationTransferPayload.Create(envelope, 1024),
            applicationVersion: 1,
            DateTimeOffset.UtcNow.AddMinutes(1)
        );

        Assert.Equal(
            capturedState.State.CoordinatorExpectedAuthorityStoreVersion,
            prepare.Coordinator.ExpectedAuthorityStoreVersion
        );
        Assert.NotEqual(captured.StoreVersion, prepare.Coordinator.ExpectedAuthorityStoreVersion);

        ZLinkStandaloneActorRelocationPrecommitCoordinator.VerifyCapturedInventory(
            captured,
            key,
            prepare.Coordinator.ExpectedAuthorityStoreVersion
        );

        var prepared = await coordinator.PrepareTargetAsync(
            captured,
            envelope,
            prepare,
            CancellationToken.None
        );
        var replacedPrepare = prepare with { TargetAttemptGeneration = 2 };
        var replaced = await coordinator.PrepareTargetAsync(
            prepared,
            envelope,
            replacedPrepare,
            CancellationToken.None
        );
        Assert.Null(
            await coordinator.AbortTargetAsync(
                prepared,
                envelope,
                prepare,
                static () => true,
                TimeSpan.Zero,
                CancellationToken.None
            )
        );
        Assert.Equal(
            replaced.StoreVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot.StoreVersion
        );
        Assert.Equal(3, Projection(replaced).Phase);
        Assert.Equal(2UL, Projection(replaced).TargetAttemptGeneration);
        var capturedDigest = captured.Relocation!.SourceInventorySha256;
        Assert.Equal(capturedDigest, prepared.Relocation!.SourceInventorySha256);
        Assert.Equal(capturedDigest, replaced.Relocation!.SourceInventorySha256);
        await Assert.ThrowsAsync<ZLinkRelocationTargetSettledException>(() =>
            coordinator
                .CommitTargetAsync(
                    replaced,
                    envelope,
                    prepare,
                    targetAuthority,
                    CancellationToken.None
                )
                .AsTask()
        );

        lossyStore.ReturnAuxiliaryConflictNext();
        lossyStore.LoseNextResponse();
        var committed = await coordinator.CommitTargetAsync(
            replaced,
            envelope,
            replacedPrepare,
            targetAuthority,
            CancellationToken.None
        );
        Assert.False(
            ZLinkAuthorityAggregateCodec
                .Replace(null, committed.Relocation)!
                .Value.GetProperty("relocation")
                .TryGetProperty("completion", out _)
        );
        var adopted = await coordinator.AbortTargetAsync(
            replaced,
            envelope,
            replacedPrepare,
            static () => true,
            TimeSpan.Zero,
            CancellationToken.None
        );
        Assert.Equal(committed.StoreVersion, adopted?.StoreVersion);
        var committedState = Projection(committed);
        Assert.Equal(4, committedState.Phase);
        Assert.Equal(
            replacedPrepare.TargetAttemptGeneration,
            committedState.TargetAttemptGeneration
        );
        Assert.Equal(target.Rid.ToHex(), committedState.State.TargetNodeRid);
        Assert.Equal(targetOwner.OwnerId, committed.OwnerId);
        Assert.Equal(ready.Snapshot.ObjectGeneration, committed.ObjectGeneration);
        Assert.Equal(
            checked(ready.Snapshot.AuthorityOwnerGeneration + 1),
            committed.AuthorityOwnerGeneration
        );
    }

    [Fact]
    public async Task Prepare_coordinator_reuses_the_pre_precommit_baseline_shared_with_zljr()
    {
        //  Regression for the StoreVersion split: the durable ZLJR/saved-work
        //  recovery record and the command-40 Prepare must carry the exact
        //  same Coordinator fence — a single value sourced from the
        //  authority snapshot as it stood *before* BeginPreparingAsync's own
        //  CAS write (the cpp reference builds exactly one `coordinator`
        //  from that pre-precommit snapshot and reuses it for both wire
        //  messages: mesh_node_runtime_relocation.cpp's relocate_application_actor).
        //  BeginPreparingAsync/CaptureAsync each mint a fresh StoreVersion
        //  via their own CAS write, so asserting against the *post-Capture*
        //  snapshot here would pass accidentally unless the test also pins
        //  that it differs from the pre-precommit baseline.
        var store = new ZLinkInMemoryLocationRepository();
        var sourceOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync("provenance-source", TimeSpan.FromMinutes(1))
            )
            .Token;
        var target = Descriptor(
            RoutingId.From("provenance-target"),
            Assert
                .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                    await store.ClaimOwnerLeaseAsync("provenance-target", TimeSpan.FromMinutes(1))
                )
                .Token
        );
        var source = Descriptor(RoutingId.From("provenance-source"), sourceOwner);
        await store.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        await store.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var actorId = $"actor-{Guid.NewGuid():N}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    key,
                    "Game.Actor",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", source.Rid),
                    source.LifecycleGeneration,
                    sourceOwner,
                    new byte[] { 1 },
                    new ZLinkCapacityVector(1, 0, null)
                )
            )
        );
        var sourceAuthority = Authority(actorId, source, sourceOwner);
        //  The pre-precommit baseline (V0) — both ZLJR and Prepare's
        //  Coordinator must trace back to this exact StoreVersion.
        var v0 = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(
                    reservation.Reservation,
                    ZLinkActorAuthorityPayloadCodec.Encode(sourceAuthority)
                )
            )
            .Snapshot;
        var relocationId = Guid.NewGuid();

        //  Mirrors ZLinkActorRemoteJoiner's sessionRelocationContext, built
        //  from the same pre-precommit snapshot the production fix now
        //  passes to CreatePrepare.
        var sessionRelocationContext = ZLinkSessionRelocationContext.Create(
            relocationId,
            v0.OwnerId,
            checked((ulong)v0.OwnerLeaseGeneration),
            sourceAuthority.NodeRid,
            sourceAuthority.NodeGeneration,
            v0.StoreVersion
        );

        var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store);
        var preparing = await coordinator.BeginPreparingAsync(
            v0,
            sourceAuthority,
            relocationId,
            applicationVersion: 1,
            CancellationToken.None
        );
        var envelope = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                preparing,
                sourceAuthority,
                target,
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [],
                default
            ),
            applicationVersion: 1
        );
        var captured = await coordinator.CaptureAsync(preparing, envelope, CancellationToken.None);

        //  Each CAS write (Preparing, then Captured) mints a new
        //  StoreVersion — proves this test would catch a regression back to
        //  the post-Capture snapshot rather than passing by coincidence.
        Assert.NotEqual(v0.StoreVersion, preparing.StoreVersion);
        Assert.NotEqual(v0.StoreVersion, captured.StoreVersion);

        var prepare = ZLinkStandaloneActorRelocationRuntime.CreatePrepare(
            v0,
            sourceAuthority,
            target,
            envelope,
            ZLinkRelocationTransferPayload.Create(envelope, 1024),
            applicationVersion: 1,
            DateTimeOffset.UtcNow.AddMinutes(1)
        );

        Assert.Equal(
            sessionRelocationContext.Coordinator.ExpectedAuthorityStoreVersion,
            prepare.Coordinator.ExpectedAuthorityStoreVersion
        );
        Assert.Equal(v0.StoreVersion, prepare.Coordinator.ExpectedAuthorityStoreVersion);
        Assert.Equal(sessionRelocationContext.Coordinator.OwnerId, prepare.Coordinator.OwnerId);
        Assert.Equal(
            sessionRelocationContext.Coordinator.LeaseGeneration,
            prepare.Coordinator.LeaseGeneration
        );
        Assert.Equal(sessionRelocationContext.Coordinator.NodeRid, prepare.Coordinator.NodeRid);
        Assert.Equal(
            sessionRelocationContext.Coordinator.NodeGeneration,
            prepare.Coordinator.NodeGeneration
        );
    }

    [Fact]
    public async Task Target_cutover_accepts_a_fenced_foreign_source_authority()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var sourceOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync("foreign-source", TimeSpan.FromMinutes(1))
            )
            .Token;
        var targetOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync("foreign-target", TimeSpan.FromMinutes(1))
            )
            .Token;
        var source = Descriptor(RoutingId.From("foreign-source"), sourceOwner);
        var target = Descriptor(RoutingId.From("foreign-target"), targetOwner);
        await store.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        await store.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var actorId = $"actor-{Guid.NewGuid():N}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    key,
                    "Game.Actor",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", source.Rid),
                    source.LifecycleGeneration,
                    sourceOwner,
                    new byte[] { 1 },
                    new ZLinkCapacityVector(1, 0, null)
                )
            )
        );
        var sourceAuthority = Authority(actorId, source, sourceOwner);
        var steady = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(
                    reservation.Reservation,
                    ZLinkActorAuthorityPayloadCodec.Encode(sourceAuthority)
                )
            )
            .Snapshot;
        var relocationId = Guid.NewGuid();
        var envelope = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                steady,
                sourceAuthority,
                target,
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [],
                default
            ),
            applicationVersion: 1
        );
        var prepare = ZLinkStandaloneActorRelocationRuntime.CreatePrepare(
            steady,
            sourceAuthority,
            target,
            envelope,
            ZLinkRelocationTransferPayload.Create(envelope, 1024),
            applicationVersion: 1,
            DateTimeOffset.UtcNow.AddMinutes(1)
        );

        var committed = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            store
        ).CommitTargetAsync(
            steady,
            envelope,
            prepare,
            Authority(actorId, target, targetOwner),
            CancellationToken.None
        );

        Assert.Equal(targetOwner.OwnerId, committed.OwnerId);
        Assert.Equal(steady.AuthorityOwnerGeneration + 1, committed.AuthorityOwnerGeneration);
        Assert.Equal((byte)LegacyPhase.Committed, Projection(committed).Phase);
    }

    [Fact]
    public async Task Precommit_propagates_caller_validation_without_reconciliation_read()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var foreign = await PrepareForeignCutoverAsync(inner);
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                foreign.Steady.Payload.Span,
                out var sourceAuthority
            )
        );
        var validation = new ArgumentException("Invalid Store input.");
        var store = new LostStoredResponseAuthorityStore(inner)
        {
            CompareExchangeValidation = validation,
        };
        var observed = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store).BeginPreparingAsync(
                foreign.Steady,
                sourceAuthority,
                Guid.NewGuid(),
                applicationVersion: 1,
                CancellationToken.None
            )
        );
        Assert.Same(validation, observed);
        Assert.Equal(1, store.CompareExchangeCount);
        Assert.Equal(0, store.ReadCount);
    }

    [Fact]
    public async Task Prepare_read_back_confirms_stored_authority_after_request_cancellation()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        using var request = new CancellationTokenSource();
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new LostStoredResponseAuthorityStore(inner)
        {
            BeforeReadAsync = async token =>
            {
                readStarted.SetResult();
                await releaseRead.Task.WaitAsync(token);
                token.ThrowIfCancellationRequested();
            },
        };
        store.LoseNextResponse();

        var prepare = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store)
            .PrepareTargetAsync(source.Captured, source.Envelope, source.Prepare, request.Token)
            .AsTask();
        try
        {
            await readStarted.Task.WaitAsync(ReadBarrierTimeout);
            request.Cancel();
        }
        finally
        {
            releaseRead.TrySetResult();
        }

        var prepared = await prepare.WaitAsync(ReadBarrierTimeout);
        Assert.Equal(3, Projection(prepared).Phase);
        Assert.Equal(
            source.Prepare.TargetAttemptGeneration,
            Projection(prepared).TargetAttemptGeneration
        );
        Assert.Equal(1, store.CompareExchangeCount);
        Assert.Equal(1, store.ReadCount);
    }

    [Theory]
    [InlineData("owner")]
    [InlineData("lease")]
    [InlineData("baseline")]
    public async Task Canonical_target_rejects_changed_coordinator_fence(string changed)
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new LostStoredResponseAuthorityStore(inner);
        var coordinator = source.Prepare.Coordinator;
        var prepare = source.Prepare with
        {
            Coordinator = changed switch
            {
                "owner" => coordinator with { OwnerId = "another-source" },
                "lease" => coordinator with { LeaseGeneration = coordinator.LeaseGeneration + 1 },
                _ => coordinator with { ExpectedAuthorityStoreVersion = "another-baseline" },
            },
        };

        Assert.False(
            ZLinkStandaloneActorRelocationPrecommitCoordinator.HoldsTargetCommitFence(
                source.Captured,
                source.Envelope,
                prepare
            )
        );
        await Assert.ThrowsAsync<ZLinkRelocationTargetSettledException>(async () =>
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store).CommitTargetAsync(
                source.Captured,
                source.Envelope,
                prepare,
                source.TargetAuthority,
                CancellationToken.None
            )
        );
        var services = new ServiceCollection();
        services.AddZLinkFramework(static _ => { });
        await using var provider = services.BuildServiceProvider();
        var host = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        host.Registration.Locations._repository = store;
        await host.StartAsync(CancellationToken.None);
        var runtime = host.StandaloneActorRelocationRuntime;
        try
        {
            await Assert.ThrowsAsync<ZLinkRelocationTargetSettledException>(async () =>
                await runtime.StageTargetAsync(
                    prepare,
                    source.Envelope,
                    prepare.SourceNodeRid,
                    CancellationToken.None
                )
            );
            Assert.Empty(runtime.SnapshotPendingAttemptNames());
            Assert.Equal(0, store.CompareExchangeCount);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
        var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await inner.ReadAuthorityAsync(source.Key)
        );
        Assert.Equal(source.Captured.StoreVersion, current.Snapshot.StoreVersion);
        Assert.Equal(source.Captured.OwnerId, current.Snapshot.OwnerId);
    }

    [Fact]
    public async Task Target_cas_propagates_public_store_invalid_expected_version()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(store);
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store).CommitTargetAsync(
                source.Captured with
                {
                    StoreVersion = string.Empty,
                },
                source.Envelope,
                source.Prepare,
                source.TargetAuthority,
                CancellationToken.None
            )
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Target_cas_propagates_caller_validation_without_retry(bool read)
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var cutover = await PrepareForeignCutoverAsync(inner);
        var validation = new ArgumentException("Invalid Store input.");
        var store = new LostStoredResponseAuthorityStore(inner)
        {
            ReadValidation = read ? validation : null,
            CompareExchangeValidation = read ? null : validation,
        };
        if (read)
            store.FailNextBeforeStore();

        var observed = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store).CommitTargetAsync(
                cutover.Steady,
                cutover.Envelope,
                cutover.Prepare,
                cutover.TargetAuthority,
                CancellationToken.None
            )
        );
        Assert.Same(validation, observed);
        Assert.Equal(1, read ? store.ReadCount : store.CompareExchangeCount);
    }

    [Fact]
    public async Task Target_cas_resubmits_the_same_fence_after_an_uncertain_response()
    {
        //  Location runtime §10: a target CAS whose response is unknown is read
        //  back and, while the source fence is unchanged, resubmitted with the
        //  same expected StoreVersion and RelocationId.
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new LostStoredResponseAuthorityStore(inner);
        var cutover = await PrepareForeignCutoverAsync(inner);
        store.FailNextBeforeStore();

        var committed = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            store
        ).CommitTargetAsync(
            cutover.Steady,
            cutover.Envelope,
            cutover.Prepare,
            cutover.TargetAuthority,
            CancellationToken.None
        );

        Assert.Equal(cutover.TargetAuthority.OwnerId, committed.OwnerId);
        Assert.Equal((byte)LegacyPhase.Committed, Projection(committed).Phase);
        Assert.Equal(2, store.CompareExchangeCount);
    }

    [Fact]
    public async Task Target_cas_does_not_commit_over_a_source_preserve_fence()
    {
        //  Relocation flow §4.4 / Location runtime §10: once the source Preserve
        //  moved the authority row past the Command 40 fence, the target's late
        //  CAS must not commit even though the preserved row has the same owner.
        var store = new ZLinkInMemoryLocationRepository();
        var cutover = await PrepareForeignCutoverAsync(store);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(cutover.ActorId);
        var preserved = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await store.CompareExchangeAuthorityAsync(
                    key,
                    cutover.Steady.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        cutover.Steady.Payload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                )
            )
            .Snapshot;

        await Assert.ThrowsAsync<ZLinkRelocationTargetSettledException>(async () =>
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store).CommitTargetAsync(
                preserved,
                cutover.Envelope,
                cutover.Prepare,
                cutover.TargetAuthority,
                CancellationToken.None
            )
        );

        var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(key)
        );
        Assert.Equal(preserved.StoreVersion, current.Snapshot.StoreVersion);
        Assert.Equal(cutover.Steady.OwnerId, current.Snapshot.OwnerId);
    }

    [Fact]
    public async Task Target_cas_stops_when_its_owner_lease_ends_before_confirmation()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new LostStoredResponseAuthorityStore(inner);
        var cutover = await PrepareForeignCutoverAsync(inner);
        store.FailNextBeforeStore();
        var leaseValid = true;

        await Assert.ThrowsAsync<ZLinkRelocationTargetSettledException>(async () =>
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store).CommitTargetAsync(
                cutover.Steady,
                cutover.Envelope,
                cutover.Prepare,
                cutover.TargetAuthority,
                () =>
                {
                    var valid = leaseValid;
                    leaseValid = false;
                    return valid;
                },
                TimeSpan.Zero,
                CancellationToken.None
            )
        );

        var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await inner.ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(cutover.ActorId)
            )
        );
        Assert.Equal(cutover.Steady.StoreVersion, current.Snapshot.StoreVersion);
    }

    private sealed record ForeignCutover(
        string ActorId,
        ZLinkAuthoritySnapshot Steady,
        ZLinkRelocationEnvelope Envelope,
        ZLinkServiceWireCodec.RelocationPrepareRecord Prepare,
        ZLinkActorAuthorityPayload TargetAuthority,
        ZLinkMeshNodeDescriptor Target
    );

    [Theory]
    [InlineData(1, 1000)]
    [InlineData(7, 1000)]
    [InlineData(3, 5)]
    [InlineData(4, 1000, true)]
    public async Task SourceSettlementPollsUntilCommit(
        int failures,
        int pollingMs,
        bool switchRoute = false
    )
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new LostStoredResponseAuthorityStore(inner);
        store.FailNextReads(failures);
        var clock = new ControllableTimeProvider();
        var submissions = 0;
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ZLinkPeerRouteObservation ObserveRoute() =>
            changed.Task.IsCompleted ? new(2, 2, NoRouteChange) : new(1, 1, changed.Task);

        var settlement = ZLinkStandaloneActorRelocationRuntime
            .SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                async token =>
                {
                    submissions++;
                    if (switchRoute && submissions == 1)
                        return;
                    var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(inner);
                    await coordinator.CommitTargetAsync(
                        source.Captured,
                        source.Envelope,
                        source.Prepare,
                        source.TargetAuthority,
                        token
                    );
                },
                TimeSpan.FromMilliseconds(pollingMs),
                CancellationToken.None,
                ObserveRoute,
                CancellationToken.None,
                (
                    null!,
                    static () => throw new InvalidOperationException(),
                    static () => throw new InvalidOperationException(),
                    clock
                )
            )
            .AsTask();

        int[] delays = switchRoute ? [10, 20, 40, 10] : [10, 20, 40, 80, 160, 250, 250];
        TimeSpan DelayAt(int index) => TimeSpan.FromMilliseconds(Math.Min(delays[index], pollingMs));

        for (var i = 0; i < failures; i++)
        {
            var delay = DelayAt(i);
            Assert.True(clock.HasTimerDueIn(delay));
            Assert.Equal(i + 1, store.ReadCount);
            var scheduled = i + 1 < failures
                ? clock.WaitForNextTimerAsync(DelayAt(i + 1))
                : Task.CompletedTask;
            if (switchRoute && i == 2)
                changed.SetResult();
            else
                clock.Advance(delay);
            await scheduled.WaitAsync(ReadBarrierTimeout);
        }
        var result = await settlement.WaitAsync(ReadBarrierTimeout);
        Assert.Equal(ZLinkSourceSettlement.TargetCommitted, result.Outcome);
        Assert.Equal(switchRoute ? 2 : 1, submissions);
    }

    [Fact]
    public async Task Source_settlement_retains_through_uncertain_reads_and_preserves_at_the_restore_deadline()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new LostStoredResponseAuthorityStore(inner);
        var source = await PrepareCapturedSourceAsync(inner);
        // Relocation flow §4.4: a new selected route requires the whole batch
        // again even when submission on the previous route succeeded.
        store.FailNextReads(3);
        var submissions = 0;
        var settlement = await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
            store,
            source.Key,
            source.Steady,
            source.RelocationId,
            source.Target,
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromMilliseconds(200),
            static () => true,
            _ =>
            {
                submissions++;
                return ValueTask.CompletedTask;
            },
            TimeSpan.FromMilliseconds(5),
            CancellationToken.None,
            () =>
                new ZLinkPeerRouteObservation(
                    submissions == 0 ? 1UL : 2UL,
                    submissions == 0 ? 1UL : 2UL,
                    NoRouteChange
                )
        );

        Assert.Equal(ZLinkSourceSettlement.SourcePreserved, settlement.Outcome);
        Assert.Equal(2, submissions);
        var preserved = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await inner.ReadAuthorityAsync(source.Key)
        );
        Assert.NotEqual(source.Captured.StoreVersion, preserved.Snapshot.StoreVersion);
        Assert.Equal(source.Steady.OwnerId, preserved.Snapshot.OwnerId);
        Assert.False(
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(preserved.Snapshot, out _)
        );
        //  Location runtime §10: the Preserve fence settles the target too.
        await Assert.ThrowsAsync<ZLinkRelocationTargetSettledException>(async () =>
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(inner).CommitTargetAsync(
                preserved.Snapshot,
                source.Envelope,
                source.Prepare,
                source.TargetAuthority,
                CancellationToken.None
            )
        );
    }

    [Fact]
    public async Task Source_settlement_does_not_resubmit_without_a_route_change()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(store);
        var submissions = 0;
        var settlement = await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
            store,
            source.Key,
            source.Steady,
            source.RelocationId,
            source.Target,
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromMilliseconds(200),
            static () => true,
            _ =>
            {
                submissions++;
                return ValueTask.CompletedTask;
            },
            TimeSpan.FromMilliseconds(5),
            CancellationToken.None,
            ReadyRoute
        );
        Assert.Equal(ZLinkSourceSettlement.SourcePreserved, settlement.Outcome);
        Assert.Equal(1, submissions);
    }

    [Fact]
    public async Task Target_commit_then_authority_removal_ends_source_without_preserve()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var committed = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            inner
        ).CommitTargetAsync(
            source.Captured,
            source.Envelope,
            source.Prepare,
            source.TargetAuthority,
            CancellationToken.None
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await inner.CompareExchangeAuthorityAsync(
                source.Key,
                committed.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        var store = new LostStoredResponseAuthorityStore(inner);
        var settlement = await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
            store,
            source.Key,
            source.Steady,
            source.RelocationId,
            source.Target,
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30),
            static () => true,
            static _ => throw new InvalidOperationException("Missing must not resubmit."),
            TimeSpan.FromMilliseconds(5),
            CancellationToken.None,
            ReadyRoute
        );
        Assert.Equal(ZLinkSourceSettlement.SourceLeaseExpired, settlement.Outcome);
        Assert.Equal(0, store.CompareExchangeCount);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task Source_settlement_ends_on_source_lease_expiry_without_a_preserve_write()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new LostStoredResponseAuthorityStore(inner);
        var source = await PrepareCapturedSourceAsync(inner);

        var settlement = await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
            store,
            source.Key,
            source.Steady,
            source.RelocationId,
            source.Target,
            Stopwatch.GetElapsedTime(0),
            static () => false,
            static _ => ValueTask.CompletedTask,
            TimeSpan.FromMilliseconds(5),
            CancellationToken.None,
            ReadyRoute
        );

        Assert.Equal(ZLinkSourceSettlement.SourceLeaseExpired, settlement.Outcome);
        Assert.Equal(0, store.CompareExchangeCount);
        var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await inner.ReadAuthorityAsync(source.Key)
        );
        Assert.Equal(source.Captured.StoreVersion, current.Snapshot.StoreVersion);
    }

    private static async ValueTask<ZLinkAuthoritySnapshot> NormalizeCommittedAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthoritySnapshot committed,
        ZLinkActorAuthorityPayload authority
    )
    {
        var result = await store.CompareExchangeAuthorityAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(authority.ActorId),
            committed.StoreVersion,
            new ZLinkAuthorityMutation.Put(
                ZLinkActorAuthorityPayloadCodec.Encode(authority),
                ZLinkAuthorityGenerationTransition.Preserve,
                null,
                null
            )
            {
                ClearRelocation = true,
            }
        );
        return Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(result).Snapshot;
    }

    [Fact]
    public async Task Source_settlement_recognizes_target_commit_after_target_starts_another_relocation()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(store);
        var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store);
        var committed = await coordinator.CommitTargetAsync(
            source.Captured,
            source.Envelope,
            source.Prepare,
            source.TargetAuthority,
            CancellationToken.None
        );
        var steady = await NormalizeCommittedAuthorityAsync(
            store,
            committed,
            source.TargetAuthority
        );
        _ = await coordinator.BeginPreparingAsync(
            steady,
            source.TargetAuthority,
            Guid.NewGuid(),
            applicationVersion: 1,
            CancellationToken.None
        );

        var settlement = await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
            store,
            source.Key,
            source.Steady,
            source.RelocationId,
            source.Target,
            Stopwatch.GetElapsedTime(0),
            static () => true,
            static _ => ValueTask.CompletedTask,
            TimeSpan.FromMilliseconds(5),
            CancellationToken.None,
            ReadyRoute
        );

        Assert.Equal(ZLinkSourceSettlement.TargetCommitted, settlement.Outcome);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Source_settlement_survives_a_second_committed_move_before_its_read(
        bool normalizeSecond
    )
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new SettlementReadBarrierStore(inner);
        using var cancellation = new CancellationTokenSource();
        var settlement = ZLinkStandaloneActorRelocationRuntime
            .SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                _ =>
                {
                    store.Arm();
                    return ValueTask.CompletedTask;
                },
                TimeSpan.Zero,
                cancellation.Token,
                ReadyRoute
            )
            .AsTask();
        await store.ReadStarted.Task;
        try
        {
            var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(inner);
            var committed = await coordinator.CommitTargetAsync(
                source.Captured,
                source.Envelope,
                source.Prepare,
                source.TargetAuthority,
                CancellationToken.None
            );
            var steady = await NormalizeCommittedAuthorityAsync(
                inner,
                committed,
                source.TargetAuthority
            );
            var thirdOwner = Assert
                .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                    await inner.ClaimOwnerLeaseAsync("third-owner", TimeSpan.FromMinutes(1))
                )
                .Token;
            var third = Descriptor(RoutingId.From("third-node"), thirdOwner) with
            {
                LifecycleGeneration = 2,
            };
            await inner.UpdateMeshNodeAsync(third, ZLinkLocationWriteIntent.NewClaim);
            var nextId = Guid.NewGuid();
            var preparing = await coordinator.BeginPreparingAsync(
                steady,
                source.TargetAuthority,
                nextId,
                1,
                CancellationToken.None
            );
            var root = ZLinkCanonicalActorRelocationWriter.CreateInitial(
                ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                    preparing,
                    source.TargetAuthority,
                    third,
                    nextId,
                    ReadOnlyMemory<byte>.Empty,
                    [],
                    default
                ),
                1
            );
            var captured = await coordinator.CaptureAsync(preparing, root, CancellationToken.None);
            var prepare = ZLinkStandaloneActorRelocationRuntime.CreatePrepare(
                steady,
                source.TargetAuthority,
                third,
                root,
                ZLinkRelocationTransferPayload.Create(root, 1024),
                1,
                DateTimeOffset.UtcNow.AddMinutes(1)
            );
            var actorId = source.TargetAuthority.ActorId;
            var thirdAuthority = Authority(actorId, third, thirdOwner);
            var second = await coordinator.CommitTargetAsync(
                captured,
                root,
                prepare,
                thirdAuthority,
                CancellationToken.None
            );
            if (normalizeSecond)
                second = await NormalizeCommittedAuthorityAsync(inner, second, thirdAuthority);
            Assert.Equal(source.Steady.ObjectGeneration, second.ObjectGeneration);
            Assert.True(second.AuthorityOwnerGeneration > committed.AuthorityOwnerGeneration);
            Assert.NotEqual(source.Target.OwnerId, second.OwnerId);
            Assert.NotEqual(source.Target.Rid, second.Allocation.Descriptor.Rid);
            Assert.NotEqual(
                source.Target.LifecycleGeneration,
                second.Allocation.DescriptorLifecycleGeneration
            );
            Assert.False(
                ZLinkStandaloneActorRelocationPrecommitCoordinator.IsSourcePrecommit(
                    second,
                    source.RelocationId
                )
            );
        }
        catch
        {
            cancellation.Cancel();
            throw;
        }
        finally
        {
            store.ReleaseRead.TrySetResult();
            await Record.ExceptionAsync(async () => await settlement);
        }
        Assert.Equal(ZLinkSourceSettlement.TargetCommitted, (await settlement).Outcome);
        Assert.Null((await settlement).Snapshot);
    }

    [Fact]
    public async Task Source_settlement_keeps_the_first_target_follow_fence_after_normalization()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(store);
        var committed = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            store
        ).CommitTargetAsync(
            source.Captured,
            source.Envelope,
            source.Prepare,
            source.TargetAuthority,
            CancellationToken.None
        );
        var steady = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await store.CompareExchangeAuthorityAsync(
                    source.Key,
                    committed.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        ZLinkActorAuthorityPayloadCodec.Encode(source.TargetAuthority),
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                )
            )
            .Snapshot;
        var settlement = await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
            store,
            source.Key,
            source.Steady,
            source.RelocationId,
            source.Target,
            TimeSpan.MaxValue,
            static () => true,
            static _ => throw new InvalidOperationException("The target is already committed."),
            TimeSpan.Zero,
            CancellationToken.None,
            ReadyRoute
        );

        Assert.Equal(ZLinkSourceSettlement.TargetCommitted, settlement.Outcome);
        Assert.Equal(steady.StoreVersion, settlement.Snapshot!.StoreVersion);
        Assert.Equal(source.Target.OwnerId, settlement.Snapshot.OwnerId);
        Assert.Equal(
            committed.AuthorityOwnerGeneration,
            settlement.Snapshot!.AuthorityOwnerGeneration
        );
    }

    [Theory]
    [InlineData(true, 1, false)]
    [InlineData(false, 0, false)]
    [InlineData(false, -1, false)]
    [InlineData(false, 1, true)]
    public async Task Source_settlement_rejects_an_unrelated_owner_without_the_commit_fence(
        bool differentObjectGeneration,
        int ownerGenerationChange,
        bool sourceOwner
    )
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var unrelated = source.Steady with
        {
            ObjectGeneration =
                source.Steady.ObjectGeneration + (differentObjectGeneration ? 1UL : 0UL),
            AuthorityOwnerGeneration = checked(
                (ulong)((long)source.Steady.AuthorityOwnerGeneration + ownerGenerationChange)
            ),
            OwnerId = sourceOwner ? source.Steady.OwnerId : "unrelated-owner",
        };
        var store = new SettlementSnapshotStore(unrelated);

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                static _ =>
                    throw new InvalidOperationException(
                        "An unrelated authority must settle before submission."
                    ),
                TimeSpan.Zero,
                CancellationToken.None,
                ReadyRoute
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, error.Kind);
    }

    private sealed class SettlementSnapshotStore(ZLinkAuthoritySnapshot snapshot)
        : ZLinkLocationStoreTestDouble
    {
        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkAuthorityReadResult>(
                new ZLinkAuthorityReadResult.Found(snapshot)
            );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Source_settlement_preserves_when_deadline_cancels_an_authority_read(
        bool cancelInsideRead
    )
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new SettlementReadBarrierStore(inner);
        using var deadline = new CancellationTokenSource();
        if (cancelInsideRead)
            store.Arm();
        else
            deadline.Cancel();
        var settlement = ZLinkStandaloneActorRelocationRuntime
            .SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.Zero,
                deadline.Token,
                ReadyRoute
            )
            .AsTask();
        try
        {
            if (cancelInsideRead)
                await store.ReadStarted.Task.WaitAsync(ReadBarrierTimeout);
        }
        finally
        {
            deadline.Cancel();
            store.ReleaseRead.TrySetResult();
        }

        Assert.Equal(ZLinkSourceSettlement.SourcePreserved, (await settlement).Outcome);
    }

    private sealed class SettlementReadBarrierStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private bool _armed;
        internal TaskCompletionSource ReadStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRead { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void Arm() => _armed = true;

        public override async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (_armed)
            {
                _armed = false;
                ReadStarted.TrySetResult();
                await ReleaseRead.Task;
            }
            return await inner.ReadAuthorityAsync(key, cancellationToken);
        }

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        ) =>
            inner.CompareExchangeAuthorityAsync(
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Source_settlement_propagates_caller_validation_without_retry(bool preserve)
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var validation = new ArgumentException("Invalid Store input.");
        var store = new LostStoredResponseAuthorityStore(inner)
        {
            ReadValidation = preserve ? null : validation,
            CompareExchangeValidation = preserve ? validation : null,
        };

        var observed = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                Stopwatch.GetElapsedTime(0),
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.Zero,
                CancellationToken.None,
                ReadyRoute
            )
        );
        Assert.Same(validation, observed);
        Assert.Equal(1, preserve ? store.CompareExchangeCount : store.ReadCount);
    }

    [Fact]
    public async Task Target_fence_follows_relocation_flow_section_nine()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("target");
        Assert.Equal(
            ZLinkRelocationTargetFenceReading.FenceChanged,
            await ZLinkRelocationTargetFence.ReadAsync(
                store,
                key,
                static _ => true,
                static _ => false,
                CancellationToken.None
            )
        );
    }

    [Fact]
    public async Task Target_fence_reading_propagates_public_store_invalid_key()
    {
        var store = new ZLinkInMemoryLocationRepository();
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await ZLinkRelocationTargetFence.ReadAsync(
                store,
                new ZLinkAuthorityKey(string.Empty),
                static _ => false,
                static _ => false,
                CancellationToken.None
            )
        );
    }

    [Fact]
    public async Task Target_fence_reading_propagates_caller_validation()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var validation = new ArgumentException("Invalid authority key.");
        var store = new LostStoredResponseAuthorityStore(inner) { ReadValidation = validation };
        var observed = await Assert.ThrowsAsync<ArgumentException>(async () =>
            await ZLinkRelocationTargetFence.ReadAsync(
                store,
                source.Key,
                current => current.StoreVersion == source.Captured.StoreVersion,
                static _ => false,
                CancellationToken.None
            )
        );
        Assert.Same(validation, observed);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task Target_fence_reading_keeps_staging_until_the_source_fence_settles()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new LostStoredResponseAuthorityStore(inner);
        var preserved = await PrepareCapturedSourceAsync(inner);
        var committed = await PrepareCapturedSourceAsync(inner);

        ValueTask<ZLinkRelocationTargetFenceReading> ReadAsync(
            CapturedSource source,
            Guid? relocationId = null
        ) =>
            ZLinkRelocationTargetFence.ReadAsync(
                store,
                source.Key,
                current =>
                    ZLinkStandaloneActorRelocationPrecommitCoordinator.HoldsTargetCommitFence(
                        current,
                        source.Envelope,
                        source.Prepare
                    ),
                current =>
                    ZLinkAuthorityRelocation.MatchesCommittedTarget(
                        current,
                        relocationId ?? source.RelocationId,
                        source.Prepare.TargetAttemptGeneration
                    ),
                CancellationToken.None
            );

        //  Location runtime §10: the captured source fence and a Store
        //  failure both keep the staging; elapsed time is not an input.
        Assert.Equal(ZLinkRelocationTargetFenceReading.Pending, await ReadAsync(preserved));
        store.FailNextReads(1);
        Assert.Equal(ZLinkRelocationTargetFenceReading.Pending, await ReadAsync(preserved));

        //  A confirmed source Preserve moves the fence: the staging ends.
        Assert.NotNull(
            await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
                inner
            ).TryPreserveSourceAsync(
                preserved.Key,
                preserved.Captured,
                preserved.RelocationId,
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkRelocationTargetFenceReading.FenceChanged, await ReadAsync(preserved));

        //  The target's own commit is read as committed, not as a moved fence.
        _ = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(inner).CommitTargetAsync(
            committed.Captured,
            committed.Envelope,
            committed.Prepare,
            committed.TargetAuthority,
            CancellationToken.None
        );
        Assert.Equal(ZLinkRelocationTargetFenceReading.TargetCommitted, await ReadAsync(committed));
        Assert.Equal(
            ZLinkRelocationTargetFenceReading.FenceChanged,
            await ReadAsync(committed, Guid.NewGuid())
        );
    }

    private sealed record CapturedSource(
        ZLinkAuthorityKey Key,
        Guid RelocationId,
        ZLinkAuthoritySnapshot Steady,
        ZLinkAuthoritySnapshot Captured,
        ZLinkRelocationEnvelope Envelope,
        ZLinkServiceWireCodec.RelocationPrepareRecord Prepare,
        ZLinkMeshNodeDescriptor Target,
        ZLinkActorAuthorityPayload TargetAuthority
    );

    [Fact]
    public async Task Target_owner_generation_is_issued_from_the_Store_high_water()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(store);
        var later = await PrepareCapturedSourceAsync(store);
        var committed = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            store
        ).CommitTargetAsync(
            source.Captured,
            source.Envelope,
            source.Prepare,
            source.TargetAuthority,
            CancellationToken.None
        );
        Assert.True(committed.AuthorityOwnerGeneration > later.Steady.AuthorityOwnerGeneration);
    }

    private static async Task<CapturedSource> PrepareCapturedSourceAsync(
        IZLinkLocationRepository store
    )
    {
        var foreign = await PrepareForeignCutoverAsync(store);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(foreign.ActorId);
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                foreign.Steady.Payload.Span,
                out var sourceAuthority
            )
        );
        var relocationId = Guid.NewGuid();
        var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store);
        var preparing = await coordinator.BeginPreparingAsync(
            foreign.Steady,
            sourceAuthority,
            relocationId,
            applicationVersion: 1,
            CancellationToken.None
        );
        var target = foreign.Target;
        var (captured, envelope, prepare) = await CapturePreparingSourceAsync(
            coordinator,
            foreign.Steady,
            preparing,
            sourceAuthority,
            target,
            relocationId
        );
        return new CapturedSource(
            key,
            relocationId,
            foreign.Steady,
            captured,
            envelope,
            prepare,
            target,
            foreign.TargetAuthority
        );
    }

    private static async Task<(
        ZLinkAuthoritySnapshot,
        ZLinkRelocationEnvelope,
        ZLinkServiceWireCodec.RelocationPrepareRecord
    )> CapturePreparingSourceAsync(
        ZLinkStandaloneActorRelocationPrecommitCoordinator coordinator,
        ZLinkAuthoritySnapshot steady,
        ZLinkAuthoritySnapshot preparing,
        ZLinkActorAuthorityPayload sourceAuthority,
        ZLinkMeshNodeDescriptor target,
        Guid relocationId
    )
    {
        var envelope = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                preparing,
                sourceAuthority,
                target,
                relocationId,
                ReadOnlyMemory<byte>.Empty,
                [],
                default
            ),
            applicationVersion: 1
        );
        var captured = await coordinator.CaptureAsync(preparing, envelope, CancellationToken.None);
        var prepare = ZLinkStandaloneActorRelocationRuntime.CreatePrepare(
            steady,
            sourceAuthority,
            target,
            envelope,
            ZLinkRelocationTransferPayload.Create(envelope, 1024),
            applicationVersion: 1,
            DateTimeOffset.UtcNow.AddMinutes(1)
        );
        return (captured, envelope, prepare);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(18)]
    public async Task Source_abort_reports_only_a_confirmed_preserve_after_version_conflicts(
        int conflicts
    )
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new LostStoredResponseAuthorityStore(inner);
        store.ReturnAuxiliaryConflicts(conflicts);
        var observed = 0;

        var restored = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            store
        ).AbortSourceAsync(
            source.Key,
            source.RelocationId,
            CancellationToken.None,
            () => observed++
        );

        Assert.Equal(source.Steady.OwnerId, restored.OwnerId);
        Assert.Equal(conflicts + 1, store.CompareExchangeCount);
        Assert.Equal(1, observed);
        Assert.False(ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(restored, out _));
        _ = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(store).AbortSourceAsync(
            source.Key,
            source.RelocationId,
            CancellationToken.None,
            () => observed++
        );
        Assert.Equal(1, observed);
        Assert.Equal(conflicts + 1, store.CompareExchangeCount);
    }

    private static async Task<ForeignCutover> PrepareForeignCutoverAsync(
        IZLinkLocationRepository store
    )
    {
        var suffix = Guid.NewGuid().ToString("N");
        var sourceOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync($"source-{suffix}", TimeSpan.FromMinutes(1))
            )
            .Token;
        var targetOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync($"target-{suffix}", TimeSpan.FromMinutes(1))
            )
            .Token;
        var source = Descriptor(RoutingId.From($"source-{suffix}"), sourceOwner);
        var target = Descriptor(RoutingId.From($"target-{suffix}"), targetOwner);
        await store.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        await store.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var actorId = $"actor-{suffix}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    key,
                    "Game.Actor",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", source.Rid),
                    source.LifecycleGeneration,
                    sourceOwner,
                    new byte[] { 1 },
                    new ZLinkCapacityVector(1, 0, null)
                )
            )
        );
        var sourceAuthority = Authority(actorId, source, sourceOwner);
        var steady = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(
                    reservation.Reservation,
                    ZLinkActorAuthorityPayloadCodec.Encode(sourceAuthority)
                )
            )
            .Snapshot;
        var envelope = ZLinkCanonicalActorRelocationWriter.CreateInitial(
            ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                steady,
                sourceAuthority,
                target,
                Guid.NewGuid(),
                ReadOnlyMemory<byte>.Empty,
                [],
                default
            ),
            applicationVersion: 1
        );
        var prepare = ZLinkStandaloneActorRelocationRuntime.CreatePrepare(
            steady,
            sourceAuthority,
            target,
            envelope,
            ZLinkRelocationTransferPayload.Create(envelope, 1024),
            applicationVersion: 1,
            DateTimeOffset.UtcNow.AddMinutes(1)
        );
        return new ForeignCutover(
            actorId,
            steady,
            envelope,
            prepare,
            Authority(actorId, target, targetOwner),
            target
        );
    }

    [Fact]
    public async Task Startup_recovery_aborts_exact_preparing_after_source_lease_expires()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var sourceOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await store.ClaimOwnerLeaseAsync(
                    "expired-preparing-source",
                    TimeSpan.FromMinutes(1)
                )
            )
            .Token;
        var source = Descriptor(RoutingId.From("expired-preparing-source"), sourceOwner);
        await store.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        var actorId = $"actor-{Guid.NewGuid():N}";
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    key,
                    "Game.Actor",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", source.Rid),
                    source.LifecycleGeneration,
                    sourceOwner,
                    new byte[] { 1 },
                    new ZLinkCapacityVector(1, 0, null)
                )
            )
        );
        var sourceAuthority = Authority(actorId, source, sourceOwner);
        var ready = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(
                reservation.Reservation,
                ZLinkActorAuthorityPayloadCodec.Encode(sourceAuthority)
            )
        );
        var relocationId = Guid.NewGuid();
        var coordinator = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store);
        _ = await coordinator.BeginPreparingAsync(
            ready.Snapshot,
            sourceAuthority,
            relocationId,
            applicationVersion: 1,
            CancellationToken.None
        );

        time.Advance(TimeSpan.FromMinutes(2));
        var recovered = await coordinator.AbortPreparingAsync(
            key,
            relocationId,
            CancellationToken.None
        );

        Assert.False(ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(recovered, out _));
        Assert.Equal(sourceOwner.OwnerId, recovered.OwnerId);
        Assert.Equal(sourceOwner.LeaseGeneration, recovered.OwnerLeaseGeneration);
        Assert.Equal(ready.Snapshot.ObjectGeneration, recovered.ObjectGeneration);
        Assert.Equal(ready.Snapshot.AuthorityOwnerGeneration, recovered.AuthorityOwnerGeneration);
    }

    [Fact]
    public void Precommit_closed_fields_reject_target_or_root_in_wrong_phase()
    {
        var actor = Authority(
            "actor",
            Descriptor(RoutingId.From("closed-source"), new ZLinkLocationOwnerToken("source", 1)),
            new ZLinkLocationOwnerToken("source", 1)
        );
        var payload = ZLinkActorAuthorityPayloadCodec.Encode(actor);
        var state = new ZLinkCanonicalRelocationAuthorityState(
            1,
            2,
            1,
            actor.NodeRid.ToHex(),
            actor.NodeGeneration,
            actor.OwnerId,
            actor.OwnerLeaseGeneration,
            "target",
            1,
            "target-owner",
            1,
            actor.OwnerId,
            actor.OwnerLeaseGeneration,
            actor.NodeRid.ToHex(),
            actor.NodeGeneration,
            1,
            string.Empty,
            0,
            1
        );

        Assert.Throws<ArgumentException>(() =>
            ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
                payload,
                state,
                root: null
            )
        );
    }

    private static ZLinkCanonicalRelocationAuthorityProjection Projection(
        ZLinkAuthoritySnapshot snapshot
    )
    {
        Assert.True(
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out var projection)
        );
        return projection;
    }

    internal static ZLinkActorAuthorityPayload Authority(
        string actorId,
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationOwnerToken owner
    ) =>
        new(
            ZLinkActorAuthorityState.Ready,
            "Game.Actor",
            actorId,
            descriptor.EntrySpotId!,
            descriptor.LifecycleGeneration,
            ZLinkSpotKind.Entry,
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration),
            descriptor.MeshName,
            descriptor.Rid,
            descriptor.LifecycleGeneration
        );

    internal static ZLinkMeshNodeDescriptor Descriptor(
        RoutingId rid,
        ZLinkLocationOwnerToken owner
    ) =>
        new(
            "mesh",
            rid,
            1,
            1,
            $"inproc://{rid.ToHex()}",
            new Dictionary<string, int> { ["mesh"] = 100 },
            string.Empty,
            owner.OwnerId,
            owner.LeaseGeneration,
            DateTimeOffset.UtcNow
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            State = ZLinkFrameworkRuntimeState.Serving,
            EntrySpotId = $"{rid.ToHex()}-entry-00000000-0000-4000-8000-000000000001",
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    "Game.Actor",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    false,
                    0
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 100),
                new ZLinkPopulationCapacity(0, 0, 100),
                []
            ),
        };

    private sealed class LostStoredResponseAuthorityStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _loseNext;
        private int _conflictNext;
        private int _failNext;
        private int _compareExchangeCount;
        private int _readCount;

        internal ArgumentException? ReadValidation { get; init; }
        internal ArgumentException? CompareExchangeValidation { get; init; }
        internal Func<CancellationToken, Task>? BeforeReadAsync { get; init; }
        internal int ReadCount => _readCount;

        internal int CompareExchangeCount => Volatile.Read(ref _compareExchangeCount);

        internal void LoseNextResponse() => Interlocked.Exchange(ref _loseNext, 1);

        internal void FailNextBeforeStore() => Interlocked.Exchange(ref _failNext, 1);

        internal void ReturnAuxiliaryConflictNext() => Interlocked.Exchange(ref _conflictNext, 1);

        internal void ReturnAuxiliaryConflicts(int count) =>
            Interlocked.Exchange(ref _conflictNext, count);

        private int _failReads;

        internal void FailNextReads(int count) => Interlocked.Exchange(ref _failReads, count);

        public override async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (Interlocked.Increment(ref _readCount) == 1 && ReadValidation is not null)
                throw ReadValidation;
            if (BeforeReadAsync is { } beforeRead)
                await beforeRead(cancellationToken);
            return Interlocked.Decrement(ref _failReads) >= 0
                ? throw new IOException("The Store read failed.")
                : await inner.ReadAuthorityAsync(key, cancellationToken);
        }

        public override async ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _compareExchangeCount);
            if (_compareExchangeCount == 1 && CompareExchangeValidation is not null)
                throw CompareExchangeValidation;
            if (Interlocked.Exchange(ref _failNext, 0) == 1)
                throw new IOException("The CAS request failed before the Store applied it.");
            if (
                Interlocked.CompareExchange(ref _conflictNext, 0, 0) > 0
                && Interlocked.Decrement(ref _conflictNext) >= 0
            )
                return new ZLinkAuthorityCompareExchangeResult.Conflict(
                    await inner.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false)
                );
            var result = await inner
                .CompareExchangeAuthorityAsync(
                    key,
                    expectedStoreVersion,
                    mutation,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                result is ZLinkAuthorityCompareExchangeResult.Stored
                && Interlocked.Exchange(ref _loseNext, 0) == 1
            )
                throw new IOException("The stored CAS response was lost.");
            return result;
        }
    }

    private sealed class OwnerLeaseHeartbeatLocationStore(IZLinkLocationStore inner, string ownerId)
        : IZLinkLocationStore
    {
        private readonly ZLinkStoreKey _ownerKey = ZLinkProviderLocationRepository.OwnerKey(
            ownerId
        );
        private int _trackAuthorityWrites;
        private int _heartbeatNext;

        internal int HeartbeatWriteCount { get; private set; }

        internal int AuthorityWriteCount { get; private set; }

        internal void ArmHeartbeatBeforeAuthorityWrite()
        {
            Interlocked.Exchange(ref _trackAuthorityWrites, 1);
            Interlocked.Exchange(ref _heartbeatNext, 1);
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var writesAuthority = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(static mutation =>
                    mutation.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                );
            if (writesAuthority && Volatile.Read(ref _trackAuthorityWrites) != 0)
                AuthorityWriteCount++;
            if (writesAuthority && Interlocked.Exchange(ref _heartbeatNext, 0) == 1)
            {
                var owner = Assert.IsType<ZLinkStoreReadResult.Found>(
                    await inner.ReadAsync(_ownerKey, cancellationToken).ConfigureAwait(false)
                );
                Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await inner
                        .WriteAsync(
                            new ZLinkStoreWriteRequest(
                                [new ZLinkStoreCondition.Version(_ownerKey, owner.Value.Version)],
                                [
                                    new ZLinkStoreMutation.Put(
                                        _ownerKey,
                                        owner.Value.Bytes,
                                        TimeSpan.FromMinutes(1)
                                    ),
                                ]
                            ),
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                );
                HeartbeatWriteCount++;
            }
            return await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private static ZLinkPeerRouteObservation ReadyRoute() => new(1, 1, NoRouteChange);

    private static readonly Task NoRouteChange = new TaskCompletionSource().Task;
}
