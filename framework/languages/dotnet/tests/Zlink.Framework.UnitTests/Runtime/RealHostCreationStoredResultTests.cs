// SPDX-License-Identifier: Elastic-2.0

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §7: real-host verification for target-owned creation,
/// retained terminal lookup on an unanswered reply, and Rejected reference preservation.
/// </summary>
public sealed class RealHostCreationStoredResultTests
{
    private const string Mesh = "creation-lookup-mesh";
    private const string ActorType = "lookup-actor";
    private const string SpotType = "lookup-spot";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoteActorCreationReadsRetainedResultOnceOnDisconnectedReply(bool accept)
    {
        var suffix = Guid.NewGuid().ToString("N");
        var actorId = $"actor-lookup-{suffix}";
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new TerminalDisconnectStore(rawStore);
        var sourceStore = new TerminalReadCountStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, sourceStore);
        LookupEntrySpot.Reset(accept);
        var replyText = accept ? "actor-created-reply" : "actor-rejected-reply";
        targetStore.OnTerminalStored = () => harness.DisconnectSourceFromTarget();
        var actors = harness.SourceProvider.GetRequiredService<IZLinkActorManager>();

        var result = await actors
            .GetOrCreate(actorId, ActorType)
            .InMesh(Mesh)
            .Request(ZLinkMessage.From(new LookupRequest(replyText)))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();

        Assert.Equal(1, LookupEntrySpot.CallbackCount);
        Assert.Equal(1, sourceStore.TerminalReadCount);
        Assert.NotNull(targetStore.LastTerminalKey);
        var storedRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
            await rawStore.ReadAsync(targetStore.LastTerminalKey!.Value)
        );
        Assert.True(
            ZLinkActorCreationTerminalCodec.TryDecode(storedRaw.Value.Bytes, out var storedTerminal)
        );
        var projected = ZLinkActorCreationTerminalCodec.ProjectCompletion(storedTerminal.Creation);
        Assert.NotNull(projected);
        Assert.Equal(actorId, projected.ActorId);
        Assert.True(projected.ObjectGeneration > 0);
        Assert.Empty(await ScanPrefixAsync(rawStore, "creation-request\0"));

        if (accept)
        {
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(result);
            Assert.Equal(actorId, created.Actor.ActorId);
            Assert.Equal(projected.ObjectGeneration, created.Actor.ObjectGeneration);
            Assert.Equal(replyText, created.Reply?.Decode<LookupReply>().Text);
        }
        else
        {
            var rejected = Assert.IsType<ZLinkActorCreateResult.Rejected>(result);
            Assert.Equal(replyText, rejected.Reply?.Decode<LookupReply>().Text);
            Assert.Equal(ActorCreateResult.Rejected, projected.Result);
            Assert.NotNull(storedTerminal.Creation.Case3);
            Assert.Equal(actorId, storedTerminal.Creation.Case3.ActorId);
            Assert.Equal(
                projected.ObjectGeneration,
                storedTerminal.Creation.Case3.ActorObjectGeneration
            );
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoteUserSpotCreationReadsRetainedResultOnceOnDisconnectedReply(bool accept)
    {
        var suffix = Guid.NewGuid().ToString("N");
        var spotId = $"spot-lookup-{suffix}";
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new TerminalDisconnectStore(rawStore);
        var sourceStore = new TerminalReadCountStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, sourceStore);
        LookupUserSpot.Reset(accept);
        var replyText = accept ? "spot-created-reply" : "spot-rejected-reply";
        targetStore.OnTerminalStored = () => harness.DisconnectSourceFromTarget();
        var spots = harness.SourceProvider.GetRequiredService<IZLinkSpotManager>();

        var result = await spots
            .GetOrCreate(spotId, SpotType)
            .InMesh(Mesh)
            .Request(new LookupRequest(replyText))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();

        Assert.Equal(1, LookupUserSpot.CallbackCount);
        Assert.Equal(1, sourceStore.TerminalReadCount);
        Assert.NotNull(targetStore.LastTerminalKey);
        var storedRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
            await rawStore.ReadAsync(targetStore.LastTerminalKey!.Value)
        );
        Assert.True(
            ZLinkActorCreationTerminalCodec.TryDecode(storedRaw.Value.Bytes, out var storedTerminal)
        );
        var projected = ZLinkActorCreationTerminalCodec.ProjectCompletion(storedTerminal.Creation);
        Assert.NotNull(projected);
        Assert.Equal(spotId, projected.ActorId);
        Assert.True(projected.ObjectGeneration > 0);
        Assert.Empty(await ScanPrefixAsync(rawStore, "creation-request\0"));

        Assert.Equal(
            accept ? ZLinkSpotCreateState.Created : ZLinkSpotCreateState.Rejected,
            result.State
        );
        Assert.Equal(
            new SpotRef(spotId, projected.ObjectGeneration, Mesh, harness.TargetRid),
            result.Spot
        );
        Assert.Equal(replyText, result.Reply?.Decode<LookupReply>().Text);

        if (!accept)
        {
            // Verify target reply and duplicate replay match the stored Rejected ref and reply.
            Assert.NotNull(storedTerminal.Creation.Case3);
            Assert.Equal(spotId, storedTerminal.Creation.Case3.ActorId);
            Assert.Equal(
                projected.ObjectGeneration,
                storedTerminal.Creation.Case3.ActorObjectGeneration
            );
            var opKey = targetStore.LastTerminalKey!.Value;
            Assert.Contains("creation-terminal\0", opKey.Value, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task LocalUserSpotCreationRespectsCallerDeadlineAndPreservesApplicationException()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(rawStore, rawStore);
        var spots = harness.TargetProvider.GetRequiredService<IZLinkSpotManager>();

        // 1. Slow local factory ignoring CancellationToken must still end at the caller deadline.
        var releaseFactory = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        LookupUserSpot.Configure(accept: true, hold: releaseFactory.Task);
        try
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var deadlineError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await spots
                    .GetOrCreate($"spot-local-deadline-{Guid.NewGuid():N}", SpotType)
                    .InMesh(Mesh)
                    .Request(new LookupRequest("slow"))
                    .Timeout(TimeSpan.FromMilliseconds(250))
                    .Async()
            );
            sw.Stop();
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, deadlineError.Kind);
            Assert.True(
                sw.Elapsed < TimeSpan.FromSeconds(3),
                $"Expected prompt local deadline return, took {sw.Elapsed}."
            );
        }
        finally
        {
            releaseFactory.TrySetResult();
            LookupUserSpot.Reset(true);
        }

        // 2. Local factory application exception must be preserved, not masked by stored terminal.
        LookupUserSpot.Configure(
            accept: true,
            throwError: new InvalidOperationException("local-spot-factory-boom")
        );
        try
        {
            var appError = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await spots
                    .GetOrCreate($"spot-local-app-error-{Guid.NewGuid():N}", SpotType)
                    .InMesh(Mesh)
                    .Request(new LookupRequest("boom"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async()
            );
            Assert.Equal("local-spot-factory-boom", appError.Message);
        }
        finally
        {
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task ConcurrentRemoteCreationsAllowSecondCallerAfterFirstRejects()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(rawStore, rawStore);
        var actors = harness.SourceProvider.GetRequiredService<IZLinkActorManager>();
        var spots = harness.SourceProvider.GetRequiredService<IZLinkSpotManager>();

        // Actor: first call blocks inside OnCreateActorAsync then rejects; second call runs and creates.
        var actorEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var actorRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        LookupEntrySpot.ConfigureSequence(
            firstEntered: actorEntered,
            firstHold: actorRelease.Task,
            firstAccept: false,
            secondAccept: true
        );
        var actorId = $"actor-concurrent-{Guid.NewGuid():N}";
        var firstActor = actors
            .GetOrCreate(actorId, ActorType)
            .InMesh(Mesh)
            .Request(ZLinkMessage.From(new LookupRequest("first")))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await actorEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var secondActor = actors
            .GetOrCreate(actorId, ActorType)
            .InMesh(Mesh)
            .Request(ZLinkMessage.From(new LookupRequest("second")))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await Task.Delay(100);
        actorRelease.TrySetResult();

        var firstActorResult = await firstActor;
        var secondActorResult = await secondActor;
        Assert.IsType<ZLinkActorCreateResult.Rejected>(firstActorResult);
        var createdActor = Assert.IsType<ZLinkActorCreateResult.Created>(secondActorResult);
        Assert.Equal("second", createdActor.Reply?.Decode<LookupReply>().Text);

        // User Spot: same sequence — first rejects while second waits, then second creates cleanly.
        var spotEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var spotRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        LookupUserSpot.ConfigureSequence(
            firstEntered: spotEntered,
            firstHold: spotRelease.Task,
            firstAccept: false,
            secondAccept: true
        );
        var spotId = $"spot-concurrent-{Guid.NewGuid():N}";
        var firstSpot = spots
            .GetOrCreate(spotId, SpotType)
            .InMesh(Mesh)
            .Request(new LookupRequest("first-spot"))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await spotEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var secondSpot = spots
            .GetOrCreate(spotId, SpotType)
            .InMesh(Mesh)
            .Request(new LookupRequest("second-spot"))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await Task.Delay(100);
        spotRelease.TrySetResult();

        var firstSpotResult = await firstSpot;
        var secondSpotResult = await secondSpot;
        Assert.Equal(ZLinkSpotCreateState.Rejected, firstSpotResult.State);
        Assert.Equal(ZLinkSpotCreateState.Created, secondSpotResult.State);
        Assert.Equal("second-spot", secondSpotResult.Reply?.Decode<LookupReply>().Text);
    }

    [Fact]
    public async Task ResentRemoteCreationWithSameOperationIdReEntersAfterTransientConflict()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(rawStore, rawStore);
        var repository = harness.TargetProvider.GetRequiredService<IZLinkLocationRepository>();
        LookupEntrySpot.Reset(true);
        LookupUserSpot.Reset(true);

        var targetDescriptors = await repository.ListMeshNodesAsync(
            Mesh,
            new ZLinkPageRequest(100)
        );
        var targetDescriptor = Assert.Single(
            targetDescriptors.Items,
            item => item.Rid == harness.TargetRid
        );
        var targetOwner = new ZLinkLocationOwnerToken(
            targetDescriptor.OwnerId,
            targetDescriptor.LeaseGeneration
        );

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("retry-ok"))
            .Encode(harness.SourceRuntime.Registration.Codecs);

        // 1. ActorCreate: first attempt hits competing reservation -> ActorLocationStale;
        //    after competing reservation aborts, resending with the SAME operationId creates cleanly.
        var actorId = $"actor-dedup-retry-{Guid.NewGuid():N}";
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var competingActor = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.Actor,
                        actorKey,
                        ActorType,
                        ReadOnlyMemory<byte>.Empty,
                        new ZLinkMeshNodeDescriptorKey(Mesh, targetDescriptor.Rid),
                        targetDescriptor.LifecycleGeneration,
                        targetOwner,
                        ZLinkActorAuthorityPayloadCodec.Encode(
                            new ZLinkActorAuthorityPayload(
                                ZLinkActorAuthorityState.Creating,
                                ActorType,
                                actorId,
                                targetDescriptor.EntrySpotId!,
                                targetDescriptor.LifecycleGeneration,
                                ZLinkSpotKind.Entry,
                                targetOwner.OwnerId,
                                checked((ulong)targetOwner.LeaseGeneration),
                                Mesh,
                                targetDescriptor.Rid,
                                targetDescriptor.LifecycleGeneration
                            )
                        ),
                        new ZLinkCapacityVector(1, 0, null)
                    )
                )
            )
            .Reservation;
        var actorOp = new ZLinkCreationOperationId(
            sourceNode.RoutingId,
            sourceNode.MeshStatus().LifecycleGeneration,
            901,
            902
        );
        var firstActorErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await sourceNode.CreateActorRemoteAsync(
                harness.TargetRid,
                targetStatus.LifecycleGeneration,
                actorId,
                ActorType,
                actorOp,
                encodedReq.ContentType,
                encodedReq.Payload.Bytes,
                deadlineMs,
                TimeSpan.FromSeconds(5),
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, firstActorErr.Kind);
        Assert.IsType<ZLinkObjectAbortResult.Aborted>(await repository.AbortAsync(competingActor));

        var secondActor = await sourceNode.CreateActorRemoteAsync(
            harness.TargetRid,
            targetStatus.LifecycleGeneration,
            actorId,
            ActorType,
            actorOp,
            encodedReq.ContentType,
            encodedReq.Payload.Bytes,
            deadlineMs,
            TimeSpan.FromSeconds(5),
            CancellationToken.None
        );
        try
        {
            Assert.NotNull(secondActor.Completion);
            Assert.Equal(ActorCreateResult.Created, secondActor.Completion.Result);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(secondActor.Reply);
        }

        // 2. UserSpotCreate: same sequence — competing reservation -> SpotMoving; after abort,
        //    resending with the SAME operationId creates cleanly.
        var spotId = $"spot-dedup-retry-{Guid.NewGuid():N}";
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var competingSpot = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.UserSpot,
                        spotKey,
                        SpotType,
                        ReadOnlyMemory<byte>.Empty,
                        new ZLinkMeshNodeDescriptorKey(Mesh, targetDescriptor.Rid),
                        targetDescriptor.LifecycleGeneration,
                        targetOwner,
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(
                            new ZLinkUserSpotAuthorityPayload(
                                ZLinkUserSpotAuthorityState.Creating,
                                SpotType,
                                spotId,
                                targetOwner.OwnerId,
                                checked((ulong)targetOwner.LeaseGeneration),
                                Mesh,
                                targetDescriptor.Rid,
                                targetDescriptor.LifecycleGeneration
                            )
                        ),
                        new ZLinkCapacityVector(
                            0,
                            1,
                            new ZLinkSpotTypeCapacityDelta(
                                ZLinkPlacementObjectKind.UserSpot,
                                SpotType,
                                1
                            )
                        )
                    )
                )
            )
            .Reservation;
        var spotOp = new ZLinkCreationOperationId(
            sourceNode.RoutingId,
            sourceNode.MeshStatus().LifecycleGeneration,
            903,
            904
        );
        var firstSpotErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await sourceNode.CreateUserSpotAsync(
                harness.TargetRid,
                targetStatus.LifecycleGeneration,
                spotId,
                SpotType,
                spotOp,
                encodedReq.ContentType,
                encodedReq.Payload.Bytes,
                deadlineMs,
                TimeSpan.FromSeconds(5),
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, firstSpotErr.Kind);
        Assert.IsType<ZLinkObjectAbortResult.Aborted>(await repository.AbortAsync(competingSpot));

        var secondSpot = await sourceNode.CreateUserSpotAsync(
            harness.TargetRid,
            targetStatus.LifecycleGeneration,
            spotId,
            SpotType,
            spotOp,
            encodedReq.ContentType,
            encodedReq.Payload.Bytes,
            deadlineMs,
            TimeSpan.FromSeconds(5),
            CancellationToken.None
        );
        try
        {
            Assert.NotNull(secondSpot.Completion);
            Assert.Equal(UserSpotCreateResult.Created, secondSpot.Completion.Result);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(secondSpot.Reply);
        }
    }

    [Fact]
    public async Task ClosedAdmissionRejectsRemoteCreationBeforeReserve()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, rawStore);
        var repository = new ZLinkProviderLocationRepository(rawStore);
        LookupEntrySpot.Reset(true);
        LookupUserSpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("closed-admission"))
            .Encode(harness.SourceRuntime.Registration.Codecs);

        var actorId = $"actor-closed-adm-{Guid.NewGuid():N}";
        var spotId = $"spot-closed-adm-{Guid.NewGuid():N}";
        var actorMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var spotMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );

        Assert.True(harness.TargetRuntime.DrainAdmission.TryBeginRelocationAdmission(out _));
        try
        {
            var actorOp = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                911,
                912
            );
            var actorError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await sourceNode.CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    actorOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, actorError.Kind);
            Assert.Equal(
                (int)Pb.FrameworkErrorCode.RouteNotConnected,
                actorError.FrameworkFailureCode
            );
            Assert.Equal(0, targetStore.WriteCountForKey(actorMetaKey));
            Assert.Equal(0, LookupEntrySpot.CallbackCount);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                )
            );

            var spotOp = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                913,
                914
            );
            var spotError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await sourceNode.CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    spotId,
                    SpotType,
                    spotOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, spotError.Kind);
            Assert.Equal(
                (int)Pb.FrameworkErrorCode.RouteNotConnected,
                spotError.FrameworkFailureCode
            );
            Assert.Equal(0, targetStore.WriteCountForKey(spotMetaKey));
            Assert.Equal(0, LookupUserSpot.CallbackCount);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            );
        }
        finally
        {
            Assert.True(harness.TargetRuntime.DrainAdmission.TryReopenRelocationAdmission());
        }
    }

    [Fact]
    public async Task RelocationWaitsForInFlightRemoteActorCreationAndRejectsNextBeforeReserve()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        var repository = new ZLinkProviderLocationRepository(rawStore);
        LookupEntrySpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("inflight-actor"))
            .Encode(harness.SourceRuntime.Registration.Codecs);

        var firstActorId = $"actor-inflight-1-{Guid.NewGuid():N}";
        var secondActorId = $"actor-inflight-2-{Guid.NewGuid():N}";
        var firstMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(firstActorId)
        );
        var secondMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(secondActorId)
        );
        var reserveEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReserve = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        targetStore.HoldFirstWriteFor(firstMetaKey, reserveEntered, releaseReserve.Task);

        Task<(ActorCreateCompletion? Completion, IReadOnlyList<Message> Reply)>? firstCreateTask =
            null;
        var firstReplyDisposed = false;
        try
        {
            var firstOp = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                921,
                922
            );
            firstCreateTask = sourceNode
                .CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    firstActorId,
                    ActorType,
                    firstOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();

            await reserveEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                1,
                harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount
            );

            var relocateTask = harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(15),
                    }
                )
                .AsTask();

            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (!harness.TargetRuntime.DrainAdmission.IsDraining)
            {
                if (relocateTask.IsCompleted)
                {
                    var early = await relocateTask;
                    Assert.Fail(
                        $"RelocateAsync completed before closing admission: Outcome={early.Outcome}, Reason={early.Reason}"
                    );
                }
                if (wait.IsCancellationRequested)
                    Assert.Fail(
                        $"Timed out waiting for IsDraining: State={harness.TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State}, Owner={harness.TargetRuntime.DrainAdmission.DrainOwner}, Active={harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount}, RelocateStatus={relocateTask.Status}"
                    );
                await Task.Delay(5);
            }

            Assert.False(relocateTask.IsCompleted);

            var secondOp = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                923,
                924
            );
            var secondError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await sourceNode.CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    secondActorId,
                    ActorType,
                    secondOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, secondError.Kind);
            Assert.Equal(
                (int)Pb.FrameworkErrorCode.RouteNotConnected,
                secondError.FrameworkFailureCode
            );
            Assert.Equal(0, targetStore.WriteCountForKey(secondMetaKey));
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(secondActorId)
                )
            );
            Assert.False(relocateTask.IsCompleted);

            releaseReserve.TrySetResult();

            var firstReply = await firstCreateTask.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                Assert.NotNull(firstReply.Completion);
                Assert.Equal(ActorCreateResult.Created, firstReply.Completion.Result);
            }
            finally
            {
                firstReplyDisposed = true;
                ZLinkMessageParts.DisposeAll(firstReply.Reply);
            }

            var relocated = await relocateTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);

            var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(firstActorId)
                )
            );
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(
                    found.Snapshot.Payload.Span,
                    out var finalAuthority
                )
            );
            Assert.Equal(harness.PeerRid, finalAuthority.NodeRid);
        }
        finally
        {
            releaseReserve.TrySetResult();
            if (!firstReplyDisposed && firstCreateTask is not null)
            {
                var cleanupTask = firstCreateTask.ContinueWith(
                    static task =>
                    {
                        if (task.IsCompletedSuccessfully)
                            ZLinkMessageParts.DisposeAll(task.Result.Reply);
                        else
                            _ = task.Exception;
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
                try
                {
                    await cleanupTask.WaitAsync(TimeSpan.FromSeconds(5));
                }
                catch
                {
                    // The continuation still disposes any late reply after the bounded wait expires.
                }
            }
            LookupEntrySpot.Reset(true);
        }
    }

    [Fact]
    public async Task RelocationWaitsForInFlightRemoteUserSpotCreationAndRejectsNextBeforeReserve()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        var repository = new ZLinkProviderLocationRepository(rawStore);
        LookupUserSpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("inflight-spot"))
            .Encode(harness.SourceRuntime.Registration.Codecs);

        var firstSpotId = $"spot-inflight-1-{Guid.NewGuid():N}";
        var secondSpotId = $"spot-inflight-2-{Guid.NewGuid():N}";
        var firstMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(firstSpotId)
        );
        var secondMetaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(secondSpotId)
        );
        var reserveEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReserve = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        targetStore.HoldFirstWriteFor(firstMetaKey, reserveEntered, releaseReserve.Task);

        Task<(UserSpotCreateCompletion Completion, IReadOnlyList<Message> Reply)>? firstCreateTask =
            null;
        var firstReplyDisposed = false;
        try
        {
            var firstOp = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                931,
                932
            );
            firstCreateTask = sourceNode
                .CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    firstSpotId,
                    SpotType,
                    firstOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();

            await reserveEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                1,
                harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount
            );

            var relocateTask = harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(15),
                    }
                )
                .AsTask();

            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (!harness.TargetRuntime.DrainAdmission.IsDraining)
            {
                if (relocateTask.IsCompleted)
                {
                    var early = await relocateTask;
                    Assert.Fail(
                        $"RelocateAsync completed before closing admission: Outcome={early.Outcome}, Reason={early.Reason}"
                    );
                }
                if (wait.IsCancellationRequested)
                    Assert.Fail(
                        $"Timed out waiting for IsDraining: State={harness.TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State}, Owner={harness.TargetRuntime.DrainAdmission.DrainOwner}, Active={harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount}, RelocateStatus={relocateTask.Status}"
                    );
                await Task.Delay(5);
            }

            Assert.False(relocateTask.IsCompleted);

            var secondOp = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                933,
                934
            );
            var secondError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await sourceNode.CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    secondSpotId,
                    SpotType,
                    secondOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, secondError.Kind);
            Assert.Equal(
                (int)Pb.FrameworkErrorCode.RouteNotConnected,
                secondError.FrameworkFailureCode
            );
            Assert.Equal(0, targetStore.WriteCountForKey(secondMetaKey));
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(secondSpotId)
                )
            );
            Assert.False(relocateTask.IsCompleted);

            releaseReserve.TrySetResult();

            var firstReply = await firstCreateTask.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                Assert.NotNull(firstReply.Completion);
                Assert.Equal(UserSpotCreateResult.Created, firstReply.Completion.Result);
            }
            finally
            {
                firstReplyDisposed = true;
                ZLinkMessageParts.DisposeAll(firstReply.Reply);
            }

            var relocated = await relocateTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);

            var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(firstSpotId)
                )
            );
            Assert.True(
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                    found.Snapshot.Payload.Span,
                    out var finalAuthority
                )
            );
            Assert.Equal(harness.PeerRid, finalAuthority.NodeRid);
        }
        finally
        {
            releaseReserve.TrySetResult();
            if (!firstReplyDisposed && firstCreateTask is not null)
            {
                var cleanupTask = firstCreateTask.ContinueWith(
                    static task =>
                    {
                        if (task.IsCompletedSuccessfully)
                            ZLinkMessageParts.DisposeAll(task.Result.Reply);
                        else
                            _ = task.Exception;
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
                try
                {
                    await cleanupTask.WaitAsync(TimeSpan.FromSeconds(5));
                }
                catch
                {
                    // The continuation still disposes any late reply after the bounded wait expires.
                }
            }
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task ActorCreationReleasesActivationAfterWriteFailure()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, rawStore);
        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("encode-throw"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var actorId = $"actor-commit-cleanup-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var admission = harness.TargetRuntime.GetMeshNodeRuntime(Mesh).ActivationAdmission;
        targetStore.FailDeleteFor(
            metaKey,
            new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DataLost, "store-write-failed")
        );
        LookupEntrySpot.Reset(true);
        LookupEntrySpot.ReplyOverride = _ => ZLinkMessage.From(new ThrowingReply());
        try
        {
            var op = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                941,
                942
            );
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await sourceNode.CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    op,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
            );
            Assert.Equal(0, admission.Active);
            Assert.False(harness.TargetRuntime.TryGetActorState(actorId, out _));
            Assert.True(targetStore.DeleteAttemptCountForKey(metaKey) > 0);
        }
        finally
        {
            targetStore.ClearFailDelete();
            LookupEntrySpot.Reset(true);
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task OversizedActorCreationReplySettlesFailedAndAllowsRetry(
        bool accept,
        bool local
    )
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, rawStore);
        var repository = new ZLinkProviderLocationRepository(rawStore);
        var targetRuntimeNode = harness.TargetRuntime.GetSpotNodeRuntime(Mesh);
        var callerNode = local
            ? targetRuntimeNode.Node
            : harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = targetRuntimeNode.Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("small-retry"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var actorId = $"actor-oversized-{accept}-{local}-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var oversized = new string('x', 1024 * 1024 + 128);
        var admission = harness.TargetRuntime.GetMeshNodeRuntime(Mesh).ActivationAdmission;
        LookupEntrySpot.Reset(accept);
        LookupEntrySpot.ReplyOverride = _ => ZLinkMessage.From(new LookupReply(oversized));
        try
        {
            var firstOp = new ZLinkCreationOperationId(
                callerNode.RoutingId,
                callerNode.MeshStatus().LifecycleGeneration,
                951,
                1UL + (accept ? 1UL : 0UL) + (local ? 2UL : 0UL)
            );
            var failed = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            {
                if (local)
                    await targetRuntimeNode.CreateActorLocalAsync(
                        actorId,
                        ActorType,
                        targetStatus.LifecycleGeneration,
                        firstOp,
                        encodedReq.ContentType,
                        encodedReq.Payload.Bytes,
                        deadlineMs,
                        0,
                        CancellationToken.None
                    );
                else
                    await callerNode.CreateActorRemoteAsync(
                        harness.TargetRid,
                        targetStatus.LifecycleGeneration,
                        actorId,
                        ActorType,
                        firstOp,
                        encodedReq.ContentType,
                        encodedReq.Payload.Bytes,
                        deadlineMs,
                        TimeSpan.FromSeconds(5),
                        CancellationToken.None
                    );
            });
            Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, failed.Kind);
            Assert.Equal((int)Pb.FrameworkErrorCode.ActorCreateFailed, failed.FrameworkFailureCode);
            Assert.Equal(1, targetStore.WriteCountForKey(metaKey));
            var terminalKey = ZLinkProviderLocationRepository.TerminalKey(firstOp);
            Assert.Equal(1, targetStore.WriteCountForKey(terminalKey));
            Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                await repository.ReadCreationTerminalAsync(firstOp)
            );
            var targetDescriptor = Assert.Single(
                (await repository.ListMeshNodesAsync(Mesh, new ZLinkPageRequest(100))).Items,
                item => item.Rid == harness.TargetRid
            );
            Assert.Equal(0, targetDescriptor.Capacity.Actors.Reserved);
            Assert.Equal(0, admission.Active);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                )
            );

            LookupEntrySpot.Reset(true);
            var retryOp = new ZLinkCreationOperationId(
                callerNode.RoutingId,
                callerNode.MeshStatus().LifecycleGeneration,
                954,
                1UL + (accept ? 1UL : 0UL) + (local ? 2UL : 0UL)
            );
            if (local)
            {
                var localRetry = await targetRuntimeNode.CreateActorLocalAsync(
                    actorId,
                    ActorType,
                    targetStatus.LifecycleGeneration,
                    retryOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    0,
                    CancellationToken.None
                );
                Assert.Equal(ActorCreateResult.Created, localRetry.Completion.Result);
            }
            else
            {
                var retryReply = await callerNode.CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    retryOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                );
                try
                {
                    Assert.NotNull(retryReply.Completion);
                    Assert.Equal(ActorCreateResult.Created, retryReply.Completion.Result);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(retryReply.Reply);
                }
            }
        }
        finally
        {
            LookupEntrySpot.Reset(true);
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task OversizedUserSpotCreationReplySettlesFailedAndAllowsRetry(
        bool accept,
        bool local
    )
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, rawStore);
        var repository = new ZLinkProviderLocationRepository(rawStore);
        var targetRuntimeNode = harness.TargetRuntime.GetSpotNodeRuntime(Mesh);
        var callerNode = local
            ? targetRuntimeNode.Node
            : harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = targetRuntimeNode.Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("small-retry-spot"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var spotId = $"spot-oversized-{accept}-{local}-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );
        var oversized = new string('x', 1024 * 1024 + 128);
        LookupUserSpot.Reset(accept);
        LookupUserSpot.ReplyOverride = _ => new LookupReply(oversized);
        try
        {
            var firstOp = new ZLinkCreationOperationId(
                callerNode.RoutingId,
                callerNode.MeshStatus().LifecycleGeneration,
                961,
                1UL + (accept ? 1UL : 0UL) + (local ? 2UL : 0UL)
            );
            var failed = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            {
                if (local)
                    await targetRuntimeNode.CreateUserSpotLocalAsync(
                        spotId,
                        SpotType,
                        targetStatus.LifecycleGeneration,
                        firstOp,
                        encodedReq.ContentType,
                        encodedReq.Payload.Bytes,
                        deadlineMs,
                        0,
                        CancellationToken.None
                    );
                else
                    await callerNode.CreateUserSpotAsync(
                        harness.TargetRid,
                        targetStatus.LifecycleGeneration,
                        spotId,
                        SpotType,
                        firstOp,
                        encodedReq.ContentType,
                        encodedReq.Payload.Bytes,
                        deadlineMs,
                        TimeSpan.FromSeconds(5),
                        CancellationToken.None
                    );
            });
            Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, failed.Kind);
            Assert.Equal((int)Pb.FrameworkErrorCode.SpotCreateFailed, failed.FrameworkFailureCode);
            Assert.Equal(1, targetStore.WriteCountForKey(metaKey));
            var terminalKey = ZLinkProviderLocationRepository.TerminalKey(firstOp);
            Assert.Equal(1, targetStore.WriteCountForKey(terminalKey));
            Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                await repository.ReadCreationTerminalAsync(firstOp)
            );
            var targetDescriptor = Assert.Single(
                (await repository.ListMeshNodesAsync(Mesh, new ZLinkPageRequest(100))).Items,
                item => item.Rid == harness.TargetRid
            );
            Assert.Equal(0, targetDescriptor.Capacity.Spots.Reserved);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            );

            LookupUserSpot.Reset(true);
            var retryOp = new ZLinkCreationOperationId(
                callerNode.RoutingId,
                callerNode.MeshStatus().LifecycleGeneration,
                964,
                1UL + (accept ? 1UL : 0UL) + (local ? 2UL : 0UL)
            );
            var retryReply = local
                ? await targetRuntimeNode.CreateUserSpotLocalAsync(
                    spotId,
                    SpotType,
                    targetStatus.LifecycleGeneration,
                    retryOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    0,
                    CancellationToken.None
                )
                : await callerNode.CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    spotId,
                    SpotType,
                    retryOp,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                );
            try
            {
                Assert.NotNull(retryReply.Completion);
                Assert.Equal(UserSpotCreateResult.Created, retryReply.Completion.Result);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(retryReply.Reply);
            }
        }
        finally
        {
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task RelocationWaitsForDetachedActorCreatedCommitAfterCallerDeadline()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        var deadline = TimeSpan.FromMilliseconds(500);
        var targetClock = new CreationDeadlineClock(deadline);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore,
            targetTimeProvider: targetClock
        );
        var repository = new ZLinkProviderLocationRepository(rawStore);
        LookupEntrySpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("detached-actor"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var actorId = $"actor-detached-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var readyEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        // Write #1 is Reserve (Creating); write #2 is Ready commit.
        targetStore.HoldWriteNumberFor(metaKey, 2, readyEntered, releaseReady.Task);
        try
        {
            var op = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                971,
                972
            );
            var deadlineMs = checked(
                (ulong)(targetClock.GetUtcNow() + deadline).ToUnixTimeMilliseconds()
            );
            var createTask = sourceNode
                .CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    op,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    deadline,
                    CancellationToken.None
                )
                .AsTask();

            Task first;
            try
            {
                first = await Task.WhenAny(readyEntered.Task, createTask)
                    .WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (TimeoutException readyTimeout)
            {
                throw new TimeoutException(
                    $"Ready pending: writes={targetStore.WriteCountForKey(metaKey)}, "
                        + $"callbacks={LookupEntrySpot.CallbackCount}, create={createTask.Status}",
                    readyTimeout
                );
            }
            if (first == createTask)
            {
                await createTask;
                Assert.Fail("Creation completed before Ready.");
            }
            targetClock.Advance(deadline + TimeSpan.FromMilliseconds(100));
            var callerError = await Assert.ThrowsAnyAsync<Exception>(() =>
                createTask.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.IsNotType<TimeoutException>(callerError);
            Assert.True(createTask.IsCompleted);
            Assert.True(
                callerError is OperationCanceledException
                    || (
                        callerError is ZLinkFrameworkException error
                        && error.Kind == ZLinkFrameworkErrorKind.DeadlineExceeded
                    )
            );
            await Task.Delay(50);

            Assert.Equal(
                1,
                harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount
            );

            var relocateTask = harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(15),
                    }
                )
                .AsTask();

            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (!harness.TargetRuntime.DrainAdmission.IsDraining)
                await Task.Delay(5, wait.Token);

            await Task.Delay(100);
            Assert.False(relocateTask.IsCompleted);

            releaseReady.TrySetResult();

            var relocated = await relocateTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
            Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                await repository.ReadCreationTerminalAsync(op)
            );
            var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                )
            );
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(
                    found.Snapshot.Payload.Span,
                    out var finalAuthority
                )
            );
            Assert.Equal(harness.PeerRid, finalAuthority.NodeRid);
        }
        finally
        {
            releaseReady.TrySetResult();
            LookupEntrySpot.Reset(true);
        }
    }

    [Fact]
    public async Task LocalActorCreationDoesNotHoldShutdownDrainAfterCommit()
    {
        var store = new ZLinkInMemoryLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(store, store);
        LookupEntrySpot.Reset(true);
        var runtimeNode = harness.TargetRuntime.GetSpotNodeRuntime(Mesh);
        var status = runtimeNode.Node.MeshStatus();
        var request = ZLinkMessage
            .From(new LookupRequest("local-shutdown-actor"))
            .Encode(harness.TargetRuntime.Registration.Codecs);
        var operation = new ZLinkCreationOperationId(
            runtimeNode.Node.RoutingId,
            status.LifecycleGeneration,
            9821,
            9822
        );
        try
        {
            var created = await runtimeNode.CreateActorLocalAsync(
                $"actor-local-shutdown-{Guid.NewGuid():N}",
                ActorType,
                status.LifecycleGeneration,
                operation,
                request.ContentType,
                request.Payload.Bytes,
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()),
                0,
                CancellationToken.None
            );
            Assert.Equal(ActorCreateResult.Created, created.Completion!.Result);

            var stopped = await harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromSeconds(3))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, stopped.Outcome);
        }
        finally
        {
            LookupEntrySpot.Reset(true);
        }
    }

    [Fact]
    public async Task LocalUserSpotCreationDoesNotHoldShutdownDrainAfterCommit()
    {
        var store = new ZLinkInMemoryLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(store, store);
        LookupUserSpot.Reset(true);
        var runtimeNode = harness.TargetRuntime.GetSpotNodeRuntime(Mesh);
        var status = runtimeNode.Node.MeshStatus();
        var request = ZLinkMessage
            .From(new LookupRequest("local-shutdown-spot"))
            .Encode(harness.TargetRuntime.Registration.Codecs);
        var operation = new ZLinkCreationOperationId(
            runtimeNode.Node.RoutingId,
            status.LifecycleGeneration,
            9823,
            9824
        );
        try
        {
            var created = await runtimeNode.CreateUserSpotLocalAsync(
                $"spot-local-shutdown-{Guid.NewGuid():N}",
                SpotType,
                status.LifecycleGeneration,
                operation,
                request.ContentType,
                request.Payload.Bytes,
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()),
                0,
                CancellationToken.None
            );
            Assert.Equal(UserSpotCreateResult.Created, created.Completion!.Result);
            ZLinkMessageParts.DisposeAll(created.Reply);

            var stopped = await harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromSeconds(3))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, stopped.Outcome);
        }
        finally
        {
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task RelocationWaitsForDetachedUserSpotCreatedCommitAfterCallerDeadline()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        var deadline = TimeSpan.FromSeconds(3);
        var targetClock = new CreationDeadlineClock(deadline);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore,
            targetTimeProvider: targetClock
        );
        var repository = new ZLinkProviderLocationRepository(rawStore);
        LookupUserSpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("detached-spot"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var spotId = $"spot-detached-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );
        var readyEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        // Write #1 is Reserve (Creating); write #2 is Ready commit.
        targetStore.HoldWriteNumberFor(metaKey, 2, readyEntered, releaseReady.Task);
        try
        {
            var op = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                981,
                982
            );
            var deadlineMs = checked(
                (ulong)(targetClock.GetUtcNow() + deadline).ToUnixTimeMilliseconds()
            );
            var createTask = sourceNode
                .CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    spotId,
                    SpotType,
                    op,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    deadline,
                    CancellationToken.None
                )
                .AsTask();

            await readyEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            targetClock.Advance(deadline + TimeSpan.FromMilliseconds(100));
            var callerError = await Assert.ThrowsAnyAsync<Exception>(() =>
                createTask.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.IsNotType<TimeoutException>(callerError);
            Assert.True(createTask.IsCompleted);
            Assert.True(
                callerError is OperationCanceledException
                    || (
                        callerError is ZLinkFrameworkException error
                        && error.Kind == ZLinkFrameworkErrorKind.DeadlineExceeded
                    )
            );

            Assert.Equal(
                1,
                harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount
            );

            var relocateTask = harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(15),
                    }
                )
                .AsTask();

            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (!harness.TargetRuntime.DrainAdmission.IsDraining)
                await Task.Delay(5, wait.Token);

            Assert.False(relocateTask.IsCompleted);

            releaseReady.TrySetResult();

            var relocated = await relocateTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, relocated.Outcome);
            Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                await repository.ReadCreationTerminalAsync(op)
            );
            var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            );
            Assert.True(
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                    found.Snapshot.Payload.Span,
                    out var finalAuthority
                )
            );
            Assert.Equal(harness.PeerRid, finalAuthority.NodeRid);
        }
        finally
        {
            releaseReady.TrySetResult();
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task AcceptedActorCreationCompletesDuringShutdownAfterReadyWriteResumes()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        LookupEntrySpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("shutdown-actor-ready"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var actorId = $"actor-shutdown-ready-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var readyEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        targetStore.HoldWriteNumberFor(metaKey, 2, readyEntered, releaseReady.Task);
        Task<(ActorCreateCompletion? Completion, IReadOnlyList<Message> Reply)>? createTask = null;
        var replyDisposed = false;
        try
        {
            var op = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                991,
                992
            );
            createTask = sourceNode
                .CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    op,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();

            await readyEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var stopTask = harness.TargetHosted.StopAsync(CancellationToken.None);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.DrainOwner != ZLinkDrainOwner.Shutdown)
                await Task.Delay(5, wait.Token);
            Assert.False(stopTask.IsCompleted);

            releaseReady.TrySetResult();

            var reply = await createTask.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                Assert.NotNull(reply.Completion);
                Assert.Equal(ActorCreateResult.Created, reply.Completion.Result);
            }
            finally
            {
                replyDisposed = true;
                ZLinkMessageParts.DisposeAll(reply.Reply);
            }

            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Stopped,
                harness.TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );
        }
        finally
        {
            releaseReady.TrySetResult();
            if (!replyDisposed && createTask is not null)
                _ = createTask.ContinueWith(
                    static task =>
                    {
                        if (task.IsCompletedSuccessfully)
                            ZLinkMessageParts.DisposeAll(task.Result.Reply);
                        else
                            _ = task.Exception;
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
            LookupEntrySpot.Reset(true);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task ShutdownSettlesCreationAfterCallerDeadline(bool userSpot, bool expireDrain)
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        LookupEntrySpot.Reset(true);
        LookupUserSpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetRuntimeNode = harness.TargetRuntime.GetSpotNodeRuntime(Mesh);
        var targetStatus = targetRuntimeNode.Node.MeshStatus();
        var request = ZLinkMessage
            .From(new LookupRequest("shutdown-after-deadline"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var actorId = $"actor-shutdown-deadline-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            userSpot
                ? ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(actorId)
                : ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var readyEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        targetStore.HoldWriteNumberFor(metaKey, 2, readyEntered, releaseReady.Task);
        try
        {
            var operation = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                9831,
                9832
            );
            using var callerCancellation = new CancellationTokenSource(
                TimeSpan.FromMilliseconds(1000)
            );
            Task create = userSpot
                ? sourceNode
                    .CreateUserSpotAsync(
                        harness.TargetRid,
                        targetStatus.LifecycleGeneration,
                        actorId,
                        SpotType,
                        operation,
                        request.ContentType,
                        request.Payload.Bytes,
                        checked(
                            (ulong)
                                DateTimeOffset.UtcNow.AddMilliseconds(1000).ToUnixTimeMilliseconds()
                        ),
                        TimeSpan.FromMilliseconds(1000),
                        callerCancellation.Token
                    )
                    .AsTask()
                : sourceNode
                    .CreateActorRemoteAsync(
                        harness.TargetRid,
                        targetStatus.LifecycleGeneration,
                        actorId,
                        ActorType,
                        operation,
                        request.ContentType,
                        request.Payload.Bytes,
                        checked(
                            (ulong)
                                DateTimeOffset.UtcNow.AddMilliseconds(1000).ToUnixTimeMilliseconds()
                        ),
                        TimeSpan.FromMilliseconds(1000),
                        callerCancellation.Token
                    )
                    .AsTask();

            await readyEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.ThrowsAnyAsync<Exception>(() => create).WaitAsync(TimeSpan.FromSeconds(5));

            var shutdown = harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromSeconds(expireDrain ? 1 : 5))
                .AsTask();
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (
                !harness.TargetRuntime.DrainAdmission.ShutdownStartedToken.IsCancellationRequested
            )
                await Task.Delay(5, wait.Token);
            if (expireDrain)
            {
                var forced = await shutdown.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, forced.Outcome);
                await targetStore.WriteCanceled.Task.WaitAsync(TimeSpan.FromSeconds(5));
                return;
            }

            Assert.False(targetStore.WriteCanceled.Task.IsCompleted);
            Assert.False(shutdown.IsCompleted);
            Assert.Equal(
                1,
                harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount
            );

            releaseReady.TrySetResult();
            await targetStore.WriteCommitted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var result = await shutdown.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        }
        finally
        {
            releaseReady.TrySetResult();
            LookupEntrySpot.Reset(true);
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task ForceStopCancelsAnInFlightActorCreation()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        LookupEntrySpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var request = ZLinkMessage
            .From(new LookupRequest("force-stop-create"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var actorId = $"actor-force-stop-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var readyEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        targetStore.HoldWriteNumberFor(metaKey, 2, readyEntered, releaseReady.Task);
        try
        {
            var operation = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                9841,
                9842
            );
            var create = sourceNode
                .CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    operation,
                    request.ContentType,
                    request.Payload.Bytes,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()),
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();

            await readyEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var stopped = await harness
                .TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromMilliseconds(100))
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, stopped.Outcome);
            await Assert.ThrowsAnyAsync<Exception>(() => create.WaitAsync(TimeSpan.FromSeconds(5)));
        }
        finally
        {
            releaseReady.TrySetResult();
            LookupEntrySpot.Reset(true);
        }
    }

    [Fact]
    public async Task AcceptedUserSpotCreationCompletesDuringShutdownAfterReadyWriteResumes()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        LookupUserSpot.Reset(true);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("shutdown-spot-ready"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var spotId = $"spot-shutdown-ready-{Guid.NewGuid():N}";
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );
        var readyEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        targetStore.HoldWriteNumberFor(metaKey, 2, readyEntered, releaseReady.Task);
        Task<(UserSpotCreateCompletion Completion, IReadOnlyList<Message> Reply)>? createTask =
            null;
        var replyDisposed = false;
        try
        {
            var op = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                993,
                994
            );
            createTask = sourceNode
                .CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    spotId,
                    SpotType,
                    op,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();

            await readyEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var stopTask = harness.TargetHosted.StopAsync(CancellationToken.None);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.DrainOwner != ZLinkDrainOwner.Shutdown)
                await Task.Delay(5, wait.Token);
            Assert.False(stopTask.IsCompleted);

            releaseReady.TrySetResult();

            var reply = await createTask.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                Assert.NotNull(reply.Completion);
                Assert.Equal(UserSpotCreateResult.Created, reply.Completion.Result);
            }
            finally
            {
                replyDisposed = true;
                ZLinkMessageParts.DisposeAll(reply.Reply);
            }

            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Stopped,
                harness.TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );
        }
        finally
        {
            releaseReady.TrySetResult();
            if (!replyDisposed && createTask is not null)
                _ = createTask.ContinueWith(
                    static task =>
                    {
                        if (task.IsCompletedSuccessfully)
                            ZLinkMessageParts.DisposeAll(task.Result.Reply);
                        else
                            _ = task.Exception;
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
            LookupUserSpot.Reset(true);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ActorCreationCompletesDuringShutdownAfterCallbackResumes(bool accept)
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        LookupEntrySpot.ConfigureSequence(entered, release.Task, accept, accept);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("shutdown-actor-callback"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var actorId = $"actor-shutdown-cb-{accept}-{Guid.NewGuid():N}";
        Task<(ActorCreateCompletion? Completion, IReadOnlyList<Message> Reply)>? createTask = null;
        var replyDisposed = false;
        try
        {
            var op = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                995,
                accept ? 996UL : 997UL
            );
            createTask = sourceNode
                .CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    op,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();

            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var stopTask = harness.TargetHosted.StopAsync(CancellationToken.None);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.DrainOwner != ZLinkDrainOwner.Shutdown)
                await Task.Delay(5, wait.Token);
            Assert.False(stopTask.IsCompleted);

            release.TrySetResult();

            var reply = await createTask.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                Assert.NotNull(reply.Completion);
                Assert.Equal(
                    accept ? ActorCreateResult.Created : ActorCreateResult.Rejected,
                    reply.Completion.Result
                );
            }
            finally
            {
                replyDisposed = true;
                ZLinkMessageParts.DisposeAll(reply.Reply);
            }

            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Stopped,
                harness.TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );
        }
        finally
        {
            release.TrySetResult();
            if (!replyDisposed && createTask is not null)
                _ = createTask.ContinueWith(
                    static task =>
                    {
                        if (task.IsCompletedSuccessfully)
                            ZLinkMessageParts.DisposeAll(task.Result.Reply);
                        else
                            _ = task.Exception;
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
            LookupEntrySpot.Reset(true);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task UserSpotCreationCompletesDuringShutdownAfterCallbackResumes(bool accept)
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        var targetStore = new ReserveInterceptStore(rawStore);
        await using var harness = await RelocatableTwoServerHarness.StartAsync(
            targetStore,
            rawStore
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        LookupUserSpot.ConfigureSequence(entered, release.Task, accept, accept);

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("shutdown-spot-callback"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var spotId = $"spot-shutdown-cb-{accept}-{Guid.NewGuid():N}";
        Task<(UserSpotCreateCompletion Completion, IReadOnlyList<Message> Reply)>? createTask =
            null;
        var replyDisposed = false;
        try
        {
            var op = new ZLinkCreationOperationId(
                sourceNode.RoutingId,
                sourceNode.MeshStatus().LifecycleGeneration,
                998,
                accept ? 999UL : 1000UL
            );
            createTask = sourceNode
                .CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    spotId,
                    SpotType,
                    op,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();

            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var stopTask = harness.TargetHosted.StopAsync(CancellationToken.None);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.DrainOwner != ZLinkDrainOwner.Shutdown)
                await Task.Delay(5, wait.Token);
            Assert.False(stopTask.IsCompleted);

            release.TrySetResult();

            var reply = await createTask.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                Assert.NotNull(reply.Completion);
                Assert.Equal(
                    accept ? UserSpotCreateResult.Created : UserSpotCreateResult.Rejected,
                    reply.Completion.Result
                );
            }
            finally
            {
                replyDisposed = true;
                ZLinkMessageParts.DisposeAll(reply.Reply);
            }

            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Stopped,
                harness.TargetProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );
        }
        finally
        {
            release.TrySetResult();
            if (!replyDisposed && createTask is not null)
                _ = createTask.ContinueWith(
                    static task =>
                    {
                        if (task.IsCompletedSuccessfully)
                            ZLinkMessageParts.DisposeAll(task.Result.Reply);
                        else
                            _ = task.Exception;
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task DuplicateCreationRepliesKeepTheirIngressLeasesThroughDrain()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        await using var harness = await RelocatableTwoServerHarness.StartAsync(rawStore, rawStore);
        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("duplicate-drain"))
            .Encode(harness.SourceRuntime.Registration.Codecs);

        var actorEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var actorRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        LookupEntrySpot.ConfigureSequence(actorEntered, actorRelease.Task, true, true);
        var actorId = $"actor-duplicate-drain-{Guid.NewGuid():N}";
        var actorOperation = new ZLinkCreationOperationId(
            sourceNode.RoutingId,
            sourceNode.MeshStatus().LifecycleGeneration,
            1231,
            1232
        );
        var firstActor = sourceNode
            .CreateActorRemoteAsync(
                harness.TargetRid,
                targetStatus.LifecycleGeneration,
                actorId,
                ActorType,
                actorOperation,
                encodedReq.ContentType,
                encodedReq.Payload.Bytes,
                deadlineMs,
                TimeSpan.FromSeconds(15),
                CancellationToken.None
            )
            .AsTask();
        var actorReplyDisposed = false;
        Task<(ActorCreateCompletion? Completion, IReadOnlyList<Message> Reply)>? secondActor = null;
        try
        {
            await actorEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            secondActor = sourceNode
                .CreateActorRemoteAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    actorId,
                    ActorType,
                    actorOperation,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();
            using var waitForAdmissions = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount < 2)
                await Task.Delay(5, waitForAdmissions.Token);

            var timer = System.Diagnostics.Stopwatch.StartNew();
            Task<TimeSpan> ObserveCompletion(Task task) =>
                task.ContinueWith(
                    _ => timer.Elapsed,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );

            var firstEnded = ObserveCompletion(firstActor);
            var secondEnded = ObserveCompletion(secondActor);
            var stopTask = harness.TargetHosted.StopAsync(CancellationToken.None);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.DrainOwner != ZLinkDrainOwner.Shutdown)
                await Task.Delay(5, wait.Token);
            Assert.False(stopTask.IsCompleted);

            var shutdownEnded = ObserveCompletion(stopTask);
            var releaseAt = timer.Elapsed;
            actorRelease.TrySetResult();
            (ActorCreateCompletion? Completion, IReadOnlyList<Message> Reply)[] actorReplies;
            try
            {
                actorReplies = await Task.WhenAll(firstActor, secondActor)
                    .WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (Exception error)
            {
                static async Task<string> Observed(Task<TimeSpan> observation) =>
                    observation.IsCompletedSuccessfully ? (await observation).ToString() : "pending";
                throw new InvalidOperationException(
                    $"release={releaseAt}, shutdown={stopTask.Status} at {await Observed(shutdownEnded)}, "
                        + $"first={firstActor.Status} at {await Observed(firstEnded)} {firstActor.Exception}; "
                        + $"second={secondActor.Status} at {await Observed(secondEnded)} {secondActor.Exception}",
                    error
                );
            }
            try
            {
                Assert.All(actorReplies, reply => Assert.NotNull(reply.Completion));
            }
            finally
            {
                actorReplyDisposed = true;
                foreach (var reply in actorReplies)
                    ZLinkMessageParts.DisposeAll(reply.Reply);
            }
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            actorRelease.TrySetResult();
            if (!actorReplyDisposed)
            {
                ObserveReply(firstActor);
                if (secondActor is not null)
                    ObserveReply(secondActor);
            }
            LookupEntrySpot.Reset(true);
        }

        static void ObserveReply(
            Task<(ActorCreateCompletion? Completion, IReadOnlyList<Message> Reply)> task
        ) =>
            _ = task.ContinueWith(
                static completed =>
                {
                    if (completed.IsCompletedSuccessfully)
                        ZLinkMessageParts.DisposeAll(completed.Result.Reply);
                    else
                        _ = completed.Exception;
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
    }

    [Fact]
    public async Task DuplicateUserSpotRepliesKeepTheirIngressLeasesThroughDrain()
    {
        var rawStore = new ZLinkInMemoryLocationStore();
        await using var harness = await RelocatableTwoServerHarness.StartAsync(rawStore, rawStore);
        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(15).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("duplicate-spot-drain"))
            .Encode(harness.SourceRuntime.Registration.Codecs);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        LookupUserSpot.ConfigureSequence(entered, release.Task, true, true);
        var spotId = $"spot-duplicate-drain-{Guid.NewGuid():N}";
        var operation = new ZLinkCreationOperationId(
            sourceNode.RoutingId,
            sourceNode.MeshStatus().LifecycleGeneration,
            1233,
            1234
        );
        Task<(UserSpotCreateCompletion Completion, IReadOnlyList<Message> Reply)>? first = null;
        Task<(UserSpotCreateCompletion Completion, IReadOnlyList<Message> Reply)>? second = null;
        var repliesDisposed = false;
        try
        {
            first = sourceNode
                .CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    spotId,
                    SpotType,
                    operation,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            second = sourceNode
                .CreateUserSpotAsync(
                    harness.TargetRid,
                    targetStatus.LifecycleGeneration,
                    spotId,
                    SpotType,
                    operation,
                    encodedReq.ContentType,
                    encodedReq.Payload.Bytes,
                    deadlineMs,
                    TimeSpan.FromSeconds(15),
                    CancellationToken.None
                )
                .AsTask();
            using var waitForAdmissions = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.SnapshotActorAdmissions().ActiveCount < 2)
                await Task.Delay(5, waitForAdmissions.Token);

            var stopTask = harness.TargetHosted.StopAsync(CancellationToken.None);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (harness.TargetRuntime.DrainAdmission.DrainOwner != ZLinkDrainOwner.Shutdown)
                await Task.Delay(5, wait.Token);
            Assert.False(stopTask.IsCompleted);

            release.TrySetResult();
            var replies = await Task.WhenAll(
                first.WaitAsync(TimeSpan.FromSeconds(10)),
                second.WaitAsync(TimeSpan.FromSeconds(10))
            );
            try
            {
                Assert.All(
                    replies,
                    reply => Assert.Equal(UserSpotCreateResult.Created, reply.Completion.Result)
                );
            }
            finally
            {
                repliesDisposed = true;
                foreach (var reply in replies)
                    ZLinkMessageParts.DisposeAll(reply.Reply);
            }
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            release.TrySetResult();
            if (!repliesDisposed)
            {
                if (first is not null)
                    ObserveReply(first);
                if (second is not null)
                    ObserveReply(second);
            }
            LookupUserSpot.Reset(true);
        }

        static void ObserveReply(
            Task<(UserSpotCreateCompletion Completion, IReadOnlyList<Message> Reply)> task
        ) =>
            _ = task.ContinueWith(
                static completed =>
                {
                    if (completed.IsCompletedSuccessfully)
                        ZLinkMessageParts.DisposeAll(completed.Result.Reply);
                    else
                        _ = completed.Exception;
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
    }

    private static async Task<
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>>
    > ScanPrefixAsync(IZLinkLocationStore store, string prefix) =>
        Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new ZLinkStoreScanRequest(prefix, null, 100))
            )
            .Value.Items;

    public sealed record LookupRequest(string Text);

    public sealed record LookupReply(string Text);

    public sealed class ThrowingReply
    {
        public string Value => throw new InvalidOperationException("encode-rejected");
    }

    public sealed class LookupActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class LookupActorFactory : IZLinkActorFactory<LookupActor>
    {
        public ValueTask<LookupActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new LookupActor(context));
    }

    public sealed class LookupEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<LookupActor>
    {
        private static int _accept = 1;
        private static int _callbacks;
        private static TaskCompletionSource? _firstEntered;
        private static Task? _firstHold;
        private static bool? _secondAccept;
        internal static Func<ZLinkMessage, ZLinkMessage>? ReplyOverride { get; set; }

        internal static int CallbackCount => Volatile.Read(ref _callbacks);

        internal static void Reset(bool accept)
        {
            Volatile.Write(ref _accept, accept ? 1 : 0);
            Volatile.Write(ref _callbacks, 0);
            _firstEntered = null;
            _firstHold = null;
            _secondAccept = null;
            ReplyOverride = null;
        }

        internal static void ConfigureSequence(
            TaskCompletionSource firstEntered,
            Task firstHold,
            bool firstAccept,
            bool secondAccept
        )
        {
            Reset(firstAccept);
            _firstEntered = firstEntered;
            _firstHold = firstHold;
            _secondAccept = secondAccept;
        }

        public IZLinkEntrySpotContext Context { get; } = context;

        public async ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            LookupActor actor,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            var call = Interlocked.Increment(ref _callbacks);
            if (call == 1 && _firstHold is { } hold)
            {
                _firstEntered?.TrySetResult();
                await hold.ConfigureAwait(false);
            }
            var accept =
                call > 1 && _secondAccept.HasValue
                    ? _secondAccept.Value
                    : Volatile.Read(ref _accept) != 0;
            var reply = ReplyOverride is { } buildReply
                ? buildReply(request)
                : ZLinkMessage.From(new LookupReply(request.Decode<LookupRequest>().Text));
            return accept
                ? ZLinkActorCreateResponse.Accept(reply)
                : ZLinkActorCreateResponse.Reject(reply);
        }

        public ValueTask OnJoinedActorAsync(
            LookupActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            LookupActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    public sealed class LookupUserSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        private static int _accept = 1;
        private static int _callbacks;
        private static TaskCompletionSource? _firstEntered;
        private static Task? _firstHold;
        private static bool? _secondAccept;
        private static Exception? _throwError;
        internal static Func<ZLinkMessage, object>? ReplyOverride { get; set; }

        internal static int CallbackCount => Volatile.Read(ref _callbacks);

        internal static void Reset(bool accept)
        {
            Volatile.Write(ref _accept, accept ? 1 : 0);
            Volatile.Write(ref _callbacks, 0);
            _firstEntered = null;
            _firstHold = null;
            _secondAccept = null;
            _throwError = null;
            ReplyOverride = null;
        }

        internal static void Configure(bool accept, Task? hold = null, Exception? throwError = null)
        {
            Reset(accept);
            _firstHold = hold;
            _throwError = throwError;
        }

        internal static void ConfigureSequence(
            TaskCompletionSource firstEntered,
            Task firstHold,
            bool firstAccept,
            bool secondAccept
        )
        {
            Reset(firstAccept);
            _firstEntered = firstEntered;
            _firstHold = firstHold;
            _secondAccept = secondAccept;
        }

        public IZLinkSpotContext Context { get; } = context;

        public async ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            var call = Interlocked.Increment(ref _callbacks);
            if (_throwError is { } error)
                throw error;
            if (call == 1 && _firstHold is { } hold)
            {
                _firstEntered?.TrySetResult();
                await hold.ConfigureAwait(false);
            }
            var accept =
                call > 1 && _secondAccept.HasValue
                    ? _secondAccept.Value
                    : Volatile.Read(ref _accept) != 0;
            var payload = ReplyOverride is { } buildReply
                ? buildReply(request)
                : new LookupReply(request.Decode<LookupRequest>().Text);
            return accept
                ? ZLinkSpotCreateResponse.Accept(payload)
                : ZLinkSpotCreateResponse.Reject(payload);
        }
    }

    private sealed class TerminalReadCountStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _terminalReads;

        internal int TerminalReadCount => Volatile.Read(ref _terminalReads);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (key.Value.StartsWith("creation-terminal\0", StringComparison.Ordinal))
                Interlocked.Increment(ref _terminalReads);
            return inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);
    }

    private sealed class TerminalDisconnectStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _disconnected;

        internal Action? OnTerminalStored { get; set; }
        internal ZLinkStoreKey? LastTerminalKey { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Applied)
            {
                var terminalPut = request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .FirstOrDefault(put =>
                        put.Key.Value.StartsWith("creation-terminal\0", StringComparison.Ordinal)
                    );
                if (terminalPut is not null)
                {
                    LastTerminalKey = terminalPut.Key;
                    if (Interlocked.CompareExchange(ref _disconnected, 1, 0) == 0)
                        OnTerminalStored?.Invoke();
                }
            }
            return result;
        }
    }

    private sealed class TwoNodeHarness : IAsyncDisposable
    {
        internal required ServiceProvider SourceProvider { get; init; }
        internal required ServiceProvider TargetProvider { get; init; }
        internal required ZLinkFrameworkRuntime SourceRuntime { get; init; }
        internal required ZLinkFrameworkRuntime TargetRuntime { get; init; }
        internal required ZLinkLocationRuntime SourceLocations { get; init; }
        internal required ZLinkLocationRuntime TargetLocations { get; init; }
        internal required ZLinkLocationAutoConnectHost SourceAutoConnect { get; init; }
        internal required ZLinkLocationAutoConnectHost TargetAutoConnect { get; init; }
        internal required RoutingId TargetRid { get; init; }
        internal required string SourceEndpoint { get; init; }
        internal required string TargetEndpoint { get; init; }

        internal void DisconnectSourceFromTarget()
        {
            SourceRuntime.GetSpotNodeRuntime(Mesh).Node.DisconnectPeer(TargetEndpoint);
            TargetRuntime.GetSpotNodeRuntime(Mesh).Node.DisconnectPeer(SourceEndpoint);
        }

        internal static async Task<TwoNodeHarness> StartAsync(
            IZLinkLocationStore targetStore,
            IZLinkLocationStore sourceStore
        )
        {
            var suffix = Guid.NewGuid().ToString("N");
            ServiceProvider Build(string ridPrefix, bool server, IZLinkLocationStore store)
            {
                var services = new ServiceCollection();
                services.AddZLinkFramework(options =>
                {
                    options.DisableImplicitHandlerAutoRegistration();
                    options.AddLocationStore(store);
                    var node = options
                        .AddRouteMesh(Mesh)
                        .Listen("tcp://127.0.0.1:0")
                        .SetRoutingIdPrefix(ridPrefix)
                        .SetSpotLimit(100);
                    if (server)
                    {
                        node.Objects()
                            .Server()
                            .AddEntrySpot<LookupEntrySpot>()
                            .AddActorFactory<LookupActor, LookupActorFactory>(
                                ActorType,
                                factory => factory.DisableRelocation()
                            )
                            .AddSpotFactory<LookupUserSpot>(
                                SpotType,
                                factory => factory.StableTypeLimit(100).DisableRelocation()
                            );
                    }
                    else
                    {
                        node.Objects().Client();
                    }
                });
                return services.BuildServiceProvider();
            }

            var targetProvider = Build($"lookup-target-{suffix}", true, targetStore);
            var sourceProvider = Build($"lookup-source-{suffix}", false, sourceStore);
            var target = targetProvider.GetRequiredService<ZLinkFrameworkRuntime>();
            var source = sourceProvider.GetRequiredService<ZLinkFrameworkRuntime>();
            var targetLocations = targetProvider.GetRequiredService<ZLinkLocationRuntime>();
            var sourceLocations = sourceProvider.GetRequiredService<ZLinkLocationRuntime>();
            var targetAutoConnect =
                targetProvider.GetRequiredService<ZLinkLocationAutoConnectHost>();
            var sourceAutoConnect =
                sourceProvider.GetRequiredService<ZLinkLocationAutoConnectHost>();
            var targetRid = target.PrepareLocationNodeRoutingId();
            var sourceRid = source.PrepareLocationNodeRoutingId();
            await targetLocations.StartAsync(targetRid, CancellationToken.None);
            await sourceLocations.StartAsync(sourceRid, CancellationToken.None);
            await target.StartAsync(CancellationToken.None);
            await source.StartAsync(CancellationToken.None);
            await targetAutoConnect.StartAsync(
                await target.GetStartedStateForRoutingAsync(CancellationToken.None),
                CancellationToken.None
            );
            await sourceAutoConnect.StartAsync(
                await source.GetStartedStateForRoutingAsync(CancellationToken.None),
                CancellationToken.None
            );
            var sourceEndpoint = Assert.IsType<string>(
                source.GetSpotNodeRuntime(Mesh).Node.MeshStatus().LocalEndpoint
            );
            var targetEndpoint = Assert.IsType<string>(
                target.GetSpotNodeRuntime(Mesh).Node.MeshStatus().LocalEndpoint
            );
            targetRid = target.GetSpotNodeRuntime(Mesh).Node.RoutingId;
            sourceRid = source.GetSpotNodeRuntime(Mesh).Node.RoutingId;
            target.GetSpotNodeRuntime(Mesh).Node.ConnectPeer(sourceRid, sourceEndpoint);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (
                source.GetSpotNodeRuntime(Mesh).Node.MeshStatus().AdmittedPeerCount < 1
                || target.GetSpotNodeRuntime(Mesh).Node.MeshStatus().AdmittedPeerCount < 1
            )
                await Task.Delay(10, wait.Token);
            var repository = new ZLinkProviderLocationRepository(targetStore);
            while (
                !(
                    await repository.ListMeshNodesAsync(Mesh, new ZLinkPageRequest(100), wait.Token)
                ).Items.Any(item =>
                    item.Rid == targetRid && item.State == ZLinkFrameworkRuntimeState.Serving
                )
            )
                await Task.Delay(10, wait.Token);
            return new TwoNodeHarness
            {
                SourceProvider = sourceProvider,
                TargetProvider = targetProvider,
                SourceRuntime = source,
                TargetRuntime = target,
                SourceLocations = sourceLocations,
                TargetLocations = targetLocations,
                SourceAutoConnect = sourceAutoConnect,
                TargetAutoConnect = targetAutoConnect,
                TargetRid = targetRid,
                SourceEndpoint = sourceEndpoint,
                TargetEndpoint = targetEndpoint,
            };
        }

        public async ValueTask DisposeAsync()
        {
            await SourceAutoConnect.StopAsync(CancellationToken.None);
            await SourceRuntime.StopAsync(CancellationToken.None);
            await SourceLocations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(
                CancellationToken.None
            );
            await SourceLocations.StopAsync(CancellationToken.None);
            await TargetAutoConnect.StopAsync(CancellationToken.None);
            await TargetRuntime.StopAsync(CancellationToken.None);
            await TargetLocations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(
                CancellationToken.None
            );
            await TargetLocations.StopAsync(CancellationToken.None);
            await SourceProvider.DisposeAsync();
            await TargetProvider.DisposeAsync();
        }
    }

    public sealed class LookupActorRelocationAdapter : IZLinkActorRelocationAdapter<LookupActor>
    {
        public ValueTask<byte[]> CaptureAsync(
            LookupActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            LookupActor actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    public sealed class LookupUserSpotRelocationAdapter
        : IZLinkSpotRelocationAdapter<LookupUserSpot>
    {
        public ValueTask<byte[]> CaptureAsync(
            LookupUserSpot spot,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            LookupUserSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class ReserveInterceptStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private readonly object _gate = new();
        private readonly Dictionary<string, int> _writes = new(StringComparer.Ordinal);
        private readonly Dictionary<string, int> _deleteAttempts = new(StringComparer.Ordinal);
        private string? _holdKey;
        private int _holdWriteNumber = 1;
        private int _held;
        private TaskCompletionSource? _entered;
        private Task? _release;
        internal TaskCompletionSource WriteCanceled { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource WriteCommitted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private string? _failDeleteKey;
        private Exception? _failDeleteError;

        internal void HoldFirstWriteFor(
            ZLinkStoreKey key,
            TaskCompletionSource entered,
            Task release
        ) => HoldWriteNumberFor(key, 1, entered, release);

        internal void HoldWriteNumberFor(
            ZLinkStoreKey key,
            int writeNumber,
            TaskCompletionSource entered,
            Task release
        )
        {
            lock (_gate)
            {
                _holdKey = key.Value;
                _holdWriteNumber = writeNumber;
                _held = 0;
                _entered = entered;
                _release = release;
            }
        }

        internal void FailDeleteFor(ZLinkStoreKey key, Exception error)
        {
            lock (_gate)
            {
                _failDeleteKey = key.Value;
                _failDeleteError = error;
            }
        }

        internal void ClearFailDelete()
        {
            lock (_gate)
            {
                _failDeleteKey = null;
                _failDeleteError = null;
            }
        }

        internal int DeleteAttemptCountForKey(ZLinkStoreKey key)
        {
            lock (_gate)
                return _deleteAttempts.GetValueOrDefault(key.Value);
        }

        internal int WriteCountForKey(ZLinkStoreKey key)
        {
            lock (_gate)
                return _writes.GetValueOrDefault(key.Value);
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            TaskCompletionSource? entered = null;
            Task? release = null;
            Exception? failDelete = null;
            lock (_gate)
            {
                foreach (var delete in request.Mutations.OfType<ZLinkStoreMutation.Delete>())
                {
                    _deleteAttempts[delete.Key.Value] =
                        _deleteAttempts.GetValueOrDefault(delete.Key.Value) + 1;
                    if (
                        _failDeleteKey is not null
                        && StringComparer.Ordinal.Equals(_failDeleteKey, delete.Key.Value)
                    )
                        failDelete = _failDeleteError;
                }
                foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
                {
                    var count = _writes.GetValueOrDefault(put.Key.Value) + 1;
                    _writes[put.Key.Value] = count;
                    if (
                        _held == 0
                        && _holdKey is not null
                        && StringComparer.Ordinal.Equals(_holdKey, put.Key.Value)
                        && count == _holdWriteNumber
                    )
                    {
                        _held = 1;
                        entered = _entered;
                        release = _release;
                    }
                }
            }
            if (failDelete is not null)
                throw failDelete;
            if (entered is not null && release is not null)
            {
                entered.TrySetResult();
                try
                {
                    await release.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    WriteCanceled.TrySetResult();
                    throw;
                }
            }
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            // A concurrent metadata update can conflict with the held write. Observe its retry too.
            if (
                result is ZLinkStoreWriteResult.Applied
                && Volatile.Read(ref _held) != 0
                && request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value == _holdKey)
            )
                WriteCommitted.TrySetResult();
            return result;
        }
    }

    private sealed class CreationDeadlineClock(TimeSpan controlledDeadline) : TimeProvider
    {
        private readonly ControllableTimeProvider _controlled = new(DateTimeOffset.UtcNow);

        public override DateTimeOffset GetUtcNow() => _controlled.GetUtcNow();

        public override long GetTimestamp() => _controlled.GetTimestamp();

        public override long TimestampFrequency => _controlled.TimestampFrequency;

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) =>
            period == Timeout.InfiniteTimeSpan
            && dueTime >= controlledDeadline - TimeSpan.FromMilliseconds(5)
            && dueTime <= controlledDeadline + TimeSpan.FromMilliseconds(5)
                ? _controlled.CreateTimer(callback, state, dueTime, period)
                : TimeProvider.System.CreateTimer(callback, state, dueTime, period);

        internal void Advance(TimeSpan delta) => _controlled.Advance(delta);
    }

    private sealed class RelocatableTwoServerHarness : IAsyncDisposable
    {
        internal required ServiceProvider SourceProvider { get; init; }
        internal required ServiceProvider TargetProvider { get; init; }
        internal required ServiceProvider PeerProvider { get; init; }
        internal required IHostedService SourceHosted { get; init; }
        internal required IHostedService TargetHosted { get; init; }
        internal required IHostedService PeerHosted { get; init; }
        internal required ZLinkFrameworkRuntime SourceRuntime { get; init; }
        internal required ZLinkFrameworkRuntime TargetRuntime { get; init; }
        internal required ZLinkFrameworkRuntime PeerRuntime { get; init; }
        internal required RoutingId TargetRid { get; init; }
        internal required RoutingId PeerRid { get; init; }

        internal static async Task<RelocatableTwoServerHarness> StartAsync(
            IZLinkLocationStore targetStore,
            IZLinkLocationStore sharedStore,
            TimeProvider? targetTimeProvider = null
        )
        {
            var suffix = Guid.NewGuid().ToString("N");
            ServiceProvider Build(string ridPrefix, bool server, IZLinkLocationStore store)
            {
                var services = new ServiceCollection();
                services.AddZLinkFramework(options =>
                {
                    options.DisableImplicitHandlerAutoRegistration();
                    options.AddLocationStore(store);
                    options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
                    var node = options
                        .AddRouteMesh(Mesh)
                        .Listen("tcp://127.0.0.1:0")
                        .SetRoutingIdPrefix(ridPrefix)
                        .SetSpotLimit(100);
                    if (server)
                    {
                        node.Objects()
                            .Server()
                            .AddEntrySpot<LookupEntrySpot>()
                            .AddActorFactory<LookupActor, LookupActorFactory>(
                                ActorType,
                                factory => factory.PreserveStateWith<LookupActorRelocationAdapter>()
                            )
                            .AddSpotFactory<LookupUserSpot>(
                                SpotType,
                                factory =>
                                    factory
                                        .StableTypeLimit(100)
                                        .PreserveStateWith<LookupUserSpotRelocationAdapter>()
                            );
                    }
                    else
                    {
                        node.Objects().Client();
                    }
                });
                return services.BuildServiceProvider();
            }

            ServiceProvider? targetProvider = null;
            ServiceProvider? peerProvider = null;
            ServiceProvider? sourceProvider = null;
            IHostedService? targetHosted = null;
            IHostedService? peerHosted = null;
            IHostedService? sourceHosted = null;
            var targetStarted = false;
            var peerStarted = false;
            var sourceStarted = false;
            try
            {
                targetProvider = Build($"adm-target-{suffix}", true, targetStore);
                if (targetTimeProvider is not null)
                    targetProvider
                        .GetRequiredService<ZLinkFrameworkRegistration>()
                        .CreationDeadlineTimeProvider = targetTimeProvider;
                peerProvider = Build($"adm-peer-{suffix}", true, sharedStore);
                sourceProvider = Build($"adm-source-{suffix}", false, sharedStore);

                targetHosted = targetProvider
                    .GetServices<IHostedService>()
                    .Single(static s => s is ZLinkFrameworkHostedService);
                peerHosted = peerProvider
                    .GetServices<IHostedService>()
                    .Single(static s => s is ZLinkFrameworkHostedService);
                sourceHosted = sourceProvider
                    .GetServices<IHostedService>()
                    .Single(static s => s is ZLinkFrameworkHostedService);

                await targetHosted.StartAsync(CancellationToken.None);
                targetStarted = true;
                await peerHosted.StartAsync(CancellationToken.None);
                peerStarted = true;
                await sourceHosted.StartAsync(CancellationToken.None);
                sourceStarted = true;

                var target = targetProvider.GetRequiredService<ZLinkFrameworkRuntime>();
                var peer = peerProvider.GetRequiredService<ZLinkFrameworkRuntime>();
                var source = sourceProvider.GetRequiredService<ZLinkFrameworkRuntime>();

                var targetNode = target.GetSpotNodeRuntime(Mesh).Node;
                var peerNode = peer.GetSpotNodeRuntime(Mesh).Node;
                var sourceNode = source.GetSpotNodeRuntime(Mesh).Node;

                var sourceEndpoint = Assert.IsType<string>(sourceNode.MeshStatus().LocalEndpoint);
                var peerEndpoint = Assert.IsType<string>(peerNode.MeshStatus().LocalEndpoint);
                var targetRid = targetNode.RoutingId;
                var peerRid = peerNode.RoutingId;
                var sourceRid = sourceNode.RoutingId;

                targetNode.ConnectPeer(sourceRid, sourceEndpoint);
                targetNode.ConnectPeer(peerRid, peerEndpoint);
                peerNode.ConnectPeer(sourceRid, sourceEndpoint);

                using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                while (
                    sourceNode.MeshStatus().AdmittedPeerCount < 2
                    || targetNode.MeshStatus().AdmittedPeerCount < 2
                    || peerNode.MeshStatus().AdmittedPeerCount < 2
                    || targetProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
                        != ZLinkFrameworkRuntimeState.Serving
                    || peerProvider.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
                        != ZLinkFrameworkRuntimeState.Serving
                )
                    await Task.Delay(10, wait.Token);

                var repository = new ZLinkProviderLocationRepository(sharedStore);
                while (true)
                {
                    var nodes = (
                        await repository.ListMeshNodesAsync(
                            Mesh,
                            new ZLinkPageRequest(100),
                            wait.Token
                        )
                    ).Items;
                    if (
                        nodes.Any(item =>
                            item.Rid == targetRid
                            && item.State == ZLinkFrameworkRuntimeState.Serving
                        )
                        && nodes.Any(item =>
                            item.Rid == peerRid && item.State == ZLinkFrameworkRuntimeState.Serving
                        )
                    )
                        break;
                    await Task.Delay(10, wait.Token);
                }

                return new RelocatableTwoServerHarness
                {
                    SourceProvider = sourceProvider,
                    TargetProvider = targetProvider,
                    PeerProvider = peerProvider,
                    SourceHosted = sourceHosted,
                    TargetHosted = targetHosted,
                    PeerHosted = peerHosted,
                    SourceRuntime = source,
                    TargetRuntime = target,
                    PeerRuntime = peer,
                    TargetRid = targetRid,
                    PeerRid = peerRid,
                };
            }
            catch
            {
                await StopIfStartedAsync(sourceStarted ? sourceHosted : null);
                await StopIfStartedAsync(targetStarted ? targetHosted : null);
                await StopIfStartedAsync(peerStarted ? peerHosted : null);
                await DisposeIfCreatedAsync(sourceProvider);
                await DisposeIfCreatedAsync(targetProvider);
                await DisposeIfCreatedAsync(peerProvider);
                throw;
            }

            static async Task StopIfStartedAsync(IHostedService? hosted)
            {
                if (hosted is null)
                    return;
                try
                {
                    await hosted.StopAsync(CancellationToken.None);
                }
                catch
                {
                    // Cleanup preserves the original startup exception.
                }
            }

            static async Task DisposeIfCreatedAsync(ServiceProvider? provider)
            {
                if (provider is null)
                    return;
                try
                {
                    await provider.DisposeAsync();
                }
                catch
                {
                    // Cleanup preserves the original startup exception.
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await SourceHosted.StopAsync(CancellationToken.None);
            await TargetHosted.StopAsync(CancellationToken.None);
            await PeerHosted.StopAsync(CancellationToken.None);
            await SourceProvider.DisposeAsync();
            await TargetProvider.DisposeAsync();
            await PeerProvider.DisposeAsync();
        }
    }
}
