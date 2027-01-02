using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Systems.Zlink;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ActorCommittedJoinAdoptionTests
{
    private const string MeshName = "join-pub-recovery";
    private const string ActorType = "recovery-player";
    private const string SpotType = "recovery-room";
    private const string SourceSpotType = "recovery-room-source";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    private static ZLinkStoreKey ActorMetaKey(string actorId) =>
        ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );

    private static string? RelocationPhase(ReadOnlyMemory<byte> bytes)
    {
        try
        {
            using var doc = JsonDocument.Parse(bytes);
            if (
                doc.RootElement.TryGetProperty("aggregate", out var aggregate)
                && aggregate.ValueKind == JsonValueKind.Object
                && aggregate.TryGetProperty("relocation", out var relocation)
                && relocation.ValueKind == JsonValueKind.Object
                && relocation.TryGetProperty("phase", out var phase)
                && phase.ValueKind == JsonValueKind.String
            )
                return phase.GetString();
            return null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static bool HasVersionCondition(ZLinkStoreWriteRequest request, ZLinkStoreKey key) =>
        request.Conditions.Any(c => c is ZLinkStoreCondition.Version v && v.Key == key);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Cross_node_join_adopts_committed_authority_on_target(bool deferFirstRead)
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var injected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedCount = 0;
        var completionCount = 0;
        var readsAfterCommitAtJoin = -1;
        var ownedAtJoin = false;
        var faultFiredAfterJoin = false;
        ZLinkFrameworkRuntime? targetRuntime = null;
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead,
            static () => new IOException("Transient location store failure."),
            injected,
            joined
        );
        var state = new RecoveryState
        {
            OnJoinedActor = async nodeName =>
            {
                if (!string.Equals(nodeName, "target", StringComparison.Ordinal))
                    return;
                Interlocked.Increment(ref joinedCount);
                Volatile.Write(ref readsAfterCommitAtJoin, targetStore.ReadsAfterCommit);
                ownedAtJoin =
                    targetRuntime?.LocationLifecycle is { } lifecycle
                    && await lifecycle.ActorOwnership.OwnsActorAsync(
                        ZLinkActorId.FromBoundary(actorId, nameof(actorId))
                    );
                joined.TrySetResult();
            },
            OnJoinCompleted = (_, c) =>
            {
                Interlocked.Increment(ref completionCount);
                completion.TrySetResult(c);
            },
        };

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true
        );
        targetRuntime = target.Runtime;
        await WaitForPeersAsync(source, target);

        var room = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);

        await joined.Task.WaitAsync(Wait);
        Assert.Equal(0, Volatile.Read(ref readsAfterCommitAtJoin));
        Assert.True(ownedAtJoin);

        await injected.Task.WaitAsync(Wait);
        faultFiredAfterJoin = targetStore.FaultFiredAfterJoin;
        if (deferFirstRead)
            Assert.True(faultFiredAfterJoin);

        var received = await completion.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(received);

        var probe = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(7))
            .Timeout(Wait)
            .Async<int>();
        Assert.Equal(7, probe);

        await WaitUntilAsync(
            async () =>
            {
                var read = await shared.ReadAsync(actorRow);
                return read is ZLinkStoreReadResult.Found found
                    && RelocationPhase(found.Value.Bytes) is null;
            },
            "Actor relocation phase did not normalize after committed join adoption."
        );
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));
    }

    [Fact]
    public async Task Committed_join_adoption_resumes_when_execution_reopens_without_duplicate_cutover()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var targetTime = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var renewInterval = TimeSpan.FromSeconds(5);
        var renewTimeout = TimeSpan.FromSeconds(3);
        var stalledAfterCommit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var renewalHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRenewal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaseRenewedDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var executionOpenedDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var ackDeferred = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedCount = 0;
        var completionCount = 0;
        var executionOpenedAfterStall = 0;
        var leaseRenewedCount = 0;
        var openDuringLeaseRenewal = true;
        var allowProbeAck = 0;
        var armConfirmationHold = 0;
        object? expectedSourceConnection = null;
        var sourceNewsConnections =
            new ConcurrentDictionary<ZLinkExecutionRight.PeerConnection, ZLinkStoreId>();
        var deferredProbeAcks = new ConcurrentQueue<(long Confirmation, Action Replay)>();
        ZLinkStoreKey? targetOwnerKey = null;
        var state = new RecoveryState
        {
            OnJoinedActor = nodeName =>
            {
                if (string.Equals(nodeName, "target", StringComparison.Ordinal))
                    Interlocked.Increment(ref joinedCount);
                return ValueTask.CompletedTask;
            },
            OnJoinCompleted = (_, c) =>
            {
                Interlocked.Increment(ref completionCount);
                completion.TrySetResult(c);
            },
        };
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Unused"),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            onCommitted: () =>
            {
                Volatile.Write(ref armConfirmationHold, 1);
                targetTime.AdvanceMonotonicWithoutTimers(
                    renewInterval + renewTimeout + TimeSpan.FromTicks(1)
                );
                stalledAfterCommit.TrySetResult();
                return ValueTask.CompletedTask;
            },
            onWriteAfterCommit: async request =>
            {
                if (
                    targetOwnerKey is { } ownerKey
                    && request.Mutations.Any(m =>
                        m is ZLinkStoreMutation.Put put && put.Key == ownerKey
                    )
                )
                {
                    renewalHeld.TrySetResult();
                    await releaseRenewal.Task.WaitAsync(Wait);
                }
            }
        );

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true,
            timeProvider: targetTime,
            ownerLeaseRenewInterval: renewInterval,
            ownerLeaseRenewTimeout: renewTimeout
        );
        var targetLocations = target.Services.GetRequiredService<ZLinkLocationRuntime>();
        targetOwnerKey = ZLinkProviderLocationRepository.OwnerKey(targetLocations.OwnerId);

        var targetMeshNode = Assert
            .IsType<Zlink.Framework.Runtime.Backend.DotNet.Wrappers.ZLinkBackendSpotNodeWrapper>(
                target.Runtime.GetMeshNodeRuntime(MeshName).Node
            )
            .NativeNode;
        var originalProbeAck = targetMeshNode.ProbeAcknowledgedCallback!;
        targetMeshNode.ProbeAcknowledgedCallback = (connection, confirmation, news) =>
        {
            var isConfirmed = confirmation != ZLinkExecutionRight.NoConfirmation;
            if (
                isConfirmed
                && Volatile.Read(ref armConfirmationHold) != 0
                && Volatile.Read(ref allowProbeAck) == 0
                && Volatile.Read(ref expectedSourceConnection)
                    is ZLinkExecutionRight.PeerConnection expected
                && connection == expected
                && targetLocations.ExecutionRight.Snapshot().Confirmation is { } pending
                && confirmation == pending.Number
            )
            {
                deferredProbeAcks.Enqueue(
                    (confirmation, () => originalProbeAck(connection, confirmation, news))
                );
                ackDeferred.TrySetResult();
                return;
            }
            originalProbeAck(connection, confirmation, news);
            if (
                !isConfirmed
                && connection.Node == source.LocalNodeRid
                && news is { } peerNews
                && targetLocations.ExecutionRight.CurrentStoreId is { } storeId
                && peerNews.StoreId == storeId
            )
            {
                sourceNewsConnections[connection] = peerNews.StoreId;
            }
        };

        await WaitForPeersAsync(source, target);
        ZLinkExecutionRight.PeerConnection sourceConnection = default;
        await WaitUntilAsync(
            () =>
            {
                var currentGeneration = targetMeshNode
                    .ObservePeerRoute(source.LocalNodeRid)
                    .ReadyGeneration;
                var currentStoreId = targetLocations.ExecutionRight.CurrentStoreId;
                var candidate = new ZLinkExecutionRight.PeerConnection(
                    source.LocalNodeRid,
                    currentGeneration
                );
                if (
                    currentGeneration != 0
                    && currentStoreId is { } storeId
                    && sourceNewsConnections.TryGetValue(candidate, out var ackStoreId)
                    && ackStoreId == storeId
                )
                {
                    sourceConnection = candidate;
                    return ValueTask.FromResult(true);
                }
                return ValueTask.FromResult(false);
            },
            "Target did not process a normal probe acknowledgment with matching Store ID for the current source connection."
        );
        Volatile.Write(ref expectedSourceConnection, sourceConnection);

        var room = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

        targetLocations.OwnerLeaseRenewed += _ =>
        {
            Volatile.Write(ref openDuringLeaseRenewal, target.Runtime.IsOwnerAdmissionOpen);
            Interlocked.Increment(ref leaseRenewedCount);
            leaseRenewedDone.TrySetResult();
        };
        targetLocations.ExecutionOpened += () =>
        {
            Interlocked.Increment(ref executionOpenedAfterStall);
            executionOpenedDone.TrySetResult();
        };

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);

        await stalledAfterCommit.Task.WaitAsync(Wait);
        var standalone = target.Runtime.StandaloneActorRelocationRuntime;
        await WaitUntilAsync(
            () =>
                ValueTask.FromResult(
                    standalone._targetAttempts.Values.FirstOrDefault()?.Stage is { } s
                        && s.AuthorityPublished
                        && s.RemoteJoinRequest is not null
                ),
            "Committed target stage was not retained while execution right was closed."
        );

        var slot = Assert.Single(standalone._targetAttempts.Values);
        await slot.RunAsync(() => ValueTask.CompletedTask);
        var stage = slot.Stage!;
        Assert.True(stage.AuthorityPublished);
        // The production heartbeat woke on rule 4 stall detection and is held at its renewal write.
        await renewalHeld.Task.WaitAsync(Wait);
        Assert.False(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, Volatile.Read(ref joinedCount));
        Assert.Equal(0, Volatile.Read(ref completionCount));
        Assert.False(
            await target.Runtime.LocationLifecycle!.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );
        Assert.Equal(
            0,
            target
                .Runtime.GetSpotNodeRuntime(MeshName, target.LocalNodeRid)
                .ActivationAdmission.Active
        );

        // Keep rule 4 peer confirmation pending while OwnerLeaseRenewed completes, so
        // renewal runs while execution right is still closed.
        var pendingConfirmation = Assert.IsType<ZLinkExecutionRight.Confirmation>(
            targetLocations.ExecutionRight.PendingConfirmation
        );
        Assert.Contains(sourceConnection, pendingConfirmation.Unanswered);
        releaseRenewal.SetResult();
        await leaseRenewedDone.Task.WaitAsync(Wait);
        Assert.False(Volatile.Read(ref openDuringLeaseRenewal));
        Assert.False(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, Volatile.Read(ref executionOpenedAfterStall));
        Assert.Equal(0, Volatile.Read(ref joinedCount));
        Assert.Equal(0, Volatile.Read(ref completionCount));
        Assert.False(standalone._targetAttempts.IsEmpty);
        await ackDeferred.Task.WaitAsync(Wait);
        var leaseRenewedBeforeOpen = Volatile.Read(ref leaseRenewedCount);

        // Deliver the pending peer confirmation so ExecutionOpened reopens execution and resumes adoption.
        Volatile.Write(ref allowProbeAck, 1);
        while (deferredProbeAcks.TryDequeue(out var replayAck))
        {
            Assert.Equal(pendingConfirmation.Number, replayAck.Confirmation);
            replayAck.Replay();
        }
        await executionOpenedDone.Task.WaitAsync(Wait);
        Assert.True(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(1, Volatile.Read(ref executionOpenedAfterStall));

        var received = await completion.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(received);

        var probe = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(7))
            .Timeout(Wait)
            .Async<int>();
        Assert.Equal(7, probe);

        await WaitUntilAsync(
            async () =>
            {
                var read = await shared.ReadAsync(actorRow);
                return read is ZLinkStoreReadResult.Found found
                    && RelocationPhase(found.Value.Bytes) is null
                    && standalone._targetAttempts.IsEmpty;
            },
            "Actor relocation stage or authority row did not settle after execution reopen."
        );
        Assert.Equal(leaseRenewedBeforeOpen, Volatile.Read(ref leaseRenewedCount));
        Assert.Equal(1, Volatile.Read(ref executionOpenedAfterStall));
        Assert.Equal(
            0,
            target
                .Runtime.GetSpotNodeRuntime(MeshName, target.LocalNodeRid)
                .ActivationAdmission.Active
        );
        Assert.Equal(0, target.Runtime.DrainAdmission.SnapshotActorAdmissions().ActiveCount);
        Assert.True(
            await target.Runtime.LocationLifecycle.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));
    }

    [Fact]
    public async Task Committed_join_adoption_resumes_on_owner_lease_renewal_while_execution_is_open()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var targetTime = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var renewInterval = TimeSpan.FromSeconds(5);
        var renewTimeout = TimeSpan.FromSeconds(3);
        var pausedAfterCommit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var leaseRenewedDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedCount = 0;
        var completionCount = 0;
        var executionOpenedCount = 0;
        var leaseRenewedCount = 0;
        ZLinkFrameworkRuntime? targetRuntime = null;
        var state = new RecoveryState
        {
            OnJoinedActor = nodeName =>
            {
                if (string.Equals(nodeName, "target", StringComparison.Ordinal))
                    Interlocked.Increment(ref joinedCount);
                return ValueTask.CompletedTask;
            },
            OnJoinCompleted = (_, c) =>
            {
                Interlocked.Increment(ref completionCount);
                completion.TrySetResult(c);
            },
        };
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Unused"),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            onCommitted: async () =>
            {
                await targetRuntime!.LocationLifecycle!.ActorOwnership.PauseBackgroundWorkAsync();
                pausedAfterCommit.TrySetResult();
            }
        );

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true,
            timeProvider: targetTime,
            ownerLeaseRenewInterval: renewInterval,
            ownerLeaseRenewTimeout: renewTimeout
        );
        targetRuntime = target.Runtime;
        var targetLocations = target.Services.GetRequiredService<ZLinkLocationRuntime>();
        await WaitForPeersAsync(source, target);

        var room = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

        targetLocations.ExecutionOpened += () => Interlocked.Increment(ref executionOpenedCount);
        targetLocations.OwnerLeaseRenewed += _ =>
        {
            Interlocked.Increment(ref leaseRenewedCount);
            leaseRenewedDone.TrySetResult();
        };

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);

        await pausedAfterCommit.Task.WaitAsync(Wait);
        var standalone = target.Runtime.StandaloneActorRelocationRuntime;
        await WaitUntilAsync(
            () =>
                ValueTask.FromResult(
                    standalone._targetAttempts.Values.FirstOrDefault()?.Stage is { } s
                        && s.AuthorityPublished
                        && s.RemoteJoinRequest is not null
                ),
            "Committed target stage was not retained before adoption completed."
        );

        var slot = Assert.Single(standalone._targetAttempts.Values);
        await slot.RunAsync(() => ValueTask.CompletedTask);
        Assert.True(slot.Stage!.AuthorityPublished);
        Assert.True(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, Volatile.Read(ref executionOpenedCount));
        Assert.Equal(0, Volatile.Read(ref leaseRenewedCount));
        Assert.Equal(0, Volatile.Read(ref joinedCount));
        Assert.Equal(0, Volatile.Read(ref completionCount));
        Assert.False(
            await target.Runtime.LocationLifecycle!.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );

        await target.Runtime.LocationLifecycle.ActorOwnership.ResumeBackgroundWorkAsync();
        Assert.True(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, Volatile.Read(ref executionOpenedCount));
        Assert.Equal(0, Volatile.Read(ref leaseRenewedCount));
        Assert.Equal(0, Volatile.Read(ref joinedCount));
        Assert.Equal(0, Volatile.Read(ref completionCount));

        // Advance only by renewInterval (< renewInterval + renewTimeout) so rule 4 does not
        // close execution right; resumption comes from OwnerLeaseRenewed.
        targetTime.Advance(renewInterval);
        await leaseRenewedDone.Task.WaitAsync(Wait);
        Assert.True(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, Volatile.Read(ref executionOpenedCount));

        var received = await completion.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(received);

        var probe = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(7))
            .Timeout(Wait)
            .Async<int>();
        Assert.Equal(7, probe);

        await WaitUntilAsync(
            async () =>
            {
                var read = await shared.ReadAsync(actorRow);
                return read is ZLinkStoreReadResult.Found found
                    && RelocationPhase(found.Value.Bytes) is null
                    && standalone._targetAttempts.IsEmpty;
            },
            "Actor relocation stage or authority row did not settle after owner lease renewal."
        );
        Assert.True(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, Volatile.Read(ref executionOpenedCount));
        Assert.Equal(1, Volatile.Read(ref leaseRenewedCount));
        Assert.Equal(
            0,
            target
                .Runtime.GetSpotNodeRuntime(MeshName, target.LocalNodeRid)
                .ActivationAdmission.Active
        );
        Assert.Equal(0, target.Runtime.DrainAdmission.SnapshotActorAdmissions().ActiveCount);
        Assert.True(
            await target.Runtime.LocationLifecycle.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));
    }

    [Fact]
    public async Task Committed_join_adoption_resumes_on_repeated_cutover_request()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var targetTime = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var pausedAfterCommit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedCount = 0;
        var completionCount = 0;
        var executionOpenedCount = 0;
        var leaseRenewedCount = 0;
        ZLinkFrameworkRuntime? targetRuntime = null;
        var state = new RecoveryState
        {
            OnJoinedActor = nodeName =>
            {
                if (string.Equals(nodeName, "target", StringComparison.Ordinal))
                    Interlocked.Increment(ref joinedCount);
                return ValueTask.CompletedTask;
            },
            OnJoinCompleted = (_, c) =>
            {
                Interlocked.Increment(ref completionCount);
                completion.TrySetResult(c);
            },
        };
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Unused"),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            onCommitted: async () =>
            {
                await targetRuntime!.LocationLifecycle!.ActorOwnership.PauseBackgroundWorkAsync();
                pausedAfterCommit.TrySetResult();
            }
        );

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true,
            timeProvider: targetTime
        );
        targetRuntime = target.Runtime;
        var targetLocations = target.Services.GetRequiredService<ZLinkLocationRuntime>();
        await WaitForPeersAsync(source, target);

        var room = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

        targetLocations.ExecutionOpened += () => Interlocked.Increment(ref executionOpenedCount);
        targetLocations.OwnerLeaseRenewed += _ => Interlocked.Increment(ref leaseRenewedCount);

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);

        await pausedAfterCommit.Task.WaitAsync(Wait);
        var standalone = target.Runtime.StandaloneActorRelocationRuntime;
        await WaitUntilAsync(
            () =>
                ValueTask.FromResult(
                    standalone._targetAttempts.Values.FirstOrDefault()?.Stage is { } s
                        && s.AuthorityPublished
                        && s.RemoteJoinRequest is not null
                ),
            "Committed target stage was not retained before adoption completed."
        );

        var slot = Assert.Single(standalone._targetAttempts.Values);
        await slot.RunAsync(() => ValueTask.CompletedTask);
        var stage = slot.Stage!;
        Assert.True(stage.AuthorityPublished);
        Assert.Equal(0, Volatile.Read(ref joinedCount));
        Assert.Equal(0, Volatile.Read(ref completionCount));
        Assert.False(
            await target.Runtime.LocationLifecycle!.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );
        var duplicateCutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
            stage.Prepare.RelocationId,
            stage.Prepare.TargetAttemptGeneration,
            stage.Prepare.Coordinator,
            ZLinkRelocationRole.Source,
            stage.Prepare.Object,
            0,
            ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum([])
        );

        // ResumeBackgroundWorkAsync does not emit a resumption signal, so resumption below
        // comes from the repeated cutover request.
        await target.Runtime.LocationLifecycle.ActorOwnership.ResumeBackgroundWorkAsync();
        Assert.Equal(0, Volatile.Read(ref executionOpenedCount));
        Assert.Equal(0, Volatile.Read(ref leaseRenewedCount));
        Assert.Equal(0, Volatile.Read(ref joinedCount));
        Assert.Equal(0, Volatile.Read(ref completionCount));

        await standalone.CutoverTargetAsync(
            duplicateCutover,
            source.LocalNodeRid,
            CancellationToken.None
        );

        var received = await completion.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(received);

        var probe = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(7))
            .Timeout(Wait)
            .Async<int>();
        Assert.Equal(7, probe);

        await WaitUntilAsync(
            async () =>
            {
                var read = await shared.ReadAsync(actorRow);
                return read is ZLinkStoreReadResult.Found found
                    && RelocationPhase(found.Value.Bytes) is null
                    && standalone._targetAttempts.IsEmpty;
            },
            "Actor relocation stage or authority row did not settle after duplicate cutover."
        );
        Assert.Equal(0, Volatile.Read(ref executionOpenedCount));
        Assert.Equal(0, Volatile.Read(ref leaseRenewedCount));
        Assert.Equal(
            0,
            target
                .Runtime.GetSpotNodeRuntime(MeshName, target.LocalNodeRid)
                .ActivationAdmission.Active
        );
        Assert.Equal(0, target.Runtime.DrainAdmission.SnapshotActorAdmissions().ActiveCount);
        Assert.True(
            await target.Runtime.LocationLifecycle.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));
    }

    [Fact]
    public async Task Repeated_cutover_during_completion_normalization_completes_once()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var normalizationEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseNormalization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinRequestEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoinRequest = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedCount = 0;
        var completionCount = 0;
        var state = new RecoveryState
        {
            BeforeTargetActorJoin = async () =>
            {
                joinRequestEntered.TrySetResult();
                await releaseJoinRequest.Task.WaitAsync(Wait);
            },
            OnJoinedActor = nodeName =>
            {
                if (string.Equals(nodeName, "target", StringComparison.Ordinal))
                    Interlocked.Increment(ref joinedCount);
                return ValueTask.CompletedTask;
            },
            OnJoinCompleted = (_, c) =>
            {
                Interlocked.Increment(ref completionCount);
                completion.TrySetResult(c);
            },
        };
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Unused"),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            onNormalizationWrite: async () =>
            {
                normalizationEntered.TrySetResult();
                await releaseNormalization.Task.WaitAsync(Wait);
            }
        );

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true
        );
        await WaitForPeersAsync(source, target);

        var room = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);
        // Spec 03-spot-actor/05-spot-actor-membership §4.2 step 7: normalization runs
        // asynchronously after Accepted/dispatch open when a request is accepted during Join.
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        await joinRequestEntered.Task.WaitAsync(Wait);
        var savedProbe = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(99))
            .Timeout(Wait)
            .Async<int>()
            .AsTask();
        await WaitUntilAsync(
            async () =>
                await sourceState.Handoff._lane.RunAsync(() =>
                    sourceState.Handoff._frames.Count != 0
                ),
            "Saved request was not captured during Join."
        );
        releaseJoinRequest.SetResult();

        await normalizationEntered.Task.WaitAsync(Wait);
        var received = await completion.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(received);

        var standalone = target.Runtime.StandaloneActorRelocationRuntime;
        var slot = Assert.Single(standalone._targetAttempts.Values);
        var stage = slot.Stage!;
        Assert.True(stage.AuthorityPublished);
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));

        var duplicateCutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
            stage.Prepare.RelocationId,
            stage.Prepare.TargetAttemptGeneration,
            stage.Prepare.Coordinator,
            ZLinkRelocationRole.Source,
            stage.Prepare.Object,
            0,
            ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum([])
        );
        // Admissions is guaranteed to be in Completing while normalization write is held.
        await standalone.CutoverTargetAsync(
            duplicateCutover,
            source.LocalNodeRid,
            CancellationToken.None
        );
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));
        Assert.False(standalone._targetAttempts.IsEmpty);

        releaseNormalization.SetResult();
        Assert.Equal(99, await savedProbe.WaitAsync(Wait));

        await WaitUntilAsync(
            async () =>
            {
                var read = await shared.ReadAsync(actorRow);
                return read is ZLinkStoreReadResult.Found found
                    && RelocationPhase(found.Value.Bytes) is null
                    && standalone._targetAttempts.IsEmpty;
            },
            "Actor relocation stage or authority row did not settle after releasing normalization."
        );
        var probe = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(7))
            .Timeout(Wait)
            .Async<int>();
        Assert.Equal(7, probe);
        Assert.Equal(
            0,
            target
                .Runtime.GetSpotNodeRuntime(MeshName, target.LocalNodeRid)
                .ActivationAdmission.Active
        );
        Assert.Equal(0, target.Runtime.DrainAdmission.SnapshotActorAdmissions().ActiveCount);
        Assert.True(
            await target.Runtime.LocationLifecycle!.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));
    }

    [Fact]
    public async Task Repeated_cutover_after_normalized_steady_authority_completes_once()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var normalizationEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseNormalization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var activatedReadCaptured = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseActivatedRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinRequestEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseJoinRequest = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedCount = 0;
        var completionCount = 0;
        var state = new RecoveryState
        {
            BeforeTargetActorJoin = async () =>
            {
                joinRequestEntered.TrySetResult();
                await releaseJoinRequest.Task.WaitAsync(Wait);
            },
            OnJoinedActor = nodeName =>
            {
                if (string.Equals(nodeName, "target", StringComparison.Ordinal))
                    Interlocked.Increment(ref joinedCount);
                return ValueTask.CompletedTask;
            },
            OnJoinCompleted = (_, c) =>
            {
                Interlocked.Increment(ref completionCount);
                completion.TrySetResult(c);
            },
        };
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Unused"),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            onNormalizationWrite: async () =>
            {
                normalizationEntered.TrySetResult();
                await releaseNormalization.Task.WaitAsync(Wait);
            },
            holdNormalizationPhase: "completed",
            onActivatedReadCaptured: async () =>
            {
                activatedReadCaptured.TrySetResult();
                await releaseActivatedRead.Task.WaitAsync(Wait);
            }
        );

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true
        );
        await WaitForPeersAsync(source, target);

        var room = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);
        // Spec 03-spot-actor/05-spot-actor-membership §4.2 step 7: normalization runs
        // asynchronously after Accepted/dispatch open when a request is accepted during Join.
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        await joinRequestEntered.Task.WaitAsync(Wait);
        var savedProbe = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(99))
            .Timeout(Wait)
            .Async<int>()
            .AsTask();
        await WaitUntilAsync(
            async () =>
                await sourceState.Handoff._lane.RunAsync(() =>
                    sourceState.Handoff._frames.Count != 0
                ),
            "Saved request was not captured during Join."
        );
        releaseJoinRequest.SetResult();

        await normalizationEntered.Task.WaitAsync(Wait);
        var received = await completion.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(received);

        var standalone = target.Runtime.StandaloneActorRelocationRuntime;
        var slot = Assert.Single(standalone._targetAttempts.Values);
        var stage = slot.Stage!;
        Assert.True(stage.AuthorityPublished);
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));

        var duplicateCutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
            stage.Prepare.RelocationId,
            stage.Prepare.TargetAttemptGeneration,
            stage.Prepare.Coordinator,
            ZLinkRelocationRole.Source,
            stage.Prepare.Object,
            0,
            ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum([])
        );

        // Hold the duplicate cutover right after its first read obtains an Activated snapshot.
        targetStore.ArmNextActivatedReadHold();
        var duplicateCutoverTask = standalone
            .CutoverTargetAsync(duplicateCutover, source.LocalNodeRid, CancellationToken.None)
            .AsTask();
        await activatedReadCaptured.Task.WaitAsync(Wait);

        // Let normalization write the steady row and remove the target stage before releasing the read.
        // The held duplicate cutover retains an AttemptLease reference on the slot until it returns.
        releaseNormalization.SetResult();
        await WaitUntilAsync(
            async () =>
            {
                var read = await shared.ReadAsync(actorRow);
                return read is ZLinkStoreReadResult.Found found
                    && RelocationPhase(found.Value.Bytes) is null
                    && slot.Stage is null;
            },
            "Actor relocation stage or authority row did not settle before releasing duplicate cutover read."
        );

        releaseActivatedRead.SetResult();
        await duplicateCutoverTask.WaitAsync(Wait);
        Assert.True(standalone._targetAttempts.IsEmpty);
        Assert.Equal(99, await savedProbe.WaitAsync(Wait));

        var probe = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new ProbeActor(7))
            .Timeout(Wait)
            .Async<int>();
        Assert.Equal(7, probe);
        Assert.Equal(
            0,
            target
                .Runtime.GetSpotNodeRuntime(MeshName, target.LocalNodeRid)
                .ActivationAdmission.Active
        );
        Assert.Equal(0, target.Runtime.DrainAdmission.SnapshotActorAdmissions().ActiveCount);
        Assert.True(
            await target.Runtime.LocationLifecycle!.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(actorId, nameof(actorId))
            )
        );
        Assert.Equal(1, Volatile.Read(ref joinedCount));
        Assert.Equal(1, Volatile.Read(ref completionCount));
    }

    // Location runtime §5.1:
    // same-owner lease recovery renews the claimed MeshNode descriptor under the same OwnerId.
    [Fact]
    public async Task Same_owner_lease_recovery_after_draining_publish_renews_instead_of_conflicting()
    {
        var storeTime = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var shared = new ZLinkInMemoryLocationStore(storeTime);
        var time = new ControllableTimeProvider(storeTime.GetUtcNow());
        var renewInterval = TimeSpan.FromSeconds(5);
        var renewTimeout = TimeSpan.FromSeconds(3);
        var state = new RecoveryState();
        var renewalHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRenewal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var gatedStore = new OwnerLeaseWriteGateStore(shared, renewalHeld, releaseRenewal);

        await using var host = await RecoveryHost.StartAsync(
            "target",
            gatedStore,
            state,
            hostsRoom: true,
            timeProvider: time,
            ownerLeaseRenewInterval: renewInterval,
            ownerLeaseRenewTimeout: renewTimeout
        );
        try
        {
            var locations = host.Services.GetRequiredService<ZLinkLocationRuntime>();
            var api = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var autoConnect = host.Services.GetRequiredService<ZLinkLocationAutoConnectHost>();
            var originalOwner = locations.OwnerToken;
            var ownerKey = ZLinkProviderLocationRepository.OwnerKey(originalOwner.OwnerId);

            var originalSubmit = locations.SubmitRecoveryDescriptorsAsync;
            Assert.NotNull(originalSubmit);
            var drainingPublishedBeforeRecovery = false;
            locations.SubmitRecoveryDescriptorsAsync = async token =>
            {
                Assert.False(host.Runtime.IsOwnerAdmissionOpen);
                if (!drainingPublishedBeforeRecovery)
                {
                    drainingPublishedBeforeRecovery = true;
                    Assert.True(await autoConnect.MarkDrainingAsync(token));
                }
                return await originalSubmit(token);
            };

            var leaseRenewed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            locations.OwnerLeaseRenewed += _ => leaseRenewed.TrySetResult();
            locations.OwnerLeaseRenewalFailed += () =>
                leaseRenewed.TrySetException(
                    new InvalidOperationException("Owner lease renewal failed.")
                );

            gatedStore.Arm(ownerKey);
            storeTime.Advance(TimeSpan.FromSeconds(30));
            time.AdvanceMonotonicWithoutTimers(
                renewInterval + renewTimeout + TimeSpan.FromTicks(1)
            );
            Assert.False(host.Runtime.IsOwnerAdmissionOpen);
            await renewalHeld.Task.WaitAsync(Wait);
            Assert.False(host.Runtime.IsOwnerAdmissionOpen);

            gatedStore.Disarm();
            releaseRenewal.TrySetResult();
            await leaseRenewed.Task.WaitAsync(Wait);
            Assert.True(drainingPublishedBeforeRecovery);
            Assert.Equal(originalOwner.OwnerId, locations.OwnerToken.OwnerId);
            Assert.True(locations.OwnerToken.LeaseGeneration > originalOwner.LeaseGeneration);
            Assert.True(host.Runtime.IsOwnerAdmissionOpen);

            var shutdown = await api.ShutdownAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdown.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, shutdown.Reason);
        }
        finally
        {
            gatedStore.Disarm();
            releaseRenewal.TrySetResult();
        }
    }

    // Common relocation §4.4, Host relocation §14 step 3:
    // an already-committed target handoff resumes adoption after the shutdown seal
    // once the target owner lease reopens, without adopting while the lease is closed.
    [Fact]
    public async Task Committed_join_adoption_resumes_after_shutdown_seal_when_owner_lease_reopens()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var targetTime = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var renewInterval = TimeSpan.FromSeconds(5);
        var renewTimeout = TimeSpan.FromSeconds(3);
        var stalledAfterCommit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRenewal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ZLinkStoreKey? targetOwnerKey = null;
        var joinedCount = 0;
        var completionCount = 0;
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Unused"),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            joined,
            onCommitted: () =>
            {
                targetTime.AdvanceMonotonicWithoutTimers(
                    renewInterval + renewTimeout + TimeSpan.FromTicks(1)
                );
                stalledAfterCommit.TrySetResult();
                return ValueTask.CompletedTask;
            },
            onWriteAfterCommit: async request =>
            {
                if (
                    targetOwnerKey is { } ownerKey
                    && request.Mutations.Any(m =>
                        m is ZLinkStoreMutation.Put put && put.Key == ownerKey
                    )
                )
                    await releaseRenewal.Task.WaitAsync(Wait);
            }
        );
        var state = new RecoveryState
        {
            OnJoinedActor = nodeName =>
            {
                if (string.Equals(nodeName, "target", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref joinedCount);
                    joined.TrySetResult();
                }
                return ValueTask.CompletedTask;
            },
            OnJoinCompleted = (_, c) =>
            {
                Interlocked.Increment(ref completionCount);
                completion.TrySetResult(c);
            },
        };

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        _ = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true,
            timeProvider: targetTime,
            ownerLeaseRenewInterval: renewInterval,
            ownerLeaseRenewTimeout: renewTimeout
        );
        var targetLocations = target.Services.GetRequiredService<ZLinkLocationRuntime>();
        targetOwnerKey = ZLinkProviderLocationRepository.OwnerKey(targetLocations.OwnerId);
        var targetApi = target.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        await WaitForPeersAsync(source, target);

        _ = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(roomId, SpotType)
            .InMesh(MeshName)
            .Async();

        var scheduled = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(roomId, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled);
        await stalledAfterCommit.Task.WaitAsync(Wait);

        // Owner lease is closed after commit: adoption must remain paused.
        Assert.False(target.Runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, Volatile.Read(ref joinedCount));
        Assert.Equal(0, Volatile.Read(ref completionCount));

        using var clockStop = new CancellationTokenSource();
        var clockPump = Task.Run(async () =>
        {
            while (!clockStop.IsCancellationRequested)
            {
                await Task.Delay(20);
                targetTime.Advance(TimeSpan.FromMilliseconds(20));
            }
        });
        try
        {
            var shutdownTask = targetApi.ShutdownAsync(TimeSpan.FromSeconds(2)).AsTask();
            await WaitUntilAsync(
                () => ValueTask.FromResult(target.Runtime.DrainAdmission.IsTerminallySealed),
                "shutdown admission seal"
            );

            // Still paused while the lease is closed, even after shutdown sealed admissions.
            Assert.Equal(0, Volatile.Read(ref joinedCount));
            Assert.Equal(0, Volatile.Read(ref completionCount));

            releaseRenewal.TrySetResult();

            var result = await shutdownTask.WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
            Assert.Equal(1, Volatile.Read(ref joinedCount));
            Assert.Equal(1, Volatile.Read(ref completionCount));
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(await completion.Task.WaitAsync(Wait));
        }
        finally
        {
            releaseRenewal.TrySetResult();
            clockStop.Cancel();
            await clockPump;
        }
    }

    // Location runtime §8.3, Host relocation §14 step 3:
    // when post-commit Store normalization stops on Shutdown, the target flow
    // terminates without recording completion as succeeded, wakes any waiting
    // Join with ShuttingDown, and releases handoff drain so Shutdown finishes.
    [Fact]
    public async Task Shutdown_completes_when_post_commit_normalization_stops_and_fails_waiting_join_with_shutting_down()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var room1Id = $"jp-room1-{Guid.NewGuid():N}";
        var room2Id = $"jp-room2-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var firstFailureInjected = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstCompletion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondCompletion = new TaskCompletionSource<ZLinkActorJoinCompletion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var normalizationRetryHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseNormalizationRetry = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinedCount = 0;
        var completionCount = 0;
        var writes = new ConcurrentQueue<string>();
        var steadyWriteAttempts = 0;
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Transient location store failure."),
            firstFailureInjected,
            joined,
            onWriteAfterCommit: async request =>
            {
                if (
                    firstFailureInjected.Task.IsCompleted
                    && request.Mutations.Any(m =>
                        m is ZLinkStoreMutation.Put put
                        && put.Key == actorRow
                        && RelocationPhase(put.Bytes) is null
                    )
                    && Interlocked.Increment(ref steadyWriteAttempts) == 1
                )
                {
                    normalizationRetryHeld.TrySetResult();
                    await releaseNormalizationRetry.Task.WaitAsync(Wait);
                    throw new IOException("Transient location store failure.");
                }
            },
            writes: writes
        );
        var state = new RecoveryState
        {
            OnJoinedActor = nodeName =>
            {
                if (string.Equals(nodeName, "target", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref joinedCount);
                    joined.TrySetResult();
                }
                return ValueTask.CompletedTask;
            },
            OnJoinCompleted = (_, c) =>
            {
                var count = Interlocked.Increment(ref completionCount);
                if (count == 1)
                    firstCompletion.TrySetResult(c);
                else if (count == 2)
                    secondCompletion.TrySetResult(c);
            },
        };

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: true,
            roomSpotType: SourceSpotType
        );
        var createdActor = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, createdActor.Actor.NodeRid);

        await using var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true
        );
        var targetApi = target.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        await WaitForPeersAsync(source, target);

        var room1 = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(room1Id, SpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, room1.Spot.NodeRid);
        var room2 = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(room2Id, SourceSpotType)
            .InMesh(MeshName)
            .Async();
        Assert.Equal(source.LocalNodeRid, room2.Spot.NodeRid);

        var scheduled1 = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(room1Id, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled1);

        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            await firstCompletion.Task.WaitAsync(Wait)
        );
        writes.Enqueue("Accepted");
        try
        {
            await normalizationRetryHeld.Task.WaitAsync(Wait);
        }
        catch (TimeoutException error)
        {
            var row = await shared.ReadAsync(actorRow);
            var phase = row is ZLinkStoreReadResult.Found found
                ? RelocationPhase(found.Value.Bytes) ?? "steady"
                : row.GetType().Name;
            throw new TimeoutException(
                $"Normalization retry missing after Accepted. Phase={phase}, "
                + $"injected={firstFailureInjected.Task.IsCompleted}, attempts={steadyWriteAttempts}, "
                + $"readsAfterCommit={targetStore.ReadsAfterCommit}, writes={string.Join(" -> ", writes)}",
                error
            );
        }

        Assert.Equal(1, Volatile.Read(ref joinedCount));

        // Start a second Join while the first relocation's post-commit normalization is still pending.
        var scheduled2 = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new MoveActor(room2Id, Wait))
            .Timeout(Wait)
            .Async<string>();
        Assert.Equal("scheduled", scheduled2);

        Assert.False(secondCompletion.Task.IsCompleted);

        try
        {
            var shutdownTask = targetApi.ShutdownAsync(TimeSpan.FromSeconds(2)).AsTask();
            releaseNormalizationRetry.TrySetResult();

            var secondResult = Assert.IsType<ZLinkActorJoinCompletion.Failed>(
                await secondCompletion.Task.WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, secondResult.Kind);

            var shutdownResult = await shutdownTask.WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, shutdownResult.Reason);
            Assert.Equal(1, Volatile.Read(ref steadyWriteAttempts));
        }
        finally
        {
            releaseNormalizationRetry.TrySetResult();
        }
    }

    [Fact]
    public void Committed_adoption_read_classification_stops_on_permanent_and_canceled_errors()
    {
        using var active = new CancellationTokenSource();
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new IOException("Temporary read failure."),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new TimeoutException("Read timed out."),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Store unavailable."
                ),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DeadlineExceeded, "Deadline."),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsUnavailable(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsUnavailable(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsUnavailable(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound),
                active.Token
            )
        );
        Assert.True(
            ZLinkLocationStoreFailure.IsUnavailable(
                new InvalidOperationException(
                    "Reply relay was not admitted.",
                    new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
                ),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsUnavailable(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Terminated),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new InvalidOperationException("Provider in invalid state."),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ObjectDisposedException("location-store"),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DataLost, "Corrupt row."),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "Permanent invalid state."
                ),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "Runtime stopping."
                ),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsUnavailable(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "Admission was rejected.",
                    ZLinkRetryAdvice.DoNotRetry
                ),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsUnavailable(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    "Admission deadline elapsed.",
                    ZLinkRetryAdvice.DoNotRetry
                ),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ZLinkRelocationDataLostException("Missing authority."),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new ArgumentException("Invalid key."),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new OperationCanceledException(cancelled.Token),
                active.Token
            )
        );
        Assert.False(
            ZLinkLocationStoreFailure.IsTransientReadFailure(
                new IOException("Temporary read failure."),
                cancelled.Token
            )
        );
    }

    [Fact]
    public async Task Recovery_host_dispose_advances_stopped_test_clock_and_preserves_test_failure()
    {
        var actorId = $"jp-actor-{Guid.NewGuid():N}";
        var roomId = $"jp-room-{Guid.NewGuid():N}";
        var actorRow = ActorMetaKey(actorId);
        var shared = new ZLinkInMemoryLocationStore();
        var targetTime = new ControllableTimeProvider(DateTimeOffset.UtcNow);
        var renewInterval = TimeSpan.FromSeconds(5);
        var renewTimeout = TimeSpan.FromSeconds(3);
        var stalledAfterCommit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var renewalHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRenewal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ZLinkStoreKey? targetOwnerKey = null;
        var state = new RecoveryState();
        var targetStore = new CommittedAdoptionTestStore(
            shared,
            actorRow,
            deferFirstRead: false,
            static () => new IOException("Unused"),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            onCommitted: () =>
            {
                targetTime.AdvanceMonotonicWithoutTimers(
                    renewInterval + renewTimeout + TimeSpan.FromTicks(1)
                );
                stalledAfterCommit.TrySetResult();
                return ValueTask.CompletedTask;
            },
            onWriteAfterCommit: async request =>
            {
                if (
                    targetOwnerKey is { } ownerKey
                    && request.Mutations.Any(m =>
                        m is ZLinkStoreMutation.Put put && put.Key == ownerKey
                    )
                )
                {
                    renewalHeld.TrySetResult();
                    await releaseRenewal.Task.WaitAsync(Wait);
                }
            }
        );

        await using var source = await RecoveryHost.StartAsync(
            "source",
            shared,
            state,
            hostsRoom: false
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .Create(actorId, ActorType)
                .InMesh(MeshName)
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        var target = await RecoveryHost.StartAsync(
            "target",
            targetStore,
            state,
            hostsRoom: true,
            timeProvider: targetTime,
            ownerLeaseRenewInterval: renewInterval,
            ownerLeaseRenewTimeout: renewTimeout,
            shutdownDeadline: TimeSpan.FromMilliseconds(300)
        );
        var targetLocations = target.Services.GetRequiredService<ZLinkLocationRuntime>();
        targetOwnerKey = ZLinkProviderLocationRepository.OwnerKey(targetLocations.OwnerId);
        try
        {
            try
            {
                await WaitForPeersAsync(source, target);
                var room = await target
                    .Services.GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(roomId, SpotType)
                    .InMesh(MeshName)
                    .Async();
                Assert.Equal(target.LocalNodeRid, room.Spot.NodeRid);

                var scheduled = await source
                    .Services.GetRequiredService<IZLinkActorClient>()
                    .RequestToActor(actorId, new MoveActor(roomId, Wait))
                    .Timeout(Wait)
                    .Async<string>();
                Assert.Equal("scheduled", scheduled);
                await stalledAfterCommit.Task.WaitAsync(Wait);
                var standalone = target.Runtime.StandaloneActorRelocationRuntime;
                await WaitUntilAsync(
                    () =>
                        ValueTask.FromResult(
                            standalone._targetAttempts.Values.FirstOrDefault()?.Stage is { } s
                                && s.AuthorityPublished
                                && s.RemoteJoinRequest is not null
                        ),
                    "Committed target stage was not retained while execution right was closed."
                );
                await renewalHeld.Task.WaitAsync(Wait);
                Assert.False(target.Runtime.IsOwnerAdmissionOpen);
            }
            catch
            {
                releaseRenewal.TrySetResult();
                await target.DisposeAsync();
                throw;
            }

            var failure = await Assert
                .ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await using (target)
                        throw new InvalidOperationException("simulated test body failure");
                })
                .WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal("simulated test body failure", failure.Message);
        }
        finally
        {
            releaseRenewal.TrySetResult();
        }
    }

    private static async Task WaitForPeersAsync(RecoveryHost a, RecoveryHost b)
    {
        var deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 10;
        while (
            a.Runtime.GetMeshNodeRuntime(MeshName)
                .Node.ObservePeerRoute(b.LocalNodeRid)
                .ReadyGeneration == 0
            || b.Runtime.GetMeshNodeRuntime(MeshName)
                .Node.ObservePeerRoute(a.LocalNodeRid)
                .ReadyGeneration == 0
        )
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException($"Peers {a.Name} <-> {b.Name} did not become ready.");
            await Task.Delay(10);
        }
    }

    private static async Task WaitUntilAsync(Func<ValueTask<bool>> predicate, string message)
    {
        var deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 10;
        while (!await predicate())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException(message);
            await Task.Delay(10);
        }
    }

    private sealed class RecoveryState
    {
        public Func<ValueTask>? BeforeTargetActorJoin { get; init; }
        public Func<string, ValueTask>? OnJoinedActor { get; init; }
        public Action<string, ZLinkActorJoinCompletion>? OnJoinCompleted { get; init; }
    }

    private sealed record HostNode(string Name);

    private sealed record MoveActor(string RoomId, TimeSpan Timeout);

    private sealed record ProbeActor(int Value);

    private sealed class RecoveryPlayer(
        IZLinkActorContext context,
        RecoveryState state,
        HostNode node
    ) : IZLinkActor
    {
        public string ActorId { get; } = context.ActorId;
        public IZLinkActorContext Context { get; } = context;
        public string Payload { get; set; } = "";

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken cancellationToken
        )
        {
            state.OnJoinCompleted?.Invoke(node.Name, completion);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RecoveryPlayerFactory(RecoveryState state, HostNode node)
        : IZLinkActorFactory<RecoveryPlayer>
    {
        public ValueTask<RecoveryPlayer> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new RecoveryPlayer(context, state, node));
    }

    private sealed class RecoveryPlayerAdapter : IZLinkActorRelocationAdapter<RecoveryPlayer>
    {
        public ValueTask<byte[]> CaptureAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.FromResult(Encoding.UTF8.GetBytes(actor.Payload));

        public ValueTask RestoreAsync(
            RecoveryPlayer actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken ct
        )
        {
            actor.Payload = Encoding.UTF8.GetString(payload.Span);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RecoveryEntry(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<RecoveryPlayer>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() { }

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            RecoveryPlayer actor,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask OnJoinedActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class MoveActorHandler
        : IZLinkEntrySpotActorRequestHandler<RecoveryEntry, RecoveryPlayer, MoveActor, string>
    {
        public ValueTask<string> HandleAsync(
            RecoveryEntry entry,
            RecoveryPlayer actor,
            IZLinkMessageContext context,
            MoveActor request,
            CancellationToken ct
        )
        {
            actor.Context.JoinSpot(request.RoomId, request).Timeout(request.Timeout).Defer();
            return ValueTask.FromResult("scheduled");
        }
    }

    private sealed class RoomMoveActorHandler
        : IZLinkSpotActorRequestHandler<RecoveryRoom, RecoveryPlayer, MoveActor, string>
    {
        public ValueTask<string> HandleAsync(
            RecoveryRoom room,
            RecoveryPlayer actor,
            IZLinkMessageContext context,
            MoveActor request,
            CancellationToken ct
        )
        {
            actor.Context.JoinSpot(request.RoomId, request).Timeout(request.Timeout).Defer();
            return ValueTask.FromResult("scheduled");
        }
    }

    private sealed class EntryProbeActorHandler
        : IZLinkEntrySpotActorRequestHandler<RecoveryEntry, RecoveryPlayer, ProbeActor, int>
    {
        public ValueTask<int> HandleAsync(
            RecoveryEntry entry,
            RecoveryPlayer actor,
            IZLinkMessageContext context,
            ProbeActor request,
            CancellationToken ct
        ) => ValueTask.FromResult(request.Value);
    }

    private sealed class ProbeActorHandler
        : IZLinkSpotActorRequestHandler<RecoveryRoom, RecoveryPlayer, ProbeActor, int>
    {
        public ValueTask<int> HandleAsync(
            RecoveryRoom room,
            RecoveryPlayer actor,
            IZLinkMessageContext context,
            ProbeActor request,
            CancellationToken ct
        ) => ValueTask.FromResult(request.Value);
    }

    private sealed class RecoveryRoom(IZLinkSpotContext context, RecoveryState state, HostNode node)
        : IZLinkSpot<RecoveryPlayer>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() { }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());

        public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        )
        {
            if (state.BeforeTargetActorJoin is { } beforeJoin)
                await beforeJoin().ConfigureAwait(false);
            return ZLinkSpotActorJoinResult.Accept(request);
        }

        public ValueTask OnJoinedActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            state.OnJoinedActor?.Invoke(node.Name) ?? ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(RecoveryPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class RecoveryRoomAdapter : IZLinkSpotRelocationAdapter<RecoveryRoom>
    {
        public ValueTask<byte[]> CaptureAsync(RecoveryRoom spot, CancellationToken ct) =>
            ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            RecoveryRoom spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken ct
        ) => ValueTask.CompletedTask;
    }

    private sealed class CommittedAdoptionTestStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey actorRow,
        bool deferFirstRead,
        Func<Exception> createFailure,
        TaskCompletionSource injected,
        TaskCompletionSource joined,
        Func<ValueTask>? onCommitted = null,
        Func<ValueTask>? onNormalizationWrite = null,
        Func<ZLinkStoreWriteRequest, ValueTask>? onWriteAfterCommit = null,
        Func<ValueTask>? onActivatedReadCaptured = null,
        string? holdNormalizationPhase = null,
        ConcurrentQueue<string>? writes = null
    ) : IZLinkLocationStore
    {
        private int _targetCommitted;
        private int _faultFired;
        private int _readsAfterCommit;
        private int _faultFiredAfterJoin;
        private int _holdNextActivatedRead;

        public int ReadsAfterCommit => Volatile.Read(ref _readsAfterCommit);
        public bool FaultFiredAfterJoin => Volatile.Read(ref _faultFiredAfterJoin) == 1;

        public void ArmNextActivatedReadHold() => Volatile.Write(ref _holdNextActivatedRead, 1);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken ct = default
        )
        {
            if (key == actorRow && Volatile.Read(ref _targetCommitted) == 1)
            {
                Interlocked.Increment(ref _readsAfterCommit);
                if (deferFirstRead && Interlocked.CompareExchange(ref _faultFired, 1, 0) == 0)
                {
                    if (joined.Task.IsCompletedSuccessfully)
                        Volatile.Write(ref _faultFiredAfterJoin, 1);
                    injected.TrySetResult();
                    return ValueTask.FromException<ZLinkStoreReadResult>(createFailure());
                }
                if (
                    onActivatedReadCaptured is not null
                    && Volatile.Read(ref _holdNextActivatedRead) == 1
                )
                    return ReadAndHoldActivatedAsync(key, ct);
            }
            return inner.ReadAsync(key, ct);
        }

        private async ValueTask<ZLinkStoreReadResult> ReadAndHoldActivatedAsync(
            ZLinkStoreKey key,
            CancellationToken ct
        )
        {
            var result = await inner.ReadAsync(key, ct);
            if (
                result is ZLinkStoreReadResult.Found found
                && RelocationPhase(found.Value.Bytes) == "activated"
                && Interlocked.CompareExchange(ref _holdNextActivatedRead, 0, 1) == 1
            )
                await onActivatedReadCaptured!();
            return result;
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken ct = default
        )
        {
            if (writes is not null)
            {
                foreach (var mutation in request.Mutations)
                    if (mutation is ZLinkStoreMutation.Put put && put.Key == actorRow)
                        writes.Enqueue(
                            $"{RelocationPhase(put.Bytes) ?? "steady"}(versioned={HasVersionCondition(request, actorRow)}, committed={Volatile.Read(ref _targetCommitted)}, injected={injected.Task.IsCompleted})"
                        );
            }
            if (onWriteAfterCommit is not null && Volatile.Read(ref _targetCommitted) == 1)
                await onWriteAfterCommit(request);
            foreach (var mutation in request.Mutations)
            {
                if (mutation is ZLinkStoreMutation.Put put && put.Key == actorRow)
                {
                    var phase = RelocationPhase(put.Bytes);
                    var versioned = HasVersionCondition(request, actorRow);
                    if (
                        onNormalizationWrite is not null
                        && string.Equals(phase, holdNormalizationPhase, StringComparison.Ordinal)
                        && versioned
                        && Volatile.Read(ref _targetCommitted) == 1
                    )
                    {
                        await onNormalizationWrite();
                    }
                    if (
                        onCommitted is null
                        && onNormalizationWrite is null
                        && !deferFirstRead
                        && phase is null
                        && versioned
                        && Volatile.Read(ref _targetCommitted) == 1
                        && Interlocked.CompareExchange(ref _faultFired, 1, 0) == 0
                    )
                    {
                        injected.TrySetResult();
                        throw createFailure();
                    }
                    if (phase == "committed" && versioned)
                    {
                        var result = await inner.WriteAsync(request, ct);
                        if (result is ZLinkStoreWriteResult.Applied)
                        {
                            var first = Interlocked.Exchange(ref _targetCommitted, 1) == 0;
                            if (first && onCommitted is not null)
                                await onCommitted();
                        }
                        return result;
                    }
                }
            }
            return await inner.WriteAsync(request, ct);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken ct = default
        ) => inner.ScanAsync(request, ct);
    }

    private sealed class OwnerLeaseWriteGateStore(
        IZLinkLocationStore inner,
        TaskCompletionSource renewalHeld,
        TaskCompletionSource releaseRenewal
    ) : IZLinkLocationStore
    {
        private ZLinkStoreKey _ownerKey;
        private int _armed;

        public void Arm(ZLinkStoreKey ownerKey)
        {
            _ownerKey = ownerKey;
            Volatile.Write(ref _armed, 1);
        }

        public void Disarm() => Volatile.Write(ref _armed, 0);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken ct = default
        ) => inner.ReadAsync(key, ct);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken ct = default
        )
        {
            if (
                Volatile.Read(ref _armed) == 1
                && request.Mutations.Any(m =>
                    m is ZLinkStoreMutation.Put put && put.Key == _ownerKey
                )
            )
            {
                renewalHeld.TrySetResult();
                await releaseRenewal.Task.WaitAsync(Wait, ct);
            }
            return await inner.WriteAsync(request, ct);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken ct = default
        ) => inner.ScanAsync(request, ct);
    }

    private sealed class RecoveryHost : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly IHostedService _hosted;
        private readonly ControllableTimeProvider? _timeProvider;
        private readonly TimeSpan? _shutdownDeadline;
        public string Name { get; }
        public IServiceProvider Services => _provider;
        public ZLinkFrameworkRuntime Runtime { get; }
        public RoutingId LocalNodeRid => Runtime.GetMeshNodeRuntime(MeshName).Node.RoutingId;

        private RecoveryHost(
            string name,
            ServiceProvider provider,
            IHostedService hosted,
            ControllableTimeProvider? timeProvider,
            TimeSpan? shutdownDeadline
        )
        {
            Name = name;
            _provider = provider;
            _hosted = hosted;
            _timeProvider = timeProvider;
            _shutdownDeadline = shutdownDeadline;
            Runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        }

        public static async Task<RecoveryHost> StartAsync(
            string name,
            IZLinkLocationStore locationStore,
            RecoveryState state,
            bool hostsRoom,
            TimeProvider? timeProvider = null,
            TimeSpan? ownerLeaseRenewInterval = null,
            TimeSpan? ownerLeaseRenewTimeout = null,
            TimeSpan? shutdownDeadline = null,
            string roomSpotType = SpotType
        )
        {
            var services = new ServiceCollection();
            services.AddSingleton(state);
            services.AddSingleton(new HostNode(name));
            services.AddTransient<MoveActorHandler>();
            services.AddTransient<RoomMoveActorHandler>();
            services.AddTransient<ProbeActorHandler>();
            services.AddZLinkFramework(options =>
            {
                if (timeProvider is not null)
                    options.UseTestTimeProvider(timeProvider);
                options.AddLocationStore(locationStore);
                var locations = options.ConfigureLocations();
                locations.PollingInterval = TimeSpan.FromMilliseconds(20);
                if (ownerLeaseRenewInterval is { } interval)
                    locations.OwnerLeaseRenewInterval = interval;
                if (ownerLeaseRenewTimeout is { } renewTimeout)
                    locations.OwnerLeaseRenewTimeout = renewTimeout;
                var mesh = options
                    .AddRouteMesh(MeshName)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix($"jp-{name}")
                    .SetActorLimit(100)
                    .SetSpotLimit(100);
                var objects = mesh.Objects()
                    .Server()
                    .AddEntrySpot<RecoveryEntry>()
                    .AddActorFactory<RecoveryPlayer, RecoveryPlayerFactory>(
                        ActorType,
                        f => f.PreserveStateWith<RecoveryPlayerAdapter>()
                    );
                if (hostsRoom)
                    objects.AddSpotFactory<RecoveryRoom>(
                        roomSpotType,
                        f => f.PreserveStateWith<RecoveryRoomAdapter>()
                    );
            });
            var provider = services.BuildServiceProvider();
            var hosted = provider
                .GetServices<IHostedService>()
                .Single(static s => s is ZLinkFrameworkHostedService);
            await hosted.StartAsync(CancellationToken.None);
            return new RecoveryHost(
                name,
                provider,
                hosted,
                timeProvider as ControllableTimeProvider,
                shutdownDeadline
            );
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                Task StopAsync() =>
                    _shutdownDeadline is { } deadline
                        ? _provider
                            .GetRequiredService<ZLinkFrameworkMaintenanceRuntime>()
                            .ShutdownAsync(deadline)
                            .AsTask()
                        : _hosted.StopAsync(CancellationToken.None);

                if (_timeProvider is not null)
                {
                    await _timeProvider
                        .RunWithRealTimeAdvanceAsync(StopAsync)
                        .ConfigureAwait(false);
                }
                else
                {
                    await StopAsync().ConfigureAwait(false);
                }

                if (_shutdownDeadline is not null)
                    await _hosted.StopAsync(CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                await _provider.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
