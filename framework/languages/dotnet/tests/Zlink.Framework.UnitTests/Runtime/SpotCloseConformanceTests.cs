using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Runs every scenario of the cross-language Spot Close fixture
/// (framework/runtime/conformance/spot-close-v1.json) against a started .NET
/// runtime with an in-memory Location Store.
/// </summary>
public sealed partial class SpotCloseConformanceTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Context_Close_during_finalization_joins_the_committed_Close(
        bool cancelJoined,
        bool failOwner
    )
    {
        using var flow = ClosingFlow(
            nameof(Context_Close_during_finalization_joins_the_committed_Close),
            cancelJoined,
            failOwner ? 1 : 0
        );
        using var cancellation = new CancellationTokenSource();
        await using var host = await SpotCloseHost.StartAsync();
        var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        var spotId = $"unstarted-close-join-{Guid.NewGuid():N}";
        if (failOwner)
        {
            host.Store.ThrowAuthorityMutationFor = spotId;
            host.Store.ThrowAuthorityDelete = true;
        }
        ZLinkSpotActivation? activation = null;
        host.State.OnInstanceInitializing = context => activation = (ZLinkSpotActivation)context;
        host.State.OnInstanceClosing = _ =>
        {
            // The owner retains its transaction while it stops the old activation.
            activation!.StopToken.Register(() =>
            {
                host.State.JoinedContextCloseTask = catalog
                    .CloseFromContextAsync(activation, cancellation.Token)
                    .AsTask();
                if (cancelJoined)
                    cancellation.Cancel();
            });
        };

        await host.RequestInstanceAsync(spotId);
        await activation!._serial.ExecuteAsync(
            (_, _) =>
            {
                host.State.ContextCloseTask = ((IZLinkInstanceSpotContext)activation)
                    .CloseAsync()
                    .AsTask();
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        Exception? ownerFailure = null;
        if (failOwner)
        {
            ownerFailure = await Record.ExceptionAsync(() =>
                host.State.ContextCloseTask!.WaitAsync(Wait)
            );
            Assert.NotNull(ownerFailure);
            Assert.Contains("Injected authority mutation failure", ownerFailure.ToString());
        }
        else
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
        var joined = host.State.JoinedContextCloseTask!;
        if (cancelJoined)
        {
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                joined.WaitAsync(Wait)
            );
            Assert.Equal(cancellation.Token, error.CancellationToken);
        }
        else if (failOwner)
        {
            var joinedFailure = await Record.ExceptionAsync(() => joined.WaitAsync(Wait));
            Assert.Same(ownerFailure, joinedFailure);
        }
        else
            Assert.True(await joined.WaitAsync(Wait));
        Assert.Equal(1, host.State.OnClosingCalls);
        Assert.Equal(0, host.Runtime.SnapshotOperationAdmissions().ActiveCount);
        Assert.Equal(0, await catalog.CloseTransactionCountAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Context_Close_join_preserves_cancellation_without_canceling_the_owner(
        bool cancelJoined
    )
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"initialization-close-cancellation-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        using var cancellation = new CancellationTokenSource();
        await using var host = await SpotCloseHost.StartAsync();
        var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        IZLinkInstanceSpotContext? context = null;
        host.State.OnInstanceInitializing = current => context = current;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.State.StoredMarker = "initial";
        host.State.OnReinitialize = _ =>
        {
            entered.SetResult();
            return release.Task;
        };
        var initializing = host.RequestInstanceAsync(
            $"context-close-cancellation-{Guid.NewGuid():N}"
        );
        await entered.Task.WaitAsync(Wait);
        Task<bool> owner;
        Task<bool> joined;
        try
        {
            owner = context!.CloseAsync(cancellation.Token).AsTask();
            joined = context.CloseAsync(cancellation.Token).AsTask();
            if (cancelJoined)
            {
                Assert.Equal(1, await catalog.CloseTransactionCountAsync());
                cancellation.Cancel();
                var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    joined.WaitAsync(Wait)
                );
                Assert.Equal(cancellation.Token, error.CancellationToken);
                Assert.False(owner.IsCompleted);
            }
        }
        finally
        {
            release.SetResult();
        }
        await initializing;
        Assert.True(await owner.WaitAsync(Wait));
        if (!cancelJoined)
            Assert.True(await joined.WaitAsync(Wait));
        Assert.Equal(1, host.State.OnClosingCalls);
        Assert.Equal(0, host.Runtime.SnapshotOperationAdmissions().ActiveCount);
        Assert.Equal(0, await catalog.CloseTransactionCountAsync());
    }

#if DEBUG
    [Fact]
    public async Task Context_Close_join_preserves_cancellation_after_the_incarnation_stops()
    {
        using var flow = ClosingFlow(
            nameof(Context_Close_join_preserves_cancellation_after_the_incarnation_stops),
            false,
            0
        );
        using var cancellation = new CancellationTokenSource();
        await using var host = await SpotCloseHost.StartAsync();
        var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        var spotId = $"close-join-after-stop-{Guid.NewGuid():N}";
        ZLinkSpotActivation? activation = null;
        ZLinkSerialExecutionQueue? gate = null;
        host.State.OnInstanceInitializing = context => activation = (ZLinkSpotActivation)context;
        host.State.OnInstanceClosing = _ => gate = ZLinkSerialTurn.Current!.ExecutionGate;
        await host.RequestInstanceAsync(spotId);
        Assert.NotNull(activation);

        ZLinkStateLane? catalogLane = null;
        ZLinkStateLane.WorkObserver.Value = (_, lane) => catalogLane = lane;
        try
        {
            await catalog.CloseTransactionCountAsync();
        }
        finally
        {
            ZLinkStateLane.WorkObserver.Value = null;
        }
        Assert.NotNull(catalogLane);

        host.Store.HoldAuthorityDeleteFor = spotId;
        host.Store.HoldAfterAuthorityDelete = true;
        var finalizing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFinalization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCatalog = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinSubmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var stopped = new TaskCompletionSource<ZLinkObjectExecutionStatus>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseStopCallbacks = new ManualResetEventSlim();
        Task<bool> owner;
        ZLinkStateLane.WorkObserver.Value = (_, lane) =>
        {
            if (ReferenceEquals(lane, activation._lane))
                finalizing.TrySetResult();
        };
        try
        {
            owner = catalog.CloseFromContextAsync(activation, CancellationToken.None).AsTask();
        }
        finally
        {
            ZLinkStateLane.WorkObserver.Value = null;
        }

        Task? heldActivation = null;
        Task? heldCatalog = null;
        CancellationTokenRegistration stopRegistration = default;
        try
        {
            await host.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
            // Allow the owner to publish the end of the lifecycle work, then hold its stop.
            heldActivation = activation
                ._lane.RunAsync(async () => await releaseFinalization.Task)
                .AsTask();
            host.Store.ReleaseAuthorityDelete.TrySetResult();
            await finalizing.Task.WaitAsync(Wait);
            Assert.NotNull(gate);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, activation.ExecutionStatus);

            heldCatalog = catalogLane.RunAsync(async () => await releaseCatalog.Task).AsTask();
            var joined = catalog.CloseFromContextAsync(activation, cancellation.Token).AsTask();
            gate.GateOperation = operation =>
            {
                // A posted lifecycle record must reach the catalog yield. A direct join
                // owns no lifecycle record and can already be waiting for the result.
                if (
                    operation == ZLinkSerialGateOperation.Release
                    && (gate.LifecyclePendingCount == 0 || catalogLane.QueuedWorkCount != 0)
                )
                    joinSubmitted.TrySetResult();
            };
            await gate.RunOnSharedGateAsync(static () => true).AsTask().WaitAsync(Wait);
            await joinSubmitted.Task.WaitAsync(Wait);
            Assert.False(joined.IsCompleted);
            output.WriteLine(
                $"Before stop: lifecycle pending={gate.LifecyclePendingCount}, catalog queued={catalogLane.QueuedWorkCount}"
            );

            // Run before the suspended record's stop callbacks so its resume can report
            // the stopped incarnation while the owner still holds the shared transaction.
            stopRegistration = activation.StopToken.Register(() =>
            {
                stopped.TrySetResult(activation.ExecutionStatus);
                if (!releaseStopCallbacks.Wait(Wait))
                    throw new TimeoutException(
                        "The Close test did not release the stop callbacks."
                    );
            });
            releaseFinalization.TrySetResult();
            Assert.Equal(ZLinkObjectExecutionStatus.Stopped, await stopped.Task.WaitAsync(Wait));
            cancellation.Cancel();
            releaseCatalog.TrySetResult();
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                joined.WaitAsync(Wait)
            );
            Assert.Equal(cancellation.Token, error.CancellationToken);
        }
        finally
        {
            if (gate is not null)
                gate.GateOperation = null;
            host.Store.ReleaseAuthorityDelete.TrySetResult();
            releaseFinalization.TrySetResult();
            releaseCatalog.TrySetResult();
            releaseStopCallbacks.Set();
            await stopRegistration.DisposeAsync();
            if (heldActivation is not null)
                await heldActivation.WaitAsync(Wait);
            if (heldCatalog is not null)
                await heldCatalog.WaitAsync(Wait);
            Assert.True(await owner.WaitAsync(Wait));
        }
        Assert.Equal(1, host.State.OnClosingCalls);
        Assert.Equal(0, await catalog.CloseTransactionCountAsync());
    }
#endif

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Context_Close_calls_in_one_handler_join_one_transaction(bool hasMembers)
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spot = await host.CreateSpotAsync();
        if (hasMembers)
        {
            await host.JoinActorAsync(spot.SpotId);
            await host.State.Joined.Task.WaitAsync(Wait);
        }
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeTwiceAndReturn";
        await host.RequestAsync(spot.SpotId);
        if (!hasMembers)
            await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        var first = host.State.ContextCloseTask!;
        var joined = host.State.JoinedContextCloseTask!;
        host.State.ReleaseOnClosing.TrySetResult();
        Assert.Equal(!hasMembers, await first.WaitAsync(Wait));
        Assert.Equal(!hasMembers, await joined.WaitAsync(Wait));
        Assert.Equal(hasMembers ? 0 : 1, host.State.OnClosingCalls);
        Assert.Equal(0, host.Runtime.SnapshotOperationAdmissions().ActiveCount);
        if (hasMembers)
        {
            host.State.HandlerMode = null;
            Assert.Equal("Ready", await host.AuthorityAsync(spot.SpotId));
            Assert.Equal("handlerReply", await host.RequestAsync(spot.SpotId));
        }
        Assert.Equal(
            0,
            await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.CloseTransactionCountAsync()
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Context_Close_join_cannot_run_while_the_owner_yields_before_commit(
        bool joinAfterOwnerYields
    )
    {
        await using var host = await SpotCloseHost.StartAsync();
        IZLinkInstanceSpotContext? context = null;
        host.State.OnInstanceInitializing = current => context = current;
        var spotId = $"close-join-before-commit-{Guid.NewGuid():N}";
        var initial = await host.RequestInstanceAsync(spotId);
        var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        var activation = await catalog.TryGetInstanceActivationAsync(
            spotId,
            SpotCloseHost.InstanceType,
            initial.Generation
        );
        Assert.NotNull(activation);
        Assert.NotNull(context);
        await LifecycleLaneIsFreeAsync(activation);
        var firstRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ZLinkSerialExecutionQueue? gate = null;
        host.Store.HoldNextPutFor = spotId;
        // Let the handler return the lane before the store announces its held write.
        host.Store.BeforeHeldPut = firstRelease.Task;
        host.State.OnInstanceHandler = _ =>
        {
            gate = ZLinkSerialTurn.Current!.ExecutionGate!;
            gate.GateOperation = operation =>
            {
                if (operation == ZLinkSerialGateOperation.Release)
                    firstRelease.TrySetResult();
            };
            host.State.ContextCloseTask = context.CloseAsync().AsTask();
            if (!joinAfterOwnerYields)
                host.State.JoinedContextCloseTask = context.CloseAsync().AsTask();
            return Task.CompletedTask;
        };
        try
        {
            await host.RequestInstanceAsync(spotId, "close-twice");
            await host.Store.PutHeld.Task.WaitAsync(Wait);
            // A turn on the same gate confirms the Close owner has yielded.
            var sealedBeforeJoin = await gate!
                .RunOnSharedGateAsync(() => activation.HasClosingSeal)
                .AsTask()
                .WaitAsync(Wait);
            Assert.True(sealedBeforeJoin);
            if (joinAfterOwnerYields)
                host.State.JoinedContextCloseTask = catalog
                    .CloseFromContextAsync(activation, CancellationToken.None)
                    .AsTask();
            // A joined Close shares the owner's lifecycle record until the write commits.
            Assert.Equal(1, gate.LifecyclePendingCount);
            Assert.False(activation.HasCommittedClose);
            Assert.False(host.State.JoinedContextCloseTask!.IsCompleted);
        }
        finally
        {
            firstRelease.TrySetResult();
            host.Store.ReleasePut.TrySetResult();
            if (gate is not null)
                gate.GateOperation = null;
        }
        Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
        Assert.True(await host.State.JoinedContextCloseTask!.WaitAsync(Wait));
        Assert.Equal(1, host.State.OnClosingCalls);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Close_retires_local_activation_before_authority_release(bool explicitClose)
    {
        await using var host = await SpotCloseHost.StartAsync();
        var original = await host.CreateSpotAsync();
        host.Store.HoldAuthorityDeleteFor = original.SpotId;
        host.Store.HoldAfterAuthorityDelete = true;
        var close = explicitClose
            ? host.Manager.CloseAsync(original).AsTask()
            : host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.CloseAsync(original.SpotId, CancellationToken.None)
                .AsTask();
        try
        {
            await host.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
            var created = await host
                .Manager.GetOrCreate(original.SpotId, SpotCloseHost.SpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Async();
            Assert.Equal(ZLinkSpotCreateState.Created, created.State);
            Assert.NotEqual(original.ObjectGeneration, created.Spot.ObjectGeneration);
            var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
            Assert.NotNull(await catalog.GetAsync(original.SpotId, CancellationToken.None));
            host.Store.ReleaseAuthorityDelete.TrySetResult();
            Assert.True(await close.WaitAsync(Wait));
            Assert.NotNull(await catalog.GetAsync(original.SpotId, CancellationToken.None));
            Assert.Equal("handlerReply", await host.RequestAsync(original.SpotId));
        }
        finally
        {
            host.Store.ReleaseAuthorityDelete.TrySetResult();
            await close.WaitAsync(Wait);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetOrCreate_waits_for_Closing_authority(bool expire)
    {
        await using var host = await SpotCloseHost.StartAsync();
        var original = await host.CreateSpotAsync();
        host.State.HoldOnClosing = true;
        var close = host.Manager.CloseAsync(original).AsTask();
        try
        {
            await host.State.OnClosingEntered.Task.WaitAsync(Wait);
            var mismatch = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await host
                    .Manager.GetOrCreate(original.SpotId, SpotCloseHost.OtherSpotType)
                    .InMesh(SpotCloseHost.MeshName)
                    .Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.TypeMismatch, mismatch.Kind);
            var pending = host
                .Manager.GetOrCreate(original.SpotId, SpotCloseHost.SpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Timeout(expire ? TimeSpan.FromMilliseconds(100) : Wait)
                .Async()
                .AsTask();
            if (expire)
            {
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => pending);
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
            }
            else
            {
                Assert.False(pending.IsCompleted);
                host.State.ReleaseOnClosing.TrySetResult();
                Assert.True(await close.WaitAsync(Wait));
                var created = await pending.WaitAsync(Wait);
                Assert.Equal(ZLinkSpotCreateState.Created, created.State);
                Assert.NotEqual(original.ObjectGeneration, created.Spot.ObjectGeneration);
            }
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
            Assert.True(await close.WaitAsync(Wait));
        }
    }

    [Fact]
    public async Task GetOrCreate_returns_Existing_when_new_creation_capacity_is_full()
    {
        await using var host = await SpotCloseHost.StartAsync(spotLimit: 1);
        var created = await host
            .Manager.GetOrCreate("capacity-room", SpotCloseHost.SpotType)
            .InMesh(SpotCloseHost.MeshName)
            .Async();
        Assert.Equal(ZLinkSpotCreateState.Created, created.State);
        var resolver = host.Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        var descriptor = Assert.Single(
            await resolver.ListLiveMeshNodesAsync(SpotCloseHost.MeshName)
        );
        Assert.Equal(1, descriptor.Capacity.Spots.Active);
        Assert.Equal(0, descriptor.Capacity.Spots.Reserved);
        Assert.Equal(1, descriptor.Capacity.Spots.Limit);
        var existing = await host
            .Manager.GetOrCreate("capacity-room", SpotCloseHost.SpotType)
            .InMesh(SpotCloseHost.MeshName)
            .Async();
        Assert.Equal(ZLinkSpotCreateState.Existing, existing.State);
        Assert.Equal(created.Spot, existing.Spot);
        Assert.Equal(1, host.State.FactoryCalls);
        var exhausted = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await host
                .Manager.GetOrCreate("other-capacity-room", SpotCloseHost.SpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Async()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, exhausted.Kind);
        Assert.Contains("placement capacity", exhausted.Message);
        Assert.Equal(1, host.State.FactoryCalls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task GetOrCreate_retains_expired_Ready_and_releases_ended_Creating_without_target(
        bool ready
    )
    {
        var time = new ManualTimeProvider();
        var store = new SpotCloseFaultStore(new ZLinkInMemoryLocationStore(time));
        await using var host = await SpotCloseHost.StartAsync(
            store,
            spotLimit: 1,
            timeProvider: time
        );
        _ = await host
            .Manager.GetOrCreate("occupied-room", SpotCloseHost.SpotType)
            .InMesh(SpotCloseHost.MeshName)
            .Async();
        var repository = host.Runtime.Registration.Locations.ResolveStore()!;
        var descriptor = Assert.Single(
            await host
                .Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
                .ListLiveMeshNodesAsync(SpotCloseHost.MeshName)
        );
        var expiredOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync(
                    "expired-ready-owner",
                    TimeSpan.FromSeconds(1)
                )
            )
            .Token;
        var expiredDescriptor = descriptor with
        {
            Rid = RoutingId.From("expired-ready-node"),
            OwnerId = expiredOwner.OwnerId,
            LeaseGeneration = expiredOwner.LeaseGeneration,
            DescriptorRevision = 1,
            EntrySpotId = ZLinkSpotId.CreateEntrySpotId("expired-ready"),
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    expiredDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("expired-ready-room");
        var payload = new ZLinkUserSpotAuthorityPayload(
            ZLinkUserSpotAuthorityState.Creating,
            SpotCloseHost.SpotType,
            "expired-ready-room",
            expiredOwner.OwnerId,
            checked((ulong)expiredOwner.LeaseGeneration),
            SpotCloseHost.MeshName,
            expiredDescriptor.Rid,
            expiredDescriptor.LifecycleGeneration
        );
        var reserved = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.UserSpot,
                        key,
                        SpotCloseHost.SpotType,
                        Array.Empty<byte>(),
                        new ZLinkMeshNodeDescriptorKey(
                            expiredDescriptor.MeshName,
                            expiredDescriptor.Rid
                        ),
                        expiredDescriptor.LifecycleGeneration,
                        expiredOwner,
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(payload),
                        new ZLinkCapacityVector(
                            0,
                            1,
                            new ZLinkSpotTypeCapacityDelta(
                                ZLinkPlacementObjectKind.UserSpot,
                                SpotCloseHost.SpotType,
                                1
                            )
                        )
                    )
                )
            )
            .Reservation;
        if (ready)
        {
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(
                    reserved,
                    ZLinkUserSpotAuthorityPayloadCodec.Encode(
                        payload with
                        {
                            State = ZLinkUserSpotAuthorityState.Ready,
                        }
                    )
                )
            );
            Assert.True(
                await host
                    .Runtime.Services.GetRequiredService<ZLinkOwnerLeaseTracker>()
                    .IsOwnerTokenLiveAsync(expiredOwner)
            );
            time.Advance(TimeSpan.FromSeconds(2));
        }
        else
        {
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                await repository.RemoveMeshNodeAsync(
                    new ZLinkMeshNodeDescriptorKey(
                        expiredDescriptor.MeshName,
                        expiredDescriptor.Rid
                    ),
                    expiredOwner
                )
            );
        }
        var rejected = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await host
                .Manager.GetOrCreate("expired-ready-room", SpotCloseHost.SpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Timeout(Wait)
                .Async()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, rejected.Kind);
        if (ready)
        {
            Assert.IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(key));
            time.Advance(TimeSpan.FromSeconds(15));
            await host
                .Runtime.Services.GetRequiredService<ZLinkLocationRuntime>()
                .RenewOwnerLeaseOnceAsync();
            var afterWait = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await host
                    .Manager.GetOrCreate("expired-ready-room", SpotCloseHost.SpotType)
                    .InMesh(SpotCloseHost.MeshName)
                    .Timeout(Wait)
                    .Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, afterWait.Kind);
        }
        var authority = await repository.ReadAuthorityAsync(key);
        var expired = (
            await repository.ListMeshNodesAsync(SpotCloseHost.MeshName, default)
        ).Items.SingleOrDefault(item => item.Rid == expiredDescriptor.Rid);
        if (ready)
        {
            Assert.IsType<ZLinkAuthorityReadResult.Found>(authority);
            Assert.NotNull(expired);
            Assert.Equal(1, expired.Capacity.Spots.Active);
        }
        else
        {
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(authority);
            Assert.Null(expired);
        }
        Assert.Equal(1, host.State.FactoryCalls);
    }

    [Fact]
    public async Task GetOrCreate_observes_same_id_winner_after_capacity_race()
    {
        await using var host = await SpotCloseHost.StartAsync(spotLimit: 1);
        var descriptor = Assert.Single(
            await host
                .Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
                .ListLiveMeshNodesAsync(SpotCloseHost.MeshName)
        );
        var key = ZLinkProviderLocationRepository.MeshKey(descriptor.MeshName, descriptor.Rid);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = 0;
        host.Store.BeforeRead = async readKey =>
        {
            if (readKey == key && Interlocked.Exchange(ref held, 1) == 0)
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(Wait);
            }
        };
        var losing = host
            .Manager.GetOrCreate("capacity-race-room", SpotCloseHost.SpotType)
            .InMesh(SpotCloseHost.MeshName)
            .Timeout(Wait)
            .Async()
            .AsTask();
        try
        {
            await entered.Task.WaitAsync(Wait);
            var winner = await host
                .Manager.GetOrCreate("capacity-race-room", SpotCloseHost.SpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Timeout(Wait)
                .Async();
            Assert.Equal(ZLinkSpotCreateState.Created, winner.State);
            release.TrySetResult();
            var existing = await losing.WaitAsync(Wait);
            Assert.Equal(ZLinkSpotCreateState.Existing, existing.State);
            Assert.Equal(winner.Spot, existing.Spot);
            Assert.Equal(1, host.State.FactoryCalls);
        }
        finally
        {
            release.TrySetResult();
            host.Store.BeforeRead = null;
            await losing;
        }
    }

    [Fact]
    public async Task GetOrCreate_preserves_Ready_after_membership_prevents_Close()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var original = await host.CreateSpotAsync();
        await host.JoinActorAsync(original.SpotId);
        await host.State.Joined.Task.WaitAsync(Wait);
        Assert.False(await host.Manager.CloseAsync(original));
        host.State.JoinCompletion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await host.JoinActorAsync(original.SpotId);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            await host.State.JoinCompletion.Task.WaitAsync(Wait)
        );
        var existing = await host
            .Manager.GetOrCreate(original.SpotId, SpotCloseHost.SpotType)
            .InMesh(SpotCloseHost.MeshName)
            .Async();
        Assert.Equal(ZLinkSpotCreateState.Existing, existing.State);
        Assert.Equal(original.ObjectGeneration, existing.Spot.ObjectGeneration);
    }

    [Fact]
    public async Task Flow_file_snapshots_are_complete_while_dispatch_events_are_written()
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"snapshot-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        using var activities = new ActivitySource("Zlink.Framework");
        const int eventCount = 1000;
        var snapshotId = Guid.NewGuid().ToString("N");
        var writer = Task.Run(() =>
        {
            for (var index = 0; index < eventCount; index++)
            {
                using var activity = activities.StartActivity("zlink.dispatch_error");
                activity!.SetTag("snapshot_test", snapshotId);
                activity.SetTag("sequence", index);
            }
        });
        do
        {
            foreach (var line in listener.ReadLines())
            {
                var tagsOffset = line.IndexOf(" tags=", StringComparison.Ordinal);
                using var tags = JsonDocument.Parse(line[(tagsOffset + " tags=".Length)..]);
                if (
                    tags.RootElement.TryGetProperty("snapshot_test", out var id)
                    && id.GetString() == snapshotId
                )
                    Assert.InRange(
                        tags.RootElement.GetProperty("sequence").GetInt32(),
                        0,
                        eventCount - 1
                    );
            }
            await Task.Yield();
        } while (!writer.IsCompleted);
        await writer;
        Assert.Equal(
            eventCount,
            listener
                .ReadLines()
                .Count(line =>
                    line.Contains($"\"snapshot_test\":\"{snapshotId}\"", StringComparison.Ordinal)
                )
        );
    }

    [Theory]
    [InlineData(
        ZLinkFrameworkErrorKind.NotFound,
        RequestResult.NotFound,
        (int)Pb.FrameworkErrorCode.RequestTargetNotFound
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.AlreadyExists,
        RequestResult.Conflict,
        (int)Pb.FrameworkErrorCode.ActorAlreadyExists
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.TypeMismatch,
        RequestResult.Conflict,
        (int)Pb.FrameworkErrorCode.SpotTypeMismatch
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.NotConfigured,
        RequestResult.InternalError,
        (int)Pb.FrameworkErrorCode.RequestFailed
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.Rejected,
        RequestResult.Rejected,
        (int)Pb.FrameworkErrorCode.RequestRejected
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.Unavailable,
        RequestResult.InternalError,
        (int)Pb.FrameworkErrorCode.RouteNotConnected
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.DeadlineExceeded,
        RequestResult.InternalError,
        (int)Pb.FrameworkErrorCode.WorkerTimedOut
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.ShuttingDown,
        RequestResult.Terminated,
        (int)Pb.FrameworkErrorCode.Unspecified
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.ProtocolError,
        RequestResult.ProtocolError,
        (int)Pb.FrameworkErrorCode.RequestProtocolError
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.InvalidOperation,
        RequestResult.InvalidState,
        (int)Pb.FrameworkErrorCode.Unspecified
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.DataLost,
        RequestResult.InternalError,
        (int)Pb.FrameworkErrorCode.RelocationDataLost
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.InternalFailure,
        RequestResult.InternalError,
        (int)Pb.FrameworkErrorCode.RequestFailed
    )]
    public void Instance_factory_failure_reply_uses_canonical_terminal_pair(
        ZLinkFrameworkErrorKind kind,
        RequestResult result,
        int failureCode
    )
    {
        var actual = ZLinkRequestFailureMapper.TargetFailureReply(
            new ZLinkFrameworkException(kind, "Instance factory failed.")
        );
        Assert.Equal(result, actual.Result);
        Assert.Equal(failureCode, (int)actual.FailureCode);
        Assert.True(
            RequestWireFailureTableTests.ValidateCompletion(
                ZLinkServiceWireCodec.ToWireRequestResult(actual.Result),
                actual.FailureCode == Pb.FrameworkErrorCode.Unspecified ? null : actual.FailureCode
            )
                is null
        );
    }

    [Theory]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, "no_handler", true)]
    [InlineData(ZLinkFrameworkErrorKind.ProtocolError, "invalid_frame", true)]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, "stale_target", true)]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, "no_handler", false)]
    [InlineData(ZLinkFrameworkErrorKind.ProtocolError, "invalid_frame", false)]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, "stale_target", false)]
    public async Task Missing_Instance_factory_failure_keeps_kind_and_records_one_terminal(
        ZLinkFrameworkErrorKind kind,
        string reason,
        bool request
    )
    {
        var flowPath = Path.Combine(
            Zlink.Framework.Tests.Common.FrameworkTestEnvironment.CreateTestLogDirectory(
                "instance-factory-failure"
            ),
            "messages.flow"
        );
        var timeline = new FailureTimeline(
            "warmReply",
            "dropRecorded",
            "listenerReceived",
            "waitStarted",
            "waitEnded"
        );
        string? observedSpotId = null;
        // Observe the completed drop before the existing file listener handles it.
        using var dropObserver = new ActivityListener
        {
            ShouldListenTo = activitySource =>
                activitySource.Name == ZLinkTelemetry.ActivitySourceName,
            ActivityStopped = activity =>
            {
                if (
                    Volatile.Read(ref observedSpotId) is { } id
                    && IsDrop(activity)
                    && Equals(activity.GetTagItem("spot_id"), id)
                )
                    timeline.Mark("dropRecorded");
            },
        };
        ActivitySource.AddActivityListener(dropObserver);
        using var flow = new TestHostMessageFlowListener(flowPath);
        await using var host = await SpotCloseHost.StartAsync();
        await host.RequestInstanceAsync($"factory-warm-{Guid.NewGuid():N}");
        timeline.Mark("warmReply");
        await using var source = await StartPeerAsync(host, registerInstanceFactory: false);
        var spotId = $"factory-failed-{Guid.NewGuid():N}";
        Volatile.Write(ref observedSpotId, spotId);
        var activities = new ConcurrentBag<Activity>();
        var diagnostic = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var listener = new ActivityListener
        {
            ShouldListenTo = activitySource =>
                activitySource.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (
                    (activity.OperationName == "zlink.dispatch_error" || IsDrop(activity))
                    && Equals(activity.GetTagItem("spot_id"), spotId)
                )
                {
                    timeline.Mark("listenerReceived");
                    activities.Add(activity);
                    diagnostic.TrySetResult();
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        host.State.OnReinitialize = _ =>
            throw new ZLinkFrameworkException(kind, "Instance factory failed.");
        var flowId = Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamFlowId.Create();
        try
        {
            if (request)
            {
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    source.RequestInstanceAsync(spotId)
                );
                Assert.Equal(kind, failure.Kind);
            }
            else
            {
                using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Inbound))
                    await source.SendInstanceAsync(spotId, "factory-failed");
            }
            timeline.Mark("waitStarted");
            try
            {
                await diagnostic.Task.WaitAsync(Wait);
            }
            finally
            {
                timeline.Mark("waitEnded");
            }
            var record = Assert.Single(activities);
            Assert.Equal(
                request ? "zlink.dispatch_error" : "zlink.message_flow",
                record.OperationName
            );
            Assert.Equal("instance_spot", record.GetTagItem("surface"));
            Assert.Equal(request ? reason : "activation_rejected", record.GetTagItem("reason"));
            if (request)
                Assert.Equal("reply_error", record.GetTagItem("action"));
            else
            {
                Assert.Equal("dropped", record.GetTagItem("phase"));
                Assert.Equal("dropped", record.GetTagItem("outcome"));
                Assert.Equal(flowId, record.GetTagItem("flow_id"));
                Assert.Equal("inbound", record.GetTagItem("flow_origin"));
            }
            Assert.Equal(request ? "request" : "send", record.GetTagItem("message_kind"));
            Assert.Equal(nameof(ZLinkFrameworkException), record.GetTagItem("error_type"));
            Assert.Equal("Instance factory failed.", record.GetTagItem("error_message"));
        }
        catch (Exception error) when (FailureTimeline.IsTimingFailure(error))
        {
            throw timeline.Rethrow(error);
        }

        static bool IsDrop(Activity activity) =>
            activity.OperationName == "zlink.message_flow"
            && Equals(activity.GetTagItem("phase"), "dropped");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Accepted_Missing_intent_reincarnates_on_the_same_owner_or_deletes_failed_initialization(
        bool failInitialize
    )
    {
        await RunCloseBranchAsync(
            failInitialize ? "reincarnate-initialization-fails" : "reincarnate-pending-intent"
        );
    }

    [Theory]
    [InlineData("Draining", ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData("Relocating", ZLinkFrameworkErrorKind.Unavailable)]
    public async Task Accepted_intent_ends_when_Close_releases_authority_during_host_drain(
        string hostMode,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        var observed = await RunCloseBranchAsync(
            "release-during-host-drain-or-relocation",
            hostMode
        );
        Assert.Equal("Missing", observed.Authority);
        Assert.Equal(0, observed.OldHandlerCalls);
        Assert.Equal(0, observed.NewHandlerCalls);
        Assert.Equal(0, observed.FactoryCalls);
        Assert.Equal(expectedKind.ToString(), observed.Terminal);
        Assert.Equal(1, observed.TerminalCount);
    }

    [Theory]
    [InlineData("Draining", false, "shutdown")]
    [InlineData("Relocating", false, "stale_target")]
    [InlineData("Relocating", true, "stale_target")]
    public async Task Accepted_Ready_send_ends_in_diagnostics_without_replacement(
        string hostMode,
        bool sealedAdmission,
        string expectedReason
    ) => await RunAcceptedReadySendDiagnosticAsync(hostMode, sealedAdmission, expectedReason);

    [Fact]
    public async Task Accepted_Ready_send_diagnostic_ignores_delayed_dispatch_error_for_other_spot()
    {
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var blocker = new ZLinkMessageFlowTracer(
            options,
            new BlockingDeliveryLogger(entered, release)
        );
        var priorSpotId = $"prior-close-{Guid.NewGuid():N}";
        var priorFlowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"prior-close-{Guid.NewGuid():N}.flow"
        );
        try
        {
            blocker.Trace(
                new ZLinkMessageFlowEvent(
                    ZLinkMessageFlowOutcome.Received,
                    ZLinkDispatchErrorSurface.InstanceSpot,
                    ZLinkDispatchMessageKind.Send,
                    PacketName: "blocker",
                    SpotId: priorSpotId
                )
            );
            Assert.True(entered.Wait(Wait));
            using (var priorFlow = new TestHostMessageFlowListener(priorFlowPath))
            {
                var priorTracer = new ZLinkMessageFlowTracer(options);
                priorTracer.TraceDispatchError(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.InstanceSpot,
                        ZLinkDispatchMessageKind.Request,
                        ZLinkDispatchErrorReason.Shutdown,
                        ZLinkDispatchErrorAction.ReplyError,
                        "prior-close-request",
                        SpotCloseHost.MeshName,
                        SpotId: priorSpotId,
                        Exception: new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.ShuttingDown,
                            "Prior scenario dispatch error."
                        )
                    )
                );
            }
            var observed = await RunAcceptedReadySendDiagnosticAsync(
                "Draining",
                sealedAdmission: false,
                expectedReason: "shutdown",
                onListenerAttached: listener =>
                {
                    release.Set();
                    global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
                    Assert.Contains(
                        listener.ReadLines(),
                        line =>
                            line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                            && HasSpotId(line, priorSpotId)
                    );
                }
            );
            Assert.Equal("instance_spot", observed.Surface);
            Assert.Equal("shutdown", observed.Reason);
        }
        finally
        {
            release.Set();
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        }
    }

    private sealed class BlockingDeliveryLogger(
        ManualResetEventSlim entered,
        ManualResetEventSlim release
    ) : Microsoft.Extensions.Logging.ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            entered.Set();
            release.Wait(TimeSpan.FromSeconds(10));
        }
    }

    private async Task<SendDiagnosticObservation> RunAcceptedReadySendDiagnosticAsync(
        string hostMode,
        bool sealedAdmission,
        string expectedReason,
        Action<TestHostMessageFlowListener>? onListenerAttached = null
    )
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"release-ready-send-{hostMode}-{sealedAdmission}-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        onListenerAttached?.Invoke(listener);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"release-ready-send-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var closing = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(closing);

        var flowId = Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamFlowId.Create();
        try
        {
            using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
                await host.SendInstanceAsync(spotId, "ready-send-released");
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);
            host.Runtime.DrainAdmission.BeginDrain(
                hostMode == "Draining" ? ZLinkDrainOwner.Shutdown : ZLinkDrainOwner.Relocation
            );
            if (sealedAdmission)
                host.Runtime.DrainAdmission.Seal();
            host.State.ReleaseOnClosing.TrySetResult();
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            await closing.PendingApplicationCompletion.WaitAsync(Wait);
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
            Assert.DoesNotContain("ready-send-released", host.State.InstanceHandlerMarkers);
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
            var record = SingleDispatchErrorForFlow(listener, flowId);
            Assert.Contains("\"action\":\"drop\"", record);
            Assert.Contains($"\"reason\":\"{expectedReason}\"", record);
            Assert.Contains($"\"spot_id\":\"{spotId}\"", record);
            var diagnostic = await ObserveSendDiagnosticAsync(
                listener,
                line => HasFlowId(line, flowId)
            );
            Assert.Equal("instance_spot", diagnostic.Surface);
            Assert.Equal(expectedReason, diagnostic.Reason);
            return diagnostic;
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Theory]
    [InlineData("Draining", false, ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData("Relocating", false, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("Relocating", true, ZLinkFrameworkErrorKind.Unavailable)]
    public async Task Accepted_Ready_request_ends_without_replacement(
        string hostMode,
        bool sealedAdmission,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"release-ready-request-{hostMode}-{sealedAdmission}-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"release-ready-request-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var closing = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(closing);

        var flowId = Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamFlowId.Create();
        Task<SpotCloseInstanceReply> pending;
        using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
            pending = host.RequestInstanceAsync(spotId, "ready-request-released");
        try
        {
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);
            host.Runtime.DrainAdmission.BeginDrain(
                hostMode == "Draining" ? ZLinkDrainOwner.Shutdown : ZLinkDrainOwner.Relocation
            );
            if (sealedAdmission)
                host.Runtime.DrainAdmission.Seal();
            host.State.ReleaseOnClosing.TrySetResult();
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                pending.WaitAsync(Wait)
            );
            Assert.Equal(expectedKind, failure.Kind);
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            await closing.PendingApplicationCompletion.WaitAsync(Wait);
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
            Assert.DoesNotContain("ready-request-released", host.State.InstanceHandlerMarkers);
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
            var record = SingleDispatchErrorForFlow(listener, flowId);
            Assert.Contains("\"surface\":\"instance_spot\"", record);
            Assert.Contains("\"message_kind\":\"request\"", record);
            Assert.Contains("\"action\":\"reply_error\"", record);
            var expectedReason = hostMode == "Draining" ? "shutdown" : "stale_target";
            Assert.Contains($"\"reason\":\"{expectedReason}\"", record);
            Assert.Contains($"\"spot_id\":\"{spotId}\"", record);
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Accepted_Ready_rejection_diagnostic_records_target_spot_id(
        bool senderIsSpot,
        bool isRequest
    )
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"reject-target-spot-id-{senderIsSpot}-{isRequest}-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync();

        string? senderSpotId = null;
        IZLinkInstanceSpotContext? senderContext = null;
        if (senderIsSpot)
        {
            senderSpotId = $"reject-sender-spot-{Guid.NewGuid():N}";
            host.State.OnInstanceConstructed = context =>
            {
                if (context.SpotId == senderSpotId)
                    senderContext = context;
            };
            await host.RequestInstanceAsync(senderSpotId);
            Assert.NotNull(senderContext);
        }

        var targetSpotId = $"reject-target-spot-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(targetSpotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(targetSpotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;

        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(targetSpotId)
                    )
            )
            .Snapshot;
        var closing = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                targetSpotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(closing);

        var flowId = Systems.Zlink.Stream.Connector.Runtime.Protocol.ZlinkStreamFlowId.Create();
        Task<SpotCloseInstanceReply>? pending = null;
        try
        {
            if (senderIsSpot)
            {
                host.State.OnInstanceHandler = async _ =>
                {
                    using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
                    {
                        if (isRequest)
                            pending = senderContext!
                                .Outbound.RequestToSpot(
                                    targetSpotId,
                                    new SpotCloseProbeRequest("spot-reject")
                                )
                                .InstanceSpot(SpotCloseHost.InstanceType)
                                .InMesh(SpotCloseHost.MeshName)
                                .Timeout(TimeSpan.FromSeconds(10))
                                .Async<SpotCloseInstanceReply>()
                                .AsTask();
                        else
                            await senderContext!
                                .Outbound.SendToSpot(
                                    targetSpotId,
                                    new SpotCloseProbeSignal("spot-reject")
                                )
                                .InstanceSpot(SpotCloseHost.InstanceType)
                                .InMesh(SpotCloseHost.MeshName)
                                .Async();
                    }
                };
                await host.RequestInstanceAsync(senderSpotId!, "trigger-from-spot");
                host.State.OnInstanceHandler = null;
            }
            else
            {
                using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
                {
                    if (isRequest)
                        pending = host.RequestInstanceAsync(targetSpotId, "non-spot-reject");
                    else
                        await host.SendInstanceAsync(targetSpotId, "non-spot-reject");
                }
            }

            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);
            host.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown);
            host.State.ReleaseOnClosing.TrySetResult();
            if (pending is not null)
            {
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    pending.WaitAsync(Wait)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            }
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            await closing.PendingApplicationCompletion.WaitAsync(Wait);
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();

            var record = SingleDispatchErrorForFlow(listener, flowId);
            Assert.Contains("\"surface\":\"instance_spot\"", record);
            Assert.Contains($"\"spot_id\":\"{targetSpotId}\"", record);
            if (senderSpotId is not null)
                Assert.DoesNotContain($"\"spot_id\":\"{senderSpotId}\"", record);
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Theory]
    [InlineData(
        true,
        ZLinkFrameworkErrorKind.InvalidOperation,
        (int)Pb.FrameworkErrorCode.SpotGenerationStale
    )]
    [InlineData(false, ZLinkFrameworkErrorKind.Unavailable, (int)Pb.FrameworkErrorCode.SpotMoving)]
    public async Task Close_owner_preserves_known_failure_code(
        bool staleGeneration,
        ZLinkFrameworkErrorKind kind,
        int code
    )
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-owner-cause-{Guid.NewGuid():N}";
        var initial = await host.RequestInstanceAsync(spotId);
        await using var otherOwner = await SpotCloseHost.StartAsync(host.Store);
        var catalog = otherOwner.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await catalog.CloseAsync(
                spotId,
                staleGeneration ? initial.Generation + 1 : initial.Generation,
                CancellationToken.None
            )
        );
        Assert.Equal(kind, error.Kind);
        var reply = ZLinkRequestFailureMapper.TargetFailureReply(error);
        Assert.Equal(RequestResult.Conflict, reply.Result);
        Assert.Equal((Pb.FrameworkErrorCode)code, reply.FailureCode);
    }

    [Fact]
    public async Task Retained_intents_precede_native_request_held_before_instance_publication()
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"native-fifo-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-fifo-{Guid.NewGuid():N}";
        var initial = await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        var close = host.State.ContextCloseTask!;
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(activation);
        var first = await AdmitRetainedIntentAsync(
            host,
            activation,
            authority,
            spotId,
            "pending-first"
        );
        var second = await AdmitRetainedIntentAsync(
            host,
            activation,
            authority,
            spotId,
            "pending-second"
        );
        var initialized = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.State.OnReinitialize = async generation =>
        {
            Assert.NotEqual(initial.Generation, generation);
            var ready = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await host
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            Assert.Equal(generation, ready.ObjectGeneration);
            initialized.TrySetResult();
            await release.Task;
        };
        host.State.ReleaseOnClosing.TrySetResult();
        try
        {
            await initialized.Task.WaitAsync(Wait);
            await host
                .Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
                .InvalidateSpotRouteAsync(new ZLinkSpotLocationKey(spotId));
            var before = GetIngressPermits();
            var arrivedDuringInitialization = host.RequestInstanceAsync(spotId, "after-pending");
            await ObserveMappedIngressAsync().WaitAsync(Wait);
            Assert.False(arrivedDuringInitialization.IsCompleted);
            Assert.Empty(host.State.PendingHandlerGenerations);
            release.TrySetResult();
            Assert.Equal(RequestResult.Ok, (await first.WaitAsync(Wait)).Result);
            Assert.Equal(RequestResult.Ok, (await second.WaitAsync(Wait)).Result);
            Assert.Equal(
                "after-pending",
                (await arrivedDuringInitialization.WaitAsync(Wait)).Marker
            );
            Assert.True(await close.WaitAsync(Wait));
            Assert.Equal(
                new[] { "pending-first", "pending-second", "after-pending" },
                host.State.InstanceHandlerMarkers.Where(static marker => marker != "initial")
            );

            ulong GetIngressPermits() =>
                (
                    host.Runtime.GetHostCapacityStatus()
                    ?? throw new InvalidOperationException(
                        "The running test host has no capacity projection."
                    )
                )
                    .ApplicationJobQueue
                    .PermitsInUse;

            async Task ObserveMappedIngressAsync()
            {
                using var ingressDeadline = new CancellationTokenSource(Wait);
                while (GetIngressPermits() <= before)
                {
                    ingressDeadline.Token.ThrowIfCancellationRequested();
                    if (arrivedDuringInitialization.IsCompleted)
                    {
                        await arrivedDuringInitialization;
                        throw new InvalidOperationException(
                            "The native request completed before Instance publication."
                        );
                    }
                    await Task.Yield();
                }
            }
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false)]
#if DEBUG
    [InlineData(true)]
#endif
    public async Task A_second_Close_preserves_the_retained_intent_on_the_next_incarnation(
        bool holdCatalog
    )
    {
        using var fixture = JsonDocument.Parse(
            await File.ReadAllTextAsync(
                Path.Combine(
                    Common.FrameworkTestEnvironment.GetRepoRoot(),
                    "framework/runtime/conformance/spot-close-v1.json"
                )
            )
        );
        var scenario = Assert.Single(
            fixture.RootElement.GetProperty("successorCloseCases").EnumerateArray()
        );
        Assert.Equal(
            "successor-context-close-retains-next-intent",
            scenario.GetProperty("name").GetString()
        );
        var expected = scenario.GetProperty("expect");
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"second-close-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-twice-{Guid.NewGuid():N}";
        var initial = await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        var firstClose = host.State.ContextCloseTask!;
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(activation);
        var first = await AdmitRetainedIntentAsync(
            host,
            activation,
            authority,
            spotId,
            "pending-close"
        );
        var second = await AdmitRetainedIntentAsync(
            host,
            activation,
            authority,
            spotId,
            "pending-second"
        );
        var releaseCatalog = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Task? heldCatalog = null;
#if DEBUG
        if (holdCatalog)
        {
            var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
            ZLinkStateLane? catalogLane = null;
            ZLinkStateLane.WorkObserver.Value = (stage, lane) =>
            {
                if (stage == "lane-entry")
                    catalogLane = lane;
            };
            await catalog.CloseTransactionCountAsync();
            ZLinkStateLane.WorkObserver.Value = null;
            Assert.NotNull(catalogLane);
            var pendingCalls = 0;
            host.State.OnInstanceHandler = _ =>
            {
                if (++pendingCalls == 1)
                {
                    // Contend with the catalog without delaying either handler.
                    heldCatalog = catalogLane
                        .RunAsync(async () => await releaseCatalog.Task)
                        .AsTask();
                    var gate = ZLinkSerialTurn.Current!.ExecutionGate!;
                    gate.GateOperation = _ =>
                    {
                        // Release when Close is registered, or when the defect
                        // lets the next handler run first. Neither handler waits.
                        if (gate.LifecyclePendingCount != 0)
                            releaseCatalog.TrySetResult();
                    };
                }
                else
                    releaseCatalog.TrySetResult();
                return Task.CompletedTask;
            };
        }
#endif
        try
        {
            host.State.ReleaseOnClosing.TrySetResult();
            Assert.Equal(RequestResult.Ok, (await first.WaitAsync(Wait)).Result);
            Assert.Equal(RequestResult.Ok, (await second.WaitAsync(Wait)).Result);
            Assert.Equal(
                expected
                    .GetProperty("closeResults")
                    .EnumerateArray()
                    .Select(value => value.GetBoolean()),
                new[]
                {
                    await firstClose.WaitAsync(Wait),
                    await host.State.ContextCloseTask!.WaitAsync(Wait),
                }
            );
            Assert.Equal(
                new[] { "pending-close", "pending-second" },
                host.State.InstanceHandlerMarkers.Where(static marker => marker != "initial")
            );
            var executed = host.State.PendingHandlerGenerations.ToArray();
            output.WriteLine($"holdCatalog={holdCatalog}; pending=[{string.Join(",", executed)}]");
            Assert.Equal(2, executed.Length);
            Assert.NotEqual(initial.Generation, executed[0]);
            Assert.NotEqual(executed[0], executed[1]);
            Assert.Equal(3, host.State.InitializedGenerations.Count);
            var initialized = host.State.InitializedGenerations.ToList();
            Assert.Equal(
                expected
                    .GetProperty("handlerIncarnations")
                    .EnumerateArray()
                    .Select(value => value.GetInt32()),
                executed.Select(generation => initialized.IndexOf(generation) + 1)
            );
        }
        finally
        {
            releaseCatalog.TrySetResult();
            if (heldCatalog is not null)
                await heldCatalog.WaitAsync(Wait);
        }
    }

    [Fact]
    public async Task Disposing_a_successor_completes_its_unstarted_retained_intent_with_Unavailable()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-successor-stop-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        var closed = host.State.ContextCloseTask!;
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var store = host.Runtime.Registration.Locations.ResolveStore()!;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            )
            .Snapshot;
        var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        var activation = await catalog.TryGetInstanceActivationAsync(
            spotId,
            SpotCloseHost.InstanceType,
            authority.ObjectGeneration
        );
        Assert.NotNull(activation);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.State.OnPendingHandler = async _ =>
        {
            entered.TrySetResult();
            await release.Task;
        };
        try
        {
            var first = await AdmitRetainedIntentAsync(
                host,
                activation,
                authority,
                spotId,
                "pending-hold"
            );
            var second = await AdmitRetainedIntentAsync(
                host,
                activation,
                authority,
                spotId,
                "pending-second"
            );
            host.State.ReleaseOnClosing.TrySetResult();
            await entered.Task.WaitAsync(Wait);
            var successorAuthority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await store.ReadAuthorityAsync(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                    )
                )
                .Snapshot;
            var successor = await catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                successorAuthority.ObjectGeneration
            );
            Assert.NotNull(successor);
            Assert.NotSame(activation, successor);
            var disposing = successor.DisposeAsync().AsTask();
            release.TrySetResult();
            await disposing.WaitAsync(Wait);
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                second.WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Equal(RequestResult.Ok, (await first.WaitAsync(Wait)).Result);
            Assert.True(await closed.WaitAsync(Wait));
            Assert.DoesNotContain("pending-second", host.State.InstanceHandlerMarkers);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task Close_reincarnates_an_intent_delivered_while_another_ingress_holds_the_state_lane()
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"ingress-admission-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-late-admit-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        var closed = host.State.ContextCloseTask!;
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var store = host.Runtime.Registration.Locations.ResolveStore()!;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            )
            .Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(activation);

        // Another ingress turn of this Spot holds the state lane while the
        // intent is delivered and Close continues to step 3.
        var laneEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var laneRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var busyIngress = activation
            ._serial.RunIngressAsync(async () =>
            {
                laneEntered.TrySetResult();
                await laneRelease.Task;
            })
            .AsTask();
        await laneEntered.Task.WaitAsync(Wait);
        Task<Task<InstanceSpotActivationTerminal>> admission;
        try
        {
            admission = AdmitRetainedIntentAsync(
                host,
                activation,
                authority,
                spotId,
                "pending-late"
            );
            Assert.False(admission.IsCompleted);
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
            laneRelease.TrySetResult();
        }
        await busyIngress.WaitAsync(Wait);
        var pending = await admission.WaitAsync(Wait);

        // Spot messaging §7 steps 1 and 3: the intent reached this node before
        // the step 3 decision, so it stays behind Close and runs on the next
        // incarnation.
        Assert.Equal(RequestResult.Ok, (await pending.WaitAsync(Wait)).Result);
        Assert.True(await closed.WaitAsync(Wait));
        Assert.Contains("pending-late", host.State.InstanceHandlerMarkers);
        Assert.Equal(2, host.State.InitializedGenerations.Count);
    }

    [Fact]
    public async Task Retained_intent_waits_for_successor_publication()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"publication-old-{Guid.NewGuid():N}";
        var successorId = $"publication-new-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        await host.RequestInstanceAsync(successorId);
        var store = host.Runtime.Registration.Locations.ResolveStore()!;
        var catalog = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog;
        var oldAuthority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            )
            .Snapshot;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(successorId)
                )
            )
            .Snapshot;
        var activation = (
            await catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                oldAuthority.ObjectGeneration
            )
        )!;
        var successor = (
            await catalog.TryGetInstanceActivationAsync(
                successorId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            )
        )!;
        try
        {
            await activation.BeginCloseBoundaryAsync(CancellationToken.None);
            activation.BeginCommittedClose("Spot context");
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var publishEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var releasePublication = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            host.State.OnPendingHandler = _ =>
            {
                entered.TrySetResult();
                return Task.CompletedTask;
            };
            var retained = await AdmitRetainedIntentAsync(
                host,
                activation,
                oldAuthority,
                spotId,
                "pending-hold"
            );
            var commit = activation
                .SetSuccessorAsync(
                    successor,
                    authority,
                    null,
                    async completeSuccessor =>
                    {
                        publishEntered.TrySetResult();
                        await releasePublication.Task;
                        await completeSuccessor();
                    }
                )
                .AsTask();
            try
            {
                await publishEntered.Task.WaitAsync(Wait);
                Assert.True(activation._serial.HasPendingAcceptedState(static _ => true));
                Assert.False(entered.Task.IsCompleted);
            }
            finally
            {
                releasePublication.TrySetResult();
                await commit.WaitAsync(Wait);
            }
            Assert.Equal(RequestResult.Ok, (await retained.WaitAsync(Wait)).Result);
            Assert.True(entered.Task.IsCompleted);
        }
        finally
        {
            await activation.DisposeAsync();
        }
    }

    // The first message of an Instance Spot is in memory while the Spot is created. Its job
    // does not wait for memory, but it counts until its handler starts (spec 04 §3).
    [Fact]
    public async Task First_instance_message_counts_as_a_job_and_never_waits_for_memory()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var jobs = host.Runtime.ApplicationJobQueue!;
        Assert.Equal(0UL, jobs.JobMemoryBytes);
        var full = jobs.CountHeld(
            ZLinkApplicationJobOrigin.Local,
            checked((long)jobs.JobMemoryLimitBytes)
        );
        var held = jobs.JobMemoryBytes;
        var waiting = jobs.AcquireLocalAsync(0, CancellationToken.None).AsTask();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.State.OnInstanceHandler = cancellationToken =>
        {
            entered.TrySetResult();
            return release.Task.WaitAsync(cancellationToken);
        };
        var spotId = $"first-message-{Guid.NewGuid():N}";
        try
        {
            var created = host.RequestInstanceAsync(spotId);
            await entered.Task.WaitAsync(Wait);
            Assert.Equal(held, jobs.JobMemoryBytes);
            Assert.False(waiting.IsCompleted);

            // The running handler keeps the next activation message in the Spot's queue.
            var (activation, authority) = await GetInstanceActivationAsync(host, spotId);
            var second = await AdmitRetainedIntentAsync(
                    host,
                    activation,
                    authority,
                    spotId,
                    "second"
                )
                .WaitAsync(Wait);
            Assert.False(waiting.IsCompleted);
            Assert.Equal(2UL, jobs.GetStatus().QueuedApplicationJobs);
            // One record costs 4096 bytes and twice its payload.
            Assert.True(jobs.JobMemoryBytes > held + 4096);

            release.TrySetResult();
            Assert.Equal("initial", (await created.WaitAsync(Wait)).Marker);
            Assert.Equal(RequestResult.Ok, (await second.WaitAsync(Wait)).Result);
            Assert.Equal(held, jobs.JobMemoryBytes);
            Assert.False(waiting.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
            full.Dispose();
            (await waiting.WaitAsync(Wait)).Dispose();
        }
        Assert.Equal(0UL, jobs.JobMemoryBytes);
    }

    // The job counts before its record exists. A message that cannot become a record gives it back.
    [Fact]
    public async Task Activation_message_that_cannot_become_a_record_returns_its_job()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var jobs = host.Runtime.ApplicationJobQueue!;
        var spotId = $"unreadable-message-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var (activation, authority) = await GetInstanceActivationAsync(host, spotId);
        Assert.Equal(0UL, jobs.JobMemoryBytes);
        var repeated = new Pb.MetadataFrame();
        repeated.Items.Add(new Pb.MetadataEntry { Key = "key", Value = "first" });
        repeated.Items.Add(new Pb.MetadataEntry { Key = "key", Value = "second" });

        await Assert.ThrowsAsync<ArgumentException>(() =>
            AdmitRetainedIntentAsync(host, activation, authority, spotId, "refused", repeated)
        );
        Assert.Equal(0UL, jobs.JobMemoryBytes);
        Assert.Equal(0UL, jobs.GetStatus().QueuedApplicationJobs);
    }

    private static async Task<(
        ZLinkSpotActivation Activation,
        ZLinkAuthoritySnapshot Authority
    )> GetInstanceActivationAsync(SpotCloseHost host, string spotId)
    {
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(activation);
        return (activation, authority);
    }

    // The reply to the message that activated a Spot can precede the end of the activation's
    // lifecycle item. A Close requested between them starts behind that item, and the messages
    // before it still run on this incarnation (Spot messaging §7 step 1).
    private static async Task LifecycleLaneIsFreeAsync(ZLinkSpotActivation activation) =>
        Assert.True(
            await activation
                ._serial.PostLifecycleOperation((_, _) => ValueTask.FromResult(true))!
                .WaitAsync(Wait)
        );

    private static async Task<Task<InstanceSpotActivationTerminal>> AdmitRetainedIntentAsync(
        SpotCloseHost host,
        ZLinkSpotActivation activation,
        ZLinkAuthoritySnapshot authority,
        string spotId,
        string marker,
        Pb.MetadataFrame? metadata = null
    )
    {
        var node = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
        var operationId = node.AllocateOperationId();
        var operation = new InstanceSpotActivationOperation(
            new InstanceSpotActivationTarget(
                SpotCloseHost.MeshName,
                node.RoutingId,
                node.MeshStatus().LifecycleGeneration,
                spotId,
                SpotCloseHost.InstanceType,
                authority.StoreVersion
            ),
            node.RoutingId,
            node.MeshStatus().LifecycleGeneration,
            string.Empty,
            operationId,
            true,
            operationId.Low,
            checked((ulong)DateTimeOffset.UtcNow.Add(Wait).ToUnixTimeMilliseconds())
        );
        var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
            ZLinkClientCallCodec.CreateEnvelope(
                TimeProvider.System,
                ZLinkMessageKind.Request,
                SpotCloseHost.MeshName,
                nameof(SpotCloseProbeRequest),
                Wait
            ),
            new SpotCloseProbeRequest(marker),
            host.Runtime.Registration.Codecs
        );
        try
        {
            return await activation
                .AdmitDurableActivationAsync(
                    operation.OperationId,
                    operation.SourceNodeRid,
                    operation.SourceSpotId,
                    new ZLinkServiceWireCodec.RequestSourceFence(
                        authority.OwnerId,
                        checked((ulong)authority.OwnerLeaseGeneration),
                        operation.SourceNodeRid,
                        operation.SourceNodeGeneration
                    ),
                    operation.Target.TargetNodeGeneration,
                    authority.AuthorityOwnerGeneration,
                    checked((ulong)authority.OwnerLeaseGeneration),
                    parts.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray(),
                    metadata,
                    true,
                    CancellationToken.None,
                    operation
                )
                .ConfigureAwait(false);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    // Close step 3 decides release with no Instance intent message waiting
    // while the Store holds its Delete. An Instance intent message arriving at
    // the owner in that window is refused before admission with the owner
    // fence code, so its caller re-reads authority instead of waiting for an
    // incarnation this Close never creates.
    private static async Task<CloseBranchObservation> RunIntentAfterReleaseDecisionAsync()
    {
        var order = new ConcurrentQueue<string>();
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-instance-{Guid.NewGuid():N}";
        var initial = await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var current = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                current.ObjectGeneration
            );
        Assert.NotNull(activation);
        host.Store.ObserveAuthorityReleaseFor = spotId;
        host.Store.OnAuthorityReleased = () => order.Enqueue("authorityReleased");
        host.Store.HoldAuthorityDeleteFor = spotId;
        var initializedBefore = host.State.InitializedGenerations.Count;
        host.State.ReleaseOnClosing.TrySetResult();
        // Step 3 has decided release: its Delete waits in the Store.
        await host.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
        var late = await AdmitRetainedIntentAsync(host, activation, current, spotId, "late");

        host.Store.ReleaseAuthorityDelete.TrySetResult();
        Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => late.WaitAsync(Wait));
        return new CloseBranchObservation(
            await host.AuthorityAsync(spotId),
            order.ToArray(),
            host.State.PendingHandlerGenerations.Count(generation =>
                generation == initial.Generation
            ),
            host.State.PendingHandlerGenerations.Count(generation =>
                generation != initial.Generation
            ),
            host.State.InitializedGenerations.Count - initializedBefore,
            failure.Kind.ToString(),
            1,
            host.Store.MissingPlacementCalls,
            false,
            false,
            false,
            false,
            false,
            failure.FrameworkFailureCode == (int)Pb.FrameworkErrorCode.SpotMoving
                ? "spotMoving"
                : failure.FrameworkFailureCode.ToString(
                    System.Globalization.CultureInfo.InvariantCulture
                )
        );
    }

    private static async Task<CloseBranchObservation> RunCloseBranchAsync(
        string name,
        string hostMode = "Serving",
        string relocationSeal = "before"
    )
    {
        if (name == "intent-after-release-decision-refused-before-admission")
            return await RunIntentAfterReleaseDecisionAsync();
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"branch-{name}-{hostMode}-{Guid.NewGuid():N}.flow"
        );
        using var flow = new TestHostMessageFlowListener(flowPath);
        System.Console.WriteLine($"Message flow file: {flowPath}");
        var failInitialize = name == "reincarnate-initialization-fails";
        var hasIntent =
            name
            is "reincarnate-pending-intent"
                or "reincarnate-initialization-fails"
                or "release-during-host-drain-or-relocation";
        var noIntentOnly = name == "closing-message-without-intent";
        var order = new ConcurrentQueue<string>();
        var objectGenerationChanged = false;
        var ownerGenerationChanged = false;
        var ownerPreserved = false;
        var leasePreserved = false;
        var capacityPreserved = false;
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-instance-{Guid.NewGuid():N}";
        var initial = await host.RequestInstanceAsync(spotId);
        var oldAuthority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        var closeReply = await host.RequestInstanceAsync(spotId);
        Assert.Equal(initial.Generation, closeReply.Generation);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        host.State.ThrowOnInitialize = failInitialize;
        host.State.OnReinitialize = async generation =>
        {
            var observed = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await host
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            Assert.Equal(generation, observed.ObjectGeneration);
            objectGenerationChanged = oldAuthority.ObjectGeneration != observed.ObjectGeneration;
            ownerGenerationChanged =
                oldAuthority.AuthorityOwnerGeneration != observed.AuthorityOwnerGeneration;
            ownerPreserved = oldAuthority.OwnerId == observed.OwnerId;
            leasePreserved = oldAuthority.OwnerLeaseGeneration == observed.OwnerLeaseGeneration;
            capacityPreserved = oldAuthority.Allocation == observed.Allocation;
            Assert.True(objectGenerationChanged);
            order.Enqueue("authorityReincarnated");
            if (!failInitialize)
                order.Enqueue("newIncarnationInitialized");
        };
        host.State.BranchOrder = order;
        if (hostMode != "Serving")
        {
            host.Store.ObserveAuthorityReleaseFor = spotId;
            host.Store.OnAuthorityReleased = () => order.Enqueue("authorityReleased");
        }
        var current = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                current.ObjectGeneration
            );
        Assert.NotNull(activation);
        var pending = hasIntent
            ? await AdmitRetainedIntentAsync(host, activation, current, spotId, "pending")
            : null;
        Assert.Equal(hasIntent, activation.HasPendingCreationIntent);
        var noIntent = await host.RequestAsync(spotId);
        Assert.Equal(
            ZLinkFrameworkErrorKind.NotFound,
            Assert.IsType<ZLinkFrameworkException>(noIntent).Kind
        );
        var callsBefore = host.State.HandlerCalls;
        host.Store.ObserveMissingPlacementFor = spotId;
        var initializedBefore = host.State.InitializedGenerations.Count;
        if (hostMode != "Serving")
            host.Runtime.DrainAdmission.BeginDrain(
                hostMode == "Draining" ? ZLinkDrainOwner.Shutdown : ZLinkDrainOwner.Relocation
            );
        string? terminalKind = noIntentOnly ? "NotFound" : null;
        var terminalCount = noIntentOnly ? 1 : 0;
        if (noIntentOnly)
        {
            Assert.Equal(callsBefore, host.State.HandlerCalls);
            Assert.Equal(initializedBefore, host.State.InitializedGenerations.Count);
        }
        if (hostMode == "Relocating" && relocationSeal == "after")
            host.Runtime.DrainAdmission.Seal();
        host.State.ReleaseOnClosing.TrySetResult();
        if (failInitialize)
        {
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                pending!.WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, failure.Kind);
            await Assert.ThrowsAsync<SpotCloseProbeFailure>(() =>
                host.State.ContextCloseTask!.WaitAsync(Wait)
            );
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
            order.Enqueue("newGenerationDeleted");
            order.Enqueue("pendingMessagesTypedFailure");
            Assert.Equal(callsBefore, host.State.HandlerCalls);
            terminalKind = "typedFailure";
            terminalCount = 1;
        }
        else if (hostMode != "Serving")
        {
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                pending!.WaitAsync(Wait)
            );
            Assert.Equal(
                hostMode == "Draining"
                    ? ZLinkFrameworkErrorKind.ShuttingDown
                    : ZLinkFrameworkErrorKind.Unavailable,
                failure.Kind
            );
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
            order.Enqueue("pendingMessagesTerminated");
            terminalKind = failure.Kind.ToString();
            terminalCount = 1;
        }
        else if (hasIntent)
        {
            var terminal = await pending!.WaitAsync(Wait);
            Assert.Equal(RequestResult.Ok, terminal.Result);
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            var after = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await host
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            Assert.NotEqual(oldAuthority.ObjectGeneration, after.ObjectGeneration);
            Assert.NotEqual(oldAuthority.AuthorityOwnerGeneration, after.AuthorityOwnerGeneration);
            Assert.Equal(oldAuthority.OwnerId, after.OwnerId);
            Assert.Equal(oldAuthority.OwnerLeaseGeneration, after.OwnerLeaseGeneration);
            Assert.Equal(oldAuthority.Allocation, after.Allocation);
            Assert.Equal(callsBefore + 1, host.State.HandlerCalls);
            Assert.Equal(after.ObjectGeneration, host.State.InitializedGenerations.Last());
            terminalKind = "reply";
            terminalCount = 1;
        }
        else
        {
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
            if (!noIntentOnly)
                order.Enqueue("authorityReleased");
        }
        if (hostMode == "Serving" && hasIntent)
        {
            Assert.Equal(2, host.State.InitializedGenerations.Count);
            Assert.NotEqual(initial.Generation, host.State.InitializedGenerations.Last());
        }
        return new CloseBranchObservation(
            await host.AuthorityAsync(spotId),
            order.ToArray(),
            host.State.PendingHandlerGenerations.Count(generation =>
                generation == initial.Generation
            ),
            host.State.PendingHandlerGenerations.Count(generation =>
                generation != initial.Generation
            ),
            host.State.InitializedGenerations.Count - initializedBefore,
            terminalKind,
            terminalCount,
            host.Store.MissingPlacementCalls,
            objectGenerationChanged,
            ownerGenerationChanged,
            ownerPreserved,
            leasePreserved,
            capacityPreserved
        );
    }

    private sealed record CloseBranchObservation(
        string Authority,
        string[] Order,
        int OldHandlerCalls,
        int NewHandlerCalls,
        int FactoryCalls,
        string? Terminal,
        int TerminalCount,
        int MissingPlacementCalls,
        bool ObjectGenerationChanged,
        bool OwnerGenerationChanged,
        bool OwnerPreserved,
        bool LeasePreserved,
        bool CapacityPreserved,
        string? FailureCode = null
    );

    [Fact]
    public async Task Spot_close_fixture_scenarios_hold_on_the_dotnet_runtime()
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"fixture-{Guid.NewGuid():N}.flow"
        );
        using var flow = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        using var fixture = JsonDocument.Parse(
            await File.ReadAllTextAsync(
                Path.Combine(
                    Common.FrameworkTestEnvironment.GetRepoRoot(),
                    "framework",
                    "runtime",
                    "conformance",
                    "spot-close-v1.json"
                )
            )
        );
        var root = fixture.RootElement;
        Assert.Equal("zlink.framework.spot-close", root.GetProperty("fixture").GetString());
        Assert.Equal(1, root.GetProperty("version").GetInt32());

        // Every scenario runs; the failures of all scenarios are reported together.
        var failures = new List<string>();
        foreach (var scenario in root.GetProperty("scenarios").EnumerateArray())
        {
            var name = scenario.GetProperty("name").GetString()!;
            try
            {
                var observed = await RunScenarioAsync(name, scenario.GetProperty("given"))
                    .WaitAsync(TimeSpan.FromSeconds(60));
                AssertExpectation(name, scenario.GetProperty("expect"), observed);
            }
            catch (Exception exception)
            {
                failures.Add(
                    $"{name}: {exception.GetType().Name}: {exception.Message.ReplaceLineEndings(" ")}"
                );
            }
        }
        foreach (var branch in root.GetProperty("closeBranches").EnumerateArray())
        {
            var name = branch.GetProperty("name").GetString()!;
            try
            {
                var given = branch.GetProperty("given");
                var modes =
                    given.TryGetProperty("host", out var hosts)
                    && hosts.ValueKind == JsonValueKind.Array
                        ? hosts.EnumerateArray().Select(static item => item.GetString()!).ToArray()
                        : ["Serving"];
                foreach (var mode in modes)
                {
                    var seals =
                        mode == "Relocating"
                        && given.TryGetProperty("relocationSeal", out var sealValues)
                            ? sealValues
                                .EnumerateArray()
                                .Select(static item => item.GetString()!)
                                .ToArray()
                            : ["before"];
                    foreach (var seal in seals)
                    {
                        var observed = await RunCloseBranchAsync(name, mode, seal)
                            .WaitAsync(TimeSpan.FromSeconds(60));
                        var expected = branch.GetProperty("expect");
                        AssertCloseBranch(expected, observed, mode);
                        if (expected.TryGetProperty("sendDiagnosticsByHost", out var diagnostics))
                        {
                            var diagnostic = diagnostics.GetProperty(mode);
                            var observedDiagnostic = await RunAcceptedReadySendDiagnosticAsync(
                                mode,
                                seal == "after",
                                diagnostic.GetProperty("reason").GetString()!
                            );
                            Assert.Equal(
                                diagnostic.GetProperty("surface").GetString(),
                                observedDiagnostic.Surface
                            );
                            Assert.Equal(
                                diagnostic.GetProperty("reason").GetString(),
                                observedDiagnostic.Reason
                            );
                        }
                    }
                }
            }
            catch (Exception exception)
            {
                failures.Add(
                    $"{name}: {exception.GetType().Name}: {exception.Message.ReplaceLineEndings(" ")}"
                );
            }
        }
        foreach (var routeCase in root.GetProperty("readyRouteCases").EnumerateArray())
        {
            try
            {
                foreach (
                    var intent in routeCase
                        .GetProperty("given")
                        .GetProperty("instanceIntent")
                        .EnumerateArray()
                )
                    await RunReadyRouteCaseAsync(routeCase, intent.GetBoolean())
                        .WaitAsync(TimeSpan.FromSeconds(60));
            }
            catch (Exception exception)
            {
                failures.Add(
                    $"{routeCase.GetProperty("name").GetString()}: {exception.Message.ReplaceLineEndings(" ")}"
                );
            }
        }
        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    private static async Task<SpotCloseHost> StartPeerAsync(
        SpotCloseHost host,
        bool registerInstanceFactory = true,
        bool actorRelocationEnabled = false,
        SpotCloseFaultStore? sharedStore = null
    )
    {
        var source = await SpotCloseHost.StartAsync(
            sharedStore ?? host.Store,
            registerInstanceFactory,
            actorRelocationEnabled: actorRelocationEnabled
        );
        try
        {
            using var peerDeadline = new CancellationTokenSource(Wait);
            await Task.WhenAll(
                source.WaitForPeerAsync(host, peerDeadline.Token),
                host.WaitForPeerAsync(source, peerDeadline.Token)
            );
            return source;
        }
        catch
        {
            await source.DisposeAsync();
            throw;
        }
    }

    private static async Task RunReadyRouteCaseAsync(JsonElement routeCase, bool instanceIntent)
    {
        var given = routeCase.GetProperty("given");
        var expected = routeCase.GetProperty("expect");
        Assert.Equal("mismatch", given.GetProperty("ownerFence").GetString());
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"stale-ready-{Guid.NewGuid():N}";
        var flowPath = Path.Combine(Path.GetTempPath(), "zlink-close-dotnet", $"{spotId}.flow");
        using var flow = new TestHostMessageFlowListener(flowPath);
        await host.RequestInstanceAsync(spotId);
        await using var source = await StartPeerAsync(host);
        var resolved = Assert.IsType<ZLinkResolvedSpotHandle>(
            await source.Runtime.ResolveSpotHandleAsync(spotId, CancellationToken.None)
        );
        var stale = resolved.Snapshot with
        {
            AuthorityOwnerGeneration = resolved.Snapshot.AuthorityOwnerGeneration + 1,
        };
        if (given.GetProperty("authority").GetString() == "Missing")
        {
            host.State.HandlerMode = "closeAndReturn";
            await host.RequestInstanceAsync(spotId);
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
        }
        else
            Assert.Equal("Ready", await host.AuthorityAsync(spotId));
        // A cold activation may land on either node; count both.
        int Handlers() => host.State.HandlerCalls + source.State.HandlerCalls;
        int Factories() =>
            host.State.InitializedGenerations.Count + source.State.InitializedGenerations.Count;
        var handlersBefore = Handlers();
        var factoriesBefore = Factories();
        var placementCalls = 0;
        var target = new ZLinkResolvedSpotHandle(
            stale,
            1,
            _ =>
            {
                placementCalls++;
                return ValueTask.FromResult<(ZLinkSpotHandleSnapshot Snapshot, ulong Version)?>(
                    null
                );
            }
        );
        string? terminal = null;
        SendDiagnosticObservation? sendDiagnostic = null;
        var terminalCount = 0;
        if (
            given.GetProperty("messageKind").GetString() == "request"
            && instanceIntent
            && given.GetProperty("authority").GetString() == "Missing"
        )
        {
            // The source still caches the Ready route it resolved before Close
            // released authority; the public Instance intent call uses it.
            host.Store.ObserveMissingPlacementFor = spotId;
            var reply = await source.RequestInstanceAsync(spotId, "stale");
            Assert.Equal("stale", reply.Marker);
            terminal = "reply";
            terminalCount++;
            placementCalls = host.Store.MissingPlacementCalls;
        }
        else if (given.GetProperty("messageKind").GetString() == "request")
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                new ZLinkRouteSpotRequestCall<SpotCloseProbeRequest>(
                    source.Runtime,
                    target,
                    new("stale"),
                    instanceIntent ? string.Empty : null
                )
                    .Async<SpotCloseInstanceReply>()
                    .AsTask()
            );
            terminal = error.Kind.ToString();
            terminalCount++;
        }
        else
        {
            await new ZLinkRouteSpotSendCall<SpotCloseProbeSignal>(
                source.Runtime,
                target,
                new("stale"),
                instanceIntent ? string.Empty : null
            ).Async();
            sendDiagnostic = await ObserveSendDiagnosticAsync(
                flow,
                line => HasSpotId(line, spotId)
            );
        }
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var record = SingleDispatchError(
            flow,
            $"spot_id={spotId}",
            line => HasSpotId(line, spotId)
        );
        var request = given.GetProperty("messageKind").GetString() == "request";
        Assert.Contains("\"surface\":\"instance_spot\"", record);
        Assert.Contains("\"reason\":\"stale_target\"", record);
        Assert.Contains(request ? "\"action\":\"reply_error\"" : "\"action\":\"drop\"", record);
        Assert.Contains(
            request ? "\"message_kind\":\"request\"" : "\"message_kind\":\"send\"",
            record
        );
        foreach (var field in expected.EnumerateObject())
        {
            switch (field.Name)
            {
                case "messageTerminal":
                    Assert.Equal(field.Value.GetString(), terminal);
                    break;
                case "messageTerminalCount":
                    Assert.Equal(field.Value.GetInt32(), terminalCount);
                    break;
                case "diagnostics":
                    Assert.NotNull(sendDiagnostic);
                    Assert.Equal(1, field.Value.GetArrayLength());
                    break;
                case "surface":
                    Assert.Equal(field.Value.GetString(), sendDiagnostic!.Surface);
                    break;
                case "reason":
                    Assert.Equal(field.Value.GetString(), sendDiagnostic!.Reason);
                    break;
                case "handlerCalls":
                    Assert.Equal(field.Value.GetInt32(), Handlers() - handlersBefore);
                    break;
                case "factoryCalls":
                    Assert.Equal(field.Value.GetInt32(), Factories() - factoriesBefore);
                    break;
                case "missingPlacementCalls":
                    Assert.Equal(field.Value.GetInt32(), placementCalls);
                    break;
                default:
                    throw new Xunit.Sdk.XunitException(
                        $"Unknown Ready route expectation '{field.Name}'."
                    );
            }
        }
    }

    private sealed record SendDiagnosticObservation(string Surface, string Reason);

    [Fact]
    public void Single_dispatch_error_for_flow_ignores_other_flows_and_reports_duplicates()
    {
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"single-dispatch-error-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        const string expectedFlow = "01a2d647-0000-7000-8000-000000000001";
        const string unrelatedFlow = "01a2d647-0000-7000-8000-000000000002";
        var unrelatedLine =
            $"zlink flow: label=dotnet-test-host phase= surface=spot kind=request packet=SpotCloseProbeRequest flow={unrelatedFlow} origin=inbound event=zlink.dispatch_error";
        var expectedLine1 =
            $"zlink flow: label=dotnet-test-host phase= surface=instance_spot kind=send packet=SpotCloseProbeSignal flow={expectedFlow} origin=application event=zlink.dispatch_error reason=stale_target action=drop";
        var expectedLine2 =
            $"zlink flow: label=dotnet-test-host phase= surface=instance_spot kind=send packet=SpotCloseProbeSignal flow={expectedFlow} origin=application event=zlink.dispatch_error reason=shutdown action=drop";

        File.WriteAllLines(flowPath, [unrelatedLine, expectedLine1]);
        Assert.Equal(expectedLine1, SingleDispatchErrorForFlow(listener, expectedFlow));

        File.WriteAllLines(flowPath, [unrelatedLine, expectedLine1, expectedLine2]);
        var failure = Assert.Throws<Xunit.Sdk.XunitException>(() =>
            SingleDispatchErrorForFlow(listener, expectedFlow)
        );
        Assert.IsType<Xunit.Sdk.SingleException>(failure.InnerException);
        Assert.Contains(unrelatedLine, failure.Message, StringComparison.Ordinal);
        Assert.Contains(expectedLine1, failure.Message, StringComparison.Ordinal);
        Assert.Contains(expectedLine2, failure.Message, StringComparison.Ordinal);
    }

    private static bool HasFlowId(string line, string flowId) =>
        line.Contains($" flow={flowId} ", StringComparison.Ordinal);

    private static bool HasSpotId(string line, string spotId) =>
        line.Contains($"\"spot_id\":\"{spotId}\"", StringComparison.Ordinal);

    private static string SingleDispatchErrorForFlow(
        TestHostMessageFlowListener listener,
        string flowId
    ) => SingleDispatchError(listener, $"flow_id={flowId}", line => HasFlowId(line, flowId));

    private static string SingleDispatchError(
        TestHostMessageFlowListener listener,
        string scope,
        Func<string, bool> matches
    )
    {
        var allDispatchErrors = listener
            .ReadLines()
            .Where(line => line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal))
            .ToArray();
        var matching = allDispatchErrors.Where(matches).ToArray();
        try
        {
            return Assert.Single(matching);
        }
        catch (Xunit.Sdk.SingleException exception)
        {
            var details =
                allDispatchErrors.Length == 0
                    ? "(none)"
                    : string.Join(Environment.NewLine, allDispatchErrors);
            throw new Xunit.Sdk.XunitException(
                $"{exception.Message}{Environment.NewLine}Expected 1 zlink.dispatch_error for {scope} (matched {matching.Length}, total {allDispatchErrors.Length}):{Environment.NewLine}{details}",
                exception
            );
        }
    }

    private static async Task<SendDiagnosticObservation> ObserveSendDiagnosticAsync(
        TestHostMessageFlowListener listener,
        Func<string, bool> matches
    )
    {
        using var deadline = new CancellationTokenSource(Wait);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            foreach (var line in listener.ReadLines())
            {
                if (
                    !line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                    || !matches(line)
                )
                    continue;
                var tagsOffset = line.IndexOf(" tags=", StringComparison.Ordinal);
                using var tags = JsonDocument.Parse(line[(tagsOffset + " tags=".Length)..]);
                Assert.Equal(
                    nameof(ZLinkFrameworkException),
                    tags.RootElement.GetProperty("error_type").GetString()
                );
                return new SendDiagnosticObservation(
                    tags.RootElement.GetProperty("surface").GetString()!,
                    tags.RootElement.GetProperty("reason").GetString()!
                );
            }
            await Task.Yield();
        }
    }

    [Fact]
    public async Task Context_close_completes_after_authority_release()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spot = await host.CreateSpotAsync();
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";

        Assert.Equal("handlerReply", await host.RequestAsync(spot.SpotId));
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        var close = host.State.ContextCloseTask;
        Assert.NotNull(close);
        Assert.False(close.IsCompleted);
        Assert.Equal("Closing", await host.AuthorityAsync(spot.SpotId));

        host.State.ReleaseOnClosing.TrySetResult();
        Assert.True(await close.WaitAsync(Wait));
        Assert.Equal("Missing", await host.AuthorityAsync(spot.SpotId));
    }

    // Failover policy §4.4: once Close has released authority, the next
    // Instance intent request cold-activates a new incarnation even when the
    // caller still holds the Ready route it cached before the Close.
    [Fact]
    public async Task Instance_intent_request_on_a_route_cached_before_Close_cold_activates()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"cached-close-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        await using var source = await StartPeerAsync(host);
        Assert.NotNull(await source.Runtime.ResolveSpotHandleAsync(spotId, CancellationToken.None));
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId, "close");
        Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
        Assert.Equal("Missing", await host.AuthorityAsync(spotId));
        host.State.HandlerMode = null;

        var reply = await source.RequestInstanceAsync(spotId, "after-close").WaitAsync(Wait);

        Assert.Equal("after-close", reply.Marker);
        Assert.NotEqual(first.Generation, reply.Generation);
        Assert.Equal("Ready", await host.AuthorityAsync(spotId));
    }

    // Spot messaging §7 step 1: a Close the first handler requests is the next lifecycle item.
    [Fact]
    public async Task The_first_message_of_a_cold_activation_can_close_the_spot()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"activation-close-{Guid.NewGuid():N}";
        host.State.HandlerMode = "closeAndReturn";

        var reply = await host.RequestInstanceAsync(spotId).WaitAsync(Wait);

        Assert.Equal("initial", reply.Marker);
        var close = Assert.IsAssignableFrom<Task<bool>>(host.State.ContextCloseTask);
        Assert.True(await close.WaitAsync(Wait));
        Assert.Equal("Missing", await host.AuthorityAsync(spotId));
    }

    [Fact]
    public async Task Ready_instance_intent_waits_for_successor_while_owner_is_closing()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-ready-intent-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;

        var withoutIntent = Assert.IsType<ZLinkFrameworkException>(await host.RequestAsync(spotId));
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, withoutIntent.Kind);

        var pending = host.RequestInstanceAsync(spotId, "ready-intent");
        try
        {
            Assert.False(pending.IsCompleted);
            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await host
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            var closing = await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.TryGetInstanceActivationAsync(
                    spotId,
                    SpotCloseHost.InstanceType,
                    authority.ObjectGeneration
                );
            Assert.NotNull(closing);
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);
            host.State.ReleaseOnClosing.TrySetResult();
            var reply = await pending.WaitAsync(Wait);
            Assert.NotEqual(first.Generation, reply.Generation);
            Assert.Equal("ready-intent", reply.Marker);
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Fact]
    public async Task Ready_instance_send_keeps_its_intent_across_close()
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"ready-send-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"close-ready-send-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;

        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var closing = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(
                spotId,
                SpotCloseHost.InstanceType,
                authority.ObjectGeneration
            );
        Assert.NotNull(closing);

        try
        {
            await host.SendInstanceAsync(spotId, "ready-send");
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);
            host.State.ReleaseOnClosing.TrySetResult();
            Assert.True(await host.State.ContextCloseTask!.WaitAsync(Wait));
            await host
                .Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
                .InvalidateSpotRouteAsync(new ZLinkSpotLocationKey(spotId));
            var after = await host.RequestInstanceAsync(spotId, "after-ready-send").WaitAsync(Wait);
            Assert.NotEqual(first.Generation, after.Generation);
            Assert.Contains("ready-send", host.State.InstanceHandlerMarkers);
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    private static async Task ObserveOwnerAcceptanceAsync(
        ZLinkSpotActivation closing,
        CancellationToken cancellationToken
    )
    {
        while (!closing.HasPendingCreationIntent)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    private static async Task<SpotCloseObservation> RunScenarioAsync(string name, JsonElement given)
    {
        await using (var host = await SpotCloseHost.StartAsync())
        {
            return name switch
            {
                "close-absent-incarnation-is-false" => await CloseAbsentAsync(host),
                "close-other-generation-is-invalid-operation" => await CloseOtherGenerationAsync(
                    host
                ),
                "close-with-membership-is-false-and-keeps-authority" =>
                    await CloseWithMembershipAsync(host),
                "close-after-accepted-join-observes-its-membership" =>
                    await CloseAfterAcceptedJoinAsync(host),
                "failure-before-closing-commit-keeps-authority" =>
                    await FailureBeforeClosingCommitAsync(host, given),
                "on-closing-failure-is-diagnostic-and-cleanup-continues" =>
                    await OnClosingFailureAsync(host, given),
                _ => throw new Xunit.Sdk.XunitException(
                    $"Spot Close fixture scenario '{name}' has no .NET runner."
                ),
            };
        }
    }

    private static async Task<SpotCloseObservation> CloseAbsentAsync(SpotCloseHost host)
    {
        var spot = await host.CreateSpotAsync();
        var absent = new SpotRef(
            $"absent-{Guid.NewGuid():N}",
            spot.ObjectGeneration,
            spot.MeshName,
            spot.NodeRid
        );
        Assert.Equal("Missing", await host.AuthorityAsync(absent.SpotId));
        return new SpotCloseObservation
        {
            Result = await host.CloseAsync(absent),
            OnClosingCalls = host.State.OnClosingCalls,
        };
    }

    private static async Task<SpotCloseObservation> CloseOtherGenerationAsync(SpotCloseHost host)
    {
        var spot = await host.CreateSpotAsync();
        var result = await host.CloseAsync(
            spot with
            {
                ObjectGeneration = spot.ObjectGeneration + 1,
            }
        );
        return new SpotCloseObservation
        {
            Result = result,
            Authority = await host.AuthorityAsync(spot.SpotId),
            OnClosingCalls = host.State.OnClosingCalls,
        };
    }

    private static async Task<SpotCloseObservation> CloseWithMembershipAsync(SpotCloseHost host)
    {
        var spot = await host.CreateSpotAsync();
        await host.JoinActorAsync(spot.SpotId);
        await host.State.Joined.Task.WaitAsync(Wait);
        var result = await host.CloseAsync(spot);
        return new SpotCloseObservation
        {
            Result = result,
            Authority = await host.AuthorityAsync(spot.SpotId),
            Admission = await host.AdmissionAsync(spot.SpotId),
            OnClosingCalls = host.State.OnClosingCalls,
        };
    }

    // The Join is accepted on the Spot lifecycle lane first and held in
    // OnActorJoinAsync; the manager Close submitted meanwhile must observe the
    // membership that Join decides.
    private static async Task<SpotCloseObservation> CloseAfterAcceptedJoinAsync(SpotCloseHost host)
    {
        var spot = await host.CreateSpotAsync();
        host.State.HoldJoin = true;
        await host.JoinActorAsync(spot.SpotId);
        await host.State.JoinEntered.Task.WaitAsync(Wait);
        var close = host.CloseAsync(spot)
            .ContinueWith(
                task =>
                {
                    host.State.Order.Enqueue("closeCompleted");
                    return task.Result;
                },
                TaskScheduler.Default
            );
        host.State.ReleaseJoin.TrySetResult();
        var result = await close.WaitAsync(Wait);
        return new SpotCloseObservation
        {
            Result = result,
            Authority = await host.AuthorityAsync(spot.SpotId),
            Admission = await host.AdmissionAsync(spot.SpotId),
            OnClosingCalls = host.State.OnClosingCalls,
            Order = host.State.Order.ToArray(),
        };
    }

    private static async Task<SpotCloseObservation> FailureBeforeClosingCommitAsync(
        SpotCloseHost host,
        JsonElement given
    )
    {
        Assert.Equal("ownerFenceMismatch", given.GetProperty("closingCommit").GetString());
        var spot = await host.CreateSpotAsync();
        host.Store.ConflictPutsFor = spot.SpotId;
        var result = await host.CloseAsync(spot);
        host.Store.ConflictPutsFor = null;
        return new SpotCloseObservation
        {
            Result = result,
            Authority = await host.AuthorityAsync(spot.SpotId),
            Admission = await host.AdmissionAsync(spot.SpotId),
            OnClosingCalls = host.State.OnClosingCalls,
        };
    }

    private static async Task<SpotCloseObservation> OnClosingFailureAsync(
        SpotCloseHost host,
        JsonElement given
    )
    {
        Assert.Equal("throws", given.GetProperty("onClosing").GetString());
        var spot = await host.CreateSpotAsync();
        host.State.ThrowOnClosing = true;
        var diagnostics = new ConcurrentQueue<string>();
        host.Runtime.ErrorSink.UnhandledCallbackException += exception =>
        {
            for (
                Exception? current = exception;
                current is not null;
                current = current.InnerException
            )
                if (current is SpotCloseProbeFailure)
                {
                    diagnostics.Enqueue("onClosingFailed");
                    return;
                }
        };
        var result = await host.CloseAsync(spot);
        return new SpotCloseObservation
        {
            Result = result,
            Authority = await host.AuthorityAsync(spot.SpotId),
            OnClosingCalls = host.State.OnClosingCalls,
            Diagnostics = diagnostics.ToArray(),
        };
    }

    private static void AssertExpectation(
        string scenario,
        JsonElement expect,
        SpotCloseObservation observed
    )
    {
        foreach (var property in expect.EnumerateObject())
        {
            var expected = property.Value;
            switch (property.Name)
            {
                case "result":
                    AssertValue(scenario, property.Name, expected, observed.Result);
                    break;
                case "results":
                    Assert.NotNull(observed.Results);
                    Assert.Equal(expected.GetArrayLength(), observed.Results!.Length);
                    for (var index = 0; index < observed.Results.Length; index++)
                        AssertValue(
                            scenario,
                            property.Name,
                            expected[index],
                            observed.Results[index]
                        );
                    break;
                case "authority":
                    Assert.Equal(expected.GetString(), observed.Authority);
                    break;
                case "authorityAfterFailure":
                    Assert.Equal(expected.GetString(), observed.AuthorityAfterFailure);
                    break;
                case "admission":
                    Assert.Equal(expected.GetString(), observed.Admission);
                    break;
                case "onClosingCalls":
                    Assert.Equal(expected.GetInt32(), observed.OnClosingCalls);
                    break;
                case "handlerCalls":
                    Assert.Equal(expected.GetInt32(), observed.HandlerCalls);
                    break;
                case "creationIntent":
                    Assert.Equal(expected.GetBoolean(), observed.CreationIntent);
                    break;
                case "order":
                    Assert.Equal(
                        expected.EnumerateArray().Select(static item => item.GetString()!),
                        observed.Order ?? []
                    );
                    break;
                case "diagnostics":
                    foreach (var diagnostic in expected.EnumerateArray())
                        Assert.Contains(diagnostic.GetString()!, observed.Diagnostics ?? []);
                    break;
                default:
                    throw new Xunit.Sdk.XunitException(
                        $"Scenario '{scenario}' expects unknown field '{property.Name}'."
                    );
            }
        }
    }

    private static void AssertCloseBranch(
        JsonElement expected,
        CloseBranchObservation observed,
        string hostMode
    )
    {
        foreach (var field in expected.EnumerateObject())
        {
            switch (field.Name)
            {
                case "order":
                    Assert.Equal(
                        field.Value.EnumerateArray().Select(static value => value.GetString()!),
                        observed.Order
                    );
                    break;
                case "authority":
                    Assert.Equal(field.Value.GetString(), observed.Authority);
                    break;
                case "oldHandlerCalls":
                    Assert.Equal(field.Value.GetInt32(), observed.OldHandlerCalls);
                    break;
                case "newHandlerCalls":
                    Assert.Equal(field.Value.GetInt32(), observed.NewHandlerCalls);
                    break;
                case "factoryCalls":
                case "thisHostFactoryCalls":
                    Assert.Equal(field.Value.GetInt32(), observed.FactoryCalls);
                    break;
                case "sendDiagnosticsByHost":
                    Assert.Equal(
                        observed.Terminal,
                        field.Value.GetProperty(hostMode).GetProperty("kind").GetString()
                    );
                    break;
                case "missingPlacementCalls":
                    Assert.Equal(field.Value.GetInt32(), observed.MissingPlacementCalls);
                    break;
                case "messageTerminalByHost":
                    Assert.Equal(field.Value.GetProperty(hostMode).GetString(), observed.Terminal);
                    break;
                case "messageTerminal":
                    Assert.Equal(field.Value.GetString(), observed.Terminal);
                    break;
                case "messageTerminalCount":
                    Assert.Equal(field.Value.GetInt32(), observed.TerminalCount);
                    break;
                case "messageFailureCode":
                    Assert.Equal(field.Value.GetString(), observed.FailureCode);
                    break;
                case "objectGeneration":
                    Assert.Equal("storeIssuedDifferent", field.Value.GetString());
                    Assert.True(observed.ObjectGenerationChanged);
                    break;
                case "authorityOwnerGeneration":
                    Assert.Equal("storeIssuedDifferent", field.Value.GetString());
                    Assert.True(observed.OwnerGenerationChanged);
                    break;
                case "owner":
                    Assert.Equal("unchanged", field.Value.GetString());
                    Assert.True(observed.OwnerPreserved);
                    break;
                case "lease":
                    Assert.Equal("unchanged", field.Value.GetString());
                    Assert.True(observed.LeasePreserved);
                    break;
                case "capacity":
                    Assert.Equal("unchanged", field.Value.GetString());
                    Assert.True(observed.CapacityPreserved);
                    break;
                default:
                    throw new Xunit.Sdk.XunitException(
                        $"Unknown Close branch expectation '{field.Name}'."
                    );
            }
        }
    }

    private static void AssertValue(
        string scenario,
        string field,
        JsonElement expected,
        object? observed
    )
    {
        switch (expected.ValueKind)
        {
            case JsonValueKind.True:
            case JsonValueKind.False:
                Assert.True(
                    observed is bool value && value == expected.GetBoolean(),
                    $"{scenario}.{field}: expected {expected}, observed {observed}"
                );
                break;
            case JsonValueKind.String when expected.GetString() == "failure":
                Assert.True(
                    observed is Exception,
                    $"{scenario}.{field}: expected a failure, observed {observed}"
                );
                break;
            case JsonValueKind.String:
                Assert.Equal(expected.GetString(), Describe(observed));
                break;
            default:
                throw new Xunit.Sdk.XunitException(
                    $"Scenario '{scenario}' has an unsupported {field} value {expected}."
                );
        }
    }

    private static string? Describe(object? observed) =>
        observed switch
        {
            ZLinkFrameworkException framework => framework.Kind.ToString(),
            Exception exception => exception.GetType().Name,
            _ => observed?.ToString(),
        };
}

internal sealed record SpotCloseObservation
{
    public object? Result { get; init; }
    public object?[]? Results { get; init; }
    public string? Authority { get; init; }
    public string? AuthorityAfterFailure { get; init; }
    public string? Admission { get; init; }
    public int OnClosingCalls { get; init; }
    public int HandlerCalls { get; init; }
    public bool CreationIntent { get; init; }
    public string[]? Order { get; init; }
    public string[]? Diagnostics { get; init; }
}

internal sealed class SpotCloseHost : IAsyncDisposable
{
    internal const string MeshName = "spot-close";
    internal const string SpotType = "spot-close-probe";
    internal const string OtherSpotType = "spot-close-other";
    internal const string ActorType = "spot-close-actor";
    internal const string InstanceType = "spot-close-instance";

    private readonly ServiceProvider _provider;
    private readonly IHostedService _hosted;

    private readonly TimeProvider? _timeProvider;

    private SpotCloseHost(
        ServiceProvider provider,
        IHostedService hosted,
        SpotCloseFaultStore store,
        SpotCloseProbeState state,
        TimeProvider? timeProvider
    )
    {
        _provider = provider;
        _hosted = hosted;
        _timeProvider = timeProvider;
        Store = store;
        State = state;
        Runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        Manager = provider.GetRequiredService<IZLinkSpotManager>();
    }

    internal ZLinkFrameworkRuntime Runtime { get; }
    internal IZLinkSpotManager Manager { get; }
    internal SpotCloseFaultStore Store { get; }
    internal SpotCloseProbeState State { get; }

    internal async Task WaitForPeerAsync(SpotCloseHost peer, CancellationToken cancellationToken)
    {
        var targetRid = peer.Runtime.GetSpotNodeRuntime(MeshName).Node.RoutingId;
        await foreach (
            var observed in _provider
                .GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(MeshName, cancellationToken)
        )
        {
            if (
                observed.Status.Peers.Any(status =>
                    status.NodeRid == targetRid && status.State == ZLinkPeerState.Ready
                )
            )
                return;
        }
        throw new InvalidOperationException(
            "RouteMesh observation ended before the test peer was ready."
        );
    }

    internal static async Task<SpotCloseHost> StartAsync(
        SpotCloseFaultStore? sharedStore = null,
        bool registerInstanceFactory = true,
        bool registerUserSpotFactory = true,
        int spotLimit = 100,
        TimeProvider? timeProvider = null,
        bool clientOnly = false,
        Action<IServiceCollection, IZLinkMeshObjectServerBuilder>? configureServer = null,
        int actorLimit = 100,
        bool actorRelocationEnabled = false,
        bool relocateInstances = false,
        Action<IZLinkCodecRegistryBuilder>? configureCodecs = null,
        Action<ZLinkLocationOptions>? configureLocations = null,
        TimeSpan? instanceSpotIdleTimeout = null,
        Action<IServiceCollection>? configureServices = null
    )
    {
        var store = sharedStore ?? new SpotCloseFaultStore(new ZLinkInMemoryLocationStore());
        var state = new SpotCloseProbeState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddTransient<SpotCloseProbeHandler>();
        services.AddScoped<SpotCloseScopedResource>();
        services.AddTransient<SpotCloseJoinHandler>();
        services.AddTransient<SpotCloseEntryIdHandler>();
        services.AddTransient<SpotCloseActorGenerationHandler>();
        services.AddTransient<SpotCloseActorGenerationSendHandler>();
        services.AddTransient<SpotCloseInstanceHandler>();
        services.AddTransient<SpotCloseInstanceSignalHandler>();
        services.AddZLinkFramework(options =>
        {
            if (timeProvider is not null)
                options.UseTestTimeProvider(timeProvider);
            options.AddLocationStore(store);
            configureCodecs?.Invoke(options.Codecs);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            configureLocations?.Invoke(options.ConfigureLocations());
            if (clientOnly)
            {
                options
                    .AddRouteMesh(MeshName)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix("actor-client")
                    .Objects()
                    .Client();
                return;
            }
            var meshBuilder = options
                .AddRouteMesh(MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingIdPrefix("spot-close")
                .SetActorLimit(actorLimit)
                .SetSpotLimit(spotLimit);
            if (instanceSpotIdleTimeout is { } idleTimeout)
                meshBuilder.SetInstanceSpotIdleTimeout(idleTimeout);
            var server = meshBuilder
                .Objects()
                .Server()
                .AddEntrySpot<SpotCloseEntrySpot>()
                .AddActorFactory<SpotCloseActor, SpotCloseActorFactory>(
                    ActorType,
                    factory =>
                    {
                        if (actorRelocationEnabled)
                            factory.RecreateOnRelocation();
                        else
                            factory.DisableRelocation();
                    }
                );
            configureServer?.Invoke(services, server);
            if (registerUserSpotFactory)
                server
                    .AddSpotFactory<SpotCloseProbeSpot>(
                        SpotType,
                        static factory => factory.DisableRelocation()
                    )
                    .AddSpotFactory<SpotCloseOtherProbeSpot>(
                        OtherSpotType,
                        static factory => factory.DisableRelocation()
                    );
            if (registerInstanceFactory)
                server.AddInstanceSpotFactory<SpotCloseInstance>(
                    InstanceType,
                    factory =>
                    {
                        if (relocateInstances)
                            factory.RecreateOnRelocation();
                        else
                            factory.DisableRelocation();
                    }
                );
        });
        services.Replace(
            ServiceDescriptor.Singleton(provider => new ZLinkOwnerLeaseTracker(
                provider.GetRequiredService<IZLinkLocationRepository>(),
                provider.GetRequiredService<ZLinkLocationOptions>(),
                timeProvider,
                provider.GetRequiredService<ZLinkLocationStoreHealth>()
            ))
        );
        configureServices?.Invoke(services);
        var provider = services.BuildServiceProvider();
        provider
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        try
        {
            await hosted.StartAsync(CancellationToken.None);
            return new SpotCloseHost(provider, hosted, store, state, timeProvider);
        }
        catch
        {
            await ControllableTimeProvider
                .RunWithRealTimeAdvanceIfControllableAsync(
                    timeProvider,
                    () => provider.DisposeAsync().AsTask()
                )
                .ConfigureAwait(false);
            throw;
        }
    }

    internal async Task<SpotRef> CreateSpotAsync() =>
        (await Manager.Create(SpotType).InMesh(MeshName).Async()).Spot;

    internal async Task<SpotCloseInstanceReply> RequestInstanceAsync(
        string spotId,
        string marker = "initial",
        TimeSpan? timeout = null
    ) =>
        await _provider
            .GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(spotId, new SpotCloseProbeRequest(marker))
            .InstanceSpot(InstanceType)
            .InMesh(MeshName)
            .Timeout(timeout ?? TimeSpan.FromSeconds(10))
            .Async<SpotCloseInstanceReply>();

    internal ValueTask SendInstanceAsync(string spotId, string marker) =>
        _provider
            .GetRequiredService<IZLinkSpotClient>()
            .SendToSpot(spotId, new SpotCloseProbeSignal(marker))
            .InstanceSpot(InstanceType)
            .InMesh(MeshName)
            .Async();

    internal async Task<object?> CloseAsync(SpotRef spot)
    {
        try
        {
            return await Manager.CloseAsync(spot);
        }
        catch (Exception exception)
        {
            return exception;
        }
    }

    // Instance-intent-less direct request to the Spot by its ID.
    internal async Task<object?> RequestAsync(string spotId)
    {
        try
        {
            _ = await _provider
                .GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(spotId, new SpotCloseProbeRequest("probe"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<SpotCloseProbeReply>();
            return "handlerReply";
        }
        catch (ZLinkFrameworkException exception)
            when (exception.Origin == ZLinkErrorOrigin.Application)
        {
            return "handlerFailure";
        }
        catch (Exception exception)
        {
            return exception;
        }
    }

    internal async Task<string> AdmissionAsync(string spotId) =>
        await RequestAsync(spotId) is "handlerReply" ? "open" : "sealed";

    internal async Task<string> CreateActorAsync(string actorType = ActorType)
    {
        var actorId = $"spot-close-actor-{Guid.NewGuid():N}";
        _ = Assert.IsType<ZLinkActorCreateResult.Created>(
            await _provider
                .GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, actorType)
                .InMesh(MeshName)
                .Request(ZLinkMessage.Empty)
                .Timeout(TimeSpan.FromSeconds(10))
                .Async()
        );
        return actorId;
    }

    internal ValueTask<ZLinkActorCreateResult> GetExistingActorAsync(string actorId) =>
        _provider
            .GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, ActorType)
            .InMesh(MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();

    internal async Task<string> GetEntrySpotIdAsync(string actorId)
    {
        var reply = await _provider
            .GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new SpotCloseEntryId())
            .Timeout(TimeSpan.FromSeconds(10))
            .Async<SpotCloseProbeReply>();
        return reply.Marker;
    }

    internal async Task JoinActorAsync(string spotId, string? actorId = null)
    {
        actorId ??= await CreateActorAsync();
        _ = await _provider
            .GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new SpotCloseJoin(spotId))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async<SpotCloseProbeReply>();
    }

    internal async Task<string> AuthorityAsync(string spotId)
    {
        var store = Runtime.Registration.Locations.ResolveStore()!;
        var read = await store.ReadAuthorityAsync(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
            CancellationToken.None
        );
        if (read is not ZLinkAuthorityReadResult.Found found)
            return "Missing";
        if (ZLinkUserSpotAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out var user))
            return user.State.ToString();
        Assert.True(
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var instance
            )
        );
        return instance.State.ToString();
    }

    internal Task StopAsync() => _hosted.StopAsync(CancellationToken.None);

    public async ValueTask DisposeAsync()
    {
        State.ReleaseOnClosing.TrySetResult();
        State.ReleaseJoin.TrySetResult();
        try
        {
            if (Runtime.IsStarted)
                await ControllableTimeProvider
                    .RunWithRealTimeAdvanceIfControllableAsync(
                        _timeProvider,
                        () => _hosted.StopAsync(CancellationToken.None)
                    )
                    .ConfigureAwait(false);
        }
        finally
        {
            await ControllableTimeProvider
                .RunWithRealTimeAdvanceIfControllableAsync(
                    _timeProvider,
                    () => _provider.DisposeAsync().AsTask()
                )
                .ConfigureAwait(false);
        }
    }
}

internal sealed class SpotCloseProbeState
{
    internal TaskCompletionSource<ulong> SentActorGeneration { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal int FactoryCalls;
    private int _handlerCalls;
    private int _onClosingCalls;

    internal int HandlerCalls => Volatile.Read(ref _handlerCalls);
    internal int OnClosingCalls => Volatile.Read(ref _onClosingCalls);
    internal ConcurrentQueue<string> Order { get; } = new();
    internal string? HandlerMode { get; set; }
    internal Func<CancellationToken, Task>? OnPendingHandler { get; set; }
    internal TaskCompletionSource<ZLinkActorJoinCompletion> JoinCompletion { get; set; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal Task<bool>? ContextCloseTask { get; set; }
    internal Task<bool>? JoinedContextCloseTask { get; set; }
    internal bool ThrowOnClosing { get; set; }
    internal bool HoldOnClosing { get; set; }
    internal bool HoldJoin { get; set; }
    internal Func<string, ZLinkSpotActorJoinResult>? OnJoin { get; set; }
    internal bool ThrowOnInitialize { get; set; }
    internal ConcurrentQueue<ulong> InitializedGenerations { get; } = new();
    internal Func<ulong, Task>? OnReinitialize { get; set; }
    internal Action<IZLinkInstanceSpotContext>? OnInstanceInitializing { get; set; }
    internal Action<ulong>? OnInstanceClosing { get; set; }
    internal Action<ZLinkSpotClosingContext>? OnInstanceClosingContext { get; set; }
    internal Func<CancellationToken, Task>? OnInstanceHandler { get; set; }
    internal ConcurrentQueue<string>? BranchOrder { get; set; }
    internal string? StoredMarker { get; set; }
    internal ConcurrentQueue<ulong> PendingHandlerGenerations { get; } = new();
    internal ConcurrentQueue<string> InstanceHandlerMarkers { get; } = new();
    internal Action<IZLinkInstanceSpotContext>? OnInstanceConstructed { get; set; }

    internal TaskCompletionSource OnClosingEntered { get; } = Signal();
    internal TaskCompletionSource ReleaseOnClosing { get; } = Signal();
    internal TaskCompletionSource JoinEntered { get; } = Signal();
    internal TaskCompletionSource ReleaseJoin { get; } = Signal();
    internal TaskCompletionSource Joined { get; } = Signal();

    internal void RecordHandlerCall() => Interlocked.Increment(ref _handlerCalls);

    internal void RecordOnClosing() => Interlocked.Increment(ref _onClosingCalls);

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal sealed class SpotCloseProbeFailure() : Exception("OnClosing probe failure.");

internal sealed record SpotCloseProbeRequest(string Marker);

internal sealed record SpotCloseProbeSignal(string Marker);

internal sealed record SpotCloseProbeReply(string Marker);

internal sealed record SpotCloseInstanceReply(string Marker, ulong Generation);

internal sealed class SpotCloseInstance : IZLinkInstanceSpot
{
    public SpotCloseInstance(IZLinkInstanceSpotContext context, SpotCloseProbeState state)
    {
        Context = context;
        State = state;
        state.OnInstanceConstructed?.Invoke(context);
    }

    public IZLinkInstanceSpotContext Context { get; }
    internal SpotCloseProbeState State { get; }

    internal string? RestoredMarker { get; private set; }

    public async ValueTask OnInitializeAsync(CancellationToken cancellationToken)
    {
        State.OnInstanceInitializing?.Invoke(Context);
        State.InitializedGenerations.Enqueue(Context.ObjectGeneration);
        if (State.OnReinitialize is { } observe)
            await observe(Context.ObjectGeneration);
        if (State.ThrowOnInitialize)
            throw new SpotCloseProbeFailure();
        RestoredMarker = State.StoredMarker;
        if (State.OnReinitialize is not null)
        {
            Assert.Equal("initial", RestoredMarker);
            State.BranchOrder?.Enqueue("storedStateRestored");
        }
    }

    public async ValueTask OnClosingAsync(
        ZLinkSpotClosingContext context,
        CancellationToken cleanupCancellationToken
    )
    {
        State.OnInstanceClosing?.Invoke(Context.ObjectGeneration);
        State.OnInstanceClosingContext?.Invoke(context);
        State.RecordOnClosing();
        State.OnClosingEntered.TrySetResult();
        if (State.HoldOnClosing)
            await State.ReleaseOnClosing.Task.WaitAsync(cleanupCancellationToken);
    }
}

internal sealed class SpotCloseInstanceHandler
    : IZLinkSpotRequestHandler<SpotCloseInstance, SpotCloseProbeRequest, SpotCloseInstanceReply>
{
    public async ValueTask<SpotCloseInstanceReply> HandleAsync(
        SpotCloseInstance spot,
        IZLinkMessageContext context,
        SpotCloseProbeRequest request,
        CancellationToken cancellationToken
    )
    {
        spot.State.RecordHandlerCall();
        if (spot.State.OnInstanceHandler is { } onHandler)
            await onHandler(cancellationToken);
        spot.State.InstanceHandlerMarkers.Enqueue(request.Marker);
        if (request.Marker == "initial")
            spot.State.StoredMarker = request.Marker;
        if (request.Marker.StartsWith("pending", StringComparison.Ordinal))
        {
            spot.State.PendingHandlerGenerations.Enqueue(spot.Context.ObjectGeneration);
            Assert.Equal("initial", spot.RestoredMarker);
            spot.State.BranchOrder?.Enqueue("pendingIntentMessagesExecuted");
        }
        if (request.Marker == "pending-hold" && spot.State.OnPendingHandler is { } pendingHandler)
            await pendingHandler(cancellationToken);
        if (spot.State.HandlerMode == "closeAndReturn" || request.Marker == "pending-close")
            spot.State.ContextCloseTask = spot.Context.CloseAsync().AsTask();
        return new SpotCloseInstanceReply(request.Marker, spot.Context.ObjectGeneration);
    }
}

internal sealed class SpotCloseInstanceSignalHandler
    : IZLinkSpotPacketHandler<SpotCloseInstance, SpotCloseProbeSignal>
{
    public ValueTask HandleAsync(
        SpotCloseInstance spot,
        IZLinkMessageContext context,
        SpotCloseProbeSignal message,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        spot.State.InstanceHandlerMarkers.Enqueue(message.Marker);
        return ValueTask.CompletedTask;
    }
}

internal sealed record SpotCloseJoin(string SpotId);

internal sealed class SpotCloseActor(IZLinkActorContext context, SpotCloseProbeState state)
    : IZLinkActor
{
    public ValueTask OnJoinCompletedAsync(
        ZLinkActorJoinCompletion completion,
        CancellationToken cancellationToken
    )
    {
        state.JoinCompletion.TrySetResult(completion);
        return ValueTask.CompletedTask;
    }

    public string ActorId { get; } = context.ActorId;
    public IZLinkActorContext Context { get; } = context;
}

internal sealed class SpotCloseActorFactory(SpotCloseProbeState state)
    : IZLinkActorFactory<SpotCloseActor>
{
    public ValueTask<SpotCloseActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken cancellationToken = default
    ) => ValueTask.FromResult(new SpotCloseActor(context, state));
}

internal sealed class SpotCloseEntrySpot(IZLinkEntrySpotContext context)
    : IZLinkEntrySpot<SpotCloseActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure()
    {
        Context.Handlers.AddActorPacket<SpotCloseJoinHandler, SpotCloseActor>(
            nameof(SpotCloseJoin)
        );
        Context.Handlers.AddActorPacket<SpotCloseEntryIdHandler, SpotCloseActor>(
            nameof(SpotCloseEntryId)
        );
        Context.Handlers.AddActorPacket<SpotCloseActorGenerationHandler, SpotCloseActor>(
            nameof(SpotCloseActorGeneration)
        );
        Context.Handlers.AddActorPacket<SpotCloseActorGenerationSendHandler, SpotCloseActor>(
            nameof(SpotCloseActorGenerationSend)
        );
    }

    public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
        SpotCloseActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept(request));

    public ValueTask OnJoinedActorAsync(
        SpotCloseActor actor,
        CancellationToken cancellationToken
    ) => ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(SpotCloseActor actor, CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;
}

internal sealed class SpotCloseJoinHandler
    : IZLinkEntrySpotActorRequestHandler<
        SpotCloseEntrySpot,
        SpotCloseActor,
        SpotCloseJoin,
        SpotCloseProbeReply
    >
{
    public ValueTask<SpotCloseProbeReply> HandleAsync(
        SpotCloseEntrySpot spot,
        SpotCloseActor actor,
        IZLinkMessageContext context,
        SpotCloseJoin request,
        CancellationToken cancellationToken
    )
    {
        actor.Context.JoinSpot(request.SpotId).Timeout(TimeSpan.FromSeconds(10)).Defer();
        return ValueTask.FromResult(new SpotCloseProbeReply("join"));
    }
}

internal sealed record SpotCloseActorGeneration;

internal sealed record SpotCloseActorGenerationSend;

internal sealed class SpotCloseActorGenerationSendHandler(SpotCloseProbeState state)
    : IZLinkEntrySpotActorSendHandler<
        SpotCloseEntrySpot,
        SpotCloseActor,
        SpotCloseActorGenerationSend
    >
{
    public ValueTask HandleAsync(
        SpotCloseEntrySpot spot,
        SpotCloseActor actor,
        IZLinkMessageContext context,
        SpotCloseActorGenerationSend message,
        CancellationToken cancellationToken
    )
    {
        state.SentActorGeneration.TrySetResult(actor.Context.ObjectGeneration);
        return ValueTask.CompletedTask;
    }
}

internal sealed class SpotCloseActorGenerationHandler
    : IZLinkEntrySpotActorRequestHandler<
        SpotCloseEntrySpot,
        SpotCloseActor,
        SpotCloseActorGeneration,
        SpotCloseProbeReply
    >
{
    public ValueTask<SpotCloseProbeReply> HandleAsync(
        SpotCloseEntrySpot spot,
        SpotCloseActor actor,
        IZLinkMessageContext context,
        SpotCloseActorGeneration request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(new SpotCloseProbeReply(actor.Context.ObjectGeneration.ToString()));
}

internal sealed record SpotCloseEntryId;

internal sealed class SpotCloseEntryIdHandler
    : IZLinkEntrySpotActorRequestHandler<
        SpotCloseEntrySpot,
        SpotCloseActor,
        SpotCloseEntryId,
        SpotCloseProbeReply
    >
{
    public ValueTask<SpotCloseProbeReply> HandleAsync(
        SpotCloseEntrySpot spot,
        SpotCloseActor actor,
        IZLinkMessageContext context,
        SpotCloseEntryId request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(new SpotCloseProbeReply(spot.Context.SpotId));
}

internal sealed class SpotCloseProbeSpot : IZLinkSpot<SpotCloseActor>
{
    public SpotCloseProbeSpot(
        IZLinkSpotContext context,
        SpotCloseProbeState state,
        SpotCloseScopedResource resource
    )
    {
        Context = context;
        State = state;
        Resource = resource;
        Interlocked.Increment(ref state.FactoryCalls);
    }

    public IZLinkSpotContext Context { get; }

    internal SpotCloseProbeState State { get; }

    internal SpotCloseScopedResource Resource { get; }

    public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        if (State.HoldJoin)
        {
            State.JoinEntered.TrySetResult();
            await State.ReleaseJoin.Task.WaitAsync(cancellationToken);
        }
        return State.OnJoin?.Invoke(actorId) ?? ZLinkSpotActorJoinResult.Accept(request);
    }

    public ValueTask OnJoinedActorAsync(SpotCloseActor actor, CancellationToken cancellationToken)
    {
        State.Order.Enqueue("joinCompleted");
        State.Joined.TrySetResult();
        return ValueTask.CompletedTask;
    }

    public ValueTask OnLeaveActorAsync(SpotCloseActor actor, CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    public async ValueTask OnClosingAsync(
        ZLinkSpotClosingContext context,
        CancellationToken cleanupCancellationToken
    )
    {
        State.RecordOnClosing();
        State.Order.Enqueue("onClosing");
        if (State.HoldOnClosing)
        {
            State.OnClosingEntered.TrySetResult();
            await State.ReleaseOnClosing.Task.WaitAsync(cleanupCancellationToken);
        }
        if (State.ThrowOnClosing)
            throw new SpotCloseProbeFailure();
    }
}

internal sealed class SpotCloseOtherProbeSpot(IZLinkSpotContext context)
    : IZLinkSpot<SpotCloseActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(
        SpotCloseActor actor,
        CancellationToken cancellationToken
    ) => ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(SpotCloseActor actor, CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;
}

internal sealed class SpotCloseProbeHandler
    : IZLinkSpotRequestHandler<SpotCloseProbeSpot, SpotCloseProbeRequest, SpotCloseProbeReply>
{
    public ValueTask<SpotCloseProbeReply> HandleAsync(
        SpotCloseProbeSpot spot,
        IZLinkMessageContext context,
        SpotCloseProbeRequest request,
        CancellationToken cancellationToken
    )
    {
        spot.State.RecordHandlerCall();
        switch (spot.State.HandlerMode)
        {
            case "closeAndReturn":
                spot.State.ContextCloseTask = spot.Context.CloseAsync().AsTask();
                break;
            case "closeTwiceAndReturn":
                spot.State.ContextCloseTask = spot.Context.CloseAsync().AsTask();
                spot.State.JoinedContextCloseTask = spot.Context.CloseAsync().AsTask();
                break;
        }
        return ValueTask.FromResult(new SpotCloseProbeReply(request.Marker));
    }
}

// Provider-level Location Store that injects a lost Closing CAS.
internal sealed class SpotCloseFaultStore(IZLinkLocationStore inner) : IZLinkLocationStore
{
    internal IZLinkLocationStore Inner => inner;
    internal string? HoldNextPutFor { get; set; }
    internal string? CancelCallerAfterAuthorityPutFor { get; set; }
    internal CancellationTokenSource? CancelCallerAfterAuthorityPut { get; set; }
    internal bool HoldAfterPut { get; set; }
    internal bool OnlyInstanceReadyToClosingPut { get; set; }
    internal Func<Task>? BeforeAggregateWrite { get; set; }
    internal RoutingId? HoldAfterAggregateCommitForOwner { get; set; }
    internal Task BeforeHeldPut { get; set; } = Task.CompletedTask;
    internal TaskCompletionSource PutHeld { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource ReleasePut { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal string? ConflictPutsFor { get; set; }
    internal string? ConflictDeletesFor { get; set; }
    internal string? ThrowAuthorityMutationFor { get; set; }
    internal bool ThrowAuthorityDelete { get; set; }
    internal string? ObserveMissingPlacementFor { get; set; }
    internal string? ObserveAuthorityReleaseFor { get; set; }
    internal Action? OnAuthorityReleased { get; set; }

    // Holds the authority Delete of one Spot until the test releases it.
    internal string? HoldAuthorityDeleteFor { get; set; }
    internal bool HoldAfterAuthorityDelete { get; set; }
    internal TaskCompletionSource AuthorityDeleteHeld { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource ReleaseAuthorityDelete { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _missingPlacementCalls;
    internal int MissingPlacementCalls => Volatile.Read(ref _missingPlacementCalls);

    internal Func<ZLinkStoreKey, Task>? BeforeRead { get; set; }
    internal Func<ZLinkStoreKey, ZLinkStoreReadResult, Task>? AfterRead { get; set; }
    internal Func<ZLinkStoreScanPage, ValueTask<ZLinkStoreScanPage>>? FilterScanPage { get; set; }

    public async ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        if (BeforeRead is { } beforeRead)
            await beforeRead(key);
        var result = await inner.ReadAsync(key, cancellationToken);
        if (AfterRead is { } afterRead)
            await afterRead(key, result);
        return result;
    }

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        if (
            ThrowAuthorityMutationFor is { } failedSpot
            && request.Mutations.Any(mutation =>
                (
                    mutation is ZLinkStoreMutation.Put put
                    && !ThrowAuthorityDelete
                    && put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && put.Key.Value.EndsWith("\0" + failedSpot, StringComparison.Ordinal)
                )
                || (
                    mutation is ZLinkStoreMutation.Delete delete
                    && ThrowAuthorityDelete
                    && delete.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && delete.Key.Value.EndsWith("\0" + failedSpot, StringComparison.Ordinal)
                )
            )
        )
        {
            ThrowAuthorityMutationFor = null;
            throw new InvalidOperationException("Injected authority mutation failure.");
        }
        if (
            !HoldAfterPut
            && HoldNextPutFor is { } target
            && FindAuthorityPut(request, target) is { } heldPut
            && (
                !OnlyInstanceReadyToClosingPut
                || await IsInstanceReadyToClosingPutAsync(heldPut, cancellationToken)
            )
        )
        {
            HoldNextPutFor = null;
            await BeforeHeldPut.WaitAsync(cancellationToken);
            PutHeld.TrySetResult();
            await ReleasePut.Task.WaitAsync(cancellationToken);
        }
        var holdDelete =
            HoldAuthorityDeleteFor is { } deletedSpot
            && request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Delete delete
                && delete.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && delete.Key.Value.EndsWith("\0" + deletedSpot, StringComparison.Ordinal)
            );
        if (holdDelete && !HoldAfterAuthorityDelete)
        {
            AuthorityDeleteHeld.TrySetResult();
            await ReleaseAuthorityDelete.Task.WaitAsync(cancellationToken);
        }
        if (
            ObserveMissingPlacementFor is { } observedSpot
            && request.Conditions.Any(condition =>
                condition is ZLinkStoreCondition.Missing missing
                && missing.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && missing.Key.Value.EndsWith("\0" + observedSpot, StringComparison.Ordinal)
            )
        )
            Interlocked.Increment(ref _missingPlacementCalls);
        if (
            ConflictPutsFor is { } conflict
            && FindAuthorityPut(request, conflict) is { } conflictPut
            && (
                !OnlyInstanceReadyToClosingPut
                || await IsInstanceReadyToClosingPutAsync(conflictPut, cancellationToken)
            )
        )
        {
            ConflictPutsFor = null;
            var current = Assert.IsType<ZLinkStoreReadResult.Found>(
                await inner.ReadAsync(conflictPut.Key, cancellationToken)
            );
            var rewritten = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await inner.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [],
                        [new ZLinkStoreMutation.Put(conflictPut.Key, current.Value.Bytes, null)]
                    ),
                    cancellationToken
                )
            );
            Assert.NotEqual(current.Value.Version, rewritten.PutVersions[conflictPut.Key]);
            return Assert.IsType<ZLinkStoreWriteResult.Conflict>(
                await inner.WriteAsync(request, cancellationToken)
            );
        }
        if (
            ConflictDeletesFor is { } conflictDelete
            && request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Delete delete
                && delete.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && delete.Key.Value.EndsWith("\0" + conflictDelete, StringComparison.Ordinal)
            )
        )
        {
            ConflictDeletesFor = null;
            var delete = request
                .Mutations.OfType<ZLinkStoreMutation.Delete>()
                .Single(mutation =>
                    mutation.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && mutation.Key.Value.EndsWith("\0" + conflictDelete, StringComparison.Ordinal)
                );
            var current = Assert.IsType<ZLinkStoreReadResult.Found>(
                await inner.ReadAsync(delete.Key, cancellationToken)
            );
            var rewritten = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await inner.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [],
                        [new ZLinkStoreMutation.Put(delete.Key, current.Value.Bytes, null)]
                    ),
                    cancellationToken
                )
            );
            Assert.NotEqual(current.Value.Version, rewritten.PutVersions[delete.Key]);
            return Assert.IsType<ZLinkStoreWriteResult.Conflict>(
                await inner.WriteAsync(request, cancellationToken)
            );
        }
        if (
            BeforeAggregateWrite is { } before
            && request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Put put
                && put.Key.Value.StartsWith("zlink:v11:aggregate:", StringComparison.Ordinal)
            )
        )
            await before();
        var written = await inner.WriteAsync(request, cancellationToken);
        if (
            written is ZLinkStoreWriteResult.Applied
            && CancelCallerAfterAuthorityPutFor is { } canceledObject
            && FindAuthorityPut(request, canceledObject) is not null
            && CancelCallerAfterAuthorityPut is { } caller
        )
        {
            CancelCallerAfterAuthorityPutFor = null;
            caller.Cancel();
            cancellationToken.ThrowIfCancellationRequested();
        }
        if (
            HoldAfterPut
            && HoldNextPutFor is { } appliedSpot
            && written is ZLinkStoreWriteResult.Applied
            && (
                HoldAfterAggregateCommitForOwner is { } owner
                    ? await CommitsAggregateForOwnerAsync(
                        request,
                        appliedSpot,
                        owner,
                        cancellationToken
                    )
                    : request.Mutations.Any(mutation =>
                        mutation is ZLinkStoreMutation.Put put
                        && put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                        && put.Key.Value.EndsWith("\0" + appliedSpot, StringComparison.Ordinal)
                    )
            )
        )
        {
            HoldNextPutFor = null;
            PutHeld.TrySetResult();
            await ReleasePut.Task.WaitAsync(cancellationToken);
        }

        if (holdDelete && HoldAfterAuthorityDelete && written is ZLinkStoreWriteResult.Applied)
        {
            AuthorityDeleteHeld.TrySetResult();
            await ReleaseAuthorityDelete.Task.WaitAsync(cancellationToken);
        }
        if (
            written is ZLinkStoreWriteResult.Applied
            && ObserveAuthorityReleaseFor is { } releasedSpot
            && request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Delete delete
                && delete.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && delete.Key.Value.EndsWith("\0" + releasedSpot, StringComparison.Ordinal)
            )
        )
            OnAuthorityReleased?.Invoke();
        return written;
    }

    internal static bool IsInstanceAuthorityState(
        ReadOnlyMemory<byte> bytes,
        ZLinkInstanceSpotAuthorityState expected
    )
    {
        using var document = JsonDocument.Parse(bytes);
        return document.RootElement.TryGetProperty("payload", out var payloadElement)
            && payloadElement.ValueKind == JsonValueKind.String
            && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                Convert.FromBase64String(payloadElement.GetString()!),
                out var payload
            )
            && payload.State == expected;
    }

    private static ZLinkStoreMutation.Put? FindAuthorityPut(
        ZLinkStoreWriteRequest request,
        string spotId
    ) =>
        request
            .Mutations.OfType<ZLinkStoreMutation.Put>()
            .FirstOrDefault(put =>
                put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && put.Key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal)
            );

    private async ValueTask<bool> IsInstanceReadyToClosingPutAsync(
        ZLinkStoreMutation.Put put,
        CancellationToken cancellationToken
    ) =>
        IsInstanceAuthorityState(put.Bytes, ZLinkInstanceSpotAuthorityState.Closing)
        && await inner.ReadAsync(put.Key, cancellationToken) is ZLinkStoreReadResult.Found current
        && IsInstanceAuthorityState(current.Value.Bytes, ZLinkInstanceSpotAuthorityState.Ready);

    // The provider authority record is JSON whose payload field is base64;
    // any string field that decodes as an Instance authority payload is it.
    private async ValueTask<bool> CommitsAggregateForOwnerAsync(
        ZLinkStoreWriteRequest request,
        string spotId,
        RoutingId owner,
        CancellationToken cancellationToken
    )
    {
        if (
            !request.Mutations.Any(mutation =>
                mutation is ZLinkStoreMutation.Put put
                && put.Key.Value.StartsWith("zlink:v11:aggregate:", StringComparison.Ordinal)
            )
        )
            return false;

        var read = await new ZLinkProviderLocationRepository(inner).ReadAuthorityAsync(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
            cancellationToken
        );
        return read is ZLinkAuthorityReadResult.Found found
            && found.Snapshot.Allocation.Descriptor.Rid == owner
            && found.Snapshot.Relocation is not null;
    }

    public async ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    )
    {
        var result = await inner.ScanAsync(request, cancellationToken);
        return result is ZLinkStoreScanResult.Page page && FilterScanPage is { } filter
            ? new ZLinkStoreScanResult.Page(await filter(page.Value))
            : result;
    }
}

// A scoped resource of the Spot activation scope.
internal sealed class SpotCloseScopedResource : IAsyncDisposable
{
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
