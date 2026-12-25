using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SpotCloseDuringRelocationTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Spot_closed_while_closing_is_held_is_not_relocated(
        bool instanceSpot,
        bool relocateActorFirst
    )
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);

        string? actorId = null;
        if (relocateActorFirst)
            actorId = await source.CreateActorAsync();

        var (spotId, userSpot) = await CreateSpotAsync(source, instanceSpot);

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var closeTask = await BeginHeldCloseAsync(source, instanceSpot, spotId, userSpot);

        var pollsWhileHeld = 0;
        var polledWhileHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var actorRelocated = actorId is null;
        source.Store.FilterScanPage = page =>
        {
            if (
                hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocating
                && Volatile.Read(ref actorRelocated)
                && page.Items.Any(item =>
                    item.Key.Value.Contains(targetRid.ToHex(), StringComparison.OrdinalIgnoreCase)
                )
                && Interlocked.Increment(ref pollsWhileHeld) >= 2
            )
                polledWhileHeld.TrySetResult();
            return page;
        };

        var relocationTask = hostRuntime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = Wait,
                }
            )
            .AsTask();

        try
        {
            await WaitForStateAsync(hostRuntime, ZLinkFrameworkRuntimeState.Relocating, Wait);
            if (actorId is not null)
            {
                await WaitForOwnerAsync(
                    source,
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                    targetRid,
                    Wait
                );
                Volatile.Write(ref actorRelocated, true);
            }

            var pollWait = polledWhileHeld.Task.WaitAsync(Wait);
            var finished = await Task.WhenAny(relocationTask, pollWait);
            Assert.Same(pollWait, finished);
            await pollWait;

            source.State.ReleaseOnClosing.TrySetResult();
            Assert.True(await closeTask.WaitAsync(Wait));

            var result = await relocationTask.WaitAsync(Wait);
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                    && result.Reason == ZLinkFrameworkRelocationReason.None
                    && hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocated,
                $"instance={instanceSpot}, actorFirst={relocateActorFirst}, outcome={result.Outcome}, reason={result.Reason}, state={hostRuntime.Status.State}"
            );
            Assert.Equal("Missing", await source.AuthorityAsync(spotId));
            if (actorId is not null)
                Assert.Equal(
                    targetRid,
                    await ReadOwnerRidAsync(
                        source,
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                    )
                );
        }
        finally
        {
            source.State.ReleaseOnClosing.TrySetResult();
            await AwaitIgnoringFailureAsync(closeTask);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Active_spot_relocates_while_closing_spot_is_held(bool instanceSpot)
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);
        var activeSpot = (
            await source
                .Manager.Create(SpotCloseHost.OtherSpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Async()
        ).Spot;
        var (closingSpotId, closingUserSpot) = await CreateSpotAsync(source, instanceSpot);

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var closeTask = await BeginHeldCloseAsync(
            source,
            instanceSpot,
            closingSpotId,
            closingUserSpot
        );

        var relocationTask = hostRuntime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = Wait,
                }
            )
            .AsTask();

        try
        {
            await WaitForOwnerAsync(
                source,
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(activeSpot.SpotId),
                targetRid,
                Wait
            );
            Assert.False(relocationTask.IsCompleted);

            source.State.ReleaseOnClosing.TrySetResult();
            Assert.True(await closeTask.WaitAsync(Wait));

            var result = await relocationTask.WaitAsync(Wait);
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                    && result.Reason == ZLinkFrameworkRelocationReason.None
                    && hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocated,
                $"instance={instanceSpot}, outcome={result.Outcome}, reason={result.Reason}, state={hostRuntime.Status.State}"
            );
            Assert.Equal("Missing", await source.AuthorityAsync(closingSpotId));
            Assert.Equal(
                targetRid,
                await ReadOwnerRidAsync(
                    source,
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(activeSpot.SpotId)
                )
            );
        }
        finally
        {
            source.State.ReleaseOnClosing.TrySetResult();
            await AwaitIgnoringFailureAsync(closeTask);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Spot_with_conflicted_closing_write_relocates_after_returning_ready(
        bool instanceSpot
    )
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);
        var (spotId, userSpot) = await CreateSpotAsync(source, instanceSpot);

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        source.Store.HoldNextPutFor = spotId;
        source.Store.ConflictPutsFor = spotId;

        Task<bool> closeTask;
        if (instanceSpot)
        {
            source.State.HandlerMode = "closeAndReturn";
            _ = await source.RequestInstanceAsync(spotId, "close");
            await source.Store.PutHeld.Task.WaitAsync(Wait);
            closeTask = source.State.ContextCloseTask!;
        }
        else
        {
            closeTask = source.Manager.CloseAsync(userSpot!.Value).AsTask();
            await source.Store.PutHeld.Task.WaitAsync(Wait);
        }

        var pollsWhileHeld = 0;
        var polledWhileHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.Store.FilterScanPage = page =>
        {
            if (
                hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocating
                && page.Items.Any(item =>
                    item.Key.Value.Contains(targetRid.ToHex(), StringComparison.OrdinalIgnoreCase)
                )
                && Interlocked.Increment(ref pollsWhileHeld) >= 2
            )
                polledWhileHeld.TrySetResult();
            return page;
        };

        var relocationTask = hostRuntime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = Wait,
                }
            )
            .AsTask();

        try
        {
            await WaitForStateAsync(hostRuntime, ZLinkFrameworkRuntimeState.Relocating, Wait);
            var pollWait = polledWhileHeld.Task.WaitAsync(Wait);
            var finished = await Task.WhenAny(relocationTask, pollWait);
            Assert.Same(pollWait, finished);
            await pollWait;

            source.Store.ReleasePut.TrySetResult();
            var closeFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                closeTask.WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, closeFailure.Kind);

            var result = await relocationTask.WaitAsync(Wait);
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                    && result.Reason == ZLinkFrameworkRelocationReason.None
                    && hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocated,
                $"instance={instanceSpot}, outcome={result.Outcome}, reason={result.Reason}, state={hostRuntime.Status.State}"
            );
            Assert.Equal(
                targetRid,
                await ReadOwnerRidAsync(
                    source,
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            );
        }
        finally
        {
            source.Store.ReleasePut.TrySetResult();
            await AwaitIgnoringFailureAsync(closeTask);
        }
    }

    [Fact]
    public async Task Spot_closing_past_deadline_blocks_relocation_with_deadline_exceeded()
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);
        var (spotId, userSpot) = await CreateSpotAsync(source, instanceSpot: false);

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var closeTask = await BeginHeldCloseAsync(source, instanceSpot: false, spotId, userSpot);

        try
        {
            var result = await hostRuntime
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromMilliseconds(500),
                    }
                )
                .AsTask()
                .WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.DeadlineExceeded, result.Reason);
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, hostRuntime.Status.State);

            source.State.ReleaseOnClosing.TrySetResult();
            Assert.True(await closeTask.WaitAsync(Wait));
            Assert.Equal("Missing", await source.AuthorityAsync(spotId));
        }
        finally
        {
            source.State.ReleaseOnClosing.TrySetResult();
            await AwaitIgnoringFailureAsync(closeTask);
        }
    }

    [Theory]
    [InlineData("user")]
    [InlineData("instance")]
    [InlineData("signaled")]
    public async Task Spot_closed_while_target_lookup_is_held_is_not_relocated(string kind)
    {
        var roots = new SynchronizedRelocationStore();
        var reserveEntered = new TaskCompletionSource<string>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReserve = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var holdOneReserve = 1;
        await using var source = await SpotCloseHost.StartAsync(
            sharedStore: null,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: (_, server) =>
            {
                server.AddSpotFactory<SpotCloseProbeSpot>(
                    SpotCloseHost.SpotType,
                    factory =>
                    {
                        factory.RecreateOnRelocation();
                        if (kind == "signaled")
                            factory.RelocationCoordinationMode(
                                ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                            );
                    }
                );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true,
            configureServices: services =>
            {
                services.Replace(
                    ServiceDescriptor.Singleton<IZLinkSpotRetireTarget>(
                        provider => new GatedSpotRetireTarget(
                            provider.GetRequiredService<ZLinkSpotRetireTargetRuntime>(),
                            async (inventory, cancellationToken) =>
                            {
                                if (Interlocked.Exchange(ref holdOneReserve, 0) == 1)
                                {
                                    reserveEntered.TrySetResult(inventory.SpotId);
                                    await releaseReserve.Task.WaitAsync(cancellationToken);
                                }
                            }
                        )
                    )
                );
            }
        );
        var instanceSpot = kind == "instance";
        var (spotId, userSpot) = await CreateSpotAsync(source, instanceSpot);

        await using var target = await SpotCloseHost.StartAsync(
            sharedStore: source.Store,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: (_, server) =>
            {
                server.AddSpotFactory<SpotCloseProbeSpot>(
                    SpotCloseHost.SpotType,
                    factory =>
                    {
                        factory.RecreateOnRelocation();
                        if (kind == "signaled")
                            factory.RelocationCoordinationMode(
                                ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                            );
                    }
                );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true
        );
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var activation = source
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.Spots.Single(spot => spot.SpotId == spotId);
        var closeReadHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCloseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var holdCloseRead = instanceSpot ? 0 : 1;
        Task<bool>? closeTask = null;
        if (instanceSpot)
        {
            closeTask = await BeginHeldCloseAsync(source, instanceSpot: true, spotId, userSpot);
        }
        else
        {
            source.Store.BeforeRead = key =>
            {
                if (
                    key.Value.Contains(spotId, StringComparison.Ordinal)
                    && Interlocked.Exchange(ref holdCloseRead, 0) == 1
                )
                {
                    closeReadHeld.TrySetResult();
                    return releaseCloseRead.Task;
                }
                return Task.CompletedTask;
            };
            closeTask = source.Manager.CloseAsync(userSpot!.Value).AsTask();
            await closeReadHeld.Task.WaitAsync(Wait);
        }

        var relocationTask = hostRuntime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = Wait,
                }
            )
            .AsTask();

        try
        {
            Assert.Equal(spotId, await reserveEntered.Task.WaitAsync(Wait));
            if (instanceSpot)
                source.State.ReleaseOnClosing.TrySetResult();
            else
                releaseCloseRead.TrySetResult();
            Assert.True(await closeTask!.WaitAsync(Wait));
            await activation.DisposeAsync();
            Assert.Equal("Missing", await source.AuthorityAsync(spotId));

            releaseReserve.TrySetResult();
            var result = await relocationTask.WaitAsync(Wait);
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                    && result.Reason == ZLinkFrameworkRelocationReason.None
                    && hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocated,
                $"kind={kind}, outcome={result.Outcome}, reason={result.Reason}, state={hostRuntime.Status.State}"
            );
            Assert.Equal("Missing", await source.AuthorityAsync(spotId));
        }
        finally
        {
            source.State.ReleaseOnClosing.TrySetResult();
            releaseCloseRead.TrySetResult();
            releaseReserve.TrySetResult();
            if (closeTask is not null)
                await AwaitIgnoringFailureAsync(closeTask);
        }
    }

    [Fact]
    public async Task Actor_destroyed_while_target_lookup_is_held_is_not_relocated()
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);
        var actorId = await source.CreateActorAsync();
        var actorManager = source.Runtime.Services.GetRequiredService<IZLinkActorManager>();
        var actorRef = Assert
            .IsType<ZLinkActorCreateResult.Existing>(await source.GetExistingActorAsync(actorId))
            .Actor;

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var destroyReadHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDestroyRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var relocateReadHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRelocateRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var readIndex = 0;
        source.Store.BeforeRead = key =>
        {
            if (!key.Value.Contains(actorId, StringComparison.Ordinal))
                return Task.CompletedTask;
            var current = Interlocked.Increment(ref readIndex);
            // Read 1 is DestroyCoreAsync after AdmitOperationAsync.
            if (current == 1)
            {
                destroyReadHeld.TrySetResult();
                return releaseDestroyRead.Task;
            }
            // Read 2+ during Relocating is RelocateSourceAsync
            // after actorSessions.SnapshotStates().
            if (
                hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocating
                && !relocateReadHeld.Task.IsCompleted
            )
            {
                relocateReadHeld.TrySetResult();
                return releaseRelocateRead.Task;
            }
            return Task.CompletedTask;
        };
        var destroyTask = actorManager.DestroyAsync(actorRef).AsTask();
        await destroyReadHeld.Task.WaitAsync(Wait);

        var relocationTask = hostRuntime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = Wait,
                }
            )
            .AsTask();

        try
        {
            await relocateReadHeld.Task.WaitAsync(Wait);
            releaseDestroyRead.TrySetResult();
            Assert.True(await destroyTask.WaitAsync(Wait));

            releaseRelocateRead.TrySetResult();
            var result = await relocationTask.WaitAsync(Wait);
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                    && result.Reason == ZLinkFrameworkRelocationReason.None
                    && hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocated,
                $"outcome={result.Outcome}, reason={result.Reason}, state={hostRuntime.Status.State}"
            );
            var read = await source
                .Runtime.Registration.Locations.ResolveStore()!
                .ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                    CancellationToken.None
                );
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(read);
        }
        finally
        {
            releaseDestroyRead.TrySetResult();
            releaseRelocateRead.TrySetResult();
            await AwaitIgnoringFailureAsync(destroyTask);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Signaled_spot_closed_during_relocation_is_not_relocated(bool closeBeforeWait)
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await SpotCloseHost.StartAsync(
            sharedStore: null,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: static (_, server) =>
            {
                server.AddSpotFactory<SpotCloseProbeSpot>(
                    SpotCloseHost.SpotType,
                    static factory =>
                        factory
                            .RecreateOnRelocation()
                            .RelocationCoordinationMode(
                                ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                            )
                );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true
        );
        var actorId = await source.CreateActorAsync();
        var (spotId, userSpot) = await CreateSpotAsync(source, instanceSpot: false);

        await using var target = await SpotCloseHost.StartAsync(
            sharedStore: source.Store,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: static (_, server) =>
            {
                server.AddSpotFactory<SpotCloseProbeSpot>(
                    SpotCloseHost.SpotType,
                    static factory =>
                        factory
                            .RecreateOnRelocation()
                            .RelocationCoordinationMode(
                                ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                            )
                );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true
        );
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        Task<bool>? closeTask = null;
        Task<ZLinkFrameworkRelocationResult>? relocationTask = null;
        try
        {
            if (closeBeforeWait)
            {
                closeTask = await BeginHeldCloseAsync(
                    source,
                    instanceSpot: false,
                    spotId,
                    userSpot
                );
                relocationTask = hostRuntime
                    .RelocateAsync(
                        new ZLinkFrameworkRelocationOptions
                        {
                            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            Deadline = TimeSpan.FromSeconds(5),
                        }
                    )
                    .AsTask();
                await WaitForOwnerAsync(
                    source,
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                    targetRid,
                    Wait
                );
                source.State.ReleaseOnClosing.TrySetResult();
                Assert.True(await closeTask.WaitAsync(Wait));
            }
            else
            {
                var closeReadHeld = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var releaseCloseRead = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var holdFirstCloseRead = 1;
                source.Store.BeforeRead = key =>
                {
                    if (
                        key.Value.Contains(spotId, StringComparison.Ordinal)
                        && Interlocked.Exchange(ref holdFirstCloseRead, 0) == 1
                    )
                    {
                        closeReadHeld.TrySetResult();
                        return releaseCloseRead.Task;
                    }
                    return Task.CompletedTask;
                };
                source.State.HoldOnClosing = true;
                closeTask = source.Manager.CloseAsync(userSpot!.Value).AsTask();
                await closeReadHeld.Task.WaitAsync(Wait);

                var polls = 0;
                var waitingForTurn = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var actorMoved = false;
                source.Store.FilterScanPage = page =>
                {
                    if (
                        Volatile.Read(ref actorMoved)
                        && page.Items.Any(item =>
                            item.Key.Value.Contains(
                                targetRid.ToHex(),
                                StringComparison.OrdinalIgnoreCase
                            )
                        )
                        && Interlocked.Increment(ref polls) >= 2
                    )
                        waitingForTurn.TrySetResult();
                    return page;
                };
                relocationTask = hostRuntime
                    .RelocateAsync(
                        new ZLinkFrameworkRelocationOptions
                        {
                            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            Deadline = TimeSpan.FromSeconds(5),
                        }
                    )
                    .AsTask();
                await WaitForOwnerAsync(
                    source,
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                    targetRid,
                    Wait
                );
                Volatile.Write(ref actorMoved, true);
                await waitingForTurn.Task.WaitAsync(Wait);
                Assert.False(relocationTask.IsCompleted);

                releaseCloseRead.TrySetResult();
                await source.State.OnClosingEntered.Task.WaitAsync(Wait);
                source.State.ReleaseOnClosing.TrySetResult();
                Assert.True(await closeTask.WaitAsync(Wait));
            }

            var result = await relocationTask.WaitAsync(Wait);
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                    && result.Reason == ZLinkFrameworkRelocationReason.None
                    && hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocated,
                $"outcome={result.Outcome}, reason={result.Reason}, state={hostRuntime.Status.State}"
            );
            Assert.Equal("Missing", await source.AuthorityAsync(spotId));
            Assert.Equal(
                targetRid,
                await ReadOwnerRidAsync(
                    source,
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                )
            );
        }
        finally
        {
            source.State.ReleaseOnClosing.TrySetResult();
            if (closeTask is not null)
                await AwaitIgnoringFailureAsync(closeTask);
        }
    }

    [Theory]
    [InlineData("beforeClosing", false)]
    [InlineData("beforeClosing", true)]
    [InlineData("afterClosing", false)]
    [InlineData("afterClosing", true)]
    [InlineData("finished", false)]
    [InlineData("finished", true)]
    public async Task Actor_destroyed_during_relocation_is_not_relocated(
        string holdPoint,
        bool relocateOtherActorFirst
    )
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);

        string? otherActorId = null;
        if (relocateOtherActorFirst)
            otherActorId = await source.CreateActorAsync();

        var actorId = await source.CreateActorAsync();
        var actorManager = source.Runtime.Services.GetRequiredService<IZLinkActorManager>();
        var created = Assert.IsType<ZLinkActorCreateResult.Existing>(
            await source.GetExistingActorAsync(actorId)
        );
        var actorRef = created.Actor;

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        Task<bool> destroyTask;
        if (holdPoint == "beforeClosing")
        {
            source.Store.HoldNextPutFor = actorId;
            source.Store.HoldAfterPut = false;
            destroyTask = actorManager.DestroyAsync(actorRef).AsTask();
            await source.Store.PutHeld.Task.WaitAsync(Wait);
        }
        else if (holdPoint == "afterClosing")
        {
            source.Store.HoldAuthorityDeleteFor = actorId;
            source.Store.HoldAfterAuthorityDelete = false;
            destroyTask = actorManager.DestroyAsync(actorRef).AsTask();
            await source.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
        }
        else
        {
            destroyTask = actorManager.DestroyAsync(actorRef).AsTask();
            Assert.True(await destroyTask.WaitAsync(Wait));
        }

        var pollsWhileHeld = 0;
        var polledWhileHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var otherActorMoved = otherActorId is null;
        source.Store.FilterScanPage = page =>
        {
            if (
                hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocating
                && Volatile.Read(ref otherActorMoved)
                && page.Items.Any(item =>
                    item.Key.Value.Contains(targetRid.ToHex(), StringComparison.OrdinalIgnoreCase)
                )
                && Interlocked.Increment(ref pollsWhileHeld) >= 2
            )
                polledWhileHeld.TrySetResult();
            return page;
        };

        var relocationTask = hostRuntime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(5),
                }
            )
            .AsTask();

        try
        {
            await Task.WhenAny(
                WaitForStateAsync(hostRuntime, ZLinkFrameworkRuntimeState.Relocating, Wait),
                relocationTask
            );
            if (otherActorId is not null && !relocationTask.IsCompleted)
            {
                await Task.WhenAny(
                    WaitForOwnerAsync(
                        source,
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(otherActorId),
                        targetRid,
                        Wait
                    ),
                    relocationTask
                );
                Volatile.Write(ref otherActorMoved, true);
            }
            if (holdPoint != "finished")
            {
                var pollWait = polledWhileHeld.Task.WaitAsync(Wait);
                var finished = await Task.WhenAny(relocationTask, pollWait);
                Assert.Same(pollWait, finished);
                await pollWait;
            }

            if (holdPoint == "beforeClosing")
                source.Store.ReleasePut.TrySetResult();
            else if (holdPoint == "afterClosing")
                source.Store.ReleaseAuthorityDelete.TrySetResult();

            Assert.True(await destroyTask.WaitAsync(Wait));
            var result = await relocationTask.WaitAsync(Wait);
            Assert.True(
                result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                    && result.Reason == ZLinkFrameworkRelocationReason.None
                    && hostRuntime.Status.State == ZLinkFrameworkRuntimeState.Relocated,
                $"hold={holdPoint}, other={relocateOtherActorFirst}, outcome={result.Outcome}, reason={result.Reason}, state={hostRuntime.Status.State}"
            );
            var read = await source
                .Runtime.Registration.Locations.ResolveStore()!
                .ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                    CancellationToken.None
                );
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(read);
            if (otherActorId is not null)
                Assert.Equal(
                    targetRid,
                    await ReadOwnerRidAsync(
                        source,
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(otherActorId)
                    )
                );
        }
        finally
        {
            source.Store.ReleasePut.TrySetResult();
            source.Store.ReleaseAuthorityDelete.TrySetResult();
            await AwaitIgnoringFailureAsync(destroyTask);
        }
    }

    [Fact]
    public async Task Actor_relocation_entry_defers_after_destroy_completes()
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);
        var actorId = await source.CreateActorAsync();
        var actorManager = source.Runtime.Services.GetRequiredService<IZLinkActorManager>();
        var actorRef = Assert
            .IsType<ZLinkActorCreateResult.Existing>(await source.GetExistingActorAsync(actorId))
            .Actor;
        var actorState = source
            .Runtime._actorSessionManager.SnapshotStates()
            .Single(state => state.ActorId == actorId);

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var nodes = await source
            .Runtime.Registration.Locations.ResolveStore()!
            .ListAllMeshNodesAsync(SpotCloseHost.MeshName, CancellationToken.None);
        var targetDescriptor = nodes.Single(node => node.Rid == targetRid);

        Assert.True(await actorManager.DestroyAsync(actorRef).AsTask().WaitAsync(Wait));
        Assert.Null(actorState.Actor);
        Assert.Null(actorState.NativeActorRef);
        Assert.True(string.IsNullOrWhiteSpace(actorState.ActorType));

        // Calls the entry check with the destroyed actor state and a single candidate.
        var result = await source
            .Runtime.StandaloneActorRelocationRuntime.RelocateSourceAsync(
                actorState,
                targetDescriptor,
                DateTimeOffset.UtcNow + Wait,
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(Wait);
        Assert.Equal(ZLinkStandaloneActorRelocationResult.Deferred, result);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disposed_closing_spot_is_deferred_by_retire_scheduler_and_preflight(
        bool applicationSignaled
    )
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await SpotCloseHost.StartAsync(
            sharedStore: null,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: (_, server) =>
            {
                server.AddSpotFactory<SpotCloseProbeSpot>(
                    SpotCloseHost.SpotType,
                    factory =>
                    {
                        factory.RecreateOnRelocation();
                        if (applicationSignaled)
                            factory.RelocationCoordinationMode(
                                ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                            );
                    }
                );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true
        );
        var (spotId, userSpot) = await CreateSpotAsync(source, instanceSpot: false);
        var nodeRuntime = source.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var activation = nodeRuntime.Catalog.Spots.Single(spot => spot.SpotId == spotId);

        await using var target = await SpotCloseHost.StartAsync(
            sharedStore: source.Store,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: (_, server) =>
            {
                server.AddSpotFactory<SpotCloseProbeSpot>(
                    SpotCloseHost.SpotType,
                    factory =>
                    {
                        factory.RecreateOnRelocation();
                        if (applicationSignaled)
                            factory.RelocationCoordinationMode(
                                ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                            );
                    }
                );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true
        );
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var store = source.Runtime.Registration.Locations.ResolveStore()!;
        var nodes = await store.ListAllMeshNodesAsync(SpotCloseHost.MeshName, deadline.Token);
        var targetDescriptor = nodes.Single(node => node.Rid == targetRid);

        Assert.True(await source.Manager.CloseAsync(userSpot!.Value).AsTask().WaitAsync(Wait));
        await activation.DisposeAsync();
        Assert.True(activation.HasClosingSeal);

        var scheduler = new ZLinkSpotRetireScheduler(
            store,
            source.Runtime.Registration.Locations.ResolveRelocationStore()!,
            source.Runtime.Services.GetRequiredService<IZLinkSpotRetireTarget>(),
            source.Runtime,
            nodeRuntime.Node
        );
        var selection = new ZLinkRelocationTargetSelection(
            ZLinkFrameworkRelocationMode.PlannedMaintenance,
            targetDescriptor.ApplicationVersion
        );

        var preflight = await scheduler
            .PreflightAsync(
                [(activation, false)],
                new ZLinkRetirePreflightPlan(),
                selection,
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(Wait);
        Assert.Null(preflight);

        var relocate = await scheduler
            .TryRelocateAsync(
                activation,
                instanceSpot: false,
                selection,
                DateTimeOffset.UtcNow + Wait,
                static _ => ValueTask.CompletedTask,
                CancellationToken.None
            )
            .AsTask()
            .WaitAsync(Wait);
        Assert.Equal(ZLinkRelocationUnitOutcome.Pending, relocate.Outcome);
    }

    [Fact]
    public async Task Disposed_non_closing_spot_propagates_failure_from_retire_scheduler_and_preflight()
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartHostAsync(store: null, roots);
        var (spotId, _) = await CreateSpotAsync(source, instanceSpot: false);
        var nodeRuntime = source.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var activation = nodeRuntime.Catalog.Spots.Single(spot => spot.SpotId == spotId);

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var targetRid = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
        var store = source.Runtime.Registration.Locations.ResolveStore()!;
        var nodes = await store.ListAllMeshNodesAsync(SpotCloseHost.MeshName, deadline.Token);
        var targetDescriptor = nodes.Single(node => node.Rid == targetRid);

        // Finalize without setting a closing seal so the activation remains non-closing.
        await activation.DisposeAsync();
        Assert.False(activation.HasClosingSeal);

        var scheduler = new ZLinkSpotRetireScheduler(
            store,
            source.Runtime.Registration.Locations.ResolveRelocationStore()!,
            source.Runtime.Services.GetRequiredService<IZLinkSpotRetireTarget>(),
            source.Runtime,
            nodeRuntime.Node
        );
        var selection = new ZLinkRelocationTargetSelection(
            ZLinkFrameworkRelocationMode.PlannedMaintenance,
            targetDescriptor.ApplicationVersion
        );

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            scheduler
                .PreflightAsync(
                    [(activation, false)],
                    new ZLinkRetirePreflightPlan(),
                    selection,
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(Wait)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            scheduler
                .TryRelocateAsync(
                    activation,
                    instanceSpot: false,
                    selection,
                    DateTimeOffset.UtcNow + Wait,
                    static _ => ValueTask.CompletedTask,
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(Wait)
        );

        var drain = await nodeRuntime
            .Catalog.TryRelocateForRetireAsync(
                selection,
                ZLinkSpotRelocationPhase.Aggregates,
                CancellationToken.None,
                DateTimeOffset.UtcNow + Wait
            )
            .AsTask()
            .WaitAsync(Wait);
        Assert.False(drain.Completed);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, drain.TerminalReason);
    }

    [Fact]
    public async Task Closing_cleanup_failure_aborts_target_reservation_once()
    {
        var roots = new SynchronizedRelocationStore();
        var reserveEntered = new TaskCompletionSource<string>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReserve = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var abortEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var holdOneReserve = 1;
        var abortCalls = 0;
        await using var source = await SpotCloseHost.StartAsync(
            sharedStore: null,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: static (_, server) =>
            {
                server.AddSpotFactory<SpotCloseProbeSpot>(
                    SpotCloseHost.SpotType,
                    static factory => factory.RecreateOnRelocation()
                );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true,
            configureServices: services =>
            {
                services.Replace(
                    ServiceDescriptor.Singleton<IZLinkSpotRetireTarget>(
                        provider => new GatedSpotRetireTarget(
                            provider.GetRequiredService<ZLinkSpotRetireTargetRuntime>(),
                            async (inventory, cancellationToken) =>
                            {
                                if (Interlocked.Exchange(ref holdOneReserve, 0) == 1)
                                {
                                    reserveEntered.TrySetResult(inventory.SpotId);
                                    await releaseReserve.Task.WaitAsync(cancellationToken);
                                }
                            },
                            (_, _) =>
                            {
                                Interlocked.Increment(ref abortCalls);
                                abortEntered.TrySetResult();
                                throw new InvalidOperationException(
                                    "Injected target abort failure."
                                );
                            }
                        )
                    )
                );
            }
        );
        var (spotId, userSpot) = await CreateSpotAsync(source, instanceSpot: false);

        await using var target = await StartHostAsync(source.Store, roots);
        using var deadline = new CancellationTokenSource(Wait);
        await source.WaitForPeerAsync(target, deadline.Token);
        await target.WaitForPeerAsync(source, deadline.Token);

        var hostRuntime = source.Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        var closeTask = await BeginHeldCloseAsync(source, instanceSpot: false, spotId, userSpot);
        var relocationTask = hostRuntime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = Wait,
                }
            )
            .AsTask();

        try
        {
            Assert.Equal(spotId, await reserveEntered.Task.WaitAsync(Wait));
            releaseReserve.TrySetResult();
            await abortEntered.Task.WaitAsync(Wait);
            source.State.ReleaseOnClosing.TrySetResult();
            Assert.True(await closeTask.WaitAsync(Wait));

            var result = await relocationTask.WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
            Assert.Equal(1, Volatile.Read(ref abortCalls));
        }
        finally
        {
            source.State.ReleaseOnClosing.TrySetResult();
            releaseReserve.TrySetResult();
            await AwaitIgnoringFailureAsync(closeTask);
        }
    }

    private static async Task<(string SpotId, SpotRef? UserSpot)> CreateSpotAsync(
        SpotCloseHost host,
        bool instanceSpot
    )
    {
        if (instanceSpot)
        {
            var spotId = $"closing-instance-{Guid.NewGuid():N}";
            _ = await host.RequestInstanceAsync(spotId);
            return (spotId, null);
        }
        var spot = await host.CreateSpotAsync();
        return (spot.SpotId, spot);
    }

    private static async Task<Task<bool>> BeginHeldCloseAsync(
        SpotCloseHost source,
        bool instanceSpot,
        string spotId,
        SpotRef? userSpot
    )
    {
        source.State.HoldOnClosing = true;
        if (instanceSpot)
        {
            source.State.HandlerMode = "closeAndReturn";
            _ = await source.RequestInstanceAsync(spotId, "close");
            await source.State.OnClosingEntered.Task.WaitAsync(Wait);
            return source.State.ContextCloseTask!;
        }
        var closeTask = source.Manager.CloseAsync(userSpot!.Value).AsTask();
        var entered = await Task.WhenAny(source.State.OnClosingEntered.Task, closeTask)
            .WaitAsync(Wait);
        if (entered == closeTask)
            Assert.Fail($"Spot close completed before entering OnClosing: {await closeTask}.");
        return closeTask;
    }

    private static async Task AwaitIgnoringFailureAsync(Task<bool> task)
    {
        try
        {
            await task.WaitAsync(Wait);
        }
        catch
        {
            // Keep the primary test result visible during teardown.
        }
    }

    private static Task<SpotCloseHost> StartHostAsync(
        SpotCloseFaultStore? store,
        SynchronizedRelocationStore roots
    ) =>
        SpotCloseHost.StartAsync(
            sharedStore: store,
            registerInstanceFactory: true,
            registerUserSpotFactory: false,
            configureServer: static (_, server) =>
            {
                server
                    .AddSpotFactory<SpotCloseProbeSpot>(
                        SpotCloseHost.SpotType,
                        static factory => factory.RecreateOnRelocation()
                    )
                    .AddSpotFactory<SpotCloseOtherProbeSpot>(
                        SpotCloseHost.OtherSpotType,
                        static factory => factory.RecreateOnRelocation()
                    );
            },
            actorRelocationEnabled: true,
            relocationStore: roots,
            relocateInstances: true
        );

    private static async Task WaitForStateAsync(
        IZLinkFrameworkRuntime runtime,
        ZLinkFrameworkRuntimeState expected,
        TimeSpan timeout
    )
    {
        using var cts = new CancellationTokenSource(timeout);
        await foreach (var observed in runtime.ObserveAsync(cts.Token))
        {
            if (observed.Status.State == expected)
                return;
        }
    }

    private static async Task WaitForOwnerAsync(
        SpotCloseHost host,
        ZLinkAuthorityKey key,
        RoutingId expectedOwnerRid,
        TimeSpan timeout
    )
    {
        var store = host.Runtime.Registration.Locations.ResolveStore()!;
        using var cts = new CancellationTokenSource(timeout);
        while (!cts.IsCancellationRequested)
        {
            var read = await store.ReadAuthorityAsync(key, cts.Token);
            if (
                read is ZLinkAuthorityReadResult.Found found
                && found.Snapshot.Allocation.Descriptor.Rid == expectedOwnerRid
            )
                return;
            await Task.Yield();
        }
        Assert.Fail($"Authority '{key.Value}' did not move to '{expectedOwnerRid}'.");
    }

    private static async Task<RoutingId?> ReadOwnerRidAsync(
        SpotCloseHost host,
        ZLinkAuthorityKey key
    )
    {
        var store = host.Runtime.Registration.Locations.ResolveStore()!;
        var read = await store.ReadAuthorityAsync(key, CancellationToken.None);
        return read is ZLinkAuthorityReadResult.Found found
            ? found.Snapshot.Allocation.Descriptor.Rid
            : null;
    }

    private sealed class GatedSpotRetireTarget(
        IZLinkSpotRetireTarget inner,
        Func<ZLinkSpotRetireInventory, CancellationToken, Task> onReserve,
        Action<ZLinkSpotRetireReservation, ZLinkAggregateFence?>? onAbort = null
    ) : IZLinkSpotRetireTarget
    {
        public async ValueTask<ZLinkSpotRetireReservation?> TryReserveAsync(
            ZLinkSpotRetireInventory inventory,
            ZLinkRelocationTargetSelection selection,
            CancellationToken cancellationToken
        )
        {
            await onReserve(inventory, cancellationToken);
            return await inner.TryReserveAsync(inventory, selection, cancellationToken);
        }

        public ValueTask<ZLinkSpotRetireReservation?> TryReserveForPreflightAsync(
            ZLinkSpotRetireInventory inventory,
            ZLinkRetirePreflightPlan plan,
            ZLinkRelocationTargetSelection selection,
            CancellationToken cancellationToken
        ) => inner.TryReserveForPreflightAsync(inventory, plan, selection, cancellationToken);

        public ValueTask StageAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkPreparedSpotRetireStaging relocation,
            Func<ValueTask<IReadOnlyList<ZLinkRelocationQueuedJob>>> freezeBoundary,
            DateTimeOffset deadline,
            CancellationToken cancellationToken
        ) => inner.StageAsync(reservation, relocation, freezeBoundary, deadline, cancellationToken);

        public ValueTask<ulong> PublishAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            DateTimeOffset restoreDeadline,
            CancellationToken cancellationToken
        ) => inner.PublishAsync(reservation, relocation, restoreDeadline, cancellationToken);

        public ValueTask AbortAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateFence? fence
        )
        {
            onAbort?.Invoke(reservation, fence);
            return inner.AbortAsync(reservation, fence);
        }

        public ValueTask RelayCommittedAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            IReadOnlyList<ZLinkAcceptedWorkRecord> held,
            CancellationToken cancellationToken
        ) => inner.RelayCommittedAsync(reservation, relocation, held, cancellationToken);
    }
}
