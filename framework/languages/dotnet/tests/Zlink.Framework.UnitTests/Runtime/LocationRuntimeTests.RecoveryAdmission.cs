using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed partial class LocationRuntimeTests
{
    [Fact]
    public async Task RecordedAuthority_ChangesOnlyForTheTrackedOwnership()
    {
        var time = new ControllableTimeProvider();
        await using var host = await DiscardedAuthorityHost.Start(
            new ZLinkInMemoryLocationRepository(time),
            time
        );
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("room", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("moving", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(host.Runtime.TryGetActorState("moving", out var actor));
        var locations = host.Runtime.LocationLifecycle!;
        var actors = locations.ActorOwnership;
        await VerifyAsync(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("room"),
            () => locations.SpotLocations.ReadPreservedAuthorityAsync(spot)
        );
        await VerifyAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey("moving"),
            () => actors.ReadPreservedAuthorityAsync(actor)
        );

        // The Actor left this host and returned under a later owner generation.
        var left = (await actors.ReadPreservedAuthorityAsync(actor))!;
        var returned = left with
        {
            StoreVersion = "returned",
            AuthorityOwnerGeneration = left.AuthorityOwnerGeneration + 2,
        };
        await AdoptAsync(returned);
        Assert.Equal(returned, await actors.ReadPreservedAuthorityAsync(actor));
        // An older owner generation does not replace the record.
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => AdoptAsync(left).AsTask());
        await actors.UpdateTrackedSnapshotAsync("moving", left);
        Assert.Equal(returned, await actors.ReadPreservedAuthorityAsync(actor));

        async Task VerifyAsync(
            ZLinkAuthorityKey key,
            Func<ValueTask<ZLinkAuthoritySnapshot?>> readRecorded
        )
        {
            var recorded = (await readRecorded())!;
            var write = recorded with { StoreVersion = "own-write" };
            foreach (
                var other in new[]
                {
                    write with
                    {
                        ObjectGeneration = write.ObjectGeneration + 1,
                    },
                    write with
                    {
                        AuthorityOwnerGeneration = write.AuthorityOwnerGeneration + 1,
                    },
                    write with
                    {
                        OwnerId = "another-host",
                    },
                }
            )
            {
                await locations.RecordAuthorityWriteAsync(key, other);
                Assert.Equal(recorded, await readRecorded());
            }
            await locations.RecordAuthorityWriteAsync(key, write);
            Assert.Equal(write, await readRecorded());
        }

        ValueTask AdoptAsync(ZLinkAuthoritySnapshot snapshot) =>
            actors.AdoptCommittedActorAuthorityAsync(
                "moving",
                actor.ActorType!,
                actor.NativeActorRef!.Value.ToNative("discarded-authority"),
                snapshot,
                null
            );
    }

    [Fact]
    public async Task RelocationFailedBeforeCapture_KeepsTheRecordOfTheRunningLeave()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationRepository(time));
        await using var host = await DiscardedAuthorityHost.Start(
            store,
            time,
            relocateActors: true
        );
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("room", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("moving", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(host.Runtime.TryGetActorState("moving", out var actor));
        var instance = Assert.IsType<OutageExecutionActor>(actor.Actor);
        Assert.True(
            (
                await spot.JoinActorAsync(instance, ZLinkMessage.Empty, CancellationToken.None)
            ).Accepted
        );
        var local = Assert.Single(
            (await store.ListMeshNodesAsync("discarded-authority", default)).Items
        );
        var handlerStarted = Signal();
        var releaseLeave = Signal();
        var moveStarted = Signal();
        var failureRead = Signal();
        var releaseFailureRead = Signal();
        var handler = spot
            ._serial.ExecuteActorAsync(
                "moving",
                async (room, member, _) =>
                {
                    handlerStarted.SetResult();
                    await releaseLeave.Task;
                    await ((IZLinkSpotContext)room).LeaveActorAsync(member);
                },
                instance,
                CancellationToken.None
            )
            .AsTask();
        await handlerStarted.Task.WaitAsync(timeout);
        var reads = 0;
        store.AfterAuthorityRead = async () =>
        {
            if (Interlocked.Increment(ref reads) == 1)
            {
                moveStarted.SetResult();
                return;
            }
            store.AfterAuthorityRead = null;
            failureRead.SetResult();
            await releaseFailureRead.Task;
        };
        using var move = new CancellationTokenSource();
        var relocation = host
            .Runtime.StandaloneActorRelocationRuntime.RelocateSourceAsync(
                actor,
                local with
                {
                    Rid = RoutingId.From("another-host"),
                },
                DateTimeOffset.UtcNow + timeout,
                move.Token
            )
            .AsTask();
        try
        {
            // The running handler holds the turn, so the move fails before its capture. The read
            // that follows the failure has its reply, and the handler leaves the Spot now.
            await moveStarted.Task.WaitAsync(timeout);
            await move.CancelAsync();
            await failureRead.Task.WaitAsync(timeout);
            releaseLeave.SetResult();
            await handler.WaitAsync(timeout);
        }
        finally
        {
            releaseLeave.TrySetResult();
            releaseFailureRead.TrySetResult();
        }
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => relocation);
        Assert.False(spot.ContainsActor("moving"));

        var stored = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey("moving"))
        );
        Assert.Equal(
            stored.Snapshot.StoreVersion,
            (
                await host.Runtime.LocationLifecycle!.ActorOwnership.ReadPreservedAuthorityAsync(
                    actor
                )
            )?.StoreVersion
        );

        static TaskCompletionSource Signal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    [Fact]
    public async Task RelocationWrite_WaitsForTheMembershipWriteOfTheSameActor()
    {
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationRepository(time));
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("room", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("moving", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(host.Runtime.TryGetActorState("moving", out var actor));
        var actors = host.Runtime.LocationLifecycle!.ActorOwnership;
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("moving");
        var committed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReply = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        store.AfterMembershipCommit = async () =>
        {
            store.AfterMembershipCommit = null;
            committed.SetResult();
            await releaseReply.Task;
        };
        var join = spot.JoinActorAsync(actor.Actor!, ZLinkMessage.Empty, CancellationToken.None)
            .AsTask();
        Task<ZLinkAuthorityCompareExchangeResult> relocation;
        try
        {
            await committed.Task.WaitAsync(TimeSpan.FromSeconds(30));
            var current = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            relocation = actors
                .CompareExchangeAuthorityAsync(
                    store,
                    key,
                    current.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        current.Payload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    ),
                    CancellationToken.None
                )
                .AsTask();

            // The membership reply is pending, so the relocation write has not reached the Store.
            Assert.Equal(
                current.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                    .Snapshot.StoreVersion
            );
        }
        finally
        {
            releaseReply.TrySetResult();
        }
        Assert.True((await join).Accepted);
        var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(await relocation);
        Assert.Equal(
            stored.Snapshot.StoreVersion,
            (await actors.ReadPreservedAuthorityAsync(actor))?.StoreVersion
        );
    }
}
