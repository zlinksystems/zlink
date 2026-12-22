using System.Runtime.CompilerServices;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// Location runtime §3.2, §5.1: ObjectGeneration tells an Actor from the one that was deleted or
/// discarded before it, so local tracking follows the larger generation only.
/// </summary>
public sealed partial class LocationLifecycleTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_late_ownership_loss_of_an_ended_incarnation_keeps_the_current_actor(
        bool cleanupFirst
    )
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var ended = await ReadActorAsync(fixture);
        var endedLoss = new LossProbe();
        await AdoptAsync(node, ended, endedLoss);
        await DeleteActorAsync(fixture, ended);

        // The ended incarnation's write has its Store answer, but does not see it yet.
        var answered = NewSignal();
        var deliver = NewSignal();
        controlled.AfterRead = async _ =>
        {
            answered.TrySetResult();
            await deliver.Task;
        };
        var late = node.ActorOwnership.NotifyActorLeftSpotAsync(ActorId).AsTask();
        await answered.Task.WaitAsync(TestTimeouts.Hang);
        controlled.AfterRead = null;

        ZLinkAuthoritySnapshot current;
        var currentLoss = new LossProbe();
        try
        {
            current = await PublishNextIncarnationAsync(fixture, node);
            Assert.True(current.ObjectGeneration > ended.ObjectGeneration);
            if (cleanupFirst)
                await node.ActorOwnership.ForgetTrackedAsync(
                    new ZLinkActorRuntimeState(ActorId),
                    ended
                );
            await AdoptAsync(node, current, currentLoss);
        }
        finally
        {
            deliver.SetResult();
        }
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => late);

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(0, currentLoss.Count);
        Assert.Equal(0, endedLoss.Count);
        await AssertTracksAsync(node, current);
        await node.ActorOwnership.NotifyActorLeftSpotAsync(ActorId);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Registering_a_new_incarnation_replaces_the_whole_record(bool readsStore)
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var ended = await ReadActorAsync(fixture);
        var endedLoss = new LossProbe();
        await AdoptAsync(node, ended, endedLoss);

        var current = await PublishNextIncarnationAsync(fixture, node);
        var currentLoss = new LossProbe();
        await AdoptAsync(node, current, currentLoss, readsStore);

        await AssertTracksAsync(node, current);
        await LoseActorAsync(node, controlled);
        await currentLoss.Raised.Task.WaitAsync(TestTimeouts.Hang);
        Assert.Equal(0, endedLoss.Count);
    }

    [Fact]
    public async Task A_relocated_actor_replaces_the_record_of_an_ended_incarnation()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var ended = await ReadActorAsync(fixture);
        var endedLoss = new LossProbe();
        await AdoptAsync(node, ended, endedLoss);

        // The target commit of a relocation is already in the Store.
        var steady = await PublishNextIncarnationAsync(fixture, node);
        var relocation = new ZLinkRelocationManifestReference(
            "relocation",
            7,
            Guid.NewGuid(),
            1,
            new byte[32]
        );
        var committed = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await fixture.Store.CompareExchangeAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(ActorId),
                    steady.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        ZLinkRelocationAuthorityPayloadCodec.Encode(
                            new ZLinkRelocationAuthorityPayload(
                                relocation.Reference,
                                relocation.ChecksumCrc32c,
                                relocation.AggregateId,
                                relocation.AggregateGeneration,
                                relocation.InventoryDigest,
                                steady.OwnerId,
                                steady.OwnerLeaseGeneration,
                                steady.Payload
                            )
                        ),
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                )
            )
            .Snapshot;
        var spot = ReadPayload(steady);
        var currentLoss = new LossProbe();
        for (var delivery = 0; delivery < 2; delivery++)
            await node.ActorOwnership.CommitTransferredActorAuthorityAsync(
                Actor(ActorId),
                ActorRefOf(committed),
                Mesh(MeshName),
                Spot(spot.CurrentSpotId),
                spot.CurrentSpotGeneration,
                spot.CurrentSpotKind,
                relocation.AggregateId,
                default,
                relocation,
                null!,
                1,
                committed.AuthorityOwnerGeneration,
                currentLoss.Raise
            );

        await AssertTracksAsync(node, committed);
        await LoseActorAsync(node, controlled);
        await currentLoss.Raised.Task.WaitAsync(TestTimeouts.Hang);
        Assert.Equal(0, endedLoss.Count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Registering_the_same_incarnation_again_keeps_its_record(bool readsStore)
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actor = await ReadActorAsync(fixture);
        var first = new LossProbe();
        var second = new LossProbe();

        await AdoptAsync(node, actor, first);
        await AdoptAsync(node, actor, second, readsStore);

        await AssertTracksAsync(node, actor);
        await LoseActorAsync(node, controlled);
        await first.Raised.Task.WaitAsync(TestTimeouts.Hang);
        Assert.Equal(0, second.Count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_ended_incarnation_cannot_be_registered_over_the_current_one(
        bool readsStore
    )
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var ended = await ReadActorAsync(fixture);
        var current = await PublishNextIncarnationAsync(fixture, node);
        var currentLoss = new LossProbe();
        var endedLoss = new LossProbe();
        await AdoptAsync(node, current, currentLoss);

        var refused = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            AdoptAsync(node, ended, endedLoss, readsStore)
        );
        await node.ActorOwnership.UpdateTrackedSnapshotAsync(ActorId, ended);

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, refused.Kind);
        await AssertTracksAsync(node, current);
        await LoseActorAsync(node, controlled);
        await currentLoss.Raised.Task.WaitAsync(TestTimeouts.Hang);
        Assert.Equal(0, endedLoss.Count);
    }

    [Fact]
    public async Task Releasing_an_ended_incarnation_keeps_the_current_authority()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var node = await fixture.NodeAsync("node-a");
        var ended = await ReadActorAsync(fixture);
        var current = await PublishNextIncarnationAsync(fixture, node);
        await AdoptAsync(node, current, new LossProbe());

        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await node.ActorOwnership.ReleaseActorAfterMoveAsync(Actor(ActorId), ended)
        );

        Assert.Equal(current.StoreVersion, (await ReadActorAsync(fixture)).StoreVersion);
        await AssertTracksAsync(node, current);
    }

    [Fact]
    public async Task Disposal_waits_for_a_write_of_a_replaced_record()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store) { RenewGate = NewSignal() };
        var node = await fixture.NodeAsync("node-a", controlled);
        var ended = await ReadActorAsync(fixture);
        await AdoptAsync(node, ended, new LossProbe());
        var late = node.ActorOwnership.NotifyActorLeftSpotAsync(ActorId).AsTask();
        await controlled.RenewStarted.Task.WaitAsync(TestTimeouts.Hang);
        Task disposal;
        bool waited;
        try
        {
            await AdoptAsync(
                node,
                await PublishNextIncarnationAsync(fixture, node),
                new LossProbe()
            );

            disposal = node.ActorOwnership.DisposeAsync().AsTask();
            await Task.WhenAny(disposal, Task.Delay(TimeSpan.FromMilliseconds(200)));
            waited = !disposal.IsCompleted;
        }
        finally
        {
            controlled.RenewGate.SetResult();
        }

        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => late);
        await disposal.WaitAsync(TestTimeouts.Hang);
        Assert.True(waited);
    }

    [Fact]
    public async Task Pausing_background_work_waits_for_a_release_of_a_replaced_record()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store) { RemoveGate = NewSignal() };
        var node = await fixture.NodeAsync("node-a", controlled);
        var ended = await ReadActorAsync(fixture);
        await AdoptAsync(node, ended, new LossProbe());
        var release = node.ActorOwnership.ReleaseActorAsync(Actor(ActorId)).AsTask();
        await controlled.RemoveStarted.Task.WaitAsync(TestTimeouts.Hang);
        ZLinkAuthoritySnapshot current;
        Task pause;
        bool waited;
        try
        {
            current = await PublishNextIncarnationAsync(fixture, node);
            await AdoptAsync(node, current, new LossProbe());

            pause = node.ActorOwnership.PauseBackgroundWorkAsync().AsTask();
            await Task.WhenAny(pause, Task.Delay(TimeSpan.FromMilliseconds(200)));
            waited = !pause.IsCompleted;
        }
        finally
        {
            controlled.RemoveGate.SetResult();
        }

        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => release);
        await pause.WaitAsync(TestTimeouts.Hang);
        Assert.True(waited);
        await AssertTracksAsync(node, current);
    }

    [Fact]
    public async Task Ended_actors_leave_no_tracking_record()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var node = await fixture.NodeAsync("node-a");
        var released = await CreateAndReleaseAsync(fixture, node);
        var replaced = await CreateAndReplaceAsync(fixture, node);

        for (var pass = 0; pass < 3; pass++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        Assert.False(released.IsAlive);
        Assert.False(replaced.IsAlive);
        Assert.True(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference> CreateAndReleaseAsync(
        LifecycleFixture fixture,
        LifecycleNode node
    )
    {
        var loss = new LossProbe();
        await AdoptAsync(node, await ReadActorAsync(fixture), loss);
        await node.ActorOwnership.ReleaseActorAsync(Actor(ActorId));
        return new WeakReference(loss);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference> CreateAndReplaceAsync(
        LifecycleFixture fixture,
        LifecycleNode node
    )
    {
        var loss = new LossProbe();
        await AdoptAsync(node, await PublishNextIncarnationAsync(fixture, node), loss);
        await node.ActorOwnership.NotifyActorLeftSpotAsync(ActorId);
        await AdoptAsync(node, await PublishNextIncarnationAsync(fixture, node), new LossProbe());
        return new WeakReference(loss);
    }

    private static TaskCompletionSource NewSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task<ZLinkAuthoritySnapshot> ReadActorAsync(LifecycleFixture fixture) =>
        Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await fixture.Store.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(ActorId)
                )
            )
            .Snapshot;

    private static async Task DeleteActorAsync(
        LifecycleFixture fixture,
        ZLinkAuthoritySnapshot actor
    ) =>
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await fixture.Store.CompareExchangeAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(ActorId),
                actor.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );

    private static async Task<ZLinkAuthoritySnapshot> PublishNextIncarnationAsync(
        LifecycleFixture fixture,
        LifecycleNode node
    ) =>
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(
                fixture.Store,
                InMemoryLocationStoreTests.Actor(node.Runtime.OwnerId, ActorId) with
                {
                    ActorType = ActorType,
                    MeshName = MeshName,
                    OwnerNodeRid = node.NodeRid,
                    OwnerNodeGeneration = 1,
                    SpotId = CreateEntrySpotId(MeshName, node.NodeRid),
                    SpotGeneration = 1,
                },
                replace: true
            )
        );

    private static ZLinkActorAuthorityPayload ReadPayload(ZLinkAuthoritySnapshot actor)
    {
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(actor.Payload.Span, out var payload)
        );
        return payload;
    }

    private static ActorRef ActorRefOf(ZLinkAuthoritySnapshot actor)
    {
        var payload = ReadPayload(actor);
        return new ActorRef(ActorId, actor.ObjectGeneration, payload.MeshName, payload.NodeRid);
    }

    // Creation passes the committed snapshot. Join and standalone relocation read it.
    private static Task AdoptAsync(
        LifecycleNode node,
        ZLinkAuthoritySnapshot actor,
        LossProbe loss,
        bool readsStore = false
    ) =>
        (
            readsStore
                ? node.ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    ActorRefOf(actor),
                    loss.Raise
                )
                : node.ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    ActorRefOf(actor),
                    actor,
                    loss.Raise
                )
        ).AsTask();

    private static async Task AssertTracksAsync(LifecycleNode node, ZLinkAuthoritySnapshot actor)
    {
        var state = new ZLinkActorRuntimeState(ActorId);
        state.BindNativeActorRef(
            new ZLinkBackendActorRef(node.NodeRid, ActorId, actor.ObjectGeneration)
        );
        var tracked = await node.ActorOwnership.ReadPreservedAuthorityAsync(state);
        Assert.NotNull(tracked);
        Assert.Equal(actor.ObjectGeneration, tracked.ObjectGeneration);
    }

    private static async Task LoseActorAsync(LifecycleNode node, ControlledActorStore store)
    {
        store.RejectNextRenew = true;
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await node.ActorOwnership.NotifyActorLeftSpotAsync(ActorId)
        );
        store.RejectNextRenew = false;
    }

    private sealed class LossProbe
    {
        private int _count;

        internal int Count => Volatile.Read(ref _count);

        internal TaskCompletionSource Raised { get; } = NewSignal();

        internal ValueTask Raise(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _count);
            Raised.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }
}
