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

        await PublishNextIncarnationAsync(fixture, node);
        var arrival = await RelocateAsync(fixture, node);
        var currentLoss = new LossProbe();
        for (var delivery = 0; delivery < 2; delivery++)
            await ArriveAsync(node, arrival, currentLoss);

        await AssertTracksAsync(node, arrival.Committed);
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

        await node.ActorOwnership.ReleaseActorAfterMoveAsync(Actor(ActorId), ended);

        Assert.Equal(current.StoreVersion, (await ReadActorAsync(fixture)).StoreVersion);
        await AssertTracksAsync(node, current);
    }

    // An Actor keeps its ObjectGeneration when it moves away and back (§3.2). Only
    // AuthorityOwnerGeneration tells what it was here before from what it is here now.

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_late_ownership_loss_from_before_a_move_keeps_the_returned_actor(
        bool sourceReleased
    )
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var other = await fixture.NodeAsync("node-b");
        var before = await ReadActorAsync(fixture);
        var beforeLoss = new LossProbe();
        await AdoptAsync(node, before, beforeLoss);

        // The write from before the move lost its response. It has read the other owner's
        // authority to find out, but does not see that answer yet.
        var answered = NewSignal();
        var deliver = NewSignal();
        controlled.BeforeRenew = async (_, _) =>
        {
            controlled.BeforeRenew = null;
            await RelocateAsync(fixture, other);
            controlled.AfterRead = async _ =>
            {
                answered.TrySetResult();
                await deliver.Task;
            };
            throw new TimeoutException("The Store response was lost.");
        };
        var late = node.ActorOwnership.NotifyActorJoinedSpotAsync(ActorId, "spot-1", 1).AsTask();
        await answered.Task.WaitAsync(TestTimeouts.Hang);
        controlled.AfterRead = null;

        var returnedLoss = new LossProbe();
        Arrival arrival;
        try
        {
            if (sourceReleased)
                await node.ActorOwnership.ForgetTrackedAsync(
                    new ZLinkActorRuntimeState(ActorId),
                    before
                );
            arrival = await RelocateAsync(fixture, node);
            await ArriveAsync(node, arrival, returnedLoss);
        }
        finally
        {
            deliver.SetResult();
        }
        await Assert.ThrowsAnyAsync<Exception>(() => late);

        Assert.Equal(0, returnedLoss.Count);
        await AssertTracksAsync(node, arrival.Committed);
    }

    [Fact]
    public async Task A_late_release_from_before_a_move_keeps_the_returned_actor()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var node = await fixture.NodeAsync("node-a");
        var other = await fixture.NodeAsync("node-b");
        var before = await ReadActorAsync(fixture);
        await AdoptAsync(node, before, new LossProbe());
        await RelocateAsync(fixture, other);
        var arrival = await RelocateAsync(fixture, node);
        await ArriveAsync(node, arrival, new LossProbe());

        // The move is over, so its cleanup has nothing left to do and does not fail.
        await node.ActorOwnership.ReleaseActorAfterMoveAsync(Actor(ActorId), before);

        var current = await ReadActorAsync(fixture);
        Assert.Equal(arrival.Committed.StoreVersion, current.StoreVersion);
        await AssertTracksAsync(node, arrival.Committed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_late_snapshot_from_before_a_move_does_not_replace_the_current_one(
        bool registers
    )
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var node = await fixture.NodeAsync("node-a");
        var other = await fixture.NodeAsync("node-b");
        var before = await ReadActorAsync(fixture);
        await AdoptAsync(node, before, new LossProbe());
        await RelocateAsync(fixture, other);
        var arrival = await RelocateAsync(fixture, node);
        await ArriveAsync(node, arrival, new LossProbe());

        if (registers)
            await node.ActorOwnership.TrackCommittedActorAuthorityAsync(
                Actor(ActorId),
                before,
                ReadPayload(before),
                new LossProbe().Raise
            );
        else
            await node.ActorOwnership.UpdateTrackedSnapshotAsync(ActorId, before);

        await AssertTracksAsync(node, arrival.Committed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_caller_with_an_old_reference_reports_only_a_real_ownership_loss(bool moved)
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var node = await fixture.NodeAsync("node-a");
        var other = await fixture.NodeAsync("node-b");
        var current = await PublishNextIncarnationAsync(fixture, node);
        var loss = new LossProbe();
        await AdoptAsync(node, current, loss);
        if (moved)
            await RelocateAsync(fixture, other);

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await node.ActorOwnership.NotifyActorJoinedSpotAsync(
                ActorId,
                "spot-1",
                1,
                expectedActorRef: ActorRefOf(current) with
                {
                    ObjectGeneration = current.ObjectGeneration - 1,
                }
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
        Assert.Equal(moved ? 1 : 0, loss.Count);
        Assert.Equal(!moved, await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [Theory]
    [InlineData("aggregate")]
    [InlineData("commit")]
    [InlineData("readsStore")]
    public async Task A_returned_actor_is_closed_through_its_own_registration(string registration)
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var other = await fixture.NodeAsync("node-b");
        var beforeLoss = new LossProbe();
        await AdoptAsync(node, await ReadActorAsync(fixture), beforeLoss);
        await RelocateAsync(fixture, other);
        var arrival = await RelocateAsync(fixture, node);
        var returnedLoss = new LossProbe();
        // A Spot aggregate registers its members with the snapshot of its own commit.
        if (registration == "aggregate")
            await AdoptAsync(node, arrival.Committed, returnedLoss);
        else if (registration == "commit")
            await ArriveAsync(node, arrival, returnedLoss);
        else
            await AdoptAsync(node, arrival.Committed, returnedLoss, readsStore: true);

        await AssertTracksAsync(node, arrival.Committed);
        await LoseActorAsync(node, controlled);
        await returnedLoss.Raised.Task.WaitAsync(TestTimeouts.Hang);
        Assert.Equal(0, beforeLoss.Count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_closing_coordinator_refuses_a_registration(bool readsStore)
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store) { RenewGate = NewSignal() };
        var node = await fixture.NodeAsync("node-a", controlled);
        await AdoptAsync(node, await ReadActorAsync(fixture), new LossProbe());
        // The write keeps the disposal open after it has begun.
        var write = node.ActorOwnership.NotifyActorLeftSpotAsync(ActorId).AsTask();
        await controlled.RenewStarted.Task.WaitAsync(TestTimeouts.Hang);
        Task disposal;
        Exception? refused;
        try
        {
            var current = await PublishNextIncarnationAsync(fixture, node);
            disposal = node.ActorOwnership.DisposeAsync().AsTask();
            refused = await Record.ExceptionAsync(() =>
                AdoptAsync(node, current, new LossProbe(), readsStore)
            );
        }
        finally
        {
            controlled.RenewGate.SetResult();
        }

        _ = await Record.ExceptionAsync(() => write);
        await disposal.WaitAsync(TestTimeouts.Hang);
        Assert.IsType<ObjectDisposedException>(refused);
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

    /// <summary>
    /// A relocation phase is stored after dispatch opened, so its answer can come back when the
    /// host already closes. It is recorded in the same place as every other write of the Actor.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disposal_waits_for_the_late_answer_of_a_relocation_write(bool readsBack)
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actor = await ReadActorAsync(fixture);
        await AdoptAsync(node, actor, new LossProbe());
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(ActorId);
        var phase = new ZLinkAuthorityMutation.Put(
            actor.Payload,
            ZLinkAuthorityGenerationTransition.Preserve,
            null,
            null
        );
        var stored = NewSignal();
        var answer = NewSignal();
        controlled.BeforeRenew = async (_, cancellationToken) =>
        {
            var result = await fixture.Store.CompareExchangeAuthorityAsync(
                key,
                actor.StoreVersion,
                phase,
                cancellationToken
            );
            stored.SetResult();
            await answer.Task;
            return result;
        };
        controlled.AfterRead = async _ =>
        {
            stored.TrySetResult();
            await answer.Task;
        };

        var write = readsBack ? ReadBackAsync() : WriteAsync();
        await stored.Task.WaitAsync(TestTimeouts.Hang);
        Task disposal;
        bool waited;
        try
        {
            disposal = node.ActorOwnership.DisposeAsync().AsTask();
            await Task.WhenAny(disposal, Task.Delay(TimeSpan.FromMilliseconds(200)));
            waited = !disposal.IsCompleted;
        }
        finally
        {
            answer.SetResult();
        }

        Assert.Null(await Record.ExceptionAsync(() => write));
        await disposal.WaitAsync(TestTimeouts.Hang);
        Assert.True(waited);

        async Task WriteAsync() =>
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await node.Lifecycle.CompareExchangeAuthorityAsync(
                    controlled,
                    key,
                    actor.StoreVersion,
                    phase,
                    CancellationToken.None
                )
            );

        async Task ReadBackAsync() =>
            Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await node.Lifecycle.ReadBackAuthorityAsync(controlled, key, CancellationToken.None)
            );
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

    private sealed record Arrival(
        ZLinkAuthoritySnapshot Committed,
        ZLinkRelocationManifestReference Relocation
    );

    /// <summary>Commits in the Store that the Actor now belongs to the target node.</summary>
    private static async Task<Arrival> RelocateAsync(LifecycleFixture fixture, LifecycleNode target)
    {
        var source = await ReadActorAsync(fixture);
        var owner = target.Runtime.OwnerToken;
        var relocation = new ZLinkRelocationManifestReference(
            "relocation",
            7,
            Guid.NewGuid(),
            1,
            new byte[32]
        );
        var steady = ZLinkActorAuthorityPayloadCodec.Encode(
            ReadPayload(source) with
            {
                NodeRid = target.NodeRid,
                NodeGeneration = 1,
                OwnerId = owner.OwnerId,
                OwnerLeaseGeneration = checked((ulong)owner.LeaseGeneration),
            }
        );
        var stored = await fixture.Store.CompareExchangeAuthorityAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(ActorId),
            source.StoreVersion,
            new ZLinkAuthorityMutation.Put(
                ZLinkRelocationAuthorityPayloadCodec.Encode(
                    new ZLinkRelocationAuthorityPayload(
                        relocation.Reference,
                        relocation.ChecksumCrc32c,
                        relocation.AggregateId,
                        relocation.AggregateGeneration,
                        relocation.InventoryDigest,
                        owner.OwnerId,
                        owner.LeaseGeneration,
                        steady
                    )
                ),
                ZLinkAuthorityGenerationTransition.NewOwner,
                owner,
                source.Allocation with
                {
                    Descriptor = new ZLinkMeshNodeDescriptorKey(MeshName, target.NodeRid),
                    DescriptorLifecycleGeneration = 1,
                },
                source.AuthorityOwnerGeneration + 1
            )
        );
        return new Arrival(
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(stored).Snapshot,
            relocation
        );
    }

    private static async Task ArriveAsync(LifecycleNode node, Arrival arrival, LossProbe loss)
    {
        var payload = ReadPayload(arrival.Committed);
        await node.ActorOwnership.CommitTransferredActorAuthorityAsync(
            Actor(ActorId),
            ActorRefOf(arrival.Committed),
            Mesh(MeshName),
            Spot(payload.CurrentSpotId),
            payload.CurrentSpotGeneration,
            payload.CurrentSpotKind,
            arrival.Relocation.AggregateId,
            default,
            arrival.Relocation,
            null!,
            1,
            arrival.Committed.AuthorityOwnerGeneration,
            loss.Raise
        );
    }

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
        Assert.Equal(actor.AuthorityOwnerGeneration, tracked.AuthorityOwnerGeneration);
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
