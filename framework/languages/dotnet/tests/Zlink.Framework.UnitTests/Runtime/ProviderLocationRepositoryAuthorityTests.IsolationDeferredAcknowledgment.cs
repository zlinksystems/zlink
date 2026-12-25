using System.Text.Json;
using System.Text.Json.Nodes;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

// Location runtime §3.5: an isolated ID postpones only its own acknowledgment.
public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    private const string IsolationAckPrefix = "authority-isolation-ack\0";

    [Fact]
    public async Task LeaseRenewsWhileAnIsolatedActorIsStillClosing()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var repository = new ZLinkProviderLocationRepository(observed, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var leaseKey = ZLinkProviderLocationRepository.OwnerKey(runtime.OwnerId);
        var actor = new ZLinkActorRuntimeState("still-closing");
        runtime.CaptureExecutions = () => new HashSet<object> { actor };
        runtime.ExecutionsDiscarded += executions =>
        {
            foreach (var execution in executions.OfType<ZLinkActorRuntimeState>())
                execution.FenceRuntimeGeneration();
        };
        var closing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runtime.DiscardExecutionsAsync = _ => new ValueTask(closing.Task);
        var key = ZLinkAuthorityKeyCodec.EncodeActor(actor.ActorId);
        await IsolateUnreadableAsync(store, key);
        var leaseWrites = new List<(bool AdmissionClosed, bool Acknowledged)>();
        observed.Inspect = batch =>
        {
            var puts = batch.Mutations.OfType<ZLinkStoreMutation.Put>().ToArray();
            if (puts.Any(put => put.Key == leaseKey))
                leaseWrites.Add(
                    (
                        actor.ContextInvalidated
                            && Record.Exception(() =>
                                runtime.EnsureAuthorityAvailable(
                                    ZLinkAuthorityKeyKind.Actor,
                                    actor.ActorId
                                )
                            ) is ZLinkFrameworkException,
                        puts.Any(put => IsAcknowledgment(put.Key))
                    )
                );
            return Task.CompletedTask;
        };

        try
        {
            for (var heartbeat = 0; heartbeat < 2; heartbeat++)
            {
                var before = await ReadFoundAsync(store, leaseKey);
                time.Advance(options.OwnerLeaseRenewInterval);
                var renewal = runtime.RenewOwnerLeaseOnceAsync().AsTask();
                Assert.True(await renewal.WaitAsync(TimeSpan.FromSeconds(30)));
                await AwaitIsolationCleanupAsync(repository);
                Assert.True(before.ExpiresAt < (await ReadFoundAsync(store, leaseKey)).ExpiresAt);
                Assert.Empty(await ScanKeysAsync(store, IsolationAckPrefix));
            }
            // Admission was closed before each lease write, and neither write acknowledged.
            Assert.Equal(new[] { (true, false), (true, false) }, leaseWrites);
        }
        finally
        {
            closing.TrySetResult();
        }

        await runtime.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await AwaitIsolationCleanupAsync(repository);
        Assert.Single(await ScanKeysAsync(store, IsolationAckPrefix));
        Assert.Equal((true, true), leaseWrites[^1]);
    }

    [Fact]
    public async Task FailedLocalCompletionRunsAgainAndAcknowledgesAfterItEnds()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var actor = new ZLinkActorRuntimeState("retried-isolation-disposal");
        // The host tracks the Actor until its disposal ends.
        var tracked = true;
        runtime.CaptureExecutions = () =>
            tracked ? new HashSet<object> { actor } : new HashSet<object>();
        runtime.ExecutionsDiscarded += executions =>
        {
            foreach (var execution in executions.OfType<ZLinkActorRuntimeState>())
                execution.FenceRuntimeGeneration();
        };
        var attempts = 0;
        var fail = true;
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runtime.DiscardExecutionFailed = _ => failed.TrySetResult();
        runtime.DiscardExecutionsAsync = _ =>
        {
            attempts++;
            if (fail)
                return ValueTask.FromException(new IOException("simulated local disposal failure"));
            tracked = false;
            return ValueTask.CompletedTask;
        };
        await IsolateUnreadableAsync(store, ZLinkAuthorityKeyCodec.EncodeActor(actor.ActorId));

        for (var attempt = 1; attempt <= 2; attempt++)
        {
            time.Advance(options.OwnerLeaseRenewInterval);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            await failed.Task.WaitAsync(TimeSpan.FromSeconds(30));
            failed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            Assert.Equal(attempt, attempts);
            Assert.Empty(await ScanKeysAsync(store, IsolationAckPrefix));
        }

        fail = false;
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await runtime.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.Equal(3, attempts);
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Single(await ScanKeysAsync(store, IsolationAckPrefix));
        Assert.Equal(3, attempts);
    }

    [Fact]
    public async Task PendingCreationPostponesOnlyItsOwnAcknowledgment()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var creating = ZLinkAuthorityKeyCodec.EncodeSpot("creating");
        var idle = ZLinkAuthorityKeyCodec.EncodeActor("idle");
        var pending = true;
        runtime.HasPendingIsolatedCreation = keys => pending && keys.Contains(creating);
        await IsolateUnreadableAsync(store, creating);
        await IsolateUnreadableAsync(store, idle);

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await AwaitIsolationCleanupAsync(repository);
        Assert.StartsWith(
            IsolationAckPrefix + "actor\0idle\0",
            Assert.Single(await ScanKeysAsync(store, IsolationAckPrefix))
        );

        pending = false;
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await AwaitIsolationCleanupAsync(repository);
        Assert.Equal(2, (await ScanKeysAsync(store, IsolationAckPrefix)).Count);
    }

    [Fact]
    public async Task ClaimIsConfirmedWithoutAPostponedAcknowledgment()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryProviderLocationStore(time);
        var creating = ZLinkAuthorityKeyCodec.EncodeSpot("creating");
        await IsolateUnreadableAsync(store, creating);
        var interrupted = new ApplyThenThrowLocationStore(store)
        {
            ThrowAfterNextWrite = true,
            WriteToInterrupt = batch =>
                batch
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put =>
                        put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal)
                    ),
        };
        var repository = new ZLinkProviderLocationRepository(interrupted, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        var pending = true;
        runtime.HasPendingIsolatedCreation = keys => pending && keys.Contains(creating);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.False(interrupted.ThrowAfterNextWrite);
        await AwaitIsolationCleanupAsync(repository);
        Assert.Empty(await ScanKeysAsync(store, IsolationAckPrefix));
        var owner = runtime.OwnerToken;

        pending = false;
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await AwaitIsolationCleanupAsync(repository);
        Assert.Equal(owner, runtime.OwnerToken);
        Assert.EndsWith(
            $"\0{owner.OwnerId}\0{owner.LeaseGeneration}",
            Assert.Single(await ScanKeysAsync(store, IsolationAckPrefix))
        );
    }

    [Fact]
    public async Task IsolationRestartsTheWaitForALeaseSeenLiveAgainWithoutAcknowledgment()
    {
        var holder = await UnacknowledgedHolder.CreateAsync();
        await using var runtime = holder.Runtime;
        var lease = ZLinkProviderLocationRepository.OwnerKey(holder.Owner.OwnerId);
        var leaseBytes = (await ReadFoundAsync(holder.Store, lease)).Bytes.ToArray();

        // First scan at 5s sees the other lease expiring at 40s, so the wait lasts until 55s.
        await holder.HeartbeatsAsync(holder.FloorHeartbeats + 3);
        Assert.IsType<ZLinkStoreReadResult.Missing>(await holder.Store.ReadAsync(lease));
        Assert.True(await holder.IsIsolatedAsync());

        // The same lease generation is live again for two intervals (expires at 60s).
        await holder.Store.WriteAsync(
            new([], [new ZLinkStoreMutation.Put(lease, leaseBytes, 2 * holder.Interval)])
        );
        // At 55s the final check sees the live lease and restarts the wait: 60s + 15s = 75s.
        await holder.HeartbeatsAsync(1);
        Assert.IsType<ZLinkStoreReadResult.Found>(await holder.Store.ReadAsync(lease));

        for (var waited = 0; waited < 3; waited++)
        {
            await holder.HeartbeatsAsync(1);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await holder.Store.ReadAsync(lease));
            Assert.True(await holder.IsIsolatedAsync());
        }
        await holder.HeartbeatsAsync(1);
        Assert.False(await holder.IsIsolatedAsync());
    }

    [Fact]
    public async Task IsolationRemembersALiveLeaseSeenBeforeAnyAcknowledgment()
    {
        var holder = await UnacknowledgedHolder.CreateAsync();
        await using var runtime = holder.Runtime;
        var pending = true;
        runtime.HasPendingIsolatedCreation = keys => pending && keys.Contains(holder.Key);

        // First scan at 5s sees the other lease expiring at 40s (wait until 55s) while this
        // host postpones its own acknowledgment.
        await holder.HeartbeatsAsync(holder.FloorHeartbeats + 1);
        Assert.Empty(await ScanKeysAsync(holder.Store, IsolationAckPrefix));

        pending = false;
        for (var waited = 0; waited < 2; waited++)
        {
            await holder.HeartbeatsAsync(1);
            Assert.Single(await ScanKeysAsync(holder.Store, IsolationAckPrefix));
            Assert.True(await holder.IsIsolatedAsync());
        }
        await holder.HeartbeatsAsync(1);
        Assert.False(await holder.IsIsolatedAsync());
    }

    private static bool IsAcknowledgment(ZLinkStoreKey key) =>
        key.Value.StartsWith(IsolationAckPrefix, StringComparison.Ordinal);

    private static async Task<ZLinkStoreValue> ReadFoundAsync(
        IZLinkLocationStore store,
        ZLinkStoreKey key
    ) => Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key)).Value;

    // Writes an unreadable record for the key and lets a reader isolate it.
    private static async Task IsolateUnreadableAsync(
        IZLinkLocationStore store,
        ZLinkAuthorityKey key
    )
    {
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)]));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            new ZLinkProviderLocationRepository(store).ReadTypedAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
    }

    // A host and another owner's lease that never acknowledges. The other owner's committed
    // Actor is isolated with an unreadable payload, so the record can be removed later.
    private sealed class UnacknowledgedHolder
    {
        private readonly ControllableTimeProvider _time = new();
        private ZLinkProviderLocationRepository _repository = null!;
        private ZLinkStoreKey _raw;

        public ZLinkInMemoryProviderLocationStore Store { get; private set; } = null!;
        public ZLinkLocationRuntime Runtime { get; private set; } = null!;
        public ZLinkLocationOwnerToken Owner { get; private set; }
        public ZLinkAuthorityKey Key { get; private set; }
        public TimeSpan Interval { get; private set; }
        public int FloorHeartbeats { get; private set; }

        public static async Task<UnacknowledgedHolder> CreateAsync()
        {
            var holder = new UnacknowledgedHolder();
            var options = new ZLinkLocationOptions();
            var interval = options.OwnerLeaseRenewInterval;
            var floor = options.OwnerLeaseTtl + interval;
            holder.Interval = interval;
            holder.FloorHeartbeats = (int)(floor / interval);
            Assert.Equal(floor, holder.FloorHeartbeats * interval);
            holder.Store = new ZLinkInMemoryProviderLocationStore(holder._time);
            // The fencing margin equals one heartbeat: the release wait is three heartbeats.
            holder._repository = new ZLinkProviderLocationRepository(
                holder.Store,
                holder._time,
                3 * interval
            );
            holder.Runtime = new ZLinkLocationRuntime(options, holder._repository, holder._time);
            Assert.True(await holder.Runtime.RenewOwnerLeaseOnceAsync());
            // The other lease is still live at the first scan after the floor.
            holder.Owner = await ClaimAsync(holder._repository, "previous-owner", floor + interval);
            var node = Descriptor("previous-node", holder.Owner);
            await holder._repository.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);
            var request = Reservation("prior", node, holder.Owner);
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await holder._repository.ReserveAsync(request)
            );
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await holder._repository.CommitAsync(
                    reserved.Reservation,
                    ActorPayload("prior", node, holder.Owner, ZLinkActorAuthorityState.Ready)
                )
            );
            holder.Key = request.Key;
            holder._raw = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
            var json = JsonNode
                .Parse((await ReadFoundAsync(holder.Store, holder._raw)).Bytes.Span)!
                .AsObject();
            json["payload"] = Convert.ToBase64String("ZLAU"u8);
            await holder.Store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            holder._raw,
                            JsonSerializer.SerializeToUtf8Bytes(json),
                            null
                        ),
                    ]
                )
            );
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                holder._repository.ReadTypedAuthorityAsync(request.Key).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
            return holder;
        }

        public async Task HeartbeatsAsync(int count)
        {
            for (var heartbeat = 0; heartbeat < count; heartbeat++)
            {
                _time.Advance(Interval);
                Assert.True(await Runtime.RenewOwnerLeaseOnceAsync());
                await AwaitIsolationCleanupAsync(_repository);
            }
        }

        public async Task<bool> IsIsolatedAsync() =>
            await Store.ReadAsync(_raw) is ZLinkStoreReadResult.Found;
    }
}
