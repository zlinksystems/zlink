using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class LocationLifecycleTests
{
    [Fact]
    public async Task Adopt_committed_actor_authority_retries_transient_read_failure()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readAttempts = 0;

        controlled.AfterRead = _ =>
        {
            if (Interlocked.Increment(ref readAttempts) == 1)
                throw new IOException("Transient location store read failure.");
            return ValueTask.CompletedTask;
        };

        await node.ActorOwnership.AdoptCommittedActorAuthorityAsync(
            ActorId,
            ActorType,
            actorRef,
            deactivate: null
        );

        Assert.Equal(2, readAttempts);
        Assert.True(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_stops_on_permanent_store_failure()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readAttempts = 0;

        controlled.AfterRead = _ =>
        {
            Interlocked.Increment(ref readAttempts);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                "Permanent location store corruption."
            );
        };

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            node
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    actorRef,
                    deactivate: null
                )
                .AsTask()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        Assert.Equal(1, readAttempts);
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_stops_when_cancelled()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        using var cancellation = new CancellationTokenSource();
        var readAttempts = 0;

        controlled.AfterRead = _ =>
        {
            Interlocked.Increment(ref readAttempts);
            cancellation.Cancel();
            throw new IOException("Transient location store read failure.");
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            node
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    actorRef,
                    deactivate: null,
                    cancellation.Token
                )
                .AsTask()
        );

        Assert.Equal(1, readAttempts);
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_stops_when_owner_lease_is_lost()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readAttempts = 0;

        controlled.AfterRead = _ =>
        {
            Interlocked.Increment(ref readAttempts);
            node.Runtime.ExecutionRight.LeaseLost(node.Runtime.OwnerToken);
            throw new IOException("Transient location store read failure.");
        };

        var failure = await Assert.ThrowsAsync<IOException>(() =>
            node
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    actorRef,
                    deactivate: null
                )
                .AsTask()
        );

        Assert.Equal("Transient location store read failure.", failure.Message);
        Assert.Equal(1, readAttempts);
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_stops_on_invalid_operation_exception()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readAttempts = 0;
        var expected = new InvalidOperationException("Store provider is in an invalid state.");

        controlled.AfterRead = _ =>
        {
            Interlocked.Increment(ref readAttempts);
            throw expected;
        };

        var actual = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            node
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    actorRef,
                    deactivate: null
                )
                .AsTask()
        );

        Assert.Same(expected, actual);
        Assert.Equal(1, readAttempts);
        Assert.False(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_stops_on_object_disposed_exception()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readAttempts = 0;
        var expected = new ObjectDisposedException("location-store");

        controlled.AfterRead = _ =>
        {
            Interlocked.Increment(ref readAttempts);
            throw expected;
        };

        var actual = await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            node
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    actorRef,
                    deactivate: null
                )
                .AsTask()
        );

        Assert.Same(expected, actual);
        Assert.Equal(1, readAttempts);
        Assert.False(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_rejects_found_snapshot_after_lease_loss()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var readAttempts = 0;

        controlled.AfterRead = async _ =>
        {
            Interlocked.Increment(ref readAttempts);
            readEntered.TrySetResult();
            await releaseRead.Task;
        };

        var adopt = node
            .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                ActorId,
                ActorType,
                actorRef,
                deactivate: null
            )
            .AsTask();
        await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        node.Runtime.ExecutionRight.LeaseLost(node.Runtime.OwnerToken);
        releaseRead.SetResult();

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => adopt);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(1, readAttempts);
        Assert.False(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_rejects_found_snapshot_after_stop()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var readAttempts = 0;

        controlled.AfterRead = async _ =>
        {
            Interlocked.Increment(ref readAttempts);
            readEntered.TrySetResult();
            await releaseRead.Task;
        };

        var adopt = node
            .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                ActorId,
                ActorType,
                actorRef,
                deactivate: null
            )
            .AsTask();
        await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await node.ActorOwnership.PauseBackgroundWorkAsync();
        releaseRead.SetResult();

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => adopt);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        Assert.Equal(1, readAttempts);
        Assert.False(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_rejects_found_snapshot_after_caller_cancellation()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        using var cancellation = new CancellationTokenSource();
        var readEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var readAttempts = 0;

        controlled.AfterRead = async _ =>
        {
            Interlocked.Increment(ref readAttempts);
            readEntered.TrySetResult();
            await releaseRead.Task;
        };

        var adopt = node
            .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                ActorId,
                ActorType,
                actorRef,
                deactivate: null,
                cancellation.Token
            )
            .AsTask();
        await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();
        releaseRead.SetResult();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adopt);
        Assert.Equal(1, readAttempts);
        Assert.False(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_rejects_reusing_tracked_actor_after_lease_loss()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));

        await node.ActorOwnership.AdoptCommittedActorAuthorityAsync(
            ActorId,
            ActorType,
            actorRef,
            deactivate: null
        );
        Assert.True(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));

        var read = await fixture.Store.ReadAuthorityAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(ActorId)
        );
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(read);
        var readAttempts = 0;
        controlled.AfterRead = _ =>
        {
            Interlocked.Increment(ref readAttempts);
            return ValueTask.CompletedTask;
        };

        node.Runtime.ExecutionRight.LeaseLost(node.Runtime.OwnerToken);

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            node
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    actorRef,
                    found.Snapshot,
                    deactivate: null
                )
                .AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(0, readAttempts);
    }

    [Fact]
    public async Task Adopt_committed_actor_authority_reports_shutting_down_when_stopped_during_retry_delay()
    {
        await using var fixture = await LifecycleFixture.CreateAsync();
        var controlled = new ControlledActorStore(fixture.Store);
        var node = await fixture.NodeAsync("node-a", controlled);
        var actorRef = new ActorRef(ActorId, 1, MeshName, RoutingId.From("node-a"));
        var readAttempts = 0;
        var delayRegistered = new TaskCompletionSource<TimeSpan>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        controlled.AfterRead = _ =>
        {
            Interlocked.Increment(ref readAttempts);
            throw new IOException("Transient location store read failure.");
        };

        fixture.Time.TimerFactory = (_, _, dueTime, period) =>
        {
            if (period == Timeout.InfiniteTimeSpan && dueTime == TimeSpan.FromMilliseconds(50))
                delayRegistered.TrySetResult(dueTime);
            return new HeldTimer();
        };

        try
        {
            var adopt = node
                .ActorOwnership.AdoptCommittedActorAuthorityAsync(
                    ActorId,
                    ActorType,
                    actorRef,
                    deactivate: null
                )
                .AsTask();
            var observedDelay = await delayRegistered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(50), observedDelay);

            await node.ActorOwnership.PauseBackgroundWorkAsync();

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => adopt);
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            Assert.Equal(1, readAttempts);
            Assert.False(await node.ActorOwnership.OwnsActorAsync(Actor(ActorId)));
        }
        finally
        {
            fixture.Time.TimerFactory = null;
        }
    }

    private sealed class HeldTimer : ITimer
    {
        public bool Change(TimeSpan dueTime, TimeSpan period) => true;

        public void Dispose() { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
