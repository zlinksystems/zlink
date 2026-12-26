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
}
