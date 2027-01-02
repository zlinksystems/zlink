using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.ActorDestroyAcceptance;

/// <summary>
/// The observation table of Actor model §6.8: what a node that does not own the Actor returns.
/// </summary>
public sealed class ActorRemoteDestroyAcceptanceTests
{
    [Fact]
    public async Task Missing_authority_returns_false_without_a_command()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        Assert.True(await hosts.Owner.Actors.DestroyAsync(hosts.Target));
        await hosts.Owner.WaitForDestroyEndAsync();

        Assert.False(await hosts.DestroyAsync());

        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task Another_generation_is_an_invalid_operation_without_a_command()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        Assert.True(await hosts.Owner.Actors.DestroyAsync(hosts.Target));
        var next = await hosts.Owner.CreateAsync(DestroyHost.Target);

        await hosts.AssertFailureAsync(ZLinkFrameworkErrorKind.InvalidOperation);

        Assert.Equal(0UL, hosts.Commands);
        Assert.Equal(next, await hosts.Owner.Actors.FindAsync(DestroyHost.Target));
    }

    [Fact]
    public async Task A_sealed_authority_is_unavailable_without_a_command()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        var ready = Assert.IsType<ZLinkAuthoritySnapshot>(await hosts.Owner.ReadAsync());
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await hosts.Owner.Repository.CompareExchangeAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(DestroyHost.Target),
                ready.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    ZLinkRelocationAuthorityPayloadCodec.Encode(
                        new ZLinkRelocationAuthorityPayload(
                            "relocation",
                            1,
                            Guid.NewGuid(),
                            1,
                            new byte[32],
                            ready.OwnerId,
                            ready.OwnerLeaseGeneration,
                            ready.Payload
                        )
                    ),
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        Assert.Equal("sealed", await hosts.Owner.AuthorityAsync());

        await hosts.AssertFailureAsync(ZLinkFrameworkErrorKind.Unavailable);

        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task Closing_returns_true_without_a_command()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        var delete = hosts.Owner.Store.Delete = new StoreStep();
        Assert.True(await hosts.Owner.Actors.DestroyAsync(hosts.Target));
        await delete.Started.Task.WaitAsync(DestroyHost.Limit);
        var closing = Assert.IsType<ZLinkAuthoritySnapshot>(await hosts.Owner.ReadAsync());

        Assert.True(await hosts.DestroyAsync());

        Assert.Equal("closing", await hosts.Owner.AuthorityAsync());
        Assert.Equal(closing.StoreVersion, (await hosts.Owner.ReadAsync())?.StoreVersion);
        Assert.Empty(hosts.Caller.Failures);
        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task Closing_of_an_ended_owner_returns_true_and_starts_the_release()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        var delete = hosts.Owner.Store.Delete = new StoreStep();
        Assert.True(await hosts.Owner.Actors.DestroyAsync(hosts.Target));
        await delete.Started.Task.WaitAsync(DestroyHost.Limit);
        await hosts.EndOwnerLeaseAsync();
        Assert.Equal("closing", await hosts.Owner.AuthorityAsync());

        Assert.True(await hosts.DestroyAsync());

        Assert.Equal("missing", await hosts.Owner.AuthorityAsync());
        Assert.Equal(0UL, hosts.Commands);
    }

    /// <summary>
    /// The caller still remembers the owner lease as live, so only the Store can tell that it ended.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Closing_is_released_by_the_lease_in_the_Store(bool replaced)
    {
        // Keep periodic discovery from refreshing the lease during the release.
        await using var hosts = await RemoteDestroyHosts.StartAsync(
            callerPollingInterval: TimeSpan.FromHours(1)
        );
        var delete = hosts.Owner.Store.Delete = new StoreStep();
        Assert.True(await hosts.Owner.Actors.DestroyAsync(hosts.Target));
        await delete.Started.Task.WaitAsync(DestroyHost.Limit);
        var token = await hosts.OwnerTokenAsync();
        var leases = hosts.Caller.Runtime.Services.GetRequiredService<ZLinkOwnerLeaseTracker>();
        var rid = hosts.Owner.Node.RoutingId;
        var generation = hosts.Owner.Node.MeshStatus().LifecycleGeneration;
        // Route readiness can precede the peer's asynchronous lease verification.
        await DestroyHost.UntilAsync(() =>
            Task.FromResult(
                leases.PeerOwners.TryGetRemembered(DestroyHost.Mesh, rid, generation) is { } peer
                    && peer.OwnerId == token.OwnerId
                    && peer.LeaseGeneration == checked((ulong)token.LeaseGeneration)
            )
        );
        Assert.True(leases.IsObservedTokenUnexpired(token));
        await hosts.ReleaseOwnerLeaseAsync(token);
        if (replaced)
            Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await hosts.Owner.Repository.ClaimOwnerLeaseAsync(
                    token.OwnerId,
                    TimeSpan.FromMinutes(1)
                )
            );
        Assert.True(leases.IsObservedTokenUnexpired(token));
        Assert.Equal("closing", await hosts.Owner.AuthorityAsync());

        Assert.True(await hosts.DestroyAsync());

        Assert.Equal("missing", await hosts.Owner.AuthorityAsync());
        Assert.Empty(hosts.Caller.Failures);
        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task A_failed_release_keeps_the_accepted_result()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        var delete = hosts.Owner.Store.Delete = new StoreStep();
        Assert.True(await hosts.Owner.Actors.DestroyAsync(hosts.Target));
        await delete.Started.Task.WaitAsync(DestroyHost.Limit);
        await hosts.EndOwnerLeaseAsync();
        var release = hosts.Caller.Store.Delete = new StoreStep(
            new InvalidOperationException("Injected release failure.")
        );
        release.Release.SetResult();

        Assert.True(await hosts.DestroyAsync());

        Assert.True(release.Started.Task.IsCompleted);
        Assert.Equal("closing", await hosts.Owner.AuthorityAsync());
        Assert.Equal(
            "Injected release failure.",
            Assert.Single(hosts.Caller.Failures).GetBaseException().Message
        );
        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task Ready_of_an_ended_owner_is_unavailable_without_a_command()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        // The owner must not remove its own record when it finds out.
        hosts.Owner.Store.Delete = new StoreStep();
        await hosts.EndOwnerLeaseAsync();
        Assert.Equal("ready", await hosts.Owner.AuthorityAsync());

        // A command to a node that is no longer connected is Unavailable too, so the message
        // tells which of the two ended this call.
        var failure = await hosts.AssertFailureAsync(ZLinkFrameworkErrorKind.Unavailable);
        Assert.Contains("owner lease is not live", failure.Message);

        Assert.Equal("ready", await hosts.Owner.AuthorityAsync());
        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task Closing_after_the_command_returns_true()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        var delete = hosts.Owner.Store.Delete = new StoreStep();

        Assert.True(await hosts.DestroyAsync());

        Assert.Equal("closing", await hosts.Owner.AuthorityAsync());
        Assert.Equal(1UL, hosts.Commands);
        delete.Release.SetResult();
        await hosts.Owner.WaitForDestroyEndAsync();
        Assert.Equal("missing", await hosts.Owner.AuthorityAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_ended_incarnation_after_the_command_returns_true(bool recreated)
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        // The caller reads the authority again only after the owner finished the destroy.
        var observe = hosts.Caller.Store.LaterReads = new StoreStep();
        var destroy = hosts.DestroyAsync();
        await observe.Started.Task.WaitAsync(DestroyHost.Limit);
        await DestroyHost.UntilAsync(async () => await hosts.Owner.AuthorityAsync() is "missing");
        if (recreated)
            await hosts.Owner.CreateAsync(DestroyHost.Target);
        Assert.False(destroy.IsCompleted);
        observe.Release.SetResult();

        Assert.True(await destroy);

        Assert.Equal(recreated ? "ready" : "missing", await hosts.Owner.AuthorityAsync());
        Assert.Equal(1UL, hosts.Commands);
    }

    [Fact]
    public async Task Closing_of_an_older_generation_does_not_end_the_call()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        var delete = hosts.Owner.Store.Delete = new StoreStep();
        Assert.True(await hosts.Owner.Actors.DestroyAsync(hosts.Target));
        await delete.Started.Task.WaitAsync(DestroyHost.Limit);
        var older = await hosts.Owner.Store.ReadTargetRecordAsync();
        delete.Release.SetResult();
        await hosts.Owner.WaitForDestroyEndAsync();
        hosts.Owner.Store.Delete = null;
        var current = await hosts.Owner.CreateAsync(DestroyHost.Target);
        hosts.Caller.Store.LaterReads = null;
        hosts.Caller.Store.LaterResult = older;

        var destroy = hosts.Caller.Actors.DestroyAsync(current).AsTask();
        await DestroyHost.UntilAsync(() =>
            Task.FromResult(destroy.IsCompleted || hosts.Caller.Store.Reads >= 4)
        );
        Assert.False(destroy.IsCompleted);
        hosts.Caller.Store.LaterResult = null;

        Assert.True(await destroy.WaitAsync(DestroyHost.Limit));
        Assert.Equal(1UL, hosts.Commands);
    }

    [Fact]
    public async Task An_authority_that_stays_Ready_ends_with_the_call_deadline()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync(
            requestTimeout: TimeSpan.FromSeconds(1)
        );
        var closing = hosts.Owner.Store.Closing = new StoreStep(
            new InvalidOperationException("Injected Closing failure.")
        );
        closing.Release.SetResult();

        await hosts.AssertFailureAsync(ZLinkFrameworkErrorKind.DeadlineExceeded);

        await closing.Started.Task.WaitAsync(DestroyHost.Limit);
        Assert.Equal("ready", await hosts.Owner.AuthorityAsync());
        Assert.Equal(1UL, hosts.Commands);
        await hosts.Owner.RequestActorAsync(DestroyHost.Target);
    }
}

/// <summary>The owner of the target Actor and a node that only calls it.</summary>
internal sealed class RemoteDestroyHosts : IAsyncDisposable
{
    private readonly IMeshNodeMonitor _monitor;

    private RemoteDestroyHosts(DestroyHost owner, DestroyHost caller, ActorRef target)
    {
        Owner = owner;
        Caller = caller;
        Target = target;
        _monitor = caller.Node.OpenMeshMonitor(MeshMonitorEventMask.MessageSubmitted);
    }

    internal DestroyHost Owner { get; }
    internal DestroyHost Caller { get; }
    internal ActorRef Target { get; }

    /// <summary>The messages that the caller submitted to the owner.</summary>
    internal ulong Commands => _monitor.Status().SubmittedMessages;

    internal static async Task<RemoteDestroyHosts> StartAsync(
        TimeSpan? requestTimeout = null,
        TimeSpan? callerPollingInterval = null
    )
    {
        var store = new ZLinkInMemoryLocationStore();
        var owner = await DestroyHost.StartAsync(store);
        DestroyHost? caller = null;
        try
        {
            var target = await owner.CreateAsync(DestroyHost.Target);
            caller = await DestroyHost.StartAsync(
                store,
                client: true,
                requestTimeout,
                callerPollingInterval
            );
            await caller.WaitForRouteAsync(owner);
            return new RemoteDestroyHosts(owner, caller, target);
        }
        catch (Exception failure)
        {
            var failures = new ZLinkFailureCollector(failure);
            if (caller is not null)
                await failures.CaptureAsync(caller.DisposeAsync);
            await failures.CaptureAsync(owner.DisposeAsync);
            failures.ThrowIfAny();
            throw;
        }
    }

    internal Task<bool> DestroyAsync() =>
        Caller.Actors.DestroyAsync(Target).AsTask().WaitAsync(DestroyHost.Limit);

    internal async Task<ZLinkFrameworkException> AssertFailureAsync(ZLinkFrameworkErrorKind kind)
    {
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(DestroyAsync);
        Assert.Equal(kind, failure.Kind);
        return failure;
    }

    /// <summary>
    /// Ends the lease that the target's authority names, and waits until the caller sees it.
    /// </summary>
    internal async Task EndOwnerLeaseAsync()
    {
        var token = await OwnerTokenAsync();
        await ReleaseOwnerLeaseAsync(token);
        await DestroyHost.UntilAsync(async () => !await CallerSeesLiveAsync(token));
    }

    /// <summary>The lease that the target's authority names.</summary>
    internal async Task<ZLinkLocationOwnerToken> OwnerTokenAsync()
    {
        var record = Assert.IsType<ZLinkAuthoritySnapshot>(await Owner.ReadAsync());
        return new ZLinkLocationOwnerToken(record.OwnerId, record.OwnerLeaseGeneration);
    }

    internal async Task ReleaseOwnerLeaseAsync(ZLinkLocationOwnerToken token) =>
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await Owner.Repository.ReleaseOwnerLeaseAsync(token)
        );

    internal async Task<bool> CallerSeesLiveAsync(ZLinkLocationOwnerToken token) =>
        await Caller
            .Runtime.Services.GetRequiredService<ZLinkOwnerLeaseTracker>()
            .IsOwnerTokenLiveAsync(token);

    public async ValueTask DisposeAsync()
    {
        var failures = new ZLinkFailureCollector();
        failures.Capture(_monitor.Dispose);
        await failures.CaptureAsync(Caller.DisposeAsync);
        await failures.CaptureAsync(Owner.DisposeAsync);
        failures.ThrowIfAny();
    }
}
