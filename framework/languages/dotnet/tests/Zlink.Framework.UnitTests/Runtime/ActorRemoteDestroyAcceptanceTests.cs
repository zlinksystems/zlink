using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;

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

        Assert.True(await hosts.DestroyAsync());

        Assert.Equal("closing", await hosts.Owner.AuthorityAsync());
        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task Closing_of_an_ended_owner_returns_true_and_starts_the_release()
    {
        // The controlled clock stays behind the system clock, which creation deadlines read.
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var hosts = await RemoteDestroyHosts.StartAsync(
            callerTime: time,
            beforeCaller: async (owner, target) =>
            {
                var delete = owner.Store.Delete = new StoreStep();
                Assert.True(await owner.Actors.DestroyAsync(target));
                await delete.Started.Task.WaitAsync(DestroyHost.Limit);
                await RemoteDestroyHosts.EndOwnerLeaseAsync(owner);
            }
        );

        // The first call observes the ended lease, which starts the release wait (§6.1).
        Assert.True(await hosts.DestroyAsync());
        Assert.Equal("closing", await hosts.Owner.AuthorityAsync());
        var margin = new ZLinkLocationOptions().OwnerLeaseFencingMargin;
        time.AdvanceMonotonicWithoutTimers(margin + margin + margin);
        Assert.True(await hosts.DestroyAsync());

        Assert.Equal("missing", await hosts.Owner.AuthorityAsync());
        Assert.Equal(0UL, hosts.Commands);
    }

    [Fact]
    public async Task Ready_of_an_ended_owner_is_unavailable_without_a_command()
    {
        await using var hosts = await RemoteDestroyHosts.StartAsync();
        var ended = await RemoteDestroyHosts.EndOwnerLeaseAsync(hosts.Owner);
        var leases = hosts.Caller.Runtime.Services.GetRequiredService<ZLinkOwnerLeaseTracker>();
        await DestroyHost.UntilAsync(async () => !await leases.IsOwnerTokenLiveAsync(ended));
        Assert.Equal("ready", await hosts.Owner.AuthorityAsync());

        await hosts.AssertFailureAsync(ZLinkFrameworkErrorKind.Unavailable);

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

        Assert.True(closing.Started.Task.IsCompleted);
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
        TimeProvider? callerTime = null,
        Func<DestroyHost, ActorRef, Task>? beforeCaller = null
    )
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var owner = await DestroyHost.StartAsync(store);
        DestroyHost? caller = null;
        try
        {
            var target = await owner.CreateAsync(DestroyHost.Target);
            if (beforeCaller is not null)
                await beforeCaller(owner, target);
            caller = await DestroyHost.StartAsync(store, client: true, requestTimeout, callerTime);
            // A caller whose clock the test controls sends no command.
            if (callerTime is null)
                await caller.WaitForRouteAsync(owner);
            return new RemoteDestroyHosts(owner, caller, target);
        }
        catch
        {
            if (caller is not null)
                await caller.DisposeAsync();
            await owner.DisposeAsync();
            throw;
        }
    }

    internal Task<bool> DestroyAsync() =>
        Caller.Actors.DestroyAsync(Target).AsTask().WaitAsync(DestroyHost.Limit);

    internal async Task AssertFailureAsync(ZLinkFrameworkErrorKind kind)
    {
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(DestroyAsync);
        Assert.Equal(kind, failure.Kind);
    }

    /// <summary>Ends the lease that the target's authority names, and returns its token.</summary>
    internal static async Task<ZLinkLocationOwnerToken> EndOwnerLeaseAsync(DestroyHost owner)
    {
        var record = Assert.IsType<ZLinkAuthoritySnapshot>(await owner.ReadAsync());
        var token = new ZLinkLocationOwnerToken(record.OwnerId, record.OwnerLeaseGeneration);
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await owner.Repository.ReleaseOwnerLeaseAsync(token)
        );
        return token;
    }

    public async ValueTask DisposeAsync()
    {
        _monitor.Dispose();
        await Caller.DisposeAsync();
        await Owner.DisposeAsync();
    }
}
