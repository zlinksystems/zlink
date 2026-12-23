using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §6.1: a Ready Instance Spot that still points at its first message is released
/// under the same conditions as any other Ready authority. Nobody handles that message again, and
/// the side that saw the release removes it from the Relocation Store.
/// </summary>
public sealed class UnfinishedFirstMessageTests
{
    [Fact]
    public async Task The_id_of_a_killed_host_is_free_after_the_lease_and_the_release_wait()
    {
        var world = new FirstMessageWorld();
        await using var killed = await world.StartAsync();
        var first = await killed.HoldFirstMessageAsync();
        await killed.KillAsync();
        await Record.ExceptionAsync(() => first);
        var left = await world.ReadAuthorityAsync();

        await using var next = await world.StartAsync();
        // This request goes to the killed host, which never answers.
        var whileLeased = await next.RefusalAsync("while-leased", TimeSpan.FromSeconds(2));
        Assert.Contains(
            whileLeased,
            new[]
            {
                ZLinkFrameworkErrorKind.Unavailable,
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                ZLinkFrameworkErrorKind.NotFound,
            }
        );
        Assert.Equal(left.StoreVersion, (await world.ReadAuthorityAsync()).StoreVersion);
        await next.AdvanceAsync(next.Options.OwnerLeaseTtl);
        await next.AssertRefusedAsync("before-the-wait");
        Assert.Equal(left.StoreVersion, (await world.ReadAuthorityAsync()).StoreVersion);
        Assert.Equal(1, world.StoredMessages);

        await next.AdvanceAsync(next.ReleaseWait);
        var reply = await next.AskAsync("next");

        Assert.True(reply.ObjectGeneration > left.ObjectGeneration);
        await world.WaitForStoredMessagesAsync(0);
        Assert.Equal(1, world.Probe.StartedCount("first"));
    }

    [Fact]
    public Task The_cleanup_after_a_lost_lease_frees_the_id() =>
        FirstMessageScenarios.CleanupFreesTheIdAsync(new FirstMessageWorld());

    [Fact]
    public Task A_live_owner_lease_keeps_the_authority() =>
        FirstMessageScenarios.LiveLeaseKeepsTheAuthorityAsync(new FirstMessageWorld());

    [Fact]
    public Task An_old_handler_that_ends_late_leaves_the_new_incarnation_alone() =>
        FirstMessageScenarios.LateHandlerLeavesTheNewIncarnationAsync(
            new FirstMessageWorld(),
            waits: true
        );

    [Fact]
    public async Task A_message_that_cannot_be_removed_does_not_fail_the_request()
    {
        var world = new FirstMessageWorld();
        await using var killed = await world.StartAsync();
        await killed.HoldFirstMessageAsync();
        var kept = Assert.Single(world.StoredReferences);
        await killed.KillAsync();
        await using var next = await world.StartAsync();
        await next.PassReleaseWaitAsync();
        var refusals = 0;
        world.Relocations.OnDelete = reference =>
        {
            if (reference != kept)
                return Task.CompletedTask;
            Interlocked.Increment(ref refusals);
            throw new IOException("The blob cannot be deleted.");
        };

        await next.AskAsync("next");

        await FirstMessageWorld.WaitUntilAsync(() =>
            Task.FromResult(Volatile.Read(ref refusals) != 0)
        );
        await world.WaitForStoredMessagesAsync(1);
        Assert.Equal(kept, Assert.Single(world.StoredReferences));
    }

    /// <summary>
    /// A Relocation Store that does not answer holds up neither the message that released the ID nor
    /// the lease renewal, which runs the cleanup of lost executions.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_removal_that_does_not_end_holds_up_nothing(bool byCleanup)
    {
        var world = new FirstMessageWorld();
        await using var host = await world.StartAsync();
        FirstMessageHost? other = null;
        var kept = "";
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var removals = 0;
        world.Relocations.OnDelete = reference =>
        {
            if (reference != kept)
                return Task.CompletedTask;
            Interlocked.Increment(ref removals);
            return stalled.Task;
        };
        try
        {
            if (byCleanup)
            {
                await host.LoseLeaseInTheFirstHandlerAsync();
                kept = Assert.Single(world.StoredReferences);
                await host.AdvanceAsync(host.ReleaseWait);
                await world.WaitForMissingAuthorityAsync();
            }
            else
            {
                await host.HoldFirstMessageAsync();
                kept = Assert.Single(world.StoredReferences);
                await host.KillAsync();
                other = await world.StartAsync();
                await other.PassReleaseWaitAsync();
            }
            var asked = other ?? host;

            await asked.AskAsync("next");
            await asked.WaitForDiscardedCleanupAsync();

            await FirstMessageWorld.WaitUntilAsync(() =>
                Task.FromResult(Volatile.Read(ref removals) != 0)
            );
            Assert.Contains(kept, world.StoredReferences);
            stalled.TrySetResult();
            await world.WaitForStoredMessagesAsync(0);
        }
        finally
        {
            stalled.TrySetResult();
            if (other is not null)
                await other.DisposeAsync();
        }
    }

    /// <summary>§7.1: the first message was handled, so its request succeeded.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_handled_message_that_is_not_removed_does_not_hold_its_request(bool fails)
    {
        var world = new FirstMessageWorld();
        await using var host = await world.StartAsync();
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var removals = 0;
        world.Relocations.OnDelete = _ =>
        {
            Interlocked.Increment(ref removals);
            return fails
                ? Task.FromException(new IOException("The blob cannot be deleted."))
                : stalled.Task;
        };
        try
        {
            var reply = await host.AskAsync("first");

            Assert.Equal(
                (await world.ReadAuthorityAsync()).ObjectGeneration,
                reply.ObjectGeneration
            );
            await FirstMessageWorld.WaitUntilAsync(() =>
                Task.FromResult(Volatile.Read(ref removals) != 0)
            );
            Assert.Equal(1, world.StoredMessages);
            Assert.Equal(1, world.Probe.StartedCount("first"));
        }
        finally
        {
            stalled.TrySetResult();
        }
    }

    /// <summary>
    /// §6.1: the startup recovery releases the reservation of an ended host. The host starts
    /// whether or not the message of that reservation can be removed.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reserved_message_that_is_not_removed_does_not_hold_the_start(bool fails)
    {
        var world = new FirstMessageWorld();
        await using var killed = await world.StartAsync();
        await killed.KillAfterReservationAsync();
        var kept = Assert.Single(world.StoredReferences);
        world.Clock.Advance(killed.Options.OwnerLeaseTtl);
        FirstMessageHost? next = null;
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var removals = 0;
        world.Relocations.OnDelete = _ =>
        {
            Interlocked.Increment(ref removals);
            return fails
                ? Task.FromException(new IOException("The blob cannot be deleted."))
                : stalled.Task;
        };
        try
        {
            next = await world.StartAsync();

            await world.WaitForMissingAuthorityAsync();
            await FirstMessageWorld.WaitUntilAsync(() =>
                Task.FromResult(Volatile.Read(ref removals) != 0)
            );
            Assert.Equal(1, Volatile.Read(ref removals));
            Assert.Equal(kept, Assert.Single(world.StoredReferences));
            Assert.Equal(0, world.Probe.StartedCount("first"));
        }
        finally
        {
            stalled.TrySetResult();
            if (next is not null)
                await next.DisposeAsync();
        }
    }

    [Fact]
    public async Task An_unknown_release_keeps_the_stored_message()
    {
        var world = new FirstMessageWorld();
        await using var killed = await world.StartAsync();
        await killed.HoldFirstMessageAsync();
        var kept = Assert.Single(world.StoredReferences);
        await killed.KillAsync();
        await using var next = await world.StartAsync();
        await next.PassReleaseWaitAsync();
        var lost = 0;
        next.Store.AfterAuthorityDelete = () =>
        {
            Interlocked.Increment(ref lost);
            next.Store.FailAuthorityReads = true;
            throw new TimeoutException("The Store response was lost.");
        };

        await next.AssertRefusedAsync("unknown");
        await next.WaitForDiscardedCleanupAsync();

        // The Store did apply the release; only its answer was lost.
        Assert.Equal(1, Volatile.Read(ref lost));
        await world.WaitForMissingAuthorityAsync();
        await world.WaitForStoredMessagesAsync(1);
        Assert.Equal(kept, Assert.Single(world.StoredReferences));
        next.Store.AfterAuthorityDelete = null;
        next.Store.FailAuthorityReads = false;
        await next.AskAsync("next");
    }

    /// <summary>
    /// The host lost its lease and claimed another one, and the message that the ended record
    /// points at has reached the end of its retention. Nobody would handle that message, so it is
    /// not lost data.
    /// </summary>
    [Fact]
    public async Task An_ended_record_is_released_after_its_stored_message_expired()
    {
        var world = new FirstMessageWorld();
        await using var host = await world.StartAsync();
        var left = await host.LoseLeaseInTheFirstHandlerAsync();
        await world.Relocations.DeleteAsync(
            new ZLinkBlobReference(Assert.Single(world.StoredReferences))
        );
        await host.AssertRefusedAsync("before-the-wait");
        // The cleanup runs with a renewal; without one it is the message that starts the release.
        host.Store.HoldLeaseWrites();
        world.Clock.Advance(host.ReleaseWait);

        var reply = await host.AskAsync("next");

        host.Store.ReleaseLeaseWrites();
        Assert.True(reply.ObjectGeneration > left.ObjectGeneration);
        await world.WaitForStoredMessagesAsync(0);
        Assert.Equal(1, world.Probe.StartedCount("first"));
    }
}

internal static class FirstMessageScenarios
{
    internal static async Task CleanupFreesTheIdAsync(FirstMessageWorld world)
    {
        await using var host = await world.StartAsync();
        var left = await host.LoseLeaseInTheFirstHandlerAsync();
        Assert.Equal(left.StoreVersion, (await world.ReadAuthorityAsync()).StoreVersion);
        Assert.Equal(1, world.StoredMessages);

        // No message arrives: the cleanup of the lost execution (§5.1) releases the authority.
        await host.AdvanceAsync(host.ReleaseWait);
        await world.WaitForMissingAuthorityAsync();
        await world.WaitForStoredMessagesAsync(0);

        Assert.True((await host.AskAsync("next")).ObjectGeneration > left.ObjectGeneration);
        await world.WaitForStoredMessagesAsync(0);
        Assert.Equal(1, world.Probe.StartedCount("first"));
    }

    internal static async Task LiveLeaseKeepsTheAuthorityAsync(FirstMessageWorld world)
    {
        await using var host = await world.StartAsync();
        var first = await host.HoldFirstMessageAsync();
        var ready = await world.ReadAuthorityAsync();
        var second = host.AskAsync("second");
        await host.AdvanceAsync(host.Options.OwnerLeaseTtl + host.ReleaseWait);

        Assert.False(
            await host.Locations.Store.ReleaseEndedReservationAsync(
                FirstMessageWorld.Key,
                ready.StoreVersion,
                forCreation: true
            )
        );
        Assert.Equal(ready.StoreVersion, (await world.ReadAuthorityAsync()).StoreVersion);
        Assert.Equal(1, world.StoredMessages);

        world.Probe.Release("first");
        Assert.Equal(ready.ObjectGeneration, (await first).ObjectGeneration);
        Assert.Equal(ready.ObjectGeneration, (await second).ObjectGeneration);
        await world.WaitForStoredMessagesAsync(0);
        Assert.Equal(1, world.Probe.StartedCount("first"));
    }

    /// <summary>The old host stays alive and does not learn that its lease ended.</summary>
    internal static async Task LateHandlerLeavesTheNewIncarnationAsync(
        FirstMessageWorld world,
        bool waits
    )
    {
        await using var old = await world.StartAsync();
        var first = await old.HoldFirstMessageAsync();
        var left = await world.ReadAuthorityAsync();
        var oldMessage = Assert.Single(world.StoredReferences);
        old.Store.HoldLeaseWrites();
        await using var host = await world.StartAsync();
        if (waits)
            await host.PassReleaseWaitAsync();

        var next = await host.HoldAsync("next");
        await FirstMessageWorld.WaitUntilAsync(() =>
            Task.FromResult(!world.StoredReferences.Contains(oldMessage))
        );
        var newMessage = Assert.Single(world.StoredReferences);
        var created = await world.ReadAuthorityAsync();
        Assert.True(created.ObjectGeneration > left.ObjectGeneration);
        Assert.Equal(1, world.Probe.StartedCount("first"));
        Assert.Equal(0, world.Probe.CompletedCount("first"));

        world.Probe.Release("first");
        var failure = await Record.ExceptionAsync(() => first);
        Assert.Equal(1, world.Probe.CompletedCount("first"));
        Assert.NotNull(failure);
        // The old host claims a new lease, and its cleanup finds another incarnation.
        old.Store.ReleaseLeaseWrites();
        await host.AdvanceAsync(host.Options.OwnerLeaseTtl + host.ReleaseWait);
        await old.WaitForDiscardedCleanupAsync();

        // The new first message is still in its handler, so nothing of it has been recorded yet.
        Assert.Equal(created.StoreVersion, (await world.ReadAuthorityAsync()).StoreVersion);
        Assert.Equal(newMessage, Assert.Single(world.StoredReferences));

        world.Probe.Release("next");
        Assert.Equal(created.ObjectGeneration, (await next).ObjectGeneration);
        await world.WaitForStoredMessagesAsync(0);
        Assert.Equal(1, world.Probe.StartedCount("first"));
        Assert.Equal(1, world.Probe.StartedCount("next"));
    }
}

/// <summary>The Stores, the clock and the handler records that outlive a host.</summary>
internal sealed class FirstMessageWorld
{
    internal const string SpotId = "desk";

    internal static readonly ZLinkAuthorityKey Key =
        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(SpotId);

    private readonly ZLinkInMemoryProviderLocationStore _storage;
    private readonly ZLinkProviderLocationRepository _authorities;
    private readonly Func<IZLinkLocationStore, FirstMessageStore> _openStore;

    internal FirstMessageWorld(Func<IZLinkLocationStore, FirstMessageStore>? openStore = null)
    {
        Clock.AdvanceWallClockOnly(DateTimeOffset.UtcNow - Clock.GetUtcNow());
        _storage = new ZLinkInMemoryProviderLocationStore(Clock);
        _authorities = new ZLinkProviderLocationRepository(_storage, Clock);
        _openStore = openStore ?? (static storage => new FirstMessageStore(storage));
    }

    internal ManualTimeProvider Clock { get; } = new();

    internal FirstMessageProbe Probe { get; } = new();

    internal FirstMessageRelocationStore Relocations { get; } = new();

    internal string[] StoredReferences => Relocations.References;

    internal int StoredMessages => StoredReferences.Length;

    internal Task<FirstMessageHost> StartAsync() =>
        FirstMessageHost.StartAsync(this, _openStore(_storage));

    internal async Task<ZLinkAuthoritySnapshot> ReadAuthorityAsync() =>
        Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await _authorities.ReadAuthorityAsync(Key))
            .Snapshot;

    internal Task WaitForMissingAuthorityAsync() =>
        WaitUntilAsync(async () =>
            await _authorities.ReadAuthorityAsync(Key) is ZLinkAuthorityReadResult.Missing
        );

    internal async Task WaitForStoredMessagesAsync(int count)
    {
        await WaitUntilAsync(() => Task.FromResult(StoredMessages == count));
        Assert.Equal(count, StoredMessages);
    }

    internal static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        using var hang = new CancellationTokenSource(TestTimeouts.Hang);
        while (!await condition())
            await Task.Delay(TimeSpan.FromMilliseconds(5), hang.Token);
    }
}

internal sealed class FirstMessageHost(ServiceProvider provider, FirstMessageStore store)
    : IAsyncDisposable
{
    private const string MeshName = "first-message";
    private readonly FirstMessageWorld _world = provider.GetRequiredService<FirstMessageWorld>();
    private bool _killed;

    internal FirstMessageStore Store => store;

    internal ZLinkLocationRuntime Locations => provider.GetRequiredService<ZLinkLocationRuntime>();

    internal ZLinkLocationOptions Options => provider.GetRequiredService<ZLinkLocationOptions>();

    /// <summary>Location runtime §6.1: three times the fencing margin.</summary>
    internal TimeSpan ReleaseWait => Options.OwnerLeaseFencingMargin * 3;

    private IHostedService Hosted =>
        provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);

    internal static async Task<FirstMessageHost> StartAsync(
        FirstMessageWorld world,
        FirstMessageStore store
    )
    {
        var services = new ServiceCollection();
        services.AddSingleton(world);
        services.AddSingleton(world.Probe);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.UseTestTimeProvider(world.Clock);
            options.AddLocationStore(store);
            options.AddRelocationStore(world.Relocations);
            var locations = options.ConfigureLocations();
            // Timers run in real time; leases and waits follow the clock of the test.
            locations.PollingInterval = TimeSpan.FromMilliseconds(20);
            locations.OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(20);
            options
                .AddRouteMesh(MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingIdPrefix("first-message")
                .Objects()
                .Server()
                .AddInstanceSpotFactory<FirstMessageSpot>(
                    FirstMessageSpot.StableType,
                    static factory => factory.DisableRelocation()
                );
        });
        var host = new FirstMessageHost(services.BuildServiceProvider(), store);
        await host.Hosted.StartAsync(CancellationToken.None).WaitAsync(TestTimeouts.Hang);
        return host;
    }

    internal Task<FirstMessageReply> AskAsync(string marker) =>
        AskAsync(marker, TimeSpan.FromMinutes(10)).WaitAsync(TestTimeouts.Hang);

    private async Task<FirstMessageReply> AskAsync(string marker, TimeSpan timeout) =>
        await provider
            .GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(FirstMessageWorld.SpotId, new FirstMessageRequest(marker))
            .InstanceSpot(FirstMessageSpot.StableType)
            .InMesh(MeshName)
            .Timeout(timeout)
            .Async<FirstMessageReply>();

    /// <summary>
    /// A deadline that ended first would leave the activation running behind the refusal.
    /// </summary>
    internal async Task AssertRefusedAsync(string marker) =>
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            await RefusalAsync(marker, TimeSpan.FromMinutes(10))
        );

    internal async Task<ZLinkFrameworkErrorKind> RefusalAsync(string marker, TimeSpan timeout)
    {
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            AskAsync(marker, timeout).WaitAsync(TestTimeouts.Hang)
        );
        Assert.Equal(0, _world.Probe.StartedCount(marker));
        return failure.Kind;
    }

    internal async Task<Task<FirstMessageReply>> HoldAsync(string marker)
    {
        _world.Probe.Hold(marker);
        var request = AskAsync(marker, TimeSpan.FromMinutes(10));
        await FirstMessageWorld.WaitUntilAsync(async () =>
        {
            if (request.IsCompleted)
                await request;
            return _world.Probe.StartedCount(marker) != 0;
        });
        return request;
    }

    /// <summary>Its handler is running, and its Ready record points at the stored message.</summary>
    internal async Task<Task<FirstMessageReply>> HoldFirstMessageAsync()
    {
        var request = await HoldAsync("first");
        var ready = await _world.ReadAuthorityAsync();
        Assert.True(
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(ready.Payload.Span, out var payload)
        );
        Assert.Equal(ZLinkInstanceSpotAuthorityState.Ready, payload.State);
        Assert.Equal(
            Assert.Single(_world.StoredReferences),
            Assert
                .IsType<ZLinkInstanceSpotActivationRecoveryPointer>(payload.ActivationRecovery)
                .Reference
        );
        return request;
    }

    /// <summary>Moves the clock in steps that the lease renewal of this host can follow.</summary>
    internal async Task AdvanceAsync(TimeSpan duration)
    {
        var step = TimeSpan.FromSeconds(5);
        for (var moved = TimeSpan.Zero; moved < duration; moved += step)
        {
            _world.Clock.Advance(step);
            await FirstMessageWorld.WaitUntilAsync(async () =>
                await Locations.Store.ReadOwnerLeaseAsync(Locations.OwnerId)
                    is ZLinkOwnerLeaseReadResult.Found lease
                && lease.LeaseExpiresAt - _world.Clock.GetUtcNow()
                    >= Options.OwnerLeaseTtl - step / 2
            );
        }
    }

    /// <summary>Lets the lease of an earlier host end and waits until its ID may be released.</summary>
    internal async Task PassReleaseWaitAsync()
    {
        await AdvanceAsync(Options.OwnerLeaseTtl);
        await AssertRefusedAsync("before-the-wait");
        await AdvanceAsync(ReleaseWait);
    }

    /// <summary>
    /// This host loses its lease while the first handler runs and claims another one. The handler
    /// has ended when this returns, and the release wait of the lost lease has begun.
    /// </summary>
    internal async Task<ZLinkAuthoritySnapshot> LoseLeaseInTheFirstHandlerAsync()
    {
        var first = await HoldFirstMessageAsync();
        var left = await _world.ReadAuthorityAsync();
        var lost = Locations.OwnerToken;
        _world.Clock.Advance(Options.OwnerLeaseTtl + Options.OwnerLeaseFencingMargin);
        await FirstMessageWorld.WaitUntilAsync(async () =>
            await Locations.GetOwnerTokenForCleanupAsync() is { } current
            && current != lost
            && Locations.IsOwnerAdmissionOpen
        );
        _world.Probe.Release("first");
        await Record.ExceptionAsync(() => first);
        await Locations
            .DrainDiscardedLocalExecutionsAsync(CancellationToken.None)
            .AsTask()
            .WaitAsync(TestTimeouts.Hang);
        await WaitForDiscardedCleanupAsync();
        return left;
    }

    /// <summary>The cleanup of lost executions runs with each lease renewal.</summary>
    internal async Task WaitForDiscardedCleanupAsync()
    {
        var renewals = 0;
        void OnRenewed(ZLinkOwnerLeaseRenewal _) => Interlocked.Increment(ref renewals);
        Locations.OwnerLeaseRenewed += OnRenewed;
        try
        {
            await FirstMessageWorld.WaitUntilAsync(() =>
                Task.FromResult(Volatile.Read(ref renewals) >= 3)
            );
        }
        finally
        {
            Locations.OwnerLeaseRenewed -= OnRenewed;
        }
    }

    /// <summary>This host is killed after it reserved the ID and before it wrote Ready.</summary>
    internal async Task KillAfterReservationAsync()
    {
        var reserved = 0;
        store.AfterAuthorityPut = () =>
        {
            store.Kill();
            Interlocked.Increment(ref reserved);
        };
        var request = AskAsync("first");
        await FirstMessageWorld.WaitUntilAsync(() =>
            Task.FromResult(Volatile.Read(ref reserved) != 0)
        );
        await KillAsync();
        await Record.ExceptionAsync(() => request);
        var left = await _world.ReadAuthorityAsync();
        Assert.True(
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(left.Payload.Span, out var payload)
        );
        Assert.Equal(ZLinkInstanceSpotAuthorityState.Creating, payload.State);
        Assert.Equal(
            Assert.Single(_world.StoredReferences),
            left.ReservedCreation?.RequestContentReference
        );
    }

    /// <summary>The records stay as they are and the handlers break off, as after a kill.</summary>
    internal async Task KillAsync()
    {
        _killed = true;
        store.Kill();
        _world.Probe.BreakOff();
        try
        {
            await provider
                .GetRequiredService<ZLinkFrameworkRuntime>()
                .ForceStopAsync(CancellationToken.None);
        }
        catch (Exception)
        {
            // Cleanup cannot reach the Store of a killed process.
        }
    }

    public async ValueTask DisposeAsync()
    {
        _world.Probe.BreakOff();
        if (!_killed)
            await Hosted.StopAsync(CancellationToken.None).WaitAsync(TestTimeouts.Hang);
        try
        {
            await provider.DisposeAsync().AsTask().WaitAsync(TestTimeouts.Hang);
        }
        catch (Exception) when (_killed) { }
    }
}

/// <summary>One host's connection to the storage that all hosts share.</summary>
internal class FirstMessageStore(IZLinkLocationStore storage) : IZLinkLocationStore
{
    private const string AuthorityPrefix = "authority\0";
    private const string LeasePrefix = "owner-lease\0";
    private bool _killed;
    private TaskCompletionSource? _leaseWrites;

    internal Action? AfterAuthorityDelete { get; set; }

    internal Action? AfterAuthorityPut { get; set; }

    internal bool FailAuthorityReads { get; set; }

    internal void HoldLeaseWrites() =>
        Volatile.Write(ref _leaseWrites, new(TaskCreationOptions.RunContinuationsAsynchronously));

    internal void ReleaseLeaseWrites() =>
        Interlocked.Exchange(ref _leaseWrites, null)?.TrySetResult();

    internal void Kill() => Volatile.Write(ref _killed, true);

    public ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        RequireAlive();
        if (FailAuthorityReads && IsAuthority(key))
            throw new TimeoutException("The Store read was lost.");
        return storage.ReadAsync(key, cancellationToken);
    }

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        RequireAlive();
        if (
            Volatile.Read(ref _leaseWrites) is { } held
            && request.Mutations.Any(static mutation =>
                mutation is ZLinkStoreMutation.Put put
                && put.Key.Value.StartsWith(LeasePrefix, StringComparison.Ordinal)
            )
        )
            await held.Task.WaitAsync(cancellationToken);
        var result = await storage.WriteAsync(request, cancellationToken);
        if (
            result is ZLinkStoreWriteResult.Applied
            && request.Mutations.Any(static mutation =>
                mutation is ZLinkStoreMutation.Delete delete && IsAuthority(delete.Key)
            )
        )
            AfterAuthorityDelete?.Invoke();
        if (
            result is ZLinkStoreWriteResult.Applied
            && request.Mutations.Any(static mutation =>
                mutation is ZLinkStoreMutation.Put put && IsAuthority(put.Key)
            )
        )
            AfterAuthorityPut?.Invoke();
        return result;
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    )
    {
        RequireAlive();
        return storage.ScanAsync(request, cancellationToken);
    }

    private static bool IsAuthority(ZLinkStoreKey key) =>
        key.Value.StartsWith(AuthorityPrefix, StringComparison.Ordinal);

    private void RequireAlive()
    {
        if (Volatile.Read(ref _killed))
            throw new IOException("The process that owned this Store instance was killed.");
    }
}

internal sealed class FirstMessageRelocationStore : IZLinkRelocationStore
{
    private readonly InMemoryRelocationStore _storage = new();

    internal Func<string, Task>? OnDelete { get; set; }

    internal string[] References
    {
        get
        {
            lock (_storage)
                return [.. _storage.Payloads.Keys];
        }
    }

    public ValueTask<ZLinkBlobPutResult> PutAsync(
        ZLinkBlobReference reference,
        ReadOnlyMemory<byte> payload,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        lock (_storage)
            return _storage.PutAsync(reference, payload, retention, cancellationToken);
    }

    public ValueTask<ZLinkBlobReadResult> ReadAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default
    )
    {
        lock (_storage)
            return _storage.ReadAsync(reference, cancellationToken);
    }

    public ValueTask<ZLinkBlobRenewResult> RenewAsync(
        ZLinkBlobReference reference,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        lock (_storage)
            return _storage.RenewAsync(reference, retention, cancellationToken);
    }

    public async ValueTask DeleteAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default
    )
    {
        if (OnDelete is { } onDelete)
            await onDelete(reference.Value);
        ValueTask deleted;
        lock (_storage)
            deleted = _storage.DeleteAsync(reference, cancellationToken);
        await deleted;
    }
}

internal sealed class FirstMessageProbe
{
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _held = new();
    private readonly ConcurrentQueue<string> _started = new();
    private readonly ConcurrentQueue<string> _completed = new();

    internal int StartedCount(string marker) => _started.Count(item => item == marker);

    internal int CompletedCount(string marker) => _completed.Count(item => item == marker);

    internal void Hold(string marker) =>
        _held[marker] = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal void Release(string marker) => _held[marker].TrySetResult();

    internal void BreakOff()
    {
        foreach (var held in _held.Values)
            held.TrySetException(new IOException("The process was killed."));
    }

    // The handler does not look at its cancellation token: it is the one that runs on.
    internal async Task RunAsync(string marker)
    {
        _started.Enqueue(marker);
        if (_held.TryGetValue(marker, out var held))
            await held.Task;
        _completed.Enqueue(marker);
    }
}

public sealed record FirstMessageRequest(string Marker);

public sealed record FirstMessageReply(ulong ObjectGeneration);

internal sealed class FirstMessageSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
{
    internal const string StableType = "desk";

    public IZLinkInstanceSpotContext Context { get; } = context;

    public void Configure() => Context.Handlers.AddPacket<FirstMessageHandler>();
}

internal sealed class FirstMessageHandler(FirstMessageProbe probe)
    : IZLinkSpotRequestHandler<FirstMessageSpot, FirstMessageRequest, FirstMessageReply>
{
    public async ValueTask<FirstMessageReply> HandleAsync(
        FirstMessageSpot spot,
        IZLinkMessageContext context,
        FirstMessageRequest request,
        CancellationToken cancellationToken
    )
    {
        await probe.RunAsync(request.Marker);
        return new FirstMessageReply(spot.Context.ObjectGeneration);
    }
}
