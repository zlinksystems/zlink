using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §7: a cancelled, timed out or lost response does not tell whether Ready was
/// committed. Whichever way the Store settled it, the host that prepared the object follows.
/// </summary>
public sealed class CreationCommitSettlementTests
{
    private const string Actor = "actor";
    private const string Spot = "spot";

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task A_lost_ready_response_still_opens_the_object(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            await apply();
            throw new TimeoutException("The Store response was lost.");
        };

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());

        await host.AssertServesAsync();
        Assert.Equal(0, host.ActiveAdmissions);
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task A_lost_ready_response_and_a_failed_read_still_open_the_object(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            await apply();
            host.Store.FailTerminalReads(1);
            throw new TimeoutException("The Store response was lost.");
        };

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());

        await host.AssertServesAsync();
        Assert.Equal(0, host.ActiveAdmissions);
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task A_ready_commit_that_was_not_applied_leaves_the_id_free(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        host.Store.OnReadyCommit = (_, _) =>
            throw new TimeoutException("The Store did not apply the commit.");

        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync());
        Assert.Equal(0, host.ActiveAdmissions);

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.AssertServesAsync();
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task A_commit_found_after_the_request_was_cancelled_opens_the_object(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var request = new CancellationTokenSource();
        host.Store.OnReadyCommit = async (apply, cancellation) =>
        {
            await apply();
            host.Store.FailTerminalReads(int.MaxValue);
            request.Cancel();
            cancellation.ThrowIfCancellationRequested();
            throw new TimeoutException("The Store response was lost.");
        };

        // The caller leaves while the Store still cannot say what happened.
        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync(request.Token));
        // The request read the result at most twice, so later reads are the host's own.
        await host.Store.WaitForFailedTerminalReadsAsync(4);
        var heldWhileUnknown = host.ActiveAdmissions;
        host.Store.FailTerminalReads(0);

        await host.WaitUntilServesAsync();
        Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
        // MeshNode §5.1: the activation is over only when its outcome is known.
        Assert.Equal(1, heldWhileUnknown);
        Assert.Equal(0, host.ActiveAdmissions);
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task A_request_cancelled_after_the_commit_does_not_cancel_the_publication(
        string kind
    )
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var request = new CancellationTokenSource();
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            request.Cancel();
            return applied;
        };

        _ = await Record.ExceptionAsync(() => host.GetOrCreateAsync(request.Token));

        await host.WaitUntilServesAsync();
        Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
        Assert.Equal(0, host.ActiveAdmissions);
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task Stopping_the_host_ends_the_search_for_an_unknown_outcome(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var request = new CancellationTokenSource();
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            await apply();
            host.Store.FailTerminalReads(int.MaxValue);
            request.Cancel();
            throw new TimeoutException("The Store response was lost.");
        };
        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync(request.Token));
        await host.Store.WaitForFailedTerminalReadsAsync(4);

        await host.StopAsync().WaitAsync(TimeSpan.FromSeconds(20));

        Assert.Equal(0, host.ActiveAdmissions);
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task An_object_created_while_admission_closes_serves_after_the_renewal(string kind)
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(kind, time);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            host.CloseAdmission();
            return applied;
        };

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.RenewAsync(host.RenewInterval);

        await host.AssertServesAsync();
        Assert.Equal(0, host.ActiveAdmissions);
    }

    /// <summary>
    /// Location runtime §5.1: an object of an ended lease is discarded, also when the lease ends
    /// between its Ready commit and its publication.
    /// </summary>
    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task An_object_whose_lease_ends_after_the_commit_is_discarded(string kind)
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(kind, time);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            await host.LoseLeaseAndReclaimAsync();
            return applied;
        };

        _ = await Record.ExceptionAsync(() => host.GetOrCreateAsync());

        await host.DrainDiscardedAsync();
        Assert.False(host.HasLocalObject);
        Assert.Equal(0, host.ActiveAdmissions);
        await host.BeginReleaseWaitAsync();
        host.PassReleaseWait();
        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.AssertServesAsync();
    }
}

internal enum CreatedAs
{
    Created,
    Existing,
}

/// <summary>One host with one Actor type and one User Spot type on a scripted Store.</summary>
internal sealed class SettlementHost : IAsyncDisposable
{
    private const string Id = "settled-object";
    private readonly SpotCloseHost _host;
    private readonly bool _actor;
    private readonly ControllableTimeProvider? _time;
    private readonly ZLinkLocationRuntime _locations;
    private readonly ZLinkLocationOptions _options;
    private readonly ZLinkActivationConcurrencyAdmission _admission;

    private SettlementHost(
        SpotCloseHost host,
        ReadyCommitStore store,
        bool actor,
        ControllableTimeProvider? time
    )
    {
        _host = host;
        _actor = actor;
        _time = time;
        Store = store;
        _admission = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).ActivationAdmission;
        _locations = host.Runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
        _options = host.Runtime.Services.GetRequiredService<ZLinkLocationOptions>();
    }

    internal ReadyCommitStore Store { get; }

    internal TimeSpan RenewInterval => _options.OwnerLeaseRenewInterval;

    internal int ActiveAdmissions => _admission.Active;

    internal bool HasLocalObject =>
        _actor
            ? _host.Runtime.TryGetActorState(Id, out var state) && state.Actor is not null
            : _host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Spots.Any(static spot => spot.SpotId == Id);

    internal static async Task<SettlementHost> StartAsync(
        string kind,
        ControllableTimeProvider? time = null
    )
    {
        var store = new ReadyCommitStore(
            time is null
                ? new ZLinkInMemoryProviderLocationStore()
                : new ZLinkInMemoryProviderLocationStore(time)
        );
        var host = await SpotCloseHost.StartAsync(
            new SpotCloseFaultStore(store),
            timeProvider: time
        );
        return new SettlementHost(host, store, kind == "actor", time);
    }

    internal async Task<CreatedAs> GetOrCreateAsync(CancellationToken cancellationToken = default)
    {
        if (_actor)
            return await _host
                .Runtime.Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(Id, SpotCloseHost.ActorType)
                .InMesh(SpotCloseHost.MeshName)
                .Request(ZLinkMessage.Empty)
                .Timeout(TimeSpan.FromSeconds(10))
                .Async(cancellationToken) switch
            {
                ZLinkActorCreateResult.Created => CreatedAs.Created,
                ZLinkActorCreateResult.Existing => CreatedAs.Existing,
                var other => throw new InvalidOperationException(other.ToString()),
            };
        var created = await _host
            .Manager.GetOrCreate(Id, SpotCloseHost.SpotType)
            .InMesh(SpotCloseHost.MeshName)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async(cancellationToken);
        return created.State switch
        {
            ZLinkSpotCreateState.Created => CreatedAs.Created,
            ZLinkSpotCreateState.Existing => CreatedAs.Existing,
            var other => throw new InvalidOperationException(other.ToString()),
        };
    }

    internal async Task AssertServesAsync()
    {
        if (await RequestAsync() is { } failure)
            Assert.Fail($"The created object does not serve requests: {failure}");
    }

    internal async Task WaitUntilServesAsync()
    {
        using var deadline = new CancellationTokenSource(TestTimeouts.Hang);
        while (await RequestAsync() is { } failure)
        {
            if (deadline.IsCancellationRequested)
                Assert.Fail($"The created object never served a request: {failure}");
            await Task.Delay(20);
        }
    }

    private async Task<Exception?> RequestAsync()
    {
        if (!_actor)
            return await _host.RequestAsync(Id) as Exception;
        return await Record.ExceptionAsync(() => _host.GetEntrySpotIdAsync(Id));
    }

    internal void CloseAdmission()
    {
        _time!.AdvanceMonotonicWithoutTimers(_options.OwnerLeaseTtl);
        Assert.False(_locations.IsOwnerAdmissionOpen);
    }

    internal async Task RenewAsync(TimeSpan advance)
    {
        var renewed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnRenewed(ZLinkOwnerLeaseRenewal _) => renewed.TrySetResult();
        _locations.OwnerLeaseRenewed += OnRenewed;
        try
        {
            _time!.Advance(advance);
            await renewed.Task.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            _locations.OwnerLeaseRenewed -= OnRenewed;
        }
    }

    internal async Task LoseLeaseAndReclaimAsync()
    {
        var lost = _locations.OwnerToken;
        await RenewAsync(
            _options.OwnerLeaseTtl
                + _options.OwnerLeaseFencingMargin
                + _options.OwnerLeaseRenewInterval
        );
        Assert.NotEqual(lost, _locations.OwnerToken);
    }

    internal Task DrainDiscardedAsync() =>
        _locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None).AsTask();

    internal async Task BeginReleaseWaitAsync() =>
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            (await Assert.ThrowsAsync<ZLinkFrameworkException>(() => GetOrCreateAsync())).Kind
        );

    internal void PassReleaseWait()
    {
        var margin = _options.OwnerLeaseFencingMargin;
        _time!.AdvanceMonotonicWithoutTimers(margin + margin + margin);
    }

    internal Task StopAsync() => _host.StopAsync();

    public ValueTask DisposeAsync()
    {
        Store.FailTerminalReads(0);
        return _host.DisposeAsync();
    }
}

/// <summary>Scripts the next Ready commit and the reads that ask for its result.</summary>
internal sealed class ReadyCommitStore(IZLinkLocationStore inner) : IZLinkLocationStore
{
    internal delegate Task<ZLinkStoreWriteResult> ReadyCommit(
        Func<Task<ZLinkStoreWriteResult>> apply,
        CancellationToken cancellationToken
    );

    private ReadyCommit? _onReadyCommit;
    private int _terminalReadsToFail;
    private readonly SemaphoreSlim _failedTerminalReads = new(0);

    internal ReadyCommit? OnReadyCommit
    {
        set => Volatile.Write(ref _onReadyCommit, value);
    }

    internal void FailTerminalReads(int count) => Volatile.Write(ref _terminalReadsToFail, count);

    internal async Task WaitForFailedTerminalReadsAsync(int count)
    {
        while (count-- > 0)
            Assert.True(
                await _failedTerminalReads.WaitAsync(TestTimeouts.Hang),
                "Nobody asks the Store for the result any more."
            );
    }

    public async ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        if (
            key.Value.StartsWith("creation-terminal\0", StringComparison.Ordinal)
            && Volatile.Read(ref _terminalReadsToFail) > 0
        )
        {
            Interlocked.Decrement(ref _terminalReadsToFail);
            _failedTerminalReads.Release();
            throw new TimeoutException("The Store read was lost.");
        }
        return await inner.ReadAsync(key, cancellationToken);
    }

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        // Ready is the only write that ends the creation request and keeps the authority.
        if (
            request.Mutations.Any(static mutation =>
                mutation is ZLinkStoreMutation.Delete delete
                && delete.Key.Value.StartsWith("creation-request\0", StringComparison.Ordinal)
            )
            && request.Mutations.Any(static mutation =>
                mutation is ZLinkStoreMutation.Put put
                && put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
            )
            && Interlocked.Exchange(ref _onReadyCommit, null) is { } commit
        )
            return await commit(
                () => inner.WriteAsync(request, CancellationToken.None).AsTask(),
                cancellationToken
            );
        return await inner.WriteAsync(request, cancellationToken);
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    ) => inner.ScanAsync(request, cancellationToken);
}
