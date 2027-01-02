using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

// Location runtime §3.5: only the current renewal applies its isolation scan,
// and an object registered after that renewal started is kept.
public sealed partial class LocationRuntimeTests
{
    [Fact]
    public async Task OnlyCurrentRenewalAppliesItsIsolationScan()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var locations = host.Locations;
        var options = new ZLinkLocationOptions();
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("renewal-order-actor");
        await IsolateUnreadableActorAsync(backing, key);

        var closeEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var closeFinished = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var originalClose = repository.CloseIsolatedExecutionsAsync!;
        repository.CloseIsolatedExecutionsAsync = async (scan, ct) =>
        {
            // Only the first renewal's scan contains the cleared key.
            var intercept = scan.Keys.Contains(key);
            if (intercept)
                closeEntered.TrySetResult();
            Exception? failure = null;
            try
            {
                return await originalClose(scan, ct);
            }
            catch (Exception error)
            {
                failure = error;
                throw;
            }
            finally
            {
                if (intercept)
                    closeFinished.TrySetResult(failure);
            }
        };

        gate.HoldNextIsolationScan();
        var first = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        // Expire the first renewal while its scan result is still in flight.
        time.Advance(options.OwnerLeaseRenewTimeout);
        Assert.False(await first.WaitAsync(timeout));

        // Complete cleanup and renew successfully before the first renewal resumes.
        await ClearIsolationActorAsync(backing, key);
        Assert.True(await locations.RenewOwnerLeaseOnceAsync().AsTask().WaitAsync(timeout));

        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("renewal-order-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState("renewal-order-actor", out var actor));
        Assert.False(actor.ContextInvalidated);

        gate.ResetLeaseWriteAttempts();
        gate.ReleaseScan();
        await closeEntered.Task.WaitAsync(timeout);
        var firstCloseError = await closeFinished.Task.WaitAsync(timeout);

        Assert.IsType<OperationCanceledException>(firstCloseError);
        Assert.False(actor.ContextInvalidated);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, actor.ExecutionStatus);
        locations.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Actor, actor.ActorId);
        Assert.Equal(0, gate.LeaseWriteAttempts);
    }

    [Fact]
    public async Task ExpiredRenewalDoesNotApplyItsIsolationScanWithoutSuccessor()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var locations = host.Locations;
        var options = new ZLinkLocationOptions();

        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("expired-only-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState("expired-only-actor", out var actor));
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("expired-only-actor");
        await IsolateUnreadableActorAsync(backing, key);

        var closeFinished = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var originalClose = repository.CloseIsolatedExecutionsAsync!;
        repository.CloseIsolatedExecutionsAsync = async (scan, ct) =>
        {
            Exception? failure = null;
            try
            {
                return await originalClose(scan, ct);
            }
            catch (Exception error)
            {
                failure = error;
                throw;
            }
            finally
            {
                closeFinished.TrySetResult(failure);
            }
        };

        gate.HoldNextIsolationScan();
        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        time.Advance(options.OwnerLeaseRenewTimeout);
        Assert.False(await renewal.WaitAsync(timeout));

        gate.ResetLeaseWriteAttempts();
        gate.ReleaseScan();
        var closeError = await closeFinished.Task.WaitAsync(timeout);

        Assert.IsType<OperationCanceledException>(closeError);
        Assert.False(actor.ContextInvalidated);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, actor.ExecutionStatus);
        locations.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Actor, actor.ActorId);
        Assert.Equal(0, gate.LeaseWriteAttempts);
    }

    [Fact]
    public async Task SupersededRenewalDoesNotApplyItsIsolationScan()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var locations = host.Locations;
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("superseded-actor");
        await IsolateUnreadableActorAsync(backing, key);

        var closeFinished = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var originalClose = repository.CloseIsolatedExecutionsAsync!;
        repository.CloseIsolatedExecutionsAsync = async (scan, ct) =>
        {
            var intercept = scan.Keys.Contains(key);
            Exception? failure = null;
            try
            {
                return await originalClose(scan, ct);
            }
            catch (Exception error)
            {
                failure = error;
                throw;
            }
            finally
            {
                if (intercept)
                    closeFinished.TrySetResult(failure);
            }
        };

        gate.HoldNextIsolationScan();
        var first = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        // Clear and complete a newer renewal while the first renewal has not timed out.
        await ClearIsolationActorAsync(backing, key);
        Assert.True(await locations.RenewOwnerLeaseOnceAsync().AsTask().WaitAsync(timeout));
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("superseded-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState("superseded-actor", out var actor));

        gate.ResetLeaseWriteAttempts();
        gate.ReleaseScan();
        var firstCloseError = await closeFinished.Task.WaitAsync(timeout);
        Assert.IsType<OperationCanceledException>(firstCloseError);
        Assert.False(await first.WaitAsync(timeout));
        Assert.False(actor.ContextInvalidated);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, actor.ExecutionStatus);
        locations.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Actor, actor.ActorId);
        Assert.Equal(0, gate.LeaseWriteAttempts);
    }

    [Fact]
    public async Task ExpiredEmptyIsolationScanDoesNotWriteLease()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var owner = host.Locations.OwnerToken;
        var options = new ZLinkLocationOptions();

        var closeError = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var originalClose = repository.CloseIsolatedExecutionsAsync!;
        repository.CloseIsolatedExecutionsAsync = async (scan, ct) =>
        {
            Exception? failure = null;
            try
            {
                return await originalClose(scan, ct);
            }
            catch (Exception error)
            {
                failure = error;
                throw;
            }
            finally
            {
                closeError.TrySetResult(failure);
            }
        };

        using var cts = new CancellationTokenSource();
        gate.HoldNextIsolationScan();
        var renewal = repository
            .RenewOwnerLeaseAsync(owner, options.OwnerLeaseTtl, cts.Token)
            .AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        cts.Cancel();
        gate.ResetLeaseWriteAttempts();
        gate.ReleaseScan();

        await Assert.ThrowsAsync<OperationCanceledException>(() => renewal.WaitAsync(timeout));
        Assert.IsType<OperationCanceledException>(await closeError.Task.WaitAsync(timeout));
        Assert.Equal(0, gate.LeaseWriteAttempts);
    }

    [Fact]
    public async Task CurrentRenewalKeepsActorRegisteredAfterRenewalStarted()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var locations = host.Locations;

        // Pre-existing actor under a separate isolated key must still be closed and acknowledged.
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("older-isolated-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState("older-isolated-actor", out var olderActor));
        var olderKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("older-isolated-actor");
        var newerKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("newer-cleared-actor");
        await IsolateUnreadableActorAsync(backing, olderKey);
        await IsolateUnreadableActorAsync(backing, newerKey);

        gate.HoldNextIsolationScan();
        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        // Cleanup finishes for newerKey and a new Actor is registered while this renewal is in flight.
        await ClearIsolationActorAsync(backing, newerKey);
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("newer-cleared-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState("newer-cleared-actor", out var newerActor));
        Assert.False(newerActor.ContextInvalidated);

        gate.ReleaseScan();
        Assert.True(await renewal.WaitAsync(timeout));

        Assert.False(newerActor.ContextInvalidated);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, newerActor.ExecutionStatus);
        locations.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Actor, newerActor.ActorId);

        Assert.True(olderActor.ContextInvalidated);
        var acks = await ScanIsolationAcksAsync(backing);
        Assert.DoesNotContain(
            acks,
            key =>
                key.StartsWith(
                    "authority-isolation-ack\0actor\0newer-cleared-actor\0",
                    StringComparison.Ordinal
                )
        );
    }

    [Fact]
    public async Task CurrentRenewalKeepsSpotRegisteredAfterRenewalStarted()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var locations = host.Locations;

        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("newer-cleared-spot");
        await IsolateUnreadableSpotAsync(backing, spotKey);

        gate.HoldNextIsolationScan();
        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        await ClearIsolationSpotAsync(backing, spotKey);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("newer-cleared-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.False(spot.IsDisposed);

        gate.ReleaseScan();
        Assert.True(await renewal.WaitAsync(timeout));

        Assert.False(spot.IsDisposed);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, spot.ExecutionStatus);
        locations.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Spot, spot.SpotId);
        var acks = await ScanIsolationAcksAsync(backing);
        Assert.DoesNotContain(
            acks,
            key =>
                key.StartsWith(
                    "authority-isolation-ack\0spot\0newer-cleared-spot\0",
                    StringComparison.Ordinal
                )
        );
    }

    [Fact]
    public async Task CurrentRenewalKeepsInstanceSpotRegisteredAfterRenewalStarted()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        var services = new ServiceCollection();
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            builder
                .AddRouteMesh("isolation-instance")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server()
                .AddInstanceSpotFactory<IsolationOrderInstanceSpot>(
                    "isolation-instance",
                    factory => factory.DisableRelocation()
                );
        });
        services.AddSingleton<IZLinkLocationRepository>(repository);
        services.AddSingleton(_ => new ZLinkLocationRuntime(options, repository, time));
        var provider = services.BuildServiceProvider();
        await using var providerDispose = time.DisposeWithRealTimeAdvance(provider);
        provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            repository;
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(
                "newer-cleared-instance-spot"
            );
            await IsolateUnreadableSpotAsync(backing, spotKey);

            gate.HoldNextIsolationScan();
            var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
            await gate.ScanHeld.Task.WaitAsync(timeout);

            await ClearIsolationSpotAsync(backing, spotKey);
            var reply = await provider
                .GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot("newer-cleared-instance-spot", "next")
                .InstanceSpot("isolation-instance")
                .InMesh("isolation-instance")
                .Async<string>()
                .AsTask()
                .WaitAsync(timeout);
            Assert.Equal("1", reply);
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("isolation-instance").Spots);
            Assert.False(spot.IsDisposed);

            gate.ReleaseScan();
            Assert.True(await renewal.WaitAsync(timeout));

            Assert.False(spot.IsDisposed);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, spot.ExecutionStatus);
            locations.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Spot, spot.SpotId);
            var acks = await ScanIsolationAcksAsync(backing);
            Assert.DoesNotContain(
                acks,
                key =>
                    key.StartsWith(
                        "authority-isolation-ack\0spot\0newer-cleared-instance-spot\0",
                        StringComparison.Ordinal
                    )
            );
        }
        finally
        {
            gate.ReleaseScan();
            try
            {
                await time.RunWithRealTimeAdvanceAsync(() =>
                    runtime.ForceStopAsync(CancellationToken.None).AsTask()
                );
            }
            finally
            {
                await time.RunWithRealTimeAdvanceAsync(() => locations.StopAsync().AsTask());
            }
        }
    }

    private sealed class IsolationOrderInstanceSpot(IZLinkInstanceSpotContext context)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<IsolationOrderInstanceHandler>();
    }

    private sealed class IsolationOrderInstanceHandler
        : IZLinkSpotRequestHandler<IsolationOrderInstanceSpot, string, string>
    {
        public ValueTask<string> HandleAsync(
            IsolationOrderInstanceSpot spot,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult("1");
    }

    [Fact]
    public async Task CurrentRenewalKeepsActorWhoseRegistrationRacesWithClose()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var locations = host.Locations;

        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("racing-actor");
        await IsolateUnreadableActorAsync(backing, key);

        gate.HoldNextIsolationScan();
        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        await ClearIsolationActorAsync(backing, key);
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("racing-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState("racing-actor", out var actor));

        // Simulate the actor becoming visible in CaptureExecutions only after close ran.
        var originalCapture = locations.CaptureExecutions!;
        locations.CaptureExecutions = () => new HashSet<object>();
        try
        {
            gate.ReleaseScan();
            Assert.True(await renewal.WaitAsync(timeout));
        }
        finally
        {
            locations.CaptureExecutions = originalCapture;
        }

        Assert.False(actor.ContextInvalidated);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, actor.ExecutionStatus);
    }

    [Fact]
    public async Task NextRenewalClosesActorIfAuthorityRemainsIsolated()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var gate = new IsolationScanGateStore(backing);
        var repository = new ZLinkProviderLocationRepository(gate, time);
        await using var host = await DiscardedAuthorityHost.Start(store: repository, time);
        var locations = host.Locations;

        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("still-isolated-actor");
        await IsolateUnreadableActorAsync(backing, key);

        gate.HoldNextIsolationScan();
        var first = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await gate.ScanHeld.Task.WaitAsync(timeout);

        // Temporarily clear so the host creates the Actor while the first renewal is in flight.
        await ClearIsolationActorAsync(backing, key);
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("still-isolated-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState("still-isolated-actor", out var actor));

        // Re-isolate before releasing so the next renewal sees the authority isolated.
        await IsolateUnreadableActorAsync(backing, key);
        gate.ReleaseScan();
        Assert.True(await first.WaitAsync(timeout));

        Assert.False(actor.ContextInvalidated);

        // The Actor existed before the second renewal started, so the second renewal closes it.
        Assert.True(await locations.RenewOwnerLeaseOnceAsync().AsTask().WaitAsync(timeout));
        Assert.True(actor.ContextInvalidated);
    }

    private static Task IsolateUnreadableActorAsync(
        IZLinkLocationStore store,
        ZLinkAuthorityKey key
    ) => IsolateUnreadableKeyAsync(store, key);

    private static Task IsolateUnreadableSpotAsync(
        IZLinkLocationStore store,
        ZLinkAuthorityKey key
    ) => IsolateUnreadableKeyAsync(store, key);

    private static async Task IsolateUnreadableKeyAsync(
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

    private static Task ClearIsolationActorAsync(
        IZLinkLocationStore store,
        ZLinkAuthorityKey key
    ) => ClearIsolationKeyAsync(store, key);

    private static Task ClearIsolationSpotAsync(IZLinkLocationStore store, ZLinkAuthorityKey key) =>
        ClearIsolationKeyAsync(store, key);

    private static async Task ClearIsolationKeyAsync(
        IZLinkLocationStore store,
        ZLinkAuthorityKey key
    )
    {
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        var marker = new ZLinkStoreKey("authority-isolation\0" + raw.Value["authority\0".Length..]);
        await store.WriteAsync(
            new([], [new ZLinkStoreMutation.Delete(raw), new ZLinkStoreMutation.Delete(marker)])
        );
    }

    private static async Task<List<string>> ScanIsolationAcksAsync(IZLinkLocationStore store)
    {
        var keys = new List<string>();
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            var page = Assert.IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new("authority-isolation-ack\0", cursor, 100))
            );
            keys.AddRange(page.Value.Items.Select(item => item.Key.Value));
            cursor = page.Value.NextCursor;
        } while (cursor is not null);
        return keys;
    }

    private sealed class IsolationScanGateStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _holdNextScan;
        private int _leaseWriteAttempts;
        private TaskCompletionSource _scanHeld = NewSignal();
        private TaskCompletionSource _releaseScan = NewSignal();

        internal TaskCompletionSource ScanHeld => _scanHeld;
        internal int LeaseWriteAttempts => Volatile.Read(ref _leaseWriteAttempts);

        internal void HoldNextIsolationScan()
        {
            _scanHeld = NewSignal();
            _releaseScan = NewSignal();
            Interlocked.Exchange(ref _holdNextScan, 1);
        }

        internal void ReleaseScan() => _releaseScan.TrySetResult();

        internal void ResetLeaseWriteAttempts() => Interlocked.Exchange(ref _leaseWriteAttempts, 0);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal))
            )
                Interlocked.Increment(ref _leaseWriteAttempts);
            return inner.WriteAsync(request, cancellationToken);
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.ScanAsync(request, cancellationToken);
            if (
                request.Prefix == "authority-isolation\0"
                && Interlocked.CompareExchange(ref _holdNextScan, 0, 1) == 1
            )
            {
                _scanHeld.TrySetResult();
                await _releaseScan.Task;
            }
            return result;
        }

        private static TaskCompletionSource NewSignal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
