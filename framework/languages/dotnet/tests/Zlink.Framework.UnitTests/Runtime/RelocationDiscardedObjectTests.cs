using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class RelocationDiscardedObjectTests(ITestOutputHelper output)
{
    private const string ActorType = "zl252-worker";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    [Theory]
    [InlineData(true, false, ZLinkFrameworkRuntimeState.Error)]
    [InlineData(false, true, ZLinkFrameworkRuntimeState.Serving)]
    [InlineData(false, false, ZLinkFrameworkRuntimeState.Error)]
    public async Task MissingAuthorityDuringActorAbort(
        bool loseLease,
        bool discard,
        ZLinkFrameworkRuntimeState expected
    )
    {
        var actorId = $"zl454-{Guid.NewGuid():N}";
        await using var cluster = await Cluster.StartAsync(actorId);
        var source = cluster.Source;
        Assert.True(source.Runtime.TryGetActorState(actorId, out var actor));
        var owner = await source.Location.GetOwnerTokenAsync();
        var key = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.SourceControl.BeforeAuthorityWrite = async request =>
        {
            if (!request.Mutations.OfType<ZLinkStoreMutation.Put>().Any(put => put.Key == key))
                return;
            cluster.SourceControl.BeforeAuthorityWrite = null;
            await cluster.RawStore.WriteAsync(
                new ZLinkStoreWriteRequest([], [new ZLinkStoreMutation.Delete(key)])
            );
            cluster.SourceControl.HoldRead(key, entered, release);
            throw new InvalidOperationException("Preparing failed before publication.");
        };

        var releaseCleanup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pendingDiscard = Task.CompletedTask;
        var originalCleanup = source.Location.DiscardExecutionsAsync;
        var relocation = source.Framework.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = Limit,
            }
        ).AsTask();
        try
        {
            await entered.Task.WaitAsync(Limit);
            if (loseLease)
            {
                var repository = new ZLinkProviderLocationRepository(cluster.RawStore);
                await repository.ReleaseOwnerLeaseAsync(owner);
                _ = await source.Location.RenewOwnerLeaseOnceAsync();
                Assert.False(source.Location.IsOwnerLeaseValid(owner));
            }
            else if (discard)
            {
                // Publish the execution fence but hold the local cleanup callback.
                var cleanupEntered = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                source.Location.DiscardExecutionsAsync = async executions =>
                {
                    cleanupEntered.TrySetResult();
                    await releaseCleanup.Task;
                    await originalCleanup!(executions);
                };
                pendingDiscard = source.Location.DiscardExecutionsAndWaitAsync(
                    new HashSet<object> { actor }
                ).AsTask();
                await cleanupEntered.Task.WaitAsync(Limit);
                Assert.True(actor.IsDiscardedByExecutionRightLoss);
                Assert.True(source.Location.IsOwnerLeaseValid(owner));
            }
            release.TrySetResult();
            var result = await relocation.WaitAsync(Limit);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
            Assert.Equal(expected, source.Framework.Status.State);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        }
        finally
        {
            release.TrySetResult();
            source.Location.DiscardExecutionsAsync = originalCleanup;
            releaseCleanup.TrySetResult();
            await pendingDiscard.WaitAsync(Limit);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Case3_Control_AppDestroyClosingCasBeforeSeal_ReturnsRelocatedNone(
        bool holdSnapshot
    )
    {
        var actorId = $"zl252-close-{Guid.NewGuid():N}";
        await using var cluster = await Cluster.StartAsync(actorId);
        var actorRef = await cluster.Source.Actors.FindAsync(actorId);
        Assert.NotNull(actorRef);

        var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.SourceControl.HoldRead(
            ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            ),
            readEntered,
            readRelease,
            holdSnapshot: holdSnapshot
        );

        var relocation = cluster.Source.Framework.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = Limit,
            }
        );
        await readEntered.Task.WaitAsync(Limit);

        var destroyed = await cluster.Source.Actors.DestroyAsync(actorRef.Value);
        Assert.True(destroyed);

        readRelease.TrySetResult();
        var result = await relocation.AsTask().WaitAsync(Limit);
        var hostState = cluster.Source.Framework.Status.State;
        output.WriteLine(
            $"[ZL-252 .NET Case 3 observed] outcome={result.Outcome} reason={result.Reason} hostState={hostState}"
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, hostState);
    }

    [Fact]
    public async Task Case1_OwnerLeaseLossDiscardDuringRelocation_MustReturnBlockedRelocationFailedAndError()
    {
        var actorId = $"zl252-lease-{Guid.NewGuid():N}";
        await using var cluster = await Cluster.StartAsync(actorId);

        var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.SourceControl.HoldRead(
            ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            ),
            readEntered,
            readRelease
        );

        var relocation = cluster.Source.Framework.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = Limit,
            }
        );
        await readEntered.Task.WaitAsync(Limit);

        var location = cluster.Source.Location;
        var owner = await location.GetOwnerTokenAsync();
        var repo = new ZLinkProviderLocationRepository(cluster.RawStore);
        await repo.ReleaseOwnerLeaseAsync(owner);
        _ = await location.RenewOwnerLeaseOnceAsync();

        await UntilAsync(
            () => !cluster.Source.Runtime.TryGetActorState(actorId, out _),
            "actor was not discarded after owner lease loss"
        );

        readRelease.TrySetResult();
        var result = await relocation.AsTask().WaitAsync(Limit);
        var hostState = cluster.Source.Framework.Status.State;
        output.WriteLine(
            $"[ZL-252 .NET Case 1 observed] outcome={result.Outcome} reason={result.Reason} hostState={hostState}"
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Error, hostState);
    }

    [Fact]
    public async Task Case2_SoloIsolationRule3DiscardWithValidLeaseDuringRelocation_MustReturnBlockedRelocationFailed()
    {
        var actorId = $"zl252-solo-{Guid.NewGuid():N}";
        await using var cluster = await Cluster.StartAsync(actorId);

        var location = cluster.Source.Location;
        var ownerBefore = await location.GetOwnerTokenAsync();
        _ = await location.RenewOwnerLeaseOnceAsync();

        var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.SourceControl.HoldRead(
            ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            ),
            readEntered,
            readRelease
        );

        var relocation = cluster.Source.Framework.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = TimeSpan.FromMinutes(5),
            }
        );
        await readEntered.Task.WaitAsync(Limit);

        // Store temporarily unreachable (storeClock frozen -> lease valid) + target closed (no companion peer).
        cluster.SourceControl.Unavailable = true;
        await cluster.CloseTargetAsync();
        await cluster.Source.WaitForReadyPeerCountAsync(
            static count => count == 0,
            "source did not observe target peer disconnect"
        );

        for (var elapsed = 0; elapsed < 100_000; elapsed += 5_000)
        {
            cluster.SourceClock.Advance(TimeSpan.FromSeconds(5));
            _ = location.IsOwnerAdmissionOpen;
            try
            {
                _ = await location.RenewOwnerLeaseOnceAsync();
            }
            catch
            {
                // Expected while store is unavailable.
            }
        }

        await UntilAsync(
            () => !cluster.Source.Runtime.TryGetActorState(actorId, out _),
            "actor was not discarded by Rule 3 solo isolation"
        );

        // Store recovers while lease is still valid (storeClock never advanced past ExpiresAt).
        cluster.SourceControl.Unavailable = false;
        var renewed = await location.RenewOwnerLeaseOnceAsync();
        var ownerAfter = await location.GetOwnerTokenAsync();
        output.WriteLine(
            $"[ZL-252 .NET Case 2 renew] renewed={renewed} open={location.IsOwnerAdmissionOpen} before={ownerBefore.OwnerId}/{ownerBefore.LeaseGeneration} after={ownerAfter.OwnerId}/{ownerAfter.LeaseGeneration}"
        );
        readRelease.TrySetResult();
        Assert.True(location.IsOwnerAdmissionOpen, "owner admission must reopen with valid lease");
        Assert.Equal(ownerBefore.OwnerId, ownerAfter.OwnerId);
        Assert.Equal(ownerBefore.LeaseGeneration, ownerAfter.LeaseGeneration);
        var result = await relocation.AsTask().WaitAsync(Limit);
        var hostState = cluster.Source.Framework.Status.State;
        output.WriteLine(
            $"[ZL-252 .NET Case 2 observed] outcome={result.Outcome} reason={result.Reason} hostState={hostState}"
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, hostState);
        Assert.False(cluster.Source.Runtime.TryGetActorState(actorId, out _));
        var freshActorId = $"zl252-fresh-{Guid.NewGuid():N}"[..22];
        await cluster.Source.Actors.GetOrCreate(freshActorId, ActorType).InMesh(cluster.Mesh).Async();
        Assert.True(cluster.Source.Runtime.TryGetActorState(freshActorId, out _));
    }

    [Fact]
    public async Task Case3b_Rule3DiscardWithValidLeaseAfterAnotherActorCommittedMustEnterError()
    {
        var actor1 = $"zl252-c1-{Guid.NewGuid():N}"[..20];
        var actor2 = $"zl252-c2-{Guid.NewGuid():N}"[..20];
        await using var cluster = await Cluster.StartAsync(actor1, actor2);

        var location = cluster.Source.Location;
        var ownerBefore = await location.GetOwnerTokenAsync();
        _ = await location.RenewOwnerLeaseOnceAsync();

        var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.SourceControl.HoldRead(
            ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor2)
            ),
            readEntered,
            readRelease,
            () => cluster.Source.Framework.Status.State == ZLinkFrameworkRuntimeState.Relocating
        );

        var relocation = cluster.Source.Framework.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = TimeSpan.FromMinutes(5),
            }
        );
        await readEntered.Task.WaitAsync(Limit);
        await UntilAsync(
            () => cluster.Target.Runtime.TryGetActorState(actor1, out var targetState)
                && targetState.Actor is not null
                && (!cluster.Source.Runtime.TryGetActorState(actor1, out var sourceState)
                    || sourceState.Actor is null),
            "actor1 did not commit on target and retire on source"
        );

        cluster.SourceControl.Unavailable = true;
        await cluster.CloseTargetAsync();
        await cluster.Source.WaitForReadyPeerCountAsync(
            static count => count == 0,
            "source did not observe target peer disconnect"
        );
        for (var elapsed = 0; elapsed < 100_000; elapsed += 5_000)
        {
            cluster.SourceClock.Advance(TimeSpan.FromSeconds(5));
            _ = location.IsOwnerAdmissionOpen;
            try
            {
                _ = await location.RenewOwnerLeaseOnceAsync();
            }
            catch
            {
            }
        }
        await UntilAsync(
            () => !cluster.Source.Runtime.TryGetActorState(actor2, out _),
            "actor2 was not discarded by Rule 3"
        );

        cluster.SourceControl.Unavailable = false;
        _ = await location.RenewOwnerLeaseOnceAsync();
        var ownerAfter = await location.GetOwnerTokenAsync();
        Assert.Equal(ownerBefore.LeaseGeneration, ownerAfter.LeaseGeneration);
        readRelease.TrySetResult();

        var result = await relocation.AsTask().WaitAsync(Limit);
        var hostState = cluster.Source.Framework.Status.State;
        output.WriteLine(
            $"[ZL-252 .NET Case 3b observed] outcome={result.Outcome} reason={result.Reason} hostState={hostState}"
        );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Error, hostState);
    }

    [Fact]
    public async Task Case4_AlreadyDiscardedActorWhoseAuthorityBecomesMissingWithValidLeaseMustReturnServing()
    {
        var actorId = $"zl252-miss-{Guid.NewGuid():N}"[..20];
        await using var cluster = await Cluster.StartAsync(actorId);

        var location = cluster.Source.Location;
        var ownerBefore = await location.GetOwnerTokenAsync();
        _ = await location.RenewOwnerLeaseOnceAsync();

        var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var authKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        cluster.SourceControl.HoldRead(authKey, readEntered, readRelease);

        var relocation = cluster.Source.Framework.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = TimeSpan.FromMinutes(5),
            }
        );
        await readEntered.Task.WaitAsync(Limit);

        cluster.SourceControl.Unavailable = true;
        await cluster.CloseTargetAsync();
        await cluster.Source.WaitForReadyPeerCountAsync(
            static count => count == 0,
            "source did not observe target peer disconnect"
        );
        for (var elapsed = 0; elapsed < 100_000; elapsed += 5_000)
        {
            cluster.SourceClock.Advance(TimeSpan.FromSeconds(5));
            _ = location.IsOwnerAdmissionOpen;
            try
            {
                _ = await location.RenewOwnerLeaseOnceAsync();
            }
            catch
            {
            }
        }
        await UntilAsync(
            () => !cluster.Source.Runtime.TryGetActorState(actorId, out _),
            "actor was not discarded by Rule 3"
        );

        // Delete the authority row in the Store while lease remains valid.
        await cluster.RawStore.WriteAsync(
            new ZLinkStoreWriteRequest(
                Array.Empty<ZLinkStoreCondition>(),
                [new ZLinkStoreMutation.Delete(authKey)]
            )
        );
        var afterDelete = await cluster.RawStore.ReadAsync(authKey);
        Assert.IsType<ZLinkStoreReadResult.Missing>(afterDelete);

        cluster.SourceControl.Unavailable = false;
        _ = await location.RenewOwnerLeaseOnceAsync();
        var ownerAfter = await location.GetOwnerTokenAsync();
        Assert.Equal(ownerBefore.LeaseGeneration, ownerAfter.LeaseGeneration);
        readRelease.TrySetResult();

        var result = await relocation.AsTask().WaitAsync(Limit);
        var hostState = cluster.Source.Framework.Status.State;
        output.WriteLine(
            $"[ZL-252 .NET Case 4 observed] outcome={result.Outcome} reason={result.Reason} hostState={hostState}"
        );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, hostState);
    }

    [Fact]
    public async Task Case5_DiscardedActorThenOwnerLeaseLostDuringJudgmentMustEnterError()
    {
        var actorId = $"zl252-j1-{Guid.NewGuid():N}"[..20];
        await using var cluster = await Cluster.StartAsync(actorId);

        var location = cluster.Source.Location;
        _ = await location.RenewOwnerLeaseOnceAsync();

        var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.SourceControl.HoldRead(
            ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            ),
            readEntered,
            readRelease
        );

        var relocation = cluster.Source.Framework.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                Deadline = TimeSpan.FromMinutes(5),
            }
        );
        await readEntered.Task.WaitAsync(Limit);

        cluster.SourceControl.Unavailable = true;
        await cluster.CloseTargetAsync();
        await cluster.Source.WaitForReadyPeerCountAsync(
            static count => count == 0,
            "source did not observe target peer disconnect"
        );
        for (var elapsed = 0; elapsed < 100_000; elapsed += 5_000)
        {
            cluster.SourceClock.Advance(TimeSpan.FromSeconds(5));
            _ = location.IsOwnerAdmissionOpen;
            try
            {
                _ = await location.RenewOwnerLeaseOnceAsync();
            }
            catch
            {
            }
        }
        await UntilAsync(
            () => !cluster.Source.Runtime.TryGetActorState(actorId, out _),
            "actor was not discarded by Rule 3"
        );

        // Recover store with valid lease first, then lose owner lease before judgment finishes.
        cluster.SourceControl.Unavailable = false;
        _ = await location.RenewOwnerLeaseOnceAsync();
        var owner = await location.GetOwnerTokenAsync();
        var repo = new ZLinkProviderLocationRepository(cluster.RawStore);
        await repo.ReleaseOwnerLeaseAsync(owner);
        _ = await location.RenewOwnerLeaseOnceAsync();

        readRelease.TrySetResult();
        var result = await relocation.AsTask().WaitAsync(Limit);
        var hostState = cluster.Source.Framework.Status.State;
        output.WriteLine(
            $"[ZL-252 .NET Case 5 observed] outcome={result.Outcome} reason={result.Reason} hostState={hostState}"
        );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Error, hostState);
    }

    private static async Task UntilAsync(Func<bool> predicate, string message)
    {
        var deadline = DateTimeOffset.UtcNow + Limit;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (predicate())
                return;
            await Task.Delay(10);
        }
        Assert.Fail(message);
    }

    private sealed class AdvancingTimeProvider : TimeProvider
    {
        private DateTimeOffset _utcNow = DateTimeOffset.UtcNow;
        private long _timestamp = System.GetTimestamp();

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public override long GetTimestamp() => _timestamp;

        internal void Advance(TimeSpan delta)
        {
            _utcNow += delta;
            _timestamp += (long)(delta.TotalSeconds * TimestampFrequency);
        }
    }

    private sealed class ControlledStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private ZLinkStoreKey? _holdReadKey;
        private Func<bool>? _holdReadWhen;
        private bool _holdSnapshot;
        private TaskCompletionSource? _readEntered;
        private TaskCompletionSource? _readRelease;

        internal volatile bool Unavailable;
        internal Func<ZLinkStoreWriteRequest, Task>? BeforeAuthorityWrite;

        internal void HoldRead(
            ZLinkStoreKey key,
            TaskCompletionSource entered,
            TaskCompletionSource release,
            Func<bool>? when = null,
            bool holdSnapshot = false
        )
        {
            _holdSnapshot = holdSnapshot;
            _holdReadWhen = when;
            _holdReadKey = key;
            _readEntered = entered;
            _readRelease = release;
        }

        internal void ReleaseAll()
        {
            Unavailable = false;
            _readRelease?.TrySetResult();
        }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (_holdReadKey is { } held && key.Value == held.Value && (_holdReadWhen?.Invoke() ?? true))
            {
                _holdReadKey = null;
                var snapshot = _holdSnapshot ? await inner.ReadAsync(key, cancellationToken) : null;
                _readEntered?.TrySetResult();
                if (_readRelease is not null)
                    await _readRelease.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                if (snapshot is not null)
                    return snapshot;
            }

            if (Unavailable)
                throw new InvalidOperationException("Store unavailable");

            return await inner.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (Unavailable)
                throw new InvalidOperationException("Store unavailable");

            if (BeforeAuthorityWrite is { } beforeWrite)
                await beforeWrite(request);
            return await inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (Unavailable)
                throw new InvalidOperationException("Store unavailable");

            return inner.ScanAsync(request, cancellationToken);
        }
    }

    private sealed class Worker(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class WorkerFactory : IZLinkActorFactory<Worker>
    {
        public ValueTask<Worker> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new Worker(context));
    }

    private sealed class EntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<Worker>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            Worker actor,
            ZLinkMessage createRequest,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask OnJoinedActorAsync(Worker actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(Worker actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class NodeHost : IAsyncDisposable
    {
        private readonly IHost _app;
        private readonly string _mesh;
        private bool _disposed;

        private NodeHost(IHost app, string mesh)
        {
            _app = app;
            _mesh = mesh;
            Runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            Framework = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            Actors = app.Services.GetRequiredService<IZLinkActorManager>();
            Location = app.Services.GetRequiredService<ZLinkLocationRuntime>();
            RouteMesh = app.Services.GetRequiredService<IZLinkRouteMeshRuntime>();
        }

        internal ZLinkFrameworkRuntime Runtime { get; }
        internal IZLinkFrameworkRuntime Framework { get; }
        internal IZLinkActorManager Actors { get; }
        internal ZLinkLocationRuntime Location { get; }
        internal IZLinkRouteMeshRuntime RouteMesh { get; }

        internal async Task WaitForReadyPeerCountAsync(Func<int, bool> match, string label)
        {
            using var timeout = new CancellationTokenSource(Limit);
            await foreach (var update in RouteMesh.ObserveAsync(_mesh, timeout.Token))
            {
                if (match(update.Status.ReadyPeerCount))
                    return;
            }
            Assert.Fail(label);
        }

        internal static async Task<NodeHost> StartAsync(
            string label,
            string meshName,
            IZLinkLocationStore store,
            TimeProvider? timeProvider
        )
        {
            var builder = Host.CreateApplicationBuilder();
            var registration = new ZLinkFrameworkRegistration();
            if (timeProvider is not null)
                registration.TimeProvider = timeProvider;
            IZLinkFrameworkOptions options = new ZLinkFrameworkOptionsBuilder(registration);
            options.DisableImplicitHandlerAutoRegistration();
            options.ApplicationVersion = 1;
            options.DefaultRequestTimeout = Limit;
            options.AddLocationStore(store);
            var loc = options.ConfigureLocations();
            loc.OwnerLeaseTtl = TimeSpan.FromSeconds(30);
            loc.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(5);
            loc.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(3);
            loc.PollingInterval = TimeSpan.FromMilliseconds(50);

            var mesh = options
                .AddRouteMesh(meshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingIdPrefix($"zl252-{label}")
                .SetActorLimit(100)
                .SetSpotLimit(100);
            mesh.Objects()
                .Server()
                .AddEntrySpot<EntrySpot>()
                .AddActorFactory<Worker, WorkerFactory>(
                    ActorType,
                    static factory => factory.RecreateOnRelocation()
                );
            ZLinkFrameworkRegistrationValidator.Validate(registration);
            ZLinkFrameworkServiceRegistrar.AddFrameworkRuntime(builder.Services, registration);
            var app = builder.Build();
            await app.StartAsync();
            return new NodeHost(app, meshName);
        }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
                return;
            _disposed = true;
            await _app.StopAsync();
            _app.Dispose();
        }
    }

    private sealed class Cluster : IAsyncDisposable
    {
        private Cluster(
            string mesh,
            AdvancingTimeProvider storeClock,
            AdvancingTimeProvider sourceClock,
            ZLinkInMemoryLocationStore rawStore,
            ControlledStore sourceControl,
            NodeHost source,
            NodeHost target
        )
        {
            Mesh = mesh;
            StoreClock = storeClock;
            SourceClock = sourceClock;
            RawStore = rawStore;
            SourceControl = sourceControl;
            Source = source;
            Target = target;
        }

        internal string Mesh { get; }
        internal AdvancingTimeProvider StoreClock { get; }
        internal AdvancingTimeProvider SourceClock { get; }
        internal ZLinkInMemoryLocationStore RawStore { get; }
        internal ControlledStore SourceControl { get; }
        internal NodeHost Source { get; }
        internal NodeHost Target { get; }

        internal static async Task<Cluster> StartAsync(params string[] actorIds)
        {
            var mesh = $"zl252-repro-{Guid.NewGuid():N}"[..24];
            var storeClock = new AdvancingTimeProvider();
            var sourceClock = new AdvancingTimeProvider();
            var rawStore = new ZLinkInMemoryLocationStore(storeClock);
            var sourceControl = new ControlledStore(rawStore);

            // Start source first and create actors so placement on source is deterministic.
            var source = await NodeHost.StartAsync("source", mesh, sourceControl, sourceClock);
            await UntilAsync(
                () => source.Framework.Status.State == ZLinkFrameworkRuntimeState.Serving,
                "source did not reach Serving"
            );
            foreach (var actorId in actorIds)
            {
                await source.Actors.GetOrCreate(actorId, ActorType).InMesh(mesh).Async();
                Assert.True(source.Runtime.TryGetActorState(actorId, out _));
            }

            var target = await NodeHost.StartAsync("target", mesh, rawStore, null);
            await source.WaitForReadyPeerCountAsync(static count => count >= 1, "source peer not ready");
            await target.WaitForReadyPeerCountAsync(static count => count >= 1, "target peer not ready");

            return new Cluster(
                mesh,
                storeClock,
                sourceClock,
                rawStore,
                sourceControl,
                source,
                target
            );
        }

        internal ValueTask CloseTargetAsync() => Target.DisposeAsync();

        public async ValueTask DisposeAsync()
        {
            SourceControl.ReleaseAll();
            await Target.DisposeAsync();
            await Source.DisposeAsync();
        }
    }
}
