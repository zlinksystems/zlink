using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public Task SpotWide_find_follows_target_dispatch_before_steady_normalization() =>
        RunSpotWideFindReadinessAsync(verifyClose: false);

    [Fact]
    public Task Empty_relocated_spot_can_close_from_its_first_request() =>
        RunSpotWideFindReadinessAsync(verifyClose: false, closeOnFirstRequest: true);

    [Fact]
    public Task First_request_close_follows_progress_removal_between_read_and_exchange() =>
        RunSpotWideFindReadinessAsync(
            verifyClose: false,
            closeOnFirstRequest: true,
            normalizeBeforeClosing: true
        );

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task SpotWide_close_reports_retryable_moving_while_the_marker_remains(
        bool retainSourceActivation
    ) => RunSpotWideFindReadinessAsync(verifyClose: true, retainSourceActivation);

    private static async Task RunSpotWideFindReadinessAsync(
        bool verifyClose,
        bool retainSourceActivation = false,
        bool closeOnFirstRequest = false,
        bool normalizeBeforeClosing = false
    )
    {
        using var listener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(
                verifyClose
                    ? flowPath + (retainSourceActivation ? ".source-retained" : ".source-detached")
                    : flowPath
            )
            : null;
        var trace = new RelocationBehaviorTrace();
        var closeStarted = new TaskCompletionSource<Task<bool>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Action<IServiceCollection>? registerClose = null;
        if (closeOnFirstRequest)
        {
            trace.OnCloseStarted = closeTask => closeStarted.TrySetResult(closeTask);
            registerClose = services =>
            {
                services.AddTransient<CloseOnFirstRequest>();
            };
        }
        trace.ReleaseTargetLifecycle.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var spotId = $"find-ready-{Guid.NewGuid():N}";
        var timeout = TimeSpan.FromSeconds(10);
        var sourceClosing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sourceTrace = new RelocationBehaviorTrace
        {
            OnTargetClosing = () =>
            {
                sourceClosing.TrySetResult();
                return ValueTask.CompletedTask;
            },
        };
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            sourceTrace,
            store,
            roots,
            true,
            configureServices: registerClose,
            relocateSpots: true
        );
        var sourceSpots = source.Services.GetRequiredService<IZLinkSpotManager>();
        _ = await sourceSpots
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Timeout(timeout)
            .Async();
        var original = Assert.IsType<SpotRef>(await sourceSpots.FindAsync(spotId));

        var initializing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseInitialization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.InitializeTarget = async (_, cancellationToken) =>
        {
            initializing.TrySetResult();
            await releaseInitialization.Task.WaitAsync(cancellationToken);
        };
        var closeSubmissions = new List<(RoutingId Destination, UserSpotCloseFence Fence)>();
        void RecordClose(RoutingId destination, UserSpotCloseFence fence) =>
            closeSubmissions.Add((destination, fence));

        var closeProbe = new CanonicalRelocationTransportProbe(trace)
        {
            OnUserSpotClose = RecordClose,
        };
        var closingCalls = 0;
        trace.OnTargetClosing = () =>
        {
            Interlocked.Increment(ref closingCalls);
            return ValueTask.CompletedTask;
        };
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            true,
            configureServices: registerClose,
            canonicalTransportProbe: verifyClose ? closeProbe : null,
            relocateSpots: true
        );
        var locations = target.Runtime.Registration.Locations;
        var normalization = SpotWideNormalizationGate.Install(locations);
        normalization.HoldMarkerRetry = verifyClose;
        normalization.NormalizeBeforeClosing = normalizeBeforeClosing;
        var authorityStore = new ZLinkProviderLocationRepository(store);
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var sourceCatalog = source
            .Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName)
            .Catalog;
        var observeSource = verifyClose || closeOnFirstRequest;
        var sourceObservation = observeSource
            ? SpotWideNormalizationGate.InstallSourceReadGate(
                source.Runtime.Registration.Locations,
                key,
                original.ObjectGeneration,
                target.LocalNodeRid
            )
            : null;
        bool SourceHostsOriginal() =>
            sourceCatalog.Spots.Any(activation =>
                activation.SpotId == spotId
                && activation.ObjectGeneration == original.ObjectGeneration
            );

        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
            && target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
        );

        await using var observer = verifyClose
            ? await RelocationBehaviorHost.StartAsync(
                "observer",
                sourceTrace,
                store,
                roots,
                registerTargetSpot: false,
                canonicalTransportProbe: new CanonicalRelocationTransportProbe(sourceTrace)
                {
                    OnUserSpotClose = RecordClose,
                }
            )
            : null;
        if (observer is not null)
            await WaitUntilAsync(() =>
                observer
                    .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.Status()
                    .ActivePeerCount == 2
                && target
                    .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.Status()
                    .ActivePeerCount == 2
            );

        using var cancellation = new CancellationTokenSource();
        var relocation = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                },
                cancellation.Token
            )
            .AsTask();
        try
        {
            var first = await Task.WhenAny(initializing.Task, relocation).WaitAsync(timeout);
            if (first == relocation)
                Assert.Fail($"Relocation ended before target initialization: {await relocation}");
            var committed = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await authorityStore.ReadAuthorityAsync(key)
                )
                .Snapshot;
            Assert.Equal(target.LocalNodeRid, committed.Allocation.Descriptor.Rid);
            Assert.Equal(original.ObjectGeneration, committed.ObjectGeneration);
            Assert.Empty(
                await RelocationCompletionStoreTests.ReadStoredReplyRowsAsync(
                    store,
                    committed.Relocation!.RelocationId,
                    default
                )
            );
            var spots = target.Services.GetRequiredService<IZLinkSpotManager>();
            var beforeDispatch = await spots.FindAsync(spotId);

            if (sourceObservation is not null)
            {
                await sourceObservation.BeforeLocalFence.Task.WaitAsync(timeout);
                Assert.True(SourceHostsOriginal());
            }

            normalization.NormalizationAggregateId = committed.Relocation!.RelocationId;
            releaseInitialization.TrySetResult();
            await normalization.Entered.Task.WaitAsync(timeout);
            if (closeOnFirstRequest)
            {
                var reply = await target
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot(spotId, new CloseRelocatedSpot())
                    .Timeout(timeout)
                    .Async<string>();
                // Close may delete the authority. The source already read the committed target
                // and can now finish its local cutover with that snapshot.
                sourceObservation!.ReleaseLocalFence.TrySetResult();
                Assert.Equal(spotId, reply);
                if (normalizeBeforeClosing)
                {
                    Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                        await normalization.Settled.Task.WaitAsync(timeout)
                    );
                    Assert.Equal(normalization.ExpectedVersion, normalization.ClosingVersion);
                }
                else
                {
                    normalization.Release.TrySetResult();
                    // Close can update or delete the authority before progress removal runs.
                    var result = await normalization.Settled.Task.WaitAsync(timeout);
                    if (result is ZLinkAuthorityCompareExchangeResult.Conflict conflict)
                    {
                        Assert.Null(conflict.MembershipFailure);
                        if (conflict.Current is ZLinkAuthorityReadResult.Found found)
                            Assert.NotEqual(
                                normalization.ExpectedVersion,
                                found.Snapshot.StoreVersion
                            );
                        else
                            Assert.IsType<ZLinkAuthorityReadResult.Missing>(conflict.Current);
                    }
                    else
                        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(result);
                }
                Assert.Equal(
                    ZLinkFrameworkRelocationOutcome.Relocated,
                    (await relocation.WaitAsync(timeout)).Outcome
                );
                Assert.True(await (await closeStarted.Task.WaitAsync(timeout)).WaitAsync(timeout));
                await WaitUntilAsync(async () => await spots.FindAsync(spotId) is null);
                return;
            }
            Assert.Null(beforeDispatch);
            var published = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await authorityStore.ReadAuthorityAsync(key)
                )
                .Snapshot;
            var projection = ZLinkStoreLocationResolvers.ProjectCurrentUserSpot(spotId, published);
            Assert.True(projection.HasValue);
            var (opened, readyToFind) = projection.Value;
            Assert.Equal(original with { NodeRid = target.LocalNodeRid }, opened);
            // The marker fences Activated. Close already routes to the committed owner.
            Assert.Equal(!verifyClose, readyToFind);
            Assert.Equal(readyToFind ? opened : (SpotRef?)null, await spots.FindAsync(spotId));
            var expected = committed.Relocation!;
            if (!verifyClose)
                expected = expected with { Phase = Pb.RelocationPhase.Completed };
            Assert.Equal(expected, published.Relocation);
            Assert.Equal(committed.AuthorityOwnerGeneration, published.AuthorityOwnerGeneration);

            if (sourceObservation is not null && observer is not null)
            {
                Assert.True(
                    ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                        published.Payload.Span,
                        out var raw
                    )
                );
                Assert.Equal(target.LocalNodeRid, raw.NodeRid);
                if (!retainSourceActivation)
                {
                    sourceObservation.ReleaseLocalFence.TrySetResult();
                    // The source invokes its relocation closing callback after catalog detach.
                    await sourceClosing.Task.WaitAsync(timeout);
                }
                Assert.Equal(retainSourceActivation, SourceHostsOriginal());

                var closeError = await Record.ExceptionAsync(() =>
                    spots.CloseAsync(opened).AsTask()
                );
                Assert.True(
                    closeSubmissions.Count == 0,
                    $"Local Close submitted to [{string.Join(", ", closeSubmissions.Select(call => call.Destination))}]. Prior source: {original.NodeRid}. Terminal: {closeError?.Message}"
                );
                AssertSpotWideCloseMoving(closeError);

                var remoteSpots = observer.Services.GetRequiredService<IZLinkSpotManager>();
                var remoteError = await Record.ExceptionAsync(() =>
                    remoteSpots.CloseAsync(original).AsTask()
                );
                var submission = Assert.Single(closeSubmissions);
                Assert.Equal(target.LocalNodeRid, submission.Destination);
                Assert.Equal(
                    new UserSpotCloseFence(
                        spotId,
                        opened.ObjectGeneration,
                        target.LocalNodeRid,
                        published.Allocation.DescriptorLifecycleGeneration,
                        published.AuthorityOwnerGeneration,
                        published.StoreVersion
                    ),
                    submission.Fence
                );
                AssertSpotWideCloseMoving(remoteError);

                var afterClose = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await authorityStore.ReadAuthorityAsync(key)
                    )
                    .Snapshot;
                Assert.Equal(published.StoreVersion, afterClose.StoreVersion);
                Assert.Equal(published.Relocation, afterClose.Relocation);
                Assert.Equal(opened.ObjectGeneration, afterClose.ObjectGeneration);
                Assert.Equal(0, Volatile.Read(ref closingCalls));

                var stale = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    spots
                        .CloseAsync(
                            opened with
                            {
                                ObjectGeneration = opened.ObjectGeneration == 1 ? 2UL : 1UL,
                            }
                        )
                        .AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, stale.Kind);
                Assert.Equal(
                    (int)Pb.FrameworkErrorCode.SpotGenerationStale,
                    stale.FrameworkFailureCode
                );
                sourceObservation.ReleaseLocalFence.TrySetResult();
            }

            normalization.Release.TrySetResult();
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await normalization.Settled.Task.WaitAsync(timeout)
            );
            Assert.Equal(opened, await spots.FindAsync(spotId));
            Assert.Equal(
                ZLinkFrameworkRelocationOutcome.Relocated,
                (await relocation.WaitAsync(timeout)).Outcome
            );
            if (verifyClose)
            {
                Assert.True(await spots.CloseAsync(opened));
                Assert.False(await spots.CloseAsync(opened));
                Assert.Equal(1, Volatile.Read(ref closingCalls));
            }
        }
        finally
        {
            releaseInitialization.TrySetResult();
            sourceObservation?.ReleaseLocalFence.TrySetResult();
            normalization.Release.TrySetResult();
            cancellation.Cancel();
            await ((Task)relocation).ConfigureAwait(
                ConfigureAwaitOptions.SuppressThrowing
                    | ConfigureAwaitOptions.ContinueOnCapturedContext
            );
        }
    }

    private static void AssertSpotWideCloseMoving(Exception? error)
    {
        var moving = Assert.IsType<ZLinkFrameworkException>(error);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, moving.Kind);
        Assert.Equal(ZLinkRetryAdvice.RetryAfterBackoff, moving.RetryAdvice);
        Assert.Equal((int)Pb.FrameworkErrorCode.SpotMoving, moving.FrameworkFailureCode);
    }
}

public class SpotWideNormalizationGate : DispatchProxy
{
    private IZLinkLocationRepository _store = null!;
    private ZLinkAuthorityKey? _spotBeforeLocalFence;
    private (ulong ObjectGeneration, RoutingId TargetRid)? _sourceReadTarget;
    private int _sourceReadClaimed;
    private ZLinkAuthorityKey? _actorNormalizationKey;
    private int _failActorNormalization;
    private (string StoreVersion, ZLinkAuthorityMutation.Put Mutation)? _firstActorNormalization;

    internal TaskCompletionSource<(
        (string StoreVersion, ZLinkAuthorityMutation.Put Mutation) First,
        (string StoreVersion, ZLinkAuthorityMutation.Put Mutation) Second
    )> SecondActorNormalization { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal Guid? NormalizationAggregateId { get; set; }
    internal string? ExpectedVersion { get; private set; }
    internal bool NormalizeBeforeClosing { get; set; }
    internal string? ClosingVersion { get; private set; }
    internal bool HoldMarkerRetry { get; set; }

    internal TaskCompletionSource BeforeLocalFence { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource ReleaseLocalFence { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal TaskCompletionSource Entered { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource<ZLinkAuthorityCompareExchangeResult> Settled { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource NormalizationFailed { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource<ZLinkAuthorityCompareExchangeResult> NormalizationRetried { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal void FailNextActorNormalization(ZLinkAuthorityKey actorKey)
    {
        _actorNormalizationKey = actorKey;
        Interlocked.Exchange(ref _failActorNormalization, 1);
    }

    internal static SpotWideNormalizationGate Install(
        ZLinkLocationRegistration locations,
        ZLinkAuthorityKey? spotBeforeLocalFence = null
    )
    {
        var repository = Create<IZLinkLocationRepository, SpotWideNormalizationGate>();
        var gate = (SpotWideNormalizationGate)repository;
        gate._store = locations.ResolveStore()!;
        gate._spotBeforeLocalFence = spotBeforeLocalFence;
        locations._repository = repository;
        return gate;
    }

    internal static SpotWideNormalizationGate InstallSourceReadGate(
        ZLinkLocationRegistration locations,
        ZLinkAuthorityKey spot,
        ulong objectGeneration,
        RoutingId targetRid
    )
    {
        var gate = Install(locations, spot);
        gate._sourceReadTarget = (objectGeneration, targetRid);
        return gate;
    }

    protected override object? Invoke(MethodInfo? method, object?[]? args)
    {
        if (
            HoldMarkerRetry
            && method!.Name == nameof(IZLinkLocationRepository.NormalizeParticipantAsync)
            && args![1] is ZLinkAggregateFence fence
            && fence.AggregateId == NormalizationAggregateId
            && !Release.Task.IsCompleted
        )
        {
            if (args[5] is false)
                Entered.TrySetResult();
            return ValueTask.FromResult<(bool, ZLinkAuthoritySnapshot?)>((false, null));
        }
        if (
            NormalizeBeforeClosing
            && method!.Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
            && args![0] is ZLinkAuthorityKey closingKey
            && args[1] is string closingVersion
            && args[2] is ZLinkAuthorityMutation.Put { ClearRelocation: true } closing
            && ZLinkUserSpotAuthorityPayloadCodec.TryDecode(closing.Payload.Span, out var user)
            && user.State == ZLinkUserSpotAuthorityState.Closing
        )
        {
            ClosingVersion = closingVersion;
            return CloseAfterNormalizationAsync(
                closingKey,
                closingVersion,
                closing,
                (CancellationToken)args[3]!
            );
        }
        if (
            method!.Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
            && args![0] is ZLinkAuthorityKey key
            && args[1] is string version
            && args[2]
                is ZLinkAuthorityMutation.Put
                {
                    ClearRelocation: true,
                    Relocation: { } relocation,
                } mutation
        )
        {
            var cancellationToken = (CancellationToken)args[3]!;
            if (_actorNormalizationKey == key)
            {
                if (Interlocked.Exchange(ref _failActorNormalization, 0) != 0)
                {
                    _firstActorNormalization = (version, mutation);
                    NormalizationFailed.TrySetResult();
                    return ValueTask.FromException<ZLinkAuthorityCompareExchangeResult>(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "Injected SPOT normalization CAS unavailability.",
                            ZLinkRetryAdvice.RetryAfterBackoff
                        )
                    );
                }
                if (_firstActorNormalization is { } first)
                {
                    SecondActorNormalization.TrySetResult((first, (version, mutation)));
                    return ObserveNormalizationRetryAsync(
                        _store.CompareExchangeAuthorityAsync(
                            key,
                            version,
                            mutation,
                            cancellationToken
                        )
                    );
                }
            }
            if (
                _sourceReadTarget is null
                && _actorNormalizationKey is null
                && (
                    NormalizationAggregateId is null
                    || NormalizationAggregateId == relocation.RelocationId
                )
            )
                return NormalizeAsync(key, version, mutation, cancellationToken);
        }
        if (
            method!.Name == nameof(IZLinkLocationRepository.ReadAuthorityAsync)
            && _spotBeforeLocalFence is { } spot
            && (ZLinkAuthorityKey)args![0]! == spot
            && !ReleaseLocalFence.Task.IsCompleted
        )
            return ReadBeforeLocalFenceAsync(spot, (CancellationToken)args[1]!);
        try
        {
            var result = method.Invoke(_store, args);
            return result;
        }
        catch (TargetInvocationException exception) when (exception.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(exception.InnerException);
            throw;
        }
    }

    private async ValueTask<ZLinkAuthorityReadResult> ReadBeforeLocalFenceAsync(
        ZLinkAuthorityKey spot,
        CancellationToken cancellationToken
    )
    {
        var result = await _store.ReadAuthorityAsync(spot, cancellationToken);
        if (
            result is ZLinkAuthorityReadResult.Found { Snapshot: var snapshot }
            && (
                _sourceReadTarget is { } target
                    ? snapshot.ObjectGeneration == target.ObjectGeneration
                        && snapshot.Allocation.Descriptor.Rid == target.TargetRid
                        && snapshot.Relocation is { Target: { } fence } relocation
                        && ZLinkAuthorityRelocation.MatchesCommittedTarget(
                            snapshot,
                            relocation.RelocationId,
                            fence.AttemptGeneration
                        )
                        && Interlocked.Exchange(ref _sourceReadClaimed, 1) == 0
                    : snapshot.Relocation?.Phase == Pb.RelocationPhase.Committed
            )
        )
        {
            BeforeLocalFence.TrySetResult();
            await ReleaseLocalFence.Task.WaitAsync(cancellationToken);
        }
        return result;
    }

    private async ValueTask<ZLinkAuthorityCompareExchangeResult> ObserveNormalizationRetryAsync(
        ValueTask<ZLinkAuthorityCompareExchangeResult> commit
    )
    {
        var result = await commit;
        NormalizationRetried.TrySetResult(result);
        return result;
    }

    private async ValueTask<ZLinkAuthorityCompareExchangeResult> CloseAfterNormalizationAsync(
        ZLinkAuthorityKey key,
        string version,
        ZLinkAuthorityMutation.Put mutation,
        CancellationToken cancellationToken
    )
    {
        Release.TrySetResult();
        await Settled.Task.WaitAsync(cancellationToken);
        return await _store.CompareExchangeAuthorityAsync(
            key,
            version,
            mutation,
            cancellationToken
        );
    }

    private async ValueTask<ZLinkAuthorityCompareExchangeResult> NormalizeAsync(
        ZLinkAuthorityKey key,
        string version,
        ZLinkAuthorityMutation.Put mutation,
        CancellationToken cancellationToken
    )
    {
        ExpectedVersion = version;
        Entered.TrySetResult();
        await Release.Task.WaitAsync(cancellationToken);
        var result = await _store.CompareExchangeAuthorityAsync(
            key,
            version,
            mutation,
            cancellationToken
        );
        Settled.TrySetResult(result);
        return result;
    }
}

internal sealed record CloseRelocatedSpot;

internal sealed class CloseOnFirstRequest
    : IZLinkSpotRequestHandler<BehaviorTargetSpot, CloseRelocatedSpot, string>
{
    private readonly RelocationBehaviorTrace _trace;

    public CloseOnFirstRequest(RelocationBehaviorTrace trace) => _trace = trace;

    public ValueTask<string> HandleAsync(
        BehaviorTargetSpot spot,
        IZLinkMessageContext context,
        CloseRelocatedSpot request,
        CancellationToken cancellationToken
    )
    {
        var id = spot.Context.SpotId;
        _trace.OnCloseStarted?.Invoke(spot.Context.CloseAsync(CancellationToken.None).AsTask());
        return ValueTask.FromResult(id);
    }
}
