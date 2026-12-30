using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Theory]
    [InlineData(ActorTargetStopWait.FenceRead)]
    [InlineData(ActorTargetStopWait.PrepareReadBack)]
    [InlineData(ActorTargetStopWait.PrepareRollback)]
    public Task Actor_target_force_stop_observes_cancelled_io(ActorTargetStopWait wait) =>
        ActorTargetStopAsync(wait, false);

    [Fact]
    public Task Actor_target_stop_retires_a_failed_abort_after_the_attempt_is_sealed() =>
        ActorTargetStopAsync(ActorTargetStopWait.FenceRead, true);

    private static async Task ActorTargetStopAsync(ActorTargetStopWait wait, bool failAfterSeal)
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener($"{flowPath}.{wait}")
            : null;
        using var debugCapture = new SealStageDebugCapture();
        var trace = new RelocationBehaviorTrace();
        // failTargetReadyOnce also keeps the rollback destroy hook closed, which holds that case.
        var probe = new CanonicalRelocationTransportProbe(
            trace,
            failTargetReadyOnce: wait == ActorTargetStopWait.PrepareRollback
        );
        probe.ReleasePrepareCall.SetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var actorId = $"force-stop-{Guid.NewGuid():N}";
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            canonicalTransportProbe: probe
        );
        _ = await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            canonicalTransportProbe: probe
        );
        var repository = ActorTargetStopRepository.Install(
            target.Runtime.Registration.Locations,
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
            wait,
            probe.CutoverSendStarted.Task
        );
        // The target reads its source fence only after this threshold, and this case holds that read.
        if (wait == ActorTargetStopWait.FenceRead)
            target.Runtime.Registration.Locations.Options.RelocationCutoverWaitTimeout =
                TimeSpan.Zero;
        await WaitForRelocationPeerPairAsync(source, target);

        var admission = target
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .ActivationAdmission;
        var attempts = target.Runtime.StandaloneActorRelocationRuntime;
        var relocate = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(10),
                },
                CancellationToken.None
            )
            .AsTask();

        var releaseDestroy = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        try
        {
            var entered =
                wait == ActorTargetStopWait.PrepareRollback
                    ? probe.TargetRollbackDestroyStarted.Task
                    : repository.Entered.Task;
            await entered.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, admission.Active);
            Assert.Single(attempts.SnapshotPendingAttemptNames());

            var slot = Assert.Single(attempts._targetAttempts).Value;
            if (failAfterSeal)
                probe.BeforeRollbackDestroy = releaseDestroy.Task;
            var shutdown = target
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromMilliseconds(100))
                .AsTask();
            if (failAfterSeal)
            {
                await probe.TargetRollbackDestroyStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await slot.Quiesced.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(shutdown.IsCompleted);
                releaseDestroy.TrySetException(new OperationCanceledException("sealed rollback"));
            }
            var terminated = await shutdown.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, terminated.Outcome);
            Assert.Equal(0, repository.ActiveCallbacks);
            // The abort cleanup reached the staged Actor destroy and left no callback behind.
            Assert.True(probe.TargetRollbackDestroyStarted.Task.IsCompletedSuccessfully);
            Assert.Equal(0, probe.ActiveRollbackDestroyCallbacks);
            if (wait == ActorTargetStopWait.PrepareRollback)
                Assert.False(probe.TargetRollbackDestroyCompleted.Task.IsCompleted);
            else
                Assert.True(repository.ObservedCancellation.Task.IsCompletedSuccessfully);
            Assert.Equal(0, admission.Active);
            Assert.Empty(attempts.SnapshotPendingAttemptNames());
        }
        finally
        {
            releaseDestroy.TrySetResult();
            repository.Release.TrySetResult();
            probe.ReleaseTargetRollbackDestroy.TrySetResult();
            await source.Runtime.ForceStopAsync(CancellationToken.None);
            probe.ReleaseCutoverSend.TrySetResult();
            _ = await relocate.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    internal static Task WaitForRelocationPeerPairAsync(
        RelocationBehaviorHost source,
        RelocationBehaviorHost target
    )
    {
        var sourceNode = source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node;
        var targetNode = target.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node;
        return WaitUntilAsync(() =>
            sourceNode.ObservePeerRoute(targetNode.RoutingId).ReadyGeneration != 0
            && targetNode.ObservePeerRoute(sourceNode.RoutingId).ReadyGeneration != 0
        );
    }

    public enum ActorTargetStopWait
    {
        FenceRead,
        PrepareReadBack,
        PrepareRollback,
    }
}

public class ActorTargetStopRepository : DispatchProxy
{
    private IZLinkLocationRepository _inner = null!;
    private ZLinkAuthorityKey _key = default!;
    private RelocationBehaviorConformanceTests.ActorTargetStopWait _wait;
    private Task _cutoverStarted = null!;
    private int _prepareFailed;
    private int _activeCallbacks;
    private int _readStarted;

    internal TaskCompletionSource Entered { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Release { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource ObservedCancellation { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal int ActiveCallbacks => Volatile.Read(ref _activeCallbacks);

    internal static ActorTargetStopRepository Install(
        ZLinkLocationRegistration registration,
        ZLinkAuthorityKey key,
        RelocationBehaviorConformanceTests.ActorTargetStopWait wait,
        Task cutoverStarted
    )
    {
        var repository = Create<IZLinkLocationRepository, ActorTargetStopRepository>();
        var proxy = (ActorTargetStopRepository)repository;
        proxy._inner = registration.ResolveStore()!;
        proxy._key = key;
        proxy._wait = wait;
        proxy._cutoverStarted = cutoverStarted;
        registration._repository = repository;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? method, object?[]? args)
    {
        if (
            method!.Name == nameof(IZLinkLocationRepository.CompareExchangeAuthorityAsync)
            && Equals(args![0], _key)
            && args[2]
                is ZLinkAuthorityMutation.Restore { Relocation.Phase: Pb.RelocationPhase.Prepared }
        )
        {
            if (_wait == RelocationBehaviorConformanceTests.ActorTargetStopWait.PrepareRollback)
                throw new ArgumentException("Injected target PREPARE Store refusal.");
            if (_wait == RelocationBehaviorConformanceTests.ActorTargetStopWait.PrepareReadBack)
            {
                Volatile.Write(ref _prepareFailed, 1);
                throw new IOException("Injected target PREPARE Store response failure.");
            }
        }

        if (
            method.Name == nameof(IZLinkLocationRepository.ReadAuthorityAsync)
            && Equals(args![0], _key)
            && (_cutoverStarted.IsCompletedSuccessfully || Volatile.Read(ref _prepareFailed) != 0)
            && TryEnter()
        )
            return HoldReadAsync((CancellationToken)args[1]!);

        try
        {
            return method.Invoke(_inner, args);
        }
        catch (TargetInvocationException exception) when (exception.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(exception.InnerException);
            throw;
        }
    }

    private bool TryEnter() => Interlocked.Exchange(ref _readStarted, 1) == 0;

    private async ValueTask<ZLinkAuthorityReadResult> HoldReadAsync(CancellationToken token)
    {
        Interlocked.Increment(ref _activeCallbacks);
        try
        {
            Entered.SetResult();
            await Release.Task.WaitAsync(token);
            throw new ArgumentException("The test released the held Store call during cleanup.");
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            ObservedCancellation.SetResult();
            throw;
        }
        finally
        {
            Interlocked.Decrement(ref _activeCallbacks);
        }
    }
}
