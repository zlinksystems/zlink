using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public async Task Remote_actor_request_waiting_for_peer_ends_when_its_host_drains()
    {
        const string mesh = RelocationBehaviorHost.MeshName;
        var actorId = $"draining-actor-{Guid.NewGuid():N}";
        var localActorId = $"draining-local-actor-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace { ActorId = actorId };
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var connect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var localHandlerEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseLocalHandler = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.BeforeEntryWorkReply = async _ =>
        {
            localHandlerEntered.TrySetResult();
            await releaseLocalHandler.Task;
        };
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            autoConnectGate: connect.Task
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            autoConnectGate: connect.Task,
            hiddenAutoConnectPeer: source.LocalNodeRid
        );
        _ = Assert.IsType<ZLinkActorCreateResult.Created>(
            await target
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(mesh)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        _ = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(localActorId, RelocationBehaviorHost.ActorType)
                .InMesh(mesh)
                .Request(new BehaviorCreate(8))
                .Async()
        );

        Task<ZLinkFrameworkTerminationResult>? shutdown = null;
        Task<BehaviorAck>? heldLocalRequest = null;
        try
        {
            heldLocalRequest = source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(localActorId, new BehaviorWork("hold-source-handler"))
                .Timeout(TimeSpan.FromSeconds(30))
                .Async<BehaviorAck>()
                .AsTask();
            await localHandlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var request = source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BehaviorWork("waiting-for-peer"))
                .Timeout(TimeSpan.FromSeconds(30))
                .Async<BehaviorAck>()
                .AsTask();
            await WaitUntilAsync(
                () => source.Runtime.GetMeshNodeRuntime(mesh).PendingOperationCount > 1,
                TimeSpan.FromSeconds(5)
            );
            shutdown = source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromSeconds(30))
                .AsTask();
            var failure = await Record.ExceptionAsync(() =>
                request.WaitAsync(TimeSpan.FromSeconds(8))
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.ShuttingDown,
                Assert.IsType<ZLinkFrameworkException>(failure).Kind
            );
            Assert.False(shutdown.IsCompleted);
            releaseLocalHandler.TrySetResult();
            Assert.Equal("hold-source-handler", (await heldLocalRequest!).Marker);
            Assert.Equal(
                ZLinkFrameworkTerminationOutcome.Stopped,
                (await shutdown.WaitAsync(TimeSpan.FromSeconds(8))).Outcome
            );
        }
        finally
        {
            releaseLocalHandler.TrySetResult();
            connect.TrySetResult();
            if (heldLocalRequest is not null)
                await ((Task)heldLocalRequest).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                );
            if (shutdown is not null)
                await ((Task)shutdown.WaitAsync(TimeSpan.FromSeconds(35))).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                );
        }
    }

    [Fact]
    public async Task Remote_instance_spot_request_waiting_for_peer_ends_when_its_host_drains()
    {
        const string mesh = RelocationBehaviorHost.MeshName;
        var spotId = $"draining-instance-{Guid.NewGuid():N}";
        var trace = new RelocationBehaviorTrace();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var connect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            autoConnectGate: connect.Task
        );
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            autoConnectGate: connect.Task,
            hiddenAutoConnectPeer: source.LocalNodeRid,
            registerCaptureInstanceSpot: true
        );

        try
        {
            var request = source
                .Services.GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(spotId, new CaptureInstanceSpotRequest())
                .InstanceSpot(CaptureInstanceSpot.StableType)
                .InMesh(mesh)
                .Timeout(TimeSpan.FromSeconds(30))
                .Async<string>()
                .AsTask();
            await WaitUntilAsync(
                () => source.Runtime.GetMeshNodeRuntime(mesh).PendingOperationCount > 0,
                TimeSpan.FromSeconds(5)
            );
            var shutdown = source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .ShutdownAsync(TimeSpan.FromSeconds(3))
                .AsTask();
            var failure = await Record.ExceptionAsync(() =>
                request.WaitAsync(TimeSpan.FromSeconds(8))
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.ShuttingDown,
                Assert.IsType<ZLinkFrameworkException>(failure).Kind
            );
            Assert.Equal(
                ZLinkFrameworkTerminationOutcome.Stopped,
                (await shutdown.WaitAsync(TimeSpan.FromSeconds(8))).Outcome
            );
        }
        finally
        {
            connect.TrySetResult();
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Spot_relocation_persists_source_capture_before_prepare(
        bool instanceSpot,
        bool rejectPrepare
    )
    {
        using var flowListener = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } flowPath
            ? new TestHostMessageFlowListener(flowPath)
            : null;
        const string mesh = RelocationBehaviorHost.MeshName;
        const string inventoryPrefix = "zlink:v11:";
        var timeout = TimeSpan.FromSeconds(10);
        var spotId = $"source-capture-{Guid.NewGuid():N}";
        var actorId = $"member-{spotId}";
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        trace.ReleaseJoinHandler.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var roots = new SynchronizedRelocationStore();
        var interruptionSamples = new ConcurrentQueue<double>();
        using var metrics = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Name == "zlink.relocation.interruption")
                    listener.EnableMeasurementEvents(instrument);
            },
        };
        metrics.SetMeasurementEventCallback<double>(
            (_, value, tags, _) =>
            {
                foreach (var tag in tags)
                    if (
                        tag.Key == "unit_kind"
                        && Equals(tag.Value, instanceSpot ? "instance_spot" : "user_spot")
                    )
                        interruptionSamples.Enqueue(value);
            }
        );
        metrics.Start();
        var transport = new CanonicalRelocationTransportProbe(trace)
        {
            PrepareRejection = rejectPrepare
                ? new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "Target rejected Prepare."
                )
                {
                    FrameworkFailureCode = (int)Pb.FrameworkErrorCode.ActorRouteNotFound,
                }
                : null,
        };

        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: !instanceSpot,
            canonicalTransportProbe: transport,
            relocateSpots: true,
            registerCaptureInstanceSpot: instanceSpot
        );
        if (instanceSpot)
        {
            await RequestInstanceAsync();
        }
        else
        {
            await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
                .InMesh(mesh)
                .Timeout(timeout)
                .Async();
            Assert.IsType<ZLinkActorCreateResult.Created>(
                await source
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                    .InMesh(mesh)
                    .Request(new BehaviorCreate(7))
                    .Timeout(timeout)
                    .Async()
            );
            await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
                .Timeout(timeout)
                .Async<BehaviorAck>();
            await trace.WaitAsync("publicJoinCompleted");
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                Assert.Single(trace.JoinCompletions).Completion
            );
        }
        var initial = await ReadSourceAsync();

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: !instanceSpot,
            relocateSpots: true,
            registerCaptureInstanceSpot: instanceSpot
        );
        await WaitUntilAsync(() =>
            source.Runtime.GetMeshNodeRuntime(mesh).Node.Status().ActivePeerCount == 1
            && target.Runtime.GetMeshNodeRuntime(mesh).Node.Status().ActivePeerCount == 1
        );
        var relocation = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                }
            )
            .AsTask();
        ZLinkAggregateFence fence;
        try
        {
            await transport.PrepareCallStarted.Task.WaitAsync(timeout);
            var sourceAuthority = await ReadSourceAsync();
            var progress = Assert.IsType<ZLinkAuthorityRelocation>(sourceAuthority.Relocation);
            fence = new ZLinkAggregateFence(transport.RelocationId, 1);
            Assert.Equal(fence.AggregateId, progress.RelocationId);
            var fixturePath = Common.FrameworkTestEnvironment.GetWirePath(
                "golden/canonical-wire-regressions-v2.json"
            );
            using var fixture = System.Text.Json.JsonDocument.Parse(File.ReadAllText(fixturePath));
            var captured = fixture
                .RootElement.GetProperty("canonical")
                .EnumerateArray()
                .Single(vector => vector.GetProperty("name").GetString() == "B.records.captured");
            var capturedPhase = captured.GetProperty("value").GetProperty("phase").GetString();
            Assert.Equal("captured", capturedPhase);
            Assert.Equal(capturedPhase, progress.Phase.ToString(), ignoreCase: true);
            Assert.Null(progress.Target);
            Assert.Equal(initial.OwnerId, progress.Source.OwnerId);
            Assert.Equal((ulong)initial.OwnerLeaseGeneration, progress.Source.OwnerLeaseGeneration);
            Assert.Equal(source.LocalNodeRid.ToHex(), progress.Source.NodeRid);
            Assert.Equal(
                initial.Allocation.DescriptorLifecycleGeneration,
                progress.Source.NodeGeneration
            );
            Assert.Equal(progress.Source, progress.Coordinator.Identity);
            Assert.Equal(initial.StoreVersion, progress.Coordinator.ExpectedStoreVersion);
            Assert.Equal(
                initial.StoreVersion,
                transport.CapturedPrepare.Coordinator.ExpectedAuthorityStoreVersion
            );
            Assert.Equal(
                initial.AuthorityOwnerGeneration,
                sourceAuthority.AuthorityOwnerGeneration
            );
            var inventory = await ZLinkAggregateInventory.ReadAsync(
                store,
                inventoryPrefix,
                fence,
                progress.SourceInventorySha256,
                CancellationToken.None
            );
            Assert.Equal(instanceSpot ? 1 : 2, inventory.Count);
            var representative = Assert.Single(
                inventory,
                participant => participant.Entry.AuthorityKey == key.Value
            );
            Assert.Equal(initial.StoreVersion, representative.Entry.ExpectedStoreVersion);
            Assert.Equal(initial.Payload.ToArray(), representative.Payload.ToArray());
            transport.ReleasePrepareCall.TrySetResult();
            if (!rejectPrepare)
            {
                await transport.CutoverSendStarted.Task.WaitAsync(timeout);
                Assert.Empty(interruptionSamples);
            }
        }
        finally
        {
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            await relocation;
        }

        var outcome = (await relocation).Outcome;
        if (rejectPrepare)
        {
            Assert.Empty(interruptionSamples);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, outcome);
            var restored = await ReadSourceAsync();
            Assert.Null(restored.Relocation);
            Assert.Equal(initial.OwnerId, restored.OwnerId);
            Assert.Equal(initial.AuthorityOwnerGeneration, restored.AuthorityOwnerGeneration);
            Assert.Equal(initial.Payload.ToArray(), restored.Payload.ToArray());
            Assert.IsType<ZLinkStoreReadResult.Missing>(
                await store.ReadAsync(ZLinkAggregateInventory.RootKey(inventoryPrefix, fence))
            );
            if (instanceSpot)
                await RequestInstanceAsync();
        }
        else
        {
            Assert.Single(interruptionSamples);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, outcome);
            Assert.Equal(target.LocalNodeRid, (await ReadSourceAsync()).Allocation.Descriptor.Rid);
        }
        var owner = (rejectPrepare ? source : target).Runtime;
        await WaitForRecordedSpotAuthorityAsync(owner, repository, spotId);
        if (!instanceSpot)
            await WaitForRecordedActorAuthorityAsync(owner, repository, actorId);

        async ValueTask<ZLinkAuthoritySnapshot> ReadSourceAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(key))
                .Snapshot;

        async Task RequestInstanceAsync() =>
            Assert.Equal(
                spotId,
                await source
                    .Services.GetRequiredService<IZLinkSpotClient>()
                    .RequestToSpot(spotId, new CaptureInstanceSpotRequest())
                    .InstanceSpot(CaptureInstanceSpot.StableType)
                    .InMesh(mesh)
                    .Timeout(timeout)
                    .Async<string>()
            );
    }

    [Fact]
    public Task Relocated_actor_record_keeps_a_leave_that_overtakes_the_normalization_reply()
    {
        RelocationBehaviorHost? owner = null;
        Task? leave = null;
        return VerifyJoinedActorRecordAsync(
            configure: (store, actorId, spotId) =>
                store.AfterActorAuthorityWriteAsync = async (snapshot, _, _) =>
                {
                    if (
                        owner is null
                        || leave is not null
                        || snapshot.Relocation is not null
                        || snapshot.Allocation.Descriptor.Rid != owner.LocalNodeRid
                        || ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out _)
                    )
                        return;
                    // The Store applied the steady write and its reply is still pending. The Actor
                    // leaves its Spot now: it writes the same row or waits for this writer.
                    var spot = owner
                        .Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName)
                        .Spots.Single(activation => activation.SpotId == spotId);
                    Assert.True(owner.Runtime.TryGetActorState(actorId, out var state));
                    leave = Task.Run(() =>
                        ((IZLinkSpotContext)spot).LeaveActorAsync(state.Actor!).AsTask()
                    );
                    await Task.WhenAny(leave, Task.Delay(TimeSpan.FromMilliseconds(500)));
                },
            verify: async (target, _, _) =>
            {
                await WaitUntilAsync(() => leave is not null, RecordTimeout);
                await leave!.WaitAsync(RecordTimeout);
            },
            targetStarted: target => owner = target
        );
    }

    [Fact]
    public Task Relocated_actor_record_matches_the_store_while_normalization_is_pending()
    {
        var completed = 0;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return VerifyJoinedActorRecordAsync(
            configure: (store, _, _) =>
                store.AfterActorAuthorityWriteAsync = (snapshot, _, _) =>
                {
                    if (snapshot.Relocation?.Phase == Pb.RelocationPhase.Completed)
                        Volatile.Write(ref completed, 1);
                    return ValueTask.CompletedTask;
                },
            // Every later write reads this row first, so the steady write cannot start.
            beforeRowRead: () => Volatile.Read(ref completed) == 0 ? null : release.Task,
            verify: async (target, inner, actorId) =>
            {
                try
                {
                    await WaitUntilAsync(() => Volatile.Read(ref completed) == 1, RecordTimeout);
                    // Dispatch is open, so an outage observed now selects this Actor for
                    // preservation.
                    Assert.True(target.Runtime.TryGetActorState(actorId, out var actor));
                    Assert.False(actor.IsDispatchBlocked || actor.Handoff.BlocksLocalDispatch);
                    var current = Assert
                        .IsType<ZLinkAuthorityReadResult.Found>(
                            await new ZLinkProviderLocationRepository(inner).ReadAuthorityAsync(
                                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                            )
                        )
                        .Snapshot;
                    Assert.Equal(Pb.RelocationPhase.Completed, current.Relocation?.Phase);
                    var ownership = target.Runtime.LocationLifecycle!.ActorOwnership;
                    await WaitUntilAsync(
                        async () =>
                            (await ownership.ReadPreservedAuthorityAsync(actor))?.StoreVersion
                            == current.StoreVersion,
                        RecordTimeout
                    );
                }
                finally
                {
                    release.TrySetResult();
                }
            }
        );
    }

    private static readonly TimeSpan RecordTimeout = TimeSpan.FromSeconds(60);

    private static async Task VerifyJoinedActorRecordAsync(
        Action<RecordingLocationStore, string, string> configure,
        Func<RelocationBehaviorHost, IZLinkLocationStore, string, Task> verify,
        Func<Task?>? beforeRowRead = null,
        Action<RelocationBehaviorHost>? targetStarted = null
    )
    {
        const string mesh = RelocationBehaviorHost.MeshName;
        var spotId = $"joined-record-{Guid.NewGuid():N}";
        var actorId = $"member-{spotId}";
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var inner = new ZLinkInMemoryProviderLocationStore();
        var rowKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        var store = new RecordingLocationStore(inner, trace)
        {
            BeforeReadAsync = async (key, _) =>
            {
                if (key == rowKey && beforeRowRead?.Invoke() is { } held)
                    await held;
            },
        };
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false
        );
        await WaitUntilAsync(() => source.Runtime.IsOwnerAdmissionOpen, RecordTimeout);
        await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(mesh)
            .Request(new BehaviorCreate(7))
            .Timeout(RecordTimeout)
            .Async();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true
        );
        targetStarted?.Invoke(target);
        await WaitUntilAsync(
            () =>
                target.Runtime.IsOwnerAdmissionOpen
                && source.Runtime.GetMeshNodeRuntime(mesh).Node.Status().ActivePeerCount == 1
                && target.Runtime.GetMeshNodeRuntime(mesh).Node.Status().ActivePeerCount == 1,
            RecordTimeout
        );
        await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(mesh)
            .Request(ZLinkMessage.Empty)
            .Timeout(RecordTimeout)
            .Async();
        configure(store, actorId, spotId);
        trace.ActorId = actorId;
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        // Spec 03-spot-actor/05-spot-actor-membership §4.2 step 7: normalization runs
        // after dispatch opens when at least one request is accepted during Join.
        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        var join = client
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Timeout(RecordTimeout)
            .Async<BehaviorAck>()
            .AsTask();
        Task<BehaviorAck>? saved = null;
        try
        {
            await trace.WaitAsync("relocationRequested");
            saved = client
                .RequestToActor(actorId, new BehaviorWork("saved"))
                .Timeout(RecordTimeout)
                .Async<BehaviorAck>()
                .AsTask();
            await WaitUntilAsync(
                async () =>
                    await sourceState.Handoff._lane.RunAsync(() =>
                        sourceState.Handoff._frames.Count != 0
                    ),
                RecordTimeout
            );
            trace.ReleaseJoinHandler.TrySetResult();
            await join.WaitAsync(RecordTimeout);
        }
        finally
        {
            trace.ReleaseJoinHandler.TrySetResult();
        }

        await verify(target, inner, actorId);
        await saved!.WaitAsync(RecordTimeout);
        // The normalizing writer records its reply before it removes the target attempt.
        await WaitUntilAsync(
            () => GetTargetAttemptState(target.Runtime).Staged == 0,
            RecordTimeout
        );
        await WaitForRecordedActorAuthorityAsync(
            target.Runtime,
            new ZLinkProviderLocationRepository(store),
            actorId
        );
    }

    // Recovery keeps an object only while its recorded version is still the Store version.
    private static Task WaitForRecordedSpotAuthorityAsync(
        ZLinkFrameworkRuntime runtime,
        IZLinkLocationRepository repository,
        string spotId
    ) =>
        WaitForRecordedAuthorityAsync(
            repository,
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
            async () =>
                runtime
                    .GetSpotNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Spots.SingleOrDefault(activation => activation.SpotId == spotId)
                    is { } spot
                    ? await runtime.LocationLifecycle!.SpotLocations.ReadPreservedAuthorityAsync(
                        spot
                    )
                    : null
        );

    private static Task WaitForRecordedActorAuthorityAsync(
        ZLinkFrameworkRuntime runtime,
        IZLinkLocationRepository repository,
        string actorId
    )
    {
        Assert.True(runtime.TryGetActorState(actorId, out var actor));
        return WaitForRecordedAuthorityAsync(
            repository,
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
            () => runtime.LocationLifecycle!.ActorOwnership.ReadPreservedAuthorityAsync(actor)
        );
    }

    private static Task WaitForRecordedAuthorityAsync(
        IZLinkLocationRepository repository,
        ZLinkAuthorityKey key,
        Func<ValueTask<ZLinkAuthoritySnapshot?>> readRecorded
    ) =>
        WaitUntilAsync(async () =>
            await repository.ReadAuthorityAsync(key)
                is ZLinkAuthorityReadResult.Found { Snapshot: { Relocation: null } current }
            && (await readRecorded())?.StoreVersion == current.StoreVersion
        );
}

internal sealed record CaptureInstanceSpotRequest;

internal sealed class CaptureInstanceSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
{
    internal const string StableType = "capture-instance";
    public IZLinkInstanceSpotContext Context { get; } = context;
}

internal sealed class CaptureInstanceSpotHandler
    : IZLinkSpotRequestHandler<CaptureInstanceSpot, CaptureInstanceSpotRequest, string>
{
    public ValueTask<string> HandleAsync(
        CaptureInstanceSpot spot,
        IZLinkMessageContext context,
        CaptureInstanceSpotRequest request,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(spot.Context.SpotId);
}
