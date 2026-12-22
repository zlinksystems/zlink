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
