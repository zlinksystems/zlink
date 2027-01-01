using Systems.Zlink;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class ActorCreateCommandRuntimeTests
{
    [Fact]
    public void SameProcessObjectServerRemainsEligibleForActorAndUserSpotPlacement()
    {
        var rid = RoutingId.From("same-process-server");
        var descriptor = new ZLinkMeshNodeDescriptor(
            "objects",
            rid,
            7,
            1,
            "inproc://same-process-server",
            new Dictionary<string, int>(),
            "test",
            "owner",
            3,
            DateTimeOffset.UtcNow
        )
        {
            State = ZLinkFrameworkRuntimeState.Serving,
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "same-process-entry",
            PlacementWeight = 100,
            ObjectCapabilities =
            [
                new(
                    ZLinkPlacementObjectKind.Actor,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0,
                    EntryAccepted: true
                ),
                new(
                    ZLinkPlacementObjectKind.UserSpot,
                    "room",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    10
                ),
            ],
            Capacity = new(
                new ZLinkPopulationCapacity(0, 0, 10),
                new ZLinkPopulationCapacity(0, 0, 10),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.UserSpot, "room", 0, 0, 10)]
            ),
        };

        Assert.True(
            ZLinkStoreLocationResolvers.HasPlacementCapacity(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "player"
            )
        );
        Assert.True(ZLinkSpotRuntimeManager.IsEligibleCandidate(descriptor, "room"));
    }

    [Fact]
    public async Task TwoNodeRejectedOperationReplaysOnlySameOperation()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "actor-command-source");
        var admission = new ZLinkDrainAdmissionGate();
        await using var target = NewNode(context, "actor-command-target", admission);
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://actor-command-source-{suffix}";
        var targetEndpoint = $"inproc://actor-command-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        var operationTarget = new RejectingTarget();
        target.SetActorCreateOperationTarget(operationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var deadline = checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds());
        var releaseFirst = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        operationTarget.HoldFirst(releaseFirst.Task);
        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "actor-1",
                "player",
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                out var firstOperation,
                TimeSpan.FromSeconds(5)
            )
        );
        await operationTarget.FirstEntered.WaitAsync(TimeSpan.FromSeconds(5));

        // Same operationId arriving while in flight coalesces into the single active execution.
        var duplicateCorrelation = new MeshOperationId(firstOperation.High, firstOperation.Low + 1);
        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "actor-1",
                "player",
                new ZLinkCreationOperationId(
                    source.RoutingId,
                    source.Status().LifecycleGeneration,
                    firstOperation.High,
                    firstOperation.Low
                ),
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                duplicateCorrelation,
                TimeSpan.FromSeconds(5)
            )
        );
        try
        {
            // Each request holds a reply lease until its response is sent.
            await WaitUntilAsync(() => admission.SnapshotActorAdmissions().ActiveCount == 2);
        }
        finally
        {
            releaseFirst.TrySetResult();
        }

        var completions = new Dictionary<MeshOperationId, MeshReceiveRecord>();
        await WaitUntilAsync(() =>
        {
            DrainCompletions(source, completions);
            return completions.ContainsKey(firstOperation)
                && completions.ContainsKey(duplicateCorrelation);
        });
        var first = completions[firstOperation];
        var coalesced = completions[duplicateCorrelation];
        Assert.Equal(ActorCreateResult.Rejected, first.ActorCreateCompletion!.Result);
        Assert.Equal(ActorCreateResult.Rejected, coalesced.ActorCreateCompletion!.Result);
        Assert.Equal(1, operationTarget.Count);

        // Once settled, transport removes the creation entry before replying so a subsequent
        // retry re-enters the target (where stored creation terminals handle Store-backed replay).
        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "actor-1",
                "player",
                new ZLinkCreationOperationId(
                    source.RoutingId,
                    source.Status().LifecycleGeneration,
                    firstOperation.High,
                    firstOperation.Low
                ),
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                firstOperation,
                TimeSpan.FromSeconds(5)
            )
        );
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var reentered = DrainCompletion(source, firstOperation);
        Assert.Equal(ActorCreateResult.Rejected, reentered.ActorCreateCompletion!.Result);
        Assert.Equal(2, operationTarget.Count);

        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "actor-1",
                "player",
                ZLinkEnvelopeCodec.DefaultContentType,
                ReadOnlyMemory<byte>.Empty,
                deadline,
                out var secondOperation,
                TimeSpan.FromSeconds(5)
            )
        );
        await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages > 0);
        var second = DrainCompletion(source, secondOperation);
        Assert.Equal(ActorCreateResult.Rejected, second.ActorCreateCompletion!.Result);
        Assert.NotEqual(firstOperation, secondOperation);
        Assert.Equal(3, operationTarget.Count);
    }

    [Fact]
    public async Task TwoNodeDestroyCarriesExactActorAndAuthorityFences()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "actor-destroy-source");
        await using var target = NewNode(context, "actor-destroy-target");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://actor-destroy-source-{suffix}";
        var targetEndpoint = $"inproc://actor-destroy-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        var operationTarget = new DestroyingTarget();
        target.SetActorDestroyOperationTarget(operationTarget);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var actor = new ActorRef("actor-27", 17, "mesh", target.RoutingId);
        var targetGeneration = target.Status().LifecycleGeneration;
        await source.SendActorDestroyAsync(actor, targetGeneration, 23, 29, CancellationToken.None);
        var received = await operationTarget.Received.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(actor, received.Actor);
        Assert.Equal(target.RoutingId, received.TargetNodeRid);
        Assert.Equal(targetGeneration, received.TargetNodeGeneration);
        Assert.Equal(29UL, received.OwnerLeaseGeneration);
        Assert.Equal(23UL, received.AuthorityOwnerGeneration);
    }

    private static ZLinkManagedMeshNode NewNode(
        IContext context,
        string rid,
        ZLinkDrainAdmissionGate? admission = null
    )
    {
        var node = new ZLinkManagedMeshNode(context, "mesh", drainAdmission: admission);
        node.SetRoutingId(RoutingId.From(rid));
        return node;
    }

    private static Dictionary<MeshOperationId, MeshReceiveRecord> DrainCompletions(
        ZLinkManagedMeshNode node,
        Dictionary<MeshOperationId, MeshReceiveRecord>? target = null
    )
    {
        var results = target ?? new Dictionary<MeshOperationId, MeshReceiveRecord>();
        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
        for (var index = 0; index < ready.Count; index++)
        {
            using var claim = ready.TakeClaim(index);
            using var received = new MeshReceiveBatch();
            while (claim.Receive(received, RecvFlags.DontWait))
                for (var record = 0; record < received.Count; record++)
                    if (received[record].Kind == MeshRecordKind.Completion)
                        results[received[record].OperationId] = received[record];
        }
        return results;
    }

    private static MeshReceiveRecord DrainCompletion(
        ZLinkManagedMeshNode node,
        MeshOperationId operationId
    ) =>
        DrainCompletions(node).TryGetValue(operationId, out var completion)
            ? completion
            : throw new InvalidOperationException("Actor completion was not queued.");

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition())
            await Task.Delay(10, timeout.Token);
    }

    private sealed class RejectingTarget : IActorCreateOperationTarget
    {
        private readonly TaskCompletionSource _firstEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private Task? _firstHold;

        public int Count { get; private set; }
        public Task FirstEntered => _firstEntered.Task;

        public void HoldFirst(Task hold) => _firstHold = hold;

        public async ValueTask<ActorCreateOperationTerminal> CreateAsync(
            ActorCreateOperation operation,
            CancellationToken cancellationToken
        )
        {
            var count = ++Count;
            if (count == 1 && _firstHold is { } hold)
            {
                _firstEntered.TrySetResult();
                await hold.ConfigureAwait(false);
            }
            return new ActorCreateOperationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(
                    ActorCreateResult.Rejected,
                    new ActorRef(operation.ActorId, (ulong)count, "mesh", operation.TargetNodeRid)
                )
            );
        }
    }

    private sealed class DestroyingTarget : IActorDestroyOperationTarget
    {
        public TaskCompletionSource<ActorDestroyOperation> Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<bool> DestroyAsync(
            ActorDestroyOperation operation,
            CancellationToken cancellationToken
        )
        {
            Received.SetResult(operation);
            return ValueTask.FromResult(true);
        }
    }
}
