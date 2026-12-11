using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData("reject")]
    [InlineData("cancel")]
    [InlineData("before-callback")]
    [InlineData("pre-cancel")]
    [InlineData("fence")]
    [InlineData("invalid-envelope")]
    public async Task UserSpotCreationUsesFencedTerminalOrAbort(string exit)
    {
        var node = new CapturingSpotNode();
        IZLinkLocationRepository store = null!;
        var probe = new BlockingSpotCreateProbe
        {
            Create = async token =>
            {
                if (exit == "cancel")
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return ZLinkSpotCreateResponse.Reject("denied");
            },
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            blockingCreateProbe: probe,
            locationStoreCapture: repository => store = repository
        );
        try
        {
            var type = typeof(BlockingCreateSpot);
            var stableType = type.FullName!;
            var registration = runtime.GetMeshNodeRuntime("entry").Registration;
            if (exit != "before-callback")
                registration.SpotRelocations[stableType] = new ZLinkObjectRelocationRegistration(
                    type,
                    new ZLinkObjectPlacementOptions(),
                    PolicyKind: 0,
                    AdapterType: null,
                    AdapterInvoker: null
                );
            node.BeforeGetOrCreateSpot = null;
            var descriptor = Assert.Single(
                (await store.ListMeshNodesAsync("entry", default)).Items
            );
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            var written = await store.UpdateMeshNodeAsync(
                descriptor with
                {
                    DescriptorRevision = descriptor.DescriptorRevision + 1,
                    ObjectCapabilities = descriptor
                        .ObjectCapabilities.Where(capability =>
                            capability.ObjectKind != ZLinkPlacementObjectKind.UserSpot
                        )
                        .Append(
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.UserSpot,
                                stableType,
                                ZLinkObjectMaintenancePolicyKind.Disabled,
                                false,
                                1
                            )
                        )
                        .ToArray(),
                },
                ZLinkLocationWriteIntent.Renew
            );
            Assert.Equal(ZLinkLocationWriteStatus.Stored, written.Status);
            const string spotId = "creation-terminal-spot";
            var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
            var request = new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.UserSpot,
                key,
                stableType,
                exit == "invalid-envelope"
                    ? new byte[] { 1 }
                    : ZLinkApplicationPayloadEnvelopeCodec.Encode(
                        ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                        ZLinkEnvelopeCodec.DefaultContentType,
                        "{}"u8
                    ),
                new("entry", node.RoutingId),
                descriptor.LifecycleGeneration,
                owner,
                ZLinkUserSpotAuthorityPayloadCodec.Encode(
                    new(
                        ZLinkUserSpotAuthorityState.Creating,
                        stableType,
                        spotId,
                        owner.OwnerId,
                        checked((ulong)owner.LeaseGeneration),
                        "entry",
                        node.RoutingId,
                        descriptor.LifecycleGeneration
                    )
                ),
                new(0, 1, new(ZLinkPlacementObjectKind.UserSpot, stableType, 1))
            );
            var reservation = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(await store.ReserveAsync(request))
                .Reservation;
            var operation = new UserSpotCreateOperation(
                1,
                new MeshOperationId(1, 1),
                RoutingId.From("creation-source"),
                1,
                spotId,
                stableType,
                new(
                    exit == "fence" ? "wrong-reservation" : reservation.ReservationVersion,
                    reservation.StoreVersion,
                    reservation.ObjectGeneration,
                    reservation.AuthorityOwnerGeneration,
                    node.RoutingId,
                    descriptor.LifecycleGeneration,
                    owner.OwnerId,
                    checked((ulong)owner.LeaseGeneration),
                    1
                ),
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds())
            );
            var operationId = new ZLinkCreationOperationId(operation.SourceNodeRid, 1, 1, 1);
            var target = node.UserSpotOperationTarget!;
            using var cancellation = new CancellationTokenSource();
            switch (exit)
            {
                case "reject":
                    var rejected = await target.CreateAsync(operation, cancellation.Token);
                    Assert.Equal(
                        UserSpotCreateResult.Rejected,
                        Assert.IsType<UserSpotCreateCompletion>(rejected.Completion).Result
                    );
                    Assert.NotEmpty(rejected.ReplyParts!);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    var replay = await target.CreateAsync(
                        operation with
                        {
                            Correlation = 2,
                        },
                        cancellation.Token
                    );
                    Assert.Equal(rejected.Completion, replay.Completion);
                    Assert.Equal(
                        rejected.ReplyParts![1].ToArray(),
                        replay.ReplyParts![1].ToArray()
                    );
                    break;
                case "cancel":
                    var running = target.CreateAsync(operation, cancellation.Token).AsTask();
                    await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    cancellation.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => running);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    break;
                case "pre-cancel":
                    cancellation.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                        target.CreateAsync(operation, cancellation.Token).AsTask()
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    break;
                case "before-callback":
                    var missingFactory = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        target.CreateAsync(operation, cancellation.Token).AsTask()
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.TypeMismatch, missingFactory.Kind);
                    Assert.False(probe.Started.Task.IsCompleted);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    break;
                case "fence":
                    var moving = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        target.CreateAsync(operation, cancellation.Token).AsTask()
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, moving.Kind);
                    Assert.Equal(
                        (int)ServiceWireConstants.FrameworkErrorCode.SpotMoving,
                        moving.FrameworkFailureCode
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    Assert.NotNull(
                        await store.ReadCreationRequestAsync(reservation.ReservationVersion)
                    );
                    return;
                case "invalid-envelope":
                    var failed = await target.CreateAsync(operation, cancellation.Token);
                    Assert.Equal(
                        ServiceWireConstants.FrameworkErrorCode.SpotCreateFailed,
                        failed.FailureCode
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    break;
            }

            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            Assert.Null(await store.ReadCreationRequestAsync(reservation.ReservationVersion));
            // The same identity can reserve its slot again.
            Assert.IsType<ZLinkObjectReserveResult.Reserved>(await store.ReserveAsync(request));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("cancel")]
    [InlineData("fence")]
    [InlineData("entry-unaccepted")]
    [InlineData("callback-exception")]
    public async Task ActorCreationUsesFencedTerminalOrAbort(string exit)
    {
        var node = new CapturingSpotNode();
        IZLinkLocationRepository store = null!;
        var probe = new BlockingSpotCreateProbe
        {
            Create = async token =>
            {
                if (exit == "callback-exception")
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Application rejected its dependency."
                    );
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return ZLinkSpotCreateResponse.Accept();
            },
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: exit == "entry-unaccepted"
                ? typeof(ProbeEntrySpot)
                : typeof(CreationTerminalEntrySpot),
            blockingCreateProbe: probe,
            locationStoreCapture: repository => store = repository
        );
        try
        {
            var descriptor = Assert.Single(
                (await store.ListMeshNodesAsync("entry", default)).Items
            );
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            const string actorId = "creation-terminal-actor";
            const string stableType = "probe";
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var request = new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.Actor,
                key,
                stableType,
                ZLinkApplicationPayloadEnvelopeCodec.Encode(
                    ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                    ZLinkEnvelopeCodec.DefaultContentType,
                    "{}"u8
                ),
                new("entry", node.RoutingId),
                descriptor.LifecycleGeneration,
                owner,
                ZLinkActorAuthorityPayloadCodec.Encode(
                    new(
                        ZLinkActorAuthorityState.Creating,
                        stableType,
                        actorId,
                        descriptor.EntrySpotId!,
                        descriptor.LifecycleGeneration,
                        ZLinkSpotKind.Entry,
                        owner.OwnerId,
                        checked((ulong)owner.LeaseGeneration),
                        "entry",
                        node.RoutingId,
                        descriptor.LifecycleGeneration
                    )
                ),
                new(1, 0, null)
            );
            var reservation = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(await store.ReserveAsync(request))
                .Reservation;
            var operation = new ActorCreateOperation(
                1,
                new MeshOperationId(1, 1),
                RoutingId.From("creation-source"),
                1,
                actorId,
                stableType,
                new(
                    exit == "fence" ? "wrong-reservation" : reservation.ReservationVersion,
                    reservation.StoreVersion,
                    reservation.ObjectGeneration,
                    reservation.AuthorityOwnerGeneration,
                    node.RoutingId,
                    descriptor.LifecycleGeneration,
                    owner.OwnerId,
                    checked((ulong)owner.LeaseGeneration),
                    1
                ),
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds())
            );
            var operationId = new ZLinkCreationOperationId(operation.SourceNodeRid, 1, 1, 1);
            var target = node.ActorCreateOperationTarget!;
            using var cancellation = new CancellationTokenSource();
            switch (exit)
            {
                case "cancel":
                    var running = target.CreateAsync(operation, cancellation.Token).AsTask();
                    await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    cancellation.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => running);
                    break;
                case "fence":
                    var stale = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        target.CreateAsync(operation, cancellation.Token).AsTask()
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, stale.Kind);
                    Assert.Equal(
                        (int)ServiceWireConstants.FrameworkErrorCode.ActorLocationStale,
                        stale.FrameworkFailureCode
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    Assert.NotNull(
                        await store.ReadCreationRequestAsync(reservation.ReservationVersion)
                    );
                    return;
                case "entry-unaccepted":
                    var unavailable = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        target.CreateAsync(operation, cancellation.Token).AsTask()
                    );
                    Assert.Equal(
                        (int)ServiceWireConstants.FrameworkErrorCode.RouteNotConnected,
                        unavailable.FrameworkFailureCode
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    break;
                case "callback-exception":
                    var failed = await target.CreateAsync(operation, cancellation.Token);
                    Assert.Equal(
                        ServiceWireConstants.FrameworkErrorCode.ActorCreateFailed,
                        failed.FailureCode
                    );
                    break;
            }

            var retained = await store.ReadCreationTerminalAsync(operationId);
            if (exit == "callback-exception")
                Assert.IsType<ZLinkCreationTerminalReadResult.Found>(retained);
            else
                Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(retained);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            Assert.Null(await store.ReadCreationRequestAsync(reservation.ReservationVersion));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class CreationTerminalEntrySpot(
        IZLinkEntrySpotContext context,
        BlockingSpotCreateProbe probe
    ) : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public async ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            ProbeActor actor,
            ZLinkMessage createRequest,
            CancellationToken cancellationToken
        )
        {
            probe.Started.TrySetResult();
            await probe.Create!(cancellationToken);
            return ZLinkActorCreateResponse.Accept();
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }
}
