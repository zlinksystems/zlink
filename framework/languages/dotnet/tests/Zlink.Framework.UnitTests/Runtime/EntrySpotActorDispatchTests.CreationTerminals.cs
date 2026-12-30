using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData("reject")]
    [InlineData("accept-replay")]
    [InlineData("active-without-local-spot")]
    [InlineData("deadline-after-prepare")]
    [InlineData("late-accept")]
    [InlineData("late-accept-after-discard")]
    [InlineData("late-accept-discard-retry")]
    [InlineData("cancel")]
    [InlineData("before-callback")]
    [InlineData("pre-cancel")]
    [InlineData("fence")]
    [InlineData("callback-exception")]
    [InlineData("unencodable-accept")]
    [InlineData("unencodable-reject")]
    public async Task UserSpotCreationUsesFencedTerminalOrAbort(string exit)
    {
        var node = new CapturingSpotNode();
        if (exit == "late-accept-discard-retry")
        {
            var disposeAttempts = 0;
            node.CreatedSpotFactory = () =>
                new CapturingSpot
                {
                    DisposeHandler = () =>
                        Interlocked.Increment(ref disposeAttempts) == 1
                            ? ValueTask.FromException(
                                new InvalidOperationException("first native dispose failed")
                            )
                            : ValueTask.CompletedTask,
                };
        }
        IZLinkLocationRepository store = null!;
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var acceptedLate = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var callbackException = new InvalidOperationException("User Spot callback failed.");
        var callbacks = 0;
        var probe = new BlockingSpotCreateProbe
        {
            Create = async token =>
            {
                callbacks++;
                if (exit == "unencodable-accept")
                    return ZLinkSpotCreateResponse.Accept(UnencodableReply());
                if (exit == "unencodable-reject")
                    return ZLinkSpotCreateResponse.Reject(UnencodableReply());
                if (exit == "callback-exception")
                    throw callbackException;
                if (exit == "cancel")
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                if (exit == "deadline-after-prepare")
                    await released.Task;
                if (
                    exit
                    is "late-accept"
                        or "late-accept-after-discard"
                        or "late-accept-discard-retry"
                )
                {
                    await released.Task;
                    acceptedLate.SetResult();
                }
                return
                    exit
                        is "accept-replay"
                            or "late-accept"
                            or "late-accept-after-discard"
                            or "late-accept-discard-retry"
                            or "deadline-after-prepare"
                    ? ZLinkSpotCreateResponse.Accept()
                    : ZLinkSpotCreateResponse.Reject("denied");
            },
        };
        const string spotId = "creation-terminal-spot";
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        EntrySpotGateTests.AbortGateStore? gate = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            blockingCreateProbe: probe,
            locationStoreCapture: repository => store = repository,
            locationStoreWrapper: inner =>
                exit == "deadline-after-prepare"
                    ? gate = new EntrySpotGateTests.AbortGateStore(
                        inner,
                        ZLinkProviderLocationRepository.AuthorityMetaKey(key)
                    )
                    : inner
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
            var request = new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.UserSpot,
                key,
                stableType,
                ReadOnlyMemory<byte>.Empty,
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
            ZLinkObjectReservation? reservation = null;
            if (exit is "active-without-local-spot" or "fence")
                reservation = Assert
                    .IsType<ZLinkObjectReserveResult.Reserved>(await store.ReserveAsync(request))
                    .Reservation;
            var operation = new UserSpotCreateOperation(
                1,
                new MeshOperationId(1, 1),
                RoutingId.From("creation-source"),
                1,
                spotId,
                stableType,
                checked(
                    (ulong)
                        DateTimeOffset
                            .UtcNow.AddSeconds(
                                exit == "deadline-after-prepare" ? 2
                                : exit
                                    is "late-accept"
                                        or "late-accept-after-discard"
                                        or "late-accept-discard-retry"
                                    ? 0.3
                                : 5
                            )
                            .ToUnixTimeMilliseconds()
                ),
                node.RoutingId,
                descriptor.LifecycleGeneration,
                ZLinkEnvelopeCodec.DefaultContentType,
                "{}"u8.ToArray()
            );
            var operationId = new ZLinkCreationOperationId(operation.SourceNodeRid, 1, 1, 1);
            var target = node.UserSpotOperationTarget!;
            using var cancellation = new CancellationTokenSource();
            switch (exit)
            {
                case "accept-replay":
                case "active-without-local-spot":
                    var created = new UserSpotCreateCompletion(
                        UserSpotCreateResult.Created,
                        spotId,
                        reservation?.ObjectGeneration ?? 1UL
                    );
                    if (exit == "accept-replay")
                    {
                        var accepted = await target.CreateAsync(operation, cancellation.Token);
                        var acceptedCompletion = Assert.IsType<UserSpotCreateCompletion>(
                            accepted.Completion
                        );
                        Assert.Equal(created.Result, acceptedCompletion.Result);
                        Assert.Equal(created.SpotId, acceptedCompletion.SpotId);
                        created = acceptedCompletion;
                    }
                    else
                    {
                        var readyPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
                            new(
                                ZLinkUserSpotAuthorityState.Ready,
                                stableType,
                                spotId,
                                owner.OwnerId,
                                checked((ulong)owner.LeaseGeneration),
                                "entry",
                                node.RoutingId,
                                descriptor.LifecycleGeneration
                            )
                        );
                        Assert.IsType<ZLinkObjectCommitResult.Committed>(
                            await store.CommitAsync(
                                reservation!,
                                readyPayload,
                                DateTimeOffset.UtcNow.AddSeconds(5)
                            )
                        );
                        Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                            await store.ReadCreationTerminalAsync(operationId)
                        );
                    }
                    var restartedTarget = new ZLinkUserSpotOperationTarget(
                        store,
                        runtime.GetSpotNodeRuntime("entry").Catalog,
                        node,
                        registration,
                        runtime.Registration.Codecs,
                        runtime.Services.GetRequiredService<ZLinkLocationLifecycle>()
                    );
                    if (exit == "active-without-local-spot")
                    {
                        var staleActive = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                            restartedTarget
                                .CreateAsync(operation with { Correlation = 2 }, cancellation.Token)
                                .AsTask()
                        );
                        Assert.Equal(
                            (int)Pb.FrameworkErrorCode.SpotMoving,
                            staleActive.FrameworkFailureCode
                        );
                        Assert.Empty(node.CreatedSpots);
                        Assert.False(probe.Started.Task.IsCompleted);
                        return;
                    }
                    Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    var acceptedReplay = await restartedTarget.CreateAsync(
                        operation with
                        {
                            Correlation = 2,
                        },
                        cancellation.Token
                    );
                    Assert.Equal(created, acceptedReplay.Completion);
                    Assert.Single(node.CreatedSpots);
                    var replaced = operation with
                    {
                        TargetNodeGeneration = descriptor.LifecycleGeneration + 1,
                    };
                    var mismatch = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        restartedTarget.CreateAsync(replaced, cancellation.Token).AsTask()
                    );
                    Assert.Equal(
                        (int)Pb.FrameworkErrorCode.RouteNotConnected,
                        mismatch.FrameworkFailureCode
                    );
                    return;
                case "deadline-after-prepare":
                    var admission = runtime.GetMeshNodeRuntime("entry").ActivationAdmission;
                    var pending = target.CreateAsync(operation, cancellation.Token).AsTask();
                    try
                    {
                        await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        var deadline = checked((long)operation.DeadlineUnixMs);
                        long now;
                        while ((now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()) < deadline)
                            await Task.Delay(TimeSpan.FromMilliseconds(deadline - now));
                        released.TrySetResult();
                        await gate!.AbortApplied.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(1, Assert.Single(node.CreatedSpots).DisposeCount);
                        Assert.Equal(1, admission.Active);
                    }
                    finally
                    {
                        released.TrySetResult();
                        gate!.ReleaseAbort.TrySetResult();
                    }
                    var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => pending);
                    Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failure.Kind);
                    Assert.Equal(0, admission.Active);
                    break;
                case "late-accept":
                case "late-accept-after-discard":
                case "late-accept-discard-retry":
                    await AssertDeadlineAbortsBeforeLateAcceptAsync(
                        () => target.CreateAsync(operation, cancellation.Token).AsTask(),
                        cancellation,
                        operation.DeadlineUnixMs,
                        probe.Started.Task,
                        released,
                        acceptedLate.Task,
                        store,
                        key,
                        beforeRelease: exit
                            is "late-accept-after-discard"
                                or "late-accept-discard-retry"
                            ? async ct =>
                            {
                                while (Assert.Single(node.CreatedSpots).DisposeCount < 1)
                                    await Task.Delay(10, ct);
                            }
                            : null
                    );
                    Assert.Null(
                        await runtime.GetSpotNodeRuntime("entry").Catalog.GetAsync(spotId, default)
                    );
                    using (var waitDispose = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
                    {
                        while (Assert.Single(node.CreatedSpots).DisposeCount < 1)
                            await Task.Delay(10, waitDispose.Token);
                        if (exit is "late-accept-after-discard" or "late-accept-discard-retry")
                        {
                            var lateAdmission = runtime
                                .GetMeshNodeRuntime("entry")
                                .ActivationAdmission;
                            while (lateAdmission.Active > 0)
                                await Task.Delay(10, waitDispose.Token);
                        }
                    }
                    Assert.Equal(
                        exit == "late-accept-discard-retry" ? 2 : 1,
                        Assert.Single(node.CreatedSpots).DisposeCount
                    );
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    break;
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
                    Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, missingFactory.Kind);
                    Assert.Equal(
                        (int)Pb.FrameworkErrorCode.RouteNotConnected,
                        missingFactory.FrameworkFailureCode
                    );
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
                        (int)Pb.FrameworkErrorCode.SpotMoving,
                        moving.FrameworkFailureCode
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    return;
                case "callback-exception":
                    var localTarget = Assert.IsType<ZLinkUserSpotOperationTarget>(target);
                    var localFailure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                        localTarget
                            .CreateAsync(
                                operation,
                                cancellation.Token,
                                preserveApplicationException: true
                            )
                            .AsTask()
                    );
                    Assert.Same(callbackException, localFailure);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    var failedReplay = await target.CreateAsync(
                        operation with
                        {
                            Correlation = 2,
                        },
                        cancellation.Token
                    );
                    Assert.Equal(RequestResult.InternalError, failedReplay.Result);
                    Assert.Equal(Pb.FrameworkErrorCode.SpotCreateFailed, failedReplay.FailureCode);
                    Assert.Null(failedReplay.Completion);
                    Assert.Equal(1, Assert.Single(node.CreatedSpots).DisposeCount);
                    break;
                case "unencodable-accept":
                case "unencodable-reject":
                    UserSpotOperationTerminal? refused = null;
                    var refusal = await Record.ExceptionAsync(async () =>
                        refused = await target.CreateAsync(operation, cancellation.Token)
                    );
                    Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                        await store.ReadAuthorityAsync(key)
                    );
                    Assert.Null(refusal);
                    Assert.Equal(RequestResult.InternalError, refused!.Result);
                    Assert.Equal(Pb.FrameworkErrorCode.SpotCreateFailed, refused.FailureCode);
                    var refusedReplay = await target.CreateAsync(
                        operation with
                        {
                            Correlation = 2,
                        },
                        cancellation.Token
                    );
                    Assert.Equal(refused, refusedReplay);
                    Assert.Equal(1, callbacks);
                    Assert.Equal(1, Assert.Single(node.CreatedSpots).DisposeCount);
                    Assert.Null(
                        await runtime.GetSpotNodeRuntime("entry").Catalog.GetAsync(spotId, default)
                    );
                    break;
            }

            if (exit == "cancel")
            {
                using var waitAbort = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                while (
                    await store.ReadAuthorityAsync(key, waitAbort.Token)
                    is ZLinkAuthorityReadResult.Found
                )
                    await Task.Delay(10, waitAbort.Token);
            }
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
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
    [InlineData("late-accept")]
    [InlineData("late-accept-after-discard")]
    [InlineData("late-accept-discard-retry")]
    [InlineData("entry-unaccepted")]
    [InlineData("callback-exception")]
    [InlineData("unencodable-accept")]
    [InlineData("unencodable-reject")]
    [InlineData("reject-send")]
    [InlineData("reject-unreliable")]
    [InlineData("reject-disconnect")]
    public async Task ActorCreationUsesFencedTerminalOrAbort(string exit)
    {
        const string actorId = "creation-terminal-actor";
        var rejects = exit.StartsWith("reject-", StringComparison.Ordinal);
        var unencodable = exit.StartsWith("unencodable-", StringComparison.Ordinal);
        ZLinkFrameworkRuntime runtime = null!;
        IZLinkBoundSession? retainedBoundSession = null;
        var node = new CapturingSpotNode();
        if (exit == "late-accept-discard-retry")
        {
            var disposeAttempts = 0;
            node.CreatedSpotFactory = () =>
                new CapturingSpot
                {
                    DisposeHandler = () =>
                        Interlocked.Increment(ref disposeAttempts) == 1
                            ? ValueTask.FromException(
                                new InvalidOperationException("first native dispose failed")
                            )
                            : ValueTask.CompletedTask,
                };
        }
        IZLinkLocationRepository store = null!;
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var acceptedLate = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var probe = new BlockingSpotCreateProbe
        {
            Create = async token =>
            {
                if (exit == "unencodable-accept")
                    return ZLinkSpotCreateResponse.Accept(UnencodableReply());
                if (exit == "unencodable-reject")
                    return ZLinkSpotCreateResponse.Reject(UnencodableReply());
                if (rejects)
                {
                    Assert.True(runtime.TryGetActorState(actorId, out var staged));
                    retainedBoundSession = Assert
                        .IsAssignableFrom<IZLinkActor>(staged.Actor)
                        .Context.BoundSession;
                    return ZLinkSpotCreateResponse.Reject("denied");
                }
                if (exit == "callback-exception")
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Application rejected its dependency."
                    );
                if (exit == "late-accept")
                {
                    await released.Task;
                    acceptedLate.SetResult();
                }
                else
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return ZLinkSpotCreateResponse.Accept();
            },
        };
        (runtime, _) = await CreateStartedRuntimeAsync(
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
            const string stableType = "probe";
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var request = new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.Actor,
                key,
                stableType,
                ReadOnlyMemory<byte>.Empty,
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
            if (exit == "fence")
                Assert.IsType<ZLinkObjectReserveResult.Reserved>(await store.ReserveAsync(request));
            var operation = new ActorCreateOperation(
                1,
                new MeshOperationId(1, 1),
                RoutingId.From("creation-source"),
                1,
                actorId,
                stableType,
                checked(
                    (ulong)
                        DateTimeOffset
                            .UtcNow.AddSeconds(exit == "late-accept" ? 0.3 : 5)
                            .ToUnixTimeMilliseconds()
                ),
                node.RoutingId,
                descriptor.LifecycleGeneration,
                ZLinkEnvelopeCodec.DefaultContentType,
                "{}"u8.ToArray()
            );
            var operationId = new ZLinkCreationOperationId(operation.SourceNodeRid, 1, 1, 1);
            var target = node.ActorCreateOperationTarget!;
            using var cancellation = new CancellationTokenSource();
            switch (exit)
            {
                case "late-accept":
                    await AssertDeadlineAbortsBeforeLateAcceptAsync(
                        () => target.CreateAsync(operation, cancellation.Token).AsTask(),
                        cancellation,
                        operation.DeadlineUnixMs,
                        probe.Started.Task,
                        released,
                        acceptedLate.Task,
                        store,
                        key
                    );
                    Assert.False(
                        runtime.TryGetActorState(actorId, out var staged)
                            && staged.Actor is not null
                    );
                    break;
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
                        (int)Pb.FrameworkErrorCode.ActorLocationStale,
                        stale.FrameworkFailureCode
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operationId)
                    );
                    return;
                case "entry-unaccepted":
                    var unavailable = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        target.CreateAsync(operation, cancellation.Token).AsTask()
                    );
                    Assert.Equal(
                        (int)Pb.FrameworkErrorCode.RouteNotConnected,
                        unavailable.FrameworkFailureCode
                    );
                    Assert.False(probe.Started.Task.IsCompleted);
                    break;
                case "reject-send":
                case "reject-unreliable":
                case "reject-disconnect":
                    var rejected = await target.CreateAsync(operation, cancellation.Token);
                    Assert.Equal(
                        ActorCreateResult.Rejected,
                        Assert.IsType<ActorCreateCompletion>(rejected.Completion).Result
                    );
                    break;
                case "unencodable-accept":
                case "unencodable-reject":
                    ActorCreateOperationTerminal? refused = null;
                    var refusal = await Record.ExceptionAsync(async () =>
                        refused = await target.CreateAsync(operation, cancellation.Token)
                    );
                    Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                        await store.ReadAuthorityAsync(key)
                    );
                    Assert.Null(refusal);
                    Assert.Equal(RequestResult.InternalError, refused!.Result);
                    Assert.Equal(Pb.FrameworkErrorCode.ActorCreateFailed, refused.FailureCode);
                    Assert.False(
                        runtime.TryGetActorState(actorId, out var discarded)
                            && discarded.Actor is not null
                    );
                    break;
                case "callback-exception":
                    var failed = await target.CreateAsync(operation, cancellation.Token);
                    Assert.Equal(Pb.FrameworkErrorCode.ActorCreateFailed, failed.FailureCode);
                    break;
            }

            var retained = await store.ReadCreationTerminalAsync(operationId);
            if (rejects || unencodable || exit == "callback-exception")
                Assert.IsType<ZLinkCreationTerminalReadResult.Found>(retained);
            else
                Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(retained);
            if (exit == "cancel")
            {
                using var waitAbort = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                while (
                    await store.ReadAuthorityAsync(key, waitAbort.Token)
                    is ZLinkAuthorityReadResult.Found
                )
                    await Task.Delay(10, waitAbort.Token);
            }
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            if (rejects)
                await AssertBoundPushKindAsync(
                    Assert.IsAssignableFrom<IZLinkBoundSession>(retainedBoundSession),
                    exit["reject-".Length..],
                    ZLinkFrameworkErrorKind.NotFound
                );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task AssertDeadlineAbortsBeforeLateAcceptAsync(
        Func<Task> create,
        CancellationTokenSource cancellation,
        ulong deadlineUnixMs,
        Task started,
        TaskCompletionSource release,
        Task acceptedLate,
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        Func<CancellationToken, Task>? beforeRelease = null
    )
    {
        var deadline = DateTimeOffset.FromUnixTimeMilliseconds(checked((long)deadlineUnixMs));
        var operation = create();
        using var testTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        try
        {
            await started.WaitAsync(testTimeout.Token);
            var remaining = deadline - DateTimeOffset.UtcNow;
            cancellation.CancelAfter(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero);
            var deadlineReached = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var registration = cancellation.Token.Register(() =>
                deadlineReached.TrySetResult()
            );
            await deadlineReached.Task.WaitAsync(testTimeout.Token);
            var waitUntil = DateTimeOffset.UtcNow.AddSeconds(1);
            while (
                await store.ReadAuthorityAsync(key) is ZLinkAuthorityReadResult.Found
                && DateTimeOffset.UtcNow < waitUntil
            )
                await Task.Delay(10, testTimeout.Token);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            if (beforeRelease is not null)
                await beforeRelease(testTimeout.Token);
        }
        finally
        {
            release.TrySetResult();
            await acceptedLate.WaitAsync(TimeSpan.FromSeconds(3));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                operation.WaitAsync(TimeSpan.FromSeconds(3))
            );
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
            var response = await probe.Create!(cancellationToken);
            return new ZLinkActorCreateResponse(response.Accepted, response.Reply);
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }
}
