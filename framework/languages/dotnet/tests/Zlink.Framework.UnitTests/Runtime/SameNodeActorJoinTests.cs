using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeferredJoin_ReleasesClaimBeforeOpeningTheNextActorTurn(bool callbackFails)
    {
        var timeout = TimeSpan.FromSeconds(5);
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        var callback = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ZLinkActorSerialExecutor.BarrierReservation? nextClaim = null;
        ZLinkActorRuntimeState? state = null;
        var actor = RegisterProbeActor(runtime, actorRef);
        var receiverMeshName = actor.Context.MeshName;
        try
        {
            state = runtime.GetOrCreateActorState(actor.ActorId);
            actor.JoinCompletionCallback = async () =>
            {
                await callback.Task;
                if (callbackFails)
                    throw new InvalidOperationException("Controlled Join completion failure.");
            };
            var join = new ZLinkDeferredActorJoin(
                runtime,
                state,
                actor,
                actor.Context.MeshName,
                actorRef.Generation,
                null,
                ZLinkMessage.Empty,
                timeout
            );
            join.ReserveBarrier();

            // Observe the actual mailbox release boundary without changing its state.
            // Running this observer as soon as it is queued fixes the scheduling
            // order that a second worker may otherwise win only intermittently.
            var released = join._barrier!.Released;
            var nextTurn = released.ContinueWith(
                _ => nextClaim = state.ReserveDeferredJoinBarrier(receiverMeshName, out var target),
                CancellationToken.None,
                TaskContinuationOptions.None,
                new JoinClaimBoundaryScheduler()
            );
            join.Activate();
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await actor.JoinCompletion.Task.WaitAsync(timeout)
            );
            Assert.Throws<ZLinkFrameworkException>(() =>
                state.ReserveDeferredJoinBarrier(receiverMeshName, out _)
            );
            Assert.False(nextTurn.IsCompleted);
            callback.SetResult();
            await nextTurn.WaitAsync(timeout);
            Assert.NotNull(nextClaim);
            Assert.Throws<ZLinkFrameworkException>(() =>
                state.ReserveDeferredJoinBarrier(receiverMeshName, out _)
            );
        }
        finally
        {
            callback.TrySetResult();
            if (nextClaim is not null)
            {
                nextClaim.Discard();
                _ = state!.Handoff.EndDeferredJoinCapture();
                state.ReleaseDeferredJoinBarrier(receiverMeshName);
            }
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class JoinClaimBoundaryScheduler : TaskScheduler
    {
        protected override IEnumerable<Task>? GetScheduledTasks() => [];

        protected override void QueueTask(Task task) => TryExecuteTask(task);

        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) =>
            TryExecuteTask(task);
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, true)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, true)]
    public async Task DeferredJoin_FromTransferredDurableHandler_CompletesBeforeNextActorWork(
        ZLinkUserSpotExecutionMode executionMode,
        bool sameSpot
    )
    {
        var observationTimeout = TimeSpan.FromSeconds(5);
        using var flowListener = Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY")
            is { } flowDirectory
            ? new TestHostMessageFlowListener(
                Path.Combine(flowDirectory, $"deferred-join-{Guid.NewGuid():N}.flow")
            )
            : null;
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal,
            userSpotType: typeof(DurableJoinSpot),
            userSpotExecutionMode: executionMode
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var source = await runtime.CreateAsync<DurableJoinSpot>();
            var target = sameSpot ? source : await runtime.CreateAsync<DurableJoinSpot>();
            Assert.IsType<ZLinkActorJoinResult.Accepted>(
                await runtime.JoinActorAsync(source.Spot.SpotId, actor, ZLinkMessage.Empty, default)
            );
            var sourceSpot = Assert.IsType<DurableJoinSpot>(state.LiveActivation!.Spot);
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            using var incoming = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(actorRef, "join", target.Spot.SpotId, 91, 1)
            );
            var transferred = ZLinkActorHandoffFrames.Capture(incoming[0], 0);
            var prefix = state.AdmitDurablePrefix([
                new ZLinkActorDurableRecord(async ct =>
                {
                    using var dispatch = state.EnterDispatch();
                    await pipeline.DispatchOwnedFrameAsync(
                        ZLinkActorHandoffFrames.Restore(actorRef, [transferred]),
                        null,
                        ct
                    );
                }),
            ]);
            await sourceSpot.Registered.Task.WaitAsync(observationTimeout);
            Assert.False(actor.JoinCompletion.Task.IsCompleted);
            Assert.Equal(source.Spot.SpotId, actor.Context.SpotId);
            var next = state
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Assert.True(actor.JoinCompletion.Task.IsCompletedSuccessfully);
                        Assert.Equal(target.Spot.SpotId, actor.Context.SpotId);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            sourceSpot.Release.SetResult();
            await Task.WhenAll(prefix).WaitAsync(observationTimeout);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await actor.JoinCompletion.Task.WaitAsync(observationTimeout)
            );
            await next.WaitAsync(observationTimeout);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task SameNodeJoin_DeferredActorsUseTargetLifecycleGate(
        ZLinkUserSpotExecutionMode executionMode
    )
    {
        var timeout = TimeSpan.FromSeconds(5);
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(SerializedJoinSpot),
            userSpotExecutionMode: executionMode
        );
        SerializedJoinSpot? targetSpot = null;
        try
        {
            var first = RegisterProbeActor(runtime, actorRef);
            var secondRef = actorRef with { ActorId = "actor-b" };
            var locations = runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
            secondRef = await CreateTrackedLocalActorOwnershipAsync(
                locations.Store,
                locations.OwnerToken,
                runtime.Services.GetRequiredService<ZLinkLocationLifecycle>().ActorOwnership,
                secondRef,
                CancellationToken.None
            );
            var second = RegisterProbeActor(runtime, secondRef);
            var source = await runtime.CreateAsync<SerializedJoinSpot>();
            var target = await runtime.CreateAsync<SerializedJoinSpot>();
            targetSpot = Assert.IsType<SerializedJoinSpot>(
                Assert
                    .Single(
                        runtime.GetSpotNodeRuntime("entry").Spots,
                        item => item.SpotId == target.Spot.SpotId
                    )
                    .Spot
            );
            foreach (var actor in new[] { first, second })
                Assert.IsType<ZLinkActorJoinResult.Accepted>(
                    await runtime.JoinActorAsync(
                        source.Spot.SpotId,
                        actor,
                        ZLinkMessage.Empty,
                        default
                    )
                );
            targetSpot.BlockAdmission = true;

            RegisterJoin(first);
            await targetSpot.FirstAdmission.Task.WaitAsync(timeout);
            RegisterJoin(second);
            // Hold the first callback while the second barrier submits to the same target.
            await Task.WhenAny(
                targetSpot.Overlapped.Task,
                Task.Delay(TimeSpan.FromMilliseconds(100))
            );
            targetSpot.Release.TrySetResult();
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await first.JoinCompletion.Task.WaitAsync(timeout)
            );
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await second.JoinCompletion.Task.WaitAsync(timeout)
            );
            Assert.False(targetSpot.Overlapped.Task.IsCompleted);
            Assert.Equal(2, targetSpot.AdmissionCount);
            Assert.Equal(2, targetSpot.JoinedCount);
            Assert.Equal(target.Spot.SpotId, first.Context.SpotId);
            Assert.Equal(target.Spot.SpotId, second.Context.SpotId);

            void RegisterJoin(ProbeActor actor)
            {
                using var handler = ZLinkDeferredActorJoinHandlerScope.Open();
                actor.Context.JoinSpot(target.Spot.SpotId, ZLinkMessage.Empty).Defer();
                handler.Complete();
            }
        }
        finally
        {
            targetSpot?.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task DeferredJoin_JoinedActorCanLeaveForEntrySpot()
    {
        var timeout = TimeSpan.FromSeconds(5);
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(SerializedJoinSpot)
        );
        var actor = RegisterProbeActor(runtime, actorRef);
        var state = runtime.GetOrCreateActorState(actor.ActorId);
        var target = await runtime.CreateAsync<SerializedJoinSpot>();
        var spot = Assert.IsType<SerializedJoinSpot>(
            Assert
                .Single(
                    runtime.GetSpotNodeRuntime("entry").Spots,
                    s => s.SpotId == target.Spot.SpotId
                )
                .Spot
        );
        var completions = 0;
        actor.JoinCompletionCallback = () =>
        {
            Interlocked.Increment(ref completions);
            return ValueTask.CompletedTask;
        };
        spot.BlockAdmission = true;
        spot.AfterLeave = () =>
        {
            var error = Assert.Throws<ZLinkFrameworkException>(state.ReserveMembershipTransition);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        };
        try
        {
            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                actor.Context.JoinSpot(target.Spot.SpotId, ZLinkMessage.Empty).Defer();
                handler.Complete();
            }
            await spot.FirstAdmission.Task.WaitAsync(timeout);
            var pending = Assert.Throws<ZLinkFrameworkException>(state.ReserveMembershipTransition);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, pending.Kind);
            var next = state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, default).AsTask();
            spot.Release.SetResult();
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await actor.JoinCompletion.Task.WaitAsync(timeout)
            );
            await next.WaitAsync(timeout);
            await spot.Left.Task.WaitAsync(timeout);
            Assert.Null(state.LiveActivation);
            Assert.Equal(1, completions);
            state.ReserveMembershipTransition();
            state.ReleaseMembershipTransition();
        }
        finally
        {
            spot.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class SerializedJoinSpot(IZLinkSpotContext context) : IZLinkSpot<ProbeActor>
    {
        private int _activeAdmissions;
        public IZLinkSpotContext Context { get; } = context;
        public bool BlockAdmission { get; set; }
        public Action? AfterLeave { get; set; }
        public TaskCompletionSource Left { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int AdmissionCount { get; private set; }
        public int JoinedCount { get; private set; }
        public TaskCompletionSource FirstAdmission { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Overlapped { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            if (Interlocked.Increment(ref _activeAdmissions) > 1)
                Overlapped.TrySetResult();
            try
            {
                AdmissionCount++;
                FirstAdmission.TrySetResult();
                if (BlockAdmission)
                    await Release.Task.WaitAsync(cancellationToken);
                return ZLinkSpotActorJoinResult.Accept();
            }
            finally
            {
                Interlocked.Decrement(ref _activeAdmissions);
            }
        }

        public async ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        )
        {
            JoinedCount++;
            if (AfterLeave is { } afterLeave)
            {
                try
                {
                    await Context.LeaveActorAsync(actor, cancellationToken);
                    afterLeave();
                    Left.SetResult();
                }
                catch (Exception error)
                {
                    Left.SetException(error);
                    throw;
                }
            }
        }

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class DurableJoinSpot(IZLinkSpotContext context) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;
        public TaskCompletionSource Registered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Configure() => Context.Handlers.AddHandler<DurableJoinHandler>("join");

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class DurableJoinHandler
        : IZLinkSpotActorRequestHandler<DurableJoinSpot, ProbeActor, string, ProbeReply>
    {
        public async ValueTask<ProbeReply> HandleAsync(
            DurableJoinSpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            actor.Context.JoinSpot(request, ZLinkMessage.Empty).Defer();
            spot.Registered.SetResult();
            await spot.Release.Task.WaitAsync(cancellationToken);
            return new ProbeReply(request);
        }
    }

    [Fact]
    public async Task SameNodeJoin_PublicAndFacadeUseOneLocalPath()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, includeJoinTarget: true);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<JoinTargetSpot>();
            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                actor.Context.JoinSpot(target.Spot.SpotId, ZLinkMessage.Empty).Defer();
                handler.Complete();
            }
            var completion = await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion);
            Assert.Null(node.ActorJoinSubmittedParts);

            var resolved = await runtime.JoinActorAsync(
                target.Spot.SpotId,
                actor,
                ZLinkMessage.Empty,
                CancellationToken.None
            );
            Assert.IsType<ZLinkActorJoinResult.Accepted>(resolved);
            Assert.Null(node.ActorJoinSubmittedParts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SameNodeJoin_ResolvesOwnerBeforeSelectingTheLocalPath(
        bool publishDuringResolution
    )
    {
        const string spotId = "join-resolved-local";
        ResolvingJoinStore? store = null;
        var transportRequests = 0;
        var node = new CapturingSpotNode
        {
            SpotRequestHandler = _ =>
            {
                transportRequests++;
                throw new Xunit.Sdk.XunitException("Local Join submitted a transport request.");
            },
        };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            includeJoinTarget: true,
            locationStoreWrapper: inner => store = new ResolvingJoinStore(inner)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            if (publishDuringResolution)
            {
                Assert.DoesNotContain(
                    runtime.GetSpotNodeRuntime("entry").Spots,
                    activation => activation.SpotId == spotId
                );
                store!.BeforeReadKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                );
                store.BeforeRead = async () =>
                {
                    await runtime.GetOrCreateAsync<JoinTargetSpot>(spotId);
                };
            }
            else
                await runtime.GetOrCreateAsync<JoinTargetSpot>(spotId);

            var result = await runtime.JoinActorAsync(
                spotId,
                actor,
                ZLinkMessage.Empty,
                CancellationToken.None
            );

            Assert.IsType<ZLinkActorJoinResult.Accepted>(result);
            Assert.Equal(spotId, actor.Context.SpotId);
            Assert.Equal(publishDuringResolution ? 1 : 0, store!.ResolutionCount);
            Assert.Equal(0, transportRequests);
            Assert.Equal(0, node.NodeRequestAttempts);
            Assert.Null(node.ActorJoinSubmittedParts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class ResolvingJoinStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        public ZLinkStoreKey? BeforeReadKey { get; set; }
        public Func<ValueTask>? BeforeRead { get; set; }
        public int ResolutionCount { get; private set; }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (key == BeforeReadKey && BeforeRead is { } publish)
            {
                BeforeRead = null;
                ResolutionCount++;
                await publish();
            }
            return await inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    [Fact]
    public async Task ActorJoin_ResolvedRemoteOwnerUsesCanonicalAdmission()
    {
        CanonicalJoinSpotNode? node = null;
        var admissions = 0;
        node = new CanonicalJoinSpotNode
        {
            CanonicalActorJoinHandler = (callback, _) =>
            {
                admissions++;
                callback(
                    new ZLinkBackendActorJoinResult(
                        RequestResult.Ok,
                        1,
                        node!.CanonicalRequest.Actor with
                        {
                            NodeRid = node.CanonicalRequest.TargetNodeRid,
                        },
                        "spot-ready",
                        0,
                        0,
                        JoinedSpotGeneration: node.CanonicalRequest.TargetSpotGeneration
                    ),
                    Array.Empty<Message>()
                );
            },
        };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            includeSpotRoute: true,
            actorRelocationEnabled: true
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var result = await runtime.JoinActorAsync(
                "spot-ready",
                actor,
                ZLinkMessage.Empty,
                CancellationToken.None
            );

            Assert.IsType<ZLinkActorJoinResult.Rejected>(result);
            Assert.Equal(1, admissions);
            Assert.Equal(RoutingId.From("spot-node"), node.CanonicalRequest.TargetNodeRid);
            Assert.Empty(node.SpotRequests);
            Assert.Equal(0, node.NodeRequestAttempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SameNodeJoin_FacadeCommitsStoreAndMembershipBeforeLifecycleAndAccepted()
    {
        BlockingActorAuthorityStore? store = null;
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(ObservedLocalJoinSpot),
            locationStoreWrapper: inner => store = new BlockingActorAuthorityStore(inner)
        );
        ObservedLocalJoinSpot? spot = null;
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<ObservedLocalJoinSpot>();
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Spots,
                item => item.SpotId == target.Spot.SpotId
            );
            spot = Assert.IsType<ObservedLocalJoinSpot>(activation.Spot);
            store!.ActorAuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId);
            var join = runtime
                .JoinActorAsync(
                    target.Spot.SpotId,
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
                .AsTask();
            await store.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // One membership read and the repository's version check before CAS.
            Assert.Equal(2, Volatile.Read(ref store.ActorMetaReads));
            Assert.False(join.IsCompleted);
            Assert.Null(actor.Context.SpotId);
            Assert.Equal(0, activation.JoinedActorCount);
            Assert.False(spot.JoinedStarted.Task.IsCompleted);
            Assert.Null(node.ActorJoinSubmittedParts);

            store.Release.SetResult();
            await spot.JoinedStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(join.IsCompleted);
            Assert.Equal(target.Spot.SpotId, actor.Context.SpotId);
            Assert.Equal(1, activation.JoinedActorCount);
            var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
                )
            );
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(
                    authority.Snapshot.Payload.Span,
                    out var payload
                )
            );
            Assert.Equal(target.Spot.SpotId, payload.CurrentSpotId);

            spot.JoinedRelease.SetResult();
            var result = Assert.IsType<ZLinkActorJoinResult.Accepted>(
                await join.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(actorRef.ActorId, result.Actor.ActorId);
            Assert.Equal(actorRef.Generation, result.Actor.ObjectGeneration);
            Assert.Equal(actorRef.NodeRid, result.Actor.NodeRid);
            Assert.Equal(actorRef, runtime.GetOrCreateActorState(actor.ActorId).NativeActorRef);
            Assert.Equal(1, spot.AdmissionCount);
            Assert.Equal(1, spot.JoinedCount);
            Assert.Null(node.ActorJoinSubmittedParts);

            var repeated = Assert.IsType<ZLinkActorJoinResult.Accepted>(
                await runtime.JoinActorAsync(
                    target.Spot.SpotId,
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );
            Assert.Equal(result.Actor, repeated.Actor);
            Assert.Equal(1, spot.AdmissionCount);
            Assert.Equal(1, spot.JoinedCount);
        }
        finally
        {
            store?.Release.TrySetResult();
            spot?.JoinedRelease.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SameNodeJoin_FacadeReportsStoreFailureWithoutPublishingMembership()
    {
        BlockingActorAuthorityStore? store = null;
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(ObservedLocalJoinSpot),
            locationStoreWrapper: inner => store = new BlockingActorAuthorityStore(inner)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<ObservedLocalJoinSpot>();
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Spots,
                item => item.SpotId == target.Spot.SpotId
            );
            var spot = Assert.IsType<ObservedLocalJoinSpot>(activation.Spot);
            var failure = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "B12 Store commit failure."
            );
            store!.ActorAuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId);
            store.Failure = failure;
            var join = runtime
                .JoinActorAsync(
                    target.Spot.SpotId,
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
                .AsTask();
            await store.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            store.Release.SetResult();
            Assert.Same(failure, await Assert.ThrowsAsync<ZLinkFrameworkException>(() => join));
            Assert.Null(actor.Context.SpotId);
            Assert.Equal(0, activation.JoinedActorCount);
            Assert.Equal(0, spot.JoinedCount);
            Assert.Equal(actorRef, runtime.GetOrCreateActorState(actor.ActorId).NativeActorRef);
            Assert.Null(node.ActorJoinSubmittedParts);
        }
        finally
        {
            store?.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SameNodeJoin_FacadeKeepsCapturedDeadlineAtStoreCommit()
    {
        BlockingActorAuthorityStore? store = null;
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(ObservedLocalJoinSpot),
            locationStoreWrapper: inner => store = new BlockingActorAuthorityStore(inner)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<ObservedLocalJoinSpot>();
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Spots,
                item => item.SpotId == target.Spot.SpotId
            );
            var spot = Assert.IsType<ObservedLocalJoinSpot>(activation.Spot);
            store!.ActorAuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId);
            var deadline = DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(200);
            var join = runtime
                .JoinActorAsync(
                    target.Spot.SpotId,
                    actor,
                    ZLinkMessage.Empty,
                    operationId: null,
                    CancellationToken.None,
                    deadline
                )
                .AsTask();
            await store.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                join.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failure.Kind);
            Assert.Null(actor.Context.SpotId);
            Assert.Equal(0, activation.JoinedActorCount);
            Assert.Equal(0, spot.JoinedCount);
            Assert.Equal(actorRef, runtime.GetOrCreateActorState(actor.ActorId).NativeActorRef);
            Assert.Null(node.ActorJoinSubmittedParts);
        }
        finally
        {
            store?.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SameNodeJoin_WithoutNativeRoutingRefRejectsEntrySpotTarget()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = new ProbeActor("4510-entry-no-native-ref");
            var entrySpotId = Assert
                .IsType<ZLinkEntrySpotActivation>(
                    runtime.GetSpotNodeRuntime("entry").EntrySpotActivation
                )
                .SpotId;
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.JoinActorAsync(
                    entrySpotId,
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Equal($"Actor Join target '{entrySpotId}' is not active.", failure.Message);
            Assert.Null(node.ActorJoinSubmittedParts);
            Assert.Null(actor.Context.SpotId);
            Assert.Null(runtime.GetOrCreateActorState(actor.ActorId).NativeActorRef);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SameNodeJoin_WithoutNativeRoutingRefReportsTheLocalMissingTarget()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = new ProbeActor("b12-no-native-ref");
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.JoinActorAsync(
                    "b12-missing-target",
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Equal("Actor Join target 'b12-missing-target' is not active.", failure.Message);
            Assert.Null(node.ActorJoinSubmittedParts);
            Assert.Null(actor.Context.SpotId);
            Assert.Null(runtime.GetOrCreateActorState(actor.ActorId).NativeActorRef);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class ObservedLocalJoinSpot(IZLinkSpotContext context) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;
        public int AdmissionCount { get; private set; }
        public int JoinedCount { get; private set; }
        public TaskCompletionSource JoinedStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource JoinedRelease { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            AdmissionCount++;
            return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());
        }

        public async ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        )
        {
            JoinedCount++;
            JoinedStarted.TrySetResult();
            await JoinedRelease.Task.WaitAsync(cancellationToken);
        }

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class BlockingActorAuthorityStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        internal int ActorMetaReads;
        public ZLinkAuthorityKey? ActorAuthorityKey { get; set; }
        public Exception? Failure { get; set; }
        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (
                ActorAuthorityKey is { } actor
                && key == ZLinkProviderLocationRepository.AuthorityMetaKey(actor)
            )
                Interlocked.Increment(ref ActorMetaReads);
            return inner.ReadAsync(key, cancellationToken);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                ActorAuthorityKey is { } key
                && request.Mutations.Any(mutation =>
                    mutation is ZLinkStoreMutation.Put put
                    && put.Key == ZLinkProviderLocationRepository.AuthorityMetaKey(key)
                )
            )
            {
                Started.TrySetResult();
                await Release.Task.WaitAsync(cancellationToken);
                if (Failure is not null)
                    throw Failure;
            }
            return await inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
