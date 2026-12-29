using System.Diagnostics;
using System.Security.Cryptography;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public Task Remote_actor_create_rejects_when_admission_was_closed_at_receipt() =>
        RunRemoteActorCreateAdmissionCaseAsync(
            rejectInCallback: false,
            closeAdmissionAfterAccept: false,
            expireAcceptedCreation: false
        );

    [Fact]
    public Task Remote_actor_create_preserves_callback_rejection_after_admission_closes() =>
        RunRemoteActorCreateAdmissionCaseAsync(
            rejectInCallback: true,
            closeAdmissionAfterAccept: false,
            expireAcceptedCreation: false
        );

    [Fact]
    public Task Accepted_remote_actor_create_resumes_after_admission_reopens() =>
        RunRemoteActorCreateAdmissionCaseAsync(
            rejectInCallback: false,
            closeAdmissionAfterAccept: true,
            expireAcceptedCreation: false
        );

    [Fact]
    public Task Accepted_remote_actor_create_deadline_expires_and_cleans_up() =>
        RunRemoteActorCreateAdmissionCaseAsync(
            rejectInCallback: false,
            closeAdmissionAfterAccept: true,
            expireAcceptedCreation: true
        );

    private async Task RunRemoteActorCreateAdmissionCaseAsync(
        bool rejectInCallback,
        bool closeAdmissionAfterAccept,
        bool expireAcceptedCreation
    )
    {
        const string actorId = "location-admission-closed";
        const string actorType = "probe";
        const string mesh = "entry";
        using var observer = new CapturingMessageFlowObserver();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var source = new ZLinkManagedMeshNode(context, mesh);
        await using var caller = new ZLinkBackendSpotNodeWrapper(source);
        await using var target = new ZLinkManagedMeshNode(context, mesh);
        source.SetRoutingId(RoutingId.From("create-caller"));
        target.SetRoutingId(RoutingId.From("entry-node"));
        const string sourceEndpoint = "inproc://create-caller";
        const string targetEndpoint = "inproc://create-target";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);

        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode
        {
            LifecycleGeneration = target.LifecycleGeneration,
            ActorLookupResult = new ZLinkBackendActorRef(RoutingId.From("seed-node"), "actor-a", 1),
        };
        if (closeAdmissionAfterAccept)
        {
            AdmissionClosingAcceptingEntrySpot.CallbackClosed = NewSignal();
            AdmissionClosingAcceptingEntrySpot.CallbackCount = 0;
        }
        CleanupObservedStore? cleanupStore = null;
        var actorDestroyed = NewSignal();
        node.DestroyHandler = (_, _) =>
        {
            actorDestroyed.TrySetResult();
            return ValueTask.CompletedTask;
        };
        ZLinkLocationRuntime? locationRuntime = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            observer,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal,
            entrySpotType: rejectInCallback ? typeof(AdmissionClosingRejectingEntrySpot)
                : closeAdmissionAfterAccept ? typeof(AdmissionClosingAcceptingEntrySpot)
                : typeof(AcceptingProbeEntrySpot),
            preseedActorOwnership: false,
            locationTimeProvider: time,
            locationStoreWrapper: inner => cleanupStore = new CleanupObservedStore(inner, actorId),
            locationRuntimeCapture: value => locationRuntime = value
        );
        try
        {
            target.SetActorCreateOperationTarget(node.ActorCreateOperationTarget!);
            target.Start();
            caller.Start();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (source.Status().AdmittedPeerCount != 1 || target.Status().AdmittedPeerCount != 1)
                await Task.Delay(10, timeout.Token);

            var store = RequireLocationStore(runtime);
            var descriptor = Assert.Single(
                (await store.ListMeshNodesAsync(mesh, default)).Items,
                value => value.Rid == target.RoutingId
            );
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            var request = ZLinkMessage.Empty.Encode(runtime.Registration.Codecs);
            var payload = ZLinkApplicationPayloadEnvelopeCodec.Encode(
                ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName,
                request.ContentType,
                request.Payload.Bytes.Span
            );
            var reservation = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await store.ReserveAsync(
                        new(
                            ZLinkPlacementObjectKind.Actor,
                            key,
                            actorType,
                            payload,
                            new ZLinkMeshNodeDescriptorKey(mesh, target.RoutingId),
                            target.LifecycleGeneration,
                            owner,
                            ZLinkActorAuthorityPayloadCodec.Encode(
                                new(
                                    ZLinkActorAuthorityState.Creating,
                                    actorType,
                                    actorId,
                                    descriptor.EntrySpotId!,
                                    target.LifecycleGeneration,
                                    ZLinkSpotKind.Entry,
                                    owner.OwnerId,
                                    checked((ulong)owner.LeaseGeneration),
                                    mesh,
                                    target.RoutingId,
                                    target.LifecycleGeneration
                                )
                            ),
                            new ZLinkCapacityVector(1, 0, null)
                        )
                    )
                )
                .Reservation;
            var fence = new ObjectReservationFence(
                reservation.ReservationVersion,
                reservation.StoreVersion,
                reservation.ObjectGeneration,
                reservation.AuthorityOwnerGeneration,
                target.RoutingId,
                target.LifecycleGeneration,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                1
            );
            var operation = new ZLinkCreationOperationId(
                source.RoutingId,
                source.LifecycleGeneration,
                1,
                2
            );

            Assert.True(runtime.IsOwnerAdmissionOpen);
            if (rejectInCallback)
            {
                node.ActorLookupResult = null;
                var (completion, reply) = await caller.CreateActorRemoteAsync(
                    target.RoutingId,
                    actorId,
                    actorType,
                    fence,
                    operation,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()),
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                );
                try
                {
                    Assert.False(runtime.IsOwnerAdmissionOpen);
                    Assert.Equal(
                        ActorCreateResult.Rejected,
                        Assert.IsType<ActorCreateCompletion>(completion).Result
                    );
                    Assert.Empty(reply);
                    Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                        await store.ReadAuthorityAsync(key)
                    );
                    var retained = Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                        await store.ReadCreationTerminalAsync(operation)
                    );
                    var terminal = ZLinkActorCreationTerminalCodec.DecodeRetained(
                        retained.Record,
                        actorId
                    );
                    Assert.Equal(
                        RequestResult.Ok,
                        ZLinkActorCreationTerminalCodec.Result(terminal)
                    );
                    Assert.False(terminal.HasFailureCode);
                    Assert.NotNull(terminal.Creation.Case3);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(reply);
                }
                return;
            }

            // Close the owner during the callback, after this create has been accepted.
            if (closeAdmissionAfterAccept)
                node.ActorLookupResult = null;
            if (!closeAdmissionAfterAccept)
            {
                time.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));
                Assert.False(runtime.IsOwnerAdmissionOpen);
            }

            var deadlineUnixMs = checked(
                (ulong)
                    DateTimeOffset
                        .UtcNow.AddMilliseconds(expireAcceptedCreation ? 1_000 : 5_000)
                        .ToUnixTimeMilliseconds()
            );
            var requestTimeout = expireAcceptedCreation
                ? TimeSpan.FromSeconds(1)
                : TimeSpan.FromSeconds(5);
            var createTask = caller
                .CreateActorRemoteAsync(
                    target.RoutingId,
                    actorId,
                    actorType,
                    fence,
                    operation,
                    deadlineUnixMs,
                    requestTimeout,
                    CancellationToken.None
                )
                .AsTask();

            if (closeAdmissionAfterAccept)
            {
                await AdmissionClosingAcceptingEntrySpot.CallbackClosed.Task.WaitAsync(
                    TimeSpan.FromSeconds(5)
                );
                Assert.False(runtime.IsOwnerAdmissionOpen);
                if (expireAcceptedCreation)
                {
                    var deadline = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        createTask
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, deadline.Kind);
                    await actorDestroyed.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.NotNull(cleanupStore);
                    await cleanupStore!.AbortCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(1, AdmissionClosingAcceptingEntrySpot.CallbackCount);
                    Assert.Single(node.CreatedActors);
                    Assert.Single(node.DestroyedActors);
                    Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                        await store.ReadAuthorityAsync(key)
                    );
                    Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                        await store.ReadCreationTerminalAsync(operation)
                    );
                    return;
                }

                Assert.False(createTask.IsCompleted);
                Assert.NotNull(locationRuntime);
                Assert.True(await locationRuntime!.RenewOwnerLeaseOnceAsync());
                var (completion, reply) = await createTask;
                try
                {
                    Assert.Equal(
                        ActorCreateResult.Created,
                        Assert.IsType<ActorCreateCompletion>(completion).Result
                    );
                    Assert.Empty(reply);
                    Assert.Single(node.CreatedActors);
                    Assert.Equal(1, AdmissionClosingAcceptingEntrySpot.CallbackCount);
                    Assert.Empty(node.DestroyedActors);
                    Assert.IsType<ZLinkAuthorityReadResult.Found>(
                        await store.ReadAuthorityAsync(key)
                    );
                    Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                        await store.ReadCreationTerminalAsync(operation)
                    );
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(reply);
                }
                return;
            }

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => createTask);

            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            Assert.Equal(ZLinkRetryAdvice.RetryAfterStateChange, failure.RetryAdvice);
            Assert.Contains($"result={(int)RequestResult.Terminated};", failure.Message);
            Assert.Equal(0, failure.FrameworkFailureCode);
            Assert.Empty(node.CreatedActors);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            Assert.IsType<ZLinkCreationTerminalReadResult.Missing>(
                await store.ReadCreationTerminalAsync(operation)
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static TaskCompletionSource NewSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class CleanupObservedStore(IZLinkLocationStore inner, string actorId)
        : IZLinkLocationStore
    {
        internal TaskCompletionSource AbortCompleted { get; } = NewSignal();

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (
                result is ZLinkStoreWriteResult.Applied
                && request.Mutations.Any(mutation =>
                    mutation is ZLinkStoreMutation.Delete delete
                    && delete.Key.Value.Contains(actorId, StringComparison.Ordinal)
                )
            )
                AbortCompleted.TrySetResult();
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class AdmissionClosingRejectingEntrySpot(
        IZLinkEntrySpotContext context,
        ManualTimeProvider time
    ) : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            ProbeActor actor,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            var response = ZLinkActorCreateResponse.Reject();
            time.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));
            return ValueTask.FromResult(response);
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class AdmissionClosingAcceptingEntrySpot(
        IZLinkEntrySpotContext context,
        ManualTimeProvider time
    ) : IZLinkEntrySpot<ProbeActor>
    {
        internal static TaskCompletionSource CallbackClosed { get; set; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal static int CallbackCount;

        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            ProbeActor actor,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref CallbackCount);
            time.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));
            CallbackClosed.TrySetResult();
            return ValueTask.FromResult(ZLinkActorCreateResponse.Accept());
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    [Fact]
    public async Task Actor_create_deadline_aborts_reservation_before_target_handoff()
    {
        const string actorId = "deadline-before-target-handoff";
        const int timeoutMs = 250;
        ReservedActorCreationStore? store = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            locationStoreWrapper: inner => store = new ReservedActorCreationStore(inner, actorId),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(timeoutMs),
            objectClient: true,
            includeActorFactory: false,
            preseedActorOwnership: false
        );
        Assert.NotNull(store);
        try
        {
            AdmitAcceptingPeer(node);
            var locationStore = RequireLocationStore(runtime);
            await PublishAcceptingNodeAsync(runtime, locationStore);
            _ = HandleRemoteCreatesOnAcceptingNode(node, runtime, locationStore);
            var manager = new ZLinkActorManagerService(runtime);
            var create = manager.GetOrCreate(actorId, "probe").InMesh("entry").Async().AsTask();
            await store.ReservationEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await create.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failure.Kind);
            store.ReleaseReservation.TrySetResult();
            await store.ReservationFinished.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await store.AbortWriteObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var authority = await locationStore.ReadAuthorityAsync(authorityKey);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(authority);
        }
        finally
        {
            store.ReleaseReservation.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_create_caller_deadline_does_not_wait_for_late_ready_store_reply()
    {
        const string actorId = "late-ready-store-reply";
        LateActorCreationStore? store = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            locationStoreWrapper: inner => store = new LateActorCreationStore(inner),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(250),
            objectClient: true,
            includeActorFactory: false,
            preseedActorOwnership: false
        );
        Assert.NotNull(store);
        var unobservedTaskException = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> onUnobserved = (_, args) =>
        {
            if (
                args
                    .Exception.ToString()
                    .Contains("late Store reply failed", StringComparison.Ordinal)
            )
                Interlocked.Exchange(ref unobservedTaskException, 1);
        };
        TaskScheduler.UnobservedTaskException += onUnobserved;
        try
        {
            AdmitAcceptingPeer(node);
            var locationStore = RequireLocationStore(runtime);
            await PublishAcceptingNodeAsync(runtime, locationStore);
            _ = HandleRemoteCreatesOnAcceptingNode(node, runtime, locationStore);
            var manager = new ZLinkActorManagerService(runtime);
            var create = manager.GetOrCreate(actorId, "probe").InMesh("entry").Async().AsTask();
            var initial = await Task.WhenAny(
                store.CommitEntered.Task,
                create.WaitAsync(TimeSpan.FromSeconds(5))
            );
            if (initial != store.CommitEntered.Task)
                Assert.Fail(
                    $"Actor create completed before the Store commit: {await create}; writes={string.Join("|", store.ObservedKeys)}"
                );

            // The Store commit stays held until after the caller is observed to finish, so the
            // caller can only end by its deadline: any wait on the Store reply would hang here.
            ZLinkActorCreateResult? result = null;
            Exception? failure = null;
            try
            {
                result = await create.WaitAsync(TimeSpan.FromSeconds(2));
            }
            catch (Exception exception)
            {
                failure = exception;
            }
            finally
            {
                store.ReleaseCommit.TrySetResult();
            }

            Assert.Null(result);
            var deadline = Assert.IsType<ZLinkFrameworkException>(failure);
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, deadline.Kind);
            await store.CommitFinished.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.Delay(50);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Equal(0, Volatile.Read(ref unobservedTaskException));
            Assert.NotNull(store.TerminalKey);
            Assert.IsType<ZLinkStoreReadResult.Found>(
                await store.ReadAsync(store.TerminalKey!.Value)
            );

            var authority = await runtime
                .Registration.Locations.ResolveStore()!
                .ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId));
            var retainedAuthority = Assert.IsType<ZLinkAuthorityReadResult.Found>(authority);
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(
                    retainedAuthority.Snapshot.Payload.Span,
                    out var readyAuthority
                )
            );
            Assert.Equal(ZLinkActorAuthorityState.Ready, readyAuthority.State);
            Assert.IsType<ZLinkActorCreateResult.Existing>(
                await manager.GetOrCreate(actorId, "probe").InMesh("entry").Async()
            );
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= onUnobserved;
            store.ReleaseCommit.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, "08")]
    [InlineData(false, "0800")]
    [InlineData(true, "08")]
    [InlineData(true, "0800")]
    public async Task Actor_create_reports_unreadable_retained_terminal_as_DataLost(
        bool replayAtTarget,
        string terminalHex
    )
    {
        const string actorId = "unreadable-terminal-actor";
        var bytes = Convert.FromHexString(terminalHex);
        // CreationOperationTerminalV2.terminal_result is field 1. The first vector
        // truncates its varint and the second supplies the invalid UNSPECIFIED value.
        IZLinkLocationStore provider = null!;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            locationStoreWrapper: store => provider = store,
            objectClient: !replayAtTarget,
            includeActorFactory: replayAtTarget,
            preseedActorOwnership: false
        );
        try
        {
            ZLinkStoreKey key = default;
            ZLinkStoreVersion version = default;
            async ValueTask SeedTerminalAsync(ZLinkCreationOperationId operation)
            {
                key = ZLinkProviderLocationRepository.TerminalKey(operation);
                var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await provider.WriteAsync(
                        new(
                            [new ZLinkStoreCondition.Missing(key)],
                            [new ZLinkStoreMutation.Put(key, bytes, TimeSpan.FromMinutes(5))]
                        )
                    )
                );
                version = written.PutVersions[key];
            }

            ZLinkFrameworkException error;
            if (replayAtTarget)
            {
                var operation = new ZLinkCreationOperationId(RoutingId.From("source"), 1, 1, 2);
                await SeedTerminalAsync(operation);
                error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    node.ActorCreateOperationTarget!.CreateAsync(
                            new ActorCreateOperation(
                                1,
                                new MeshOperationId(1, 2),
                                operation.SourceNodeRid,
                                1,
                                actorId,
                                "probe",
                                default,
                                ulong.MaxValue
                            ),
                            CancellationToken.None
                        )
                        .AsTask()
                );
            }
            else
            {
                AdmitAcceptingPeer(node);
                await PublishAcceptingNodeAsync(runtime, RequireLocationStore(runtime));
                node.ActorCreateRemoteHandler = async (_, _, _, _, operation, _, _, _) =>
                {
                    await SeedTerminalAsync(operation);
                    throw new TimeoutException("The remote reply was lost.");
                };
                var manager = new ZLinkActorManagerService(runtime);
                error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    manager.GetOrCreate(actorId, "probe").InMesh("entry").Async().AsTask()
                );
            }

            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, error.Kind);
            Assert.Equal(ZLinkRetryAdvice.DoNotRetry, error.RetryAdvice);
            var retained = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));
            Assert.Equal(version, retained.Value.Version);
            Assert.Equal(bytes, retained.Value.Bytes.ToArray());
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class ReservedActorCreationStore(IZLinkLocationStore inner, string actorId)
        : IZLinkLocationStore
    {
        internal TaskCompletionSource ReservationEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseReservation { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReservationFinished { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource AbortWriteObserved { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int reservationReleased;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var isReservation = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(mutation => mutation.Key.Value.Contains(actorId, StringComparison.Ordinal));
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (isReservation)
            {
                ReservationEntered.TrySetResult();
                try
                {
                    await ReleaseReservation.Task.ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Exchange(ref reservationReleased, 1);
                    ReservationFinished.TrySetResult();
                }
            }
            else if (
                Volatile.Read(ref reservationReleased) != 0
                && request.Mutations.Any(mutation =>
                    mutation switch
                    {
                        ZLinkStoreMutation.Put put => put.Key.Value.Contains(
                            actorId,
                            StringComparison.Ordinal
                        ),
                        ZLinkStoreMutation.Delete delete => delete.Key.Value.Contains(
                            actorId,
                            StringComparison.Ordinal
                        ),
                        ZLinkStoreMutation.Add add => add.Key.Value.Contains(
                            actorId,
                            StringComparison.Ordinal
                        ),
                        _ => false,
                    }
                )
            )
            {
                AbortWriteObserved.TrySetResult();
            }
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class LateActorCreationStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal TaskCompletionSource CommitEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseCommit { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource CommitFinished { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ZLinkStoreKey? TerminalKey { get; private set; }
        internal List<string> ObservedKeys { get; } = [];

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            ObservedKeys.AddRange(
                request.Mutations.Select(mutation =>
                    mutation switch
                    {
                        ZLinkStoreMutation.Put put => put.Key.Value,
                        ZLinkStoreMutation.Delete delete => delete.Key.Value,
                        ZLinkStoreMutation.Add add => add.Key.Value,
                        _ => "unknown",
                    }
                )
            );
            var terminal = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .FirstOrDefault(mutation =>
                    mutation.Key.Value.Contains("creation-terminal\0", StringComparison.Ordinal)
                );
            if (terminal is not null)
            {
                TerminalKey = terminal.Key;
                _ = await inner.WriteAsync(request, CancellationToken.None).ConfigureAwait(false);
                CommitEntered.TrySetResult();
                await ReleaseCommit.Task.ConfigureAwait(false);
                try
                {
                    throw new InvalidOperationException(
                        "late Store reply failed after caller deadline"
                    );
                }
                finally
                {
                    CommitFinished.TrySetResult();
                }
            }
            return await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
