using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class LocationRuntimeTests
{
    [Fact]
    public async Task OwnerWaitDistinguishesHostStopFromCallerCancellation()
    {
        var canceledRuntime = NewRuntime(
            new ZLinkInMemoryLocationRepository(),
            new ManualTimeProvider()
        );
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await canceledRuntime.WaitForExecutionTermAsync(0, cancellation.Token)
        );
        await canceledRuntime.DisposeAsync();

        var stoppedRuntime = NewRuntime(
            new ZLinkInMemoryLocationRepository(),
            new ManualTimeProvider()
        );
        await stoppedRuntime.StopAsync();
        var stopped = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await stoppedRuntime.WaitForExecutionTermAsync(0, CancellationToken.None)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, stopped.Kind);
        await stoppedRuntime.DisposeAsync();
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task StoreOutageDiscard_After_Spot_Finalization_Releases_Local_Member(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var time = new ControllableTimeProvider();
        var services = new ServiceCollection().AddSingleton(new OutageExecutionProbe());
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.UseTestTimeProvider(time);
            var server = builder
                .AddRouteMesh("discard-finalized")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory => factory.ExecutionMode(mode).RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        var provider = services.BuildServiceProvider();
        await using var providerDispose = time.DisposeWithRealTimeAdvance(provider);
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            await provider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "outage-execution")
                .InMesh("discard-finalized")
                .Async();
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("discard-finalized").Spots);
            await provider
                .GetRequiredService<IZLinkActorManager>()
                .Create("moving-member", "outage-actor")
                .InMesh("discard-finalized")
                .Async();
            Assert.True(runtime.TryGetActorState("moving-member", out var member));
            member.JoinSpot(spot);
            member.Handoff.BeginCapture();
            // Reproduce the order in which ordinary disposal wins finalization
            // before Location discard has submitted this member's cleanup.
            Assert.NotNull(member.Actor);
            var disposal = spot.DisposeAsync().AsTask();
            await runtime.DiscardLocationExecutionAsync(spot);
            await disposal;
            Assert.Null(member.Actor);
            Assert.True(member.ContextInvalidated);
        }
        finally
        {
            await time.RunWithRealTimeAdvanceAsync(() =>
                runtime.ForceStopAsync(CancellationToken.None).AsTask()
            );
            await time.RunWithRealTimeAdvanceAsync(() =>
                provider.GetRequiredService<ZLinkLocationRuntime>().StopAsync().AsTask()
            );
        }
    }

    private sealed class OutageExecutionSpot(IZLinkSpotContext context, OutageExecutionProbe probe)
        : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
        public IZLinkTimer? Timer { get; private set; }
        public int Ticks;
        public int Messages;

        public void Configure() => Context.Handlers.AddPacket<OutageExecutionSpotRequestHandler>();

        public TaskCompletionSource FirstTick { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask OnClosingAsync(ZLinkSpotClosingContext closing, CancellationToken ct)
        {
            if (Context.SpotId == "closing")
            {
                probe.ClosingEntered.TrySetResult();
                await probe.ReleaseClosing.Task.WaitAsync(ct);
            }
        }

        public async ValueTask OnInitializeAsync(CancellationToken ct)
        {
            Timer = await Context.AddTimer<OutageExecutionTick>(
                "outage",
                TimeSpan.FromSeconds(12),
                cancellationToken: ct
            );
        }
    }

    private sealed class OutageExecutionTick : IZLinkSpotTimerHandler<OutageExecutionSpot>
    {
        public ValueTask HandleAsync(
            OutageExecutionSpot spot,
            ZLinkTimerTick tick,
            CancellationToken ct
        )
        {
            spot.Ticks++;
            spot.FirstTick.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class OutageExecutionActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
        public int Messages;
    }

    private sealed record OutageExecutionReply(int Count);

    private sealed class OutageExecutionSpotRequestHandler
        : IZLinkSpotRequestHandler<OutageExecutionSpot, string, OutageExecutionReply>
    {
        public ValueTask<OutageExecutionReply> HandleAsync(
            OutageExecutionSpot spot,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult(new OutageExecutionReply(++spot.Messages));
    }

    private sealed class OutageExecutionActorRequestHandler
        : IZLinkEntrySpotActorRequestHandler<
            OutageExecutionEntry,
            OutageExecutionActor,
            string,
            OutageExecutionReply
        >
    {
        public ValueTask<OutageExecutionReply> HandleAsync(
            OutageExecutionEntry spot,
            OutageExecutionActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult(new OutageExecutionReply(++actor.Messages));
    }

    private sealed class OutageExecutionEntry(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<OutageExecutionActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<
                OutageExecutionActorRequestHandler,
                OutageExecutionActor
            >(nameof(String));

        public ValueTask OnJoinedActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class OutageExecutionProbe
    {
        public int FactoryCalls;
        public TaskCompletionSource ClosingEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseClosing { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource CreatingEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseCreating { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class OutageExecutionRecord(ZLinkActorRuntimeState actor)
        : IZLinkObjectExecutionRecord
    {
        public int HandlerCalls;
        public ZLinkObjectExecutionStatus ExecutionStatus => actor.ExecutionStatus;
    }

    private sealed class OutageExecutionActorFactory(OutageExecutionProbe probe)
        : IZLinkActorFactory<OutageExecutionActor>
    {
        public async ValueTask<OutageExecutionActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        )
        {
            probe.FactoryCalls++;
            if (context.ActorId == "late")
            {
                probe.CreatingEntered.TrySetResult();
                await probe.ReleaseCreating.Task.WaitAsync(ct);
            }
            return new OutageExecutionActor(context);
        }
    }

    private sealed class ContextCapturingTimeProvider : TimeProvider
    {
        internal ControllableTimeProvider Clock { get; } = new();

        public override DateTimeOffset GetUtcNow() => Clock.GetUtcNow();

        public override long GetTimestamp() => Clock.GetTimestamp();

        public override long TimestampFrequency => Clock.TimestampFrequency;

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var context = ExecutionContext.Capture();
            return Clock.CreateTimer(
                _ =>
                {
                    if (context is null)
                        callback(state);
                    else
                        ExecutionContext.Run(context, _ => callback(state), null);
                },
                null,
                dueTime,
                period
            );
        }
    }

    /// <summary>
    /// Observes the owner lease renewals that the runtime's own heartbeat submits. Tests use it
    /// instead of calling <c>RenewOwnerLeaseOnceAsync</c> a second time: a second submitter races
    /// the heartbeat operation in flight for the same Store version (Location Store section 4),
    /// while the heartbeat is the only submitter after the initial claim (Location runtime
    /// section 5).
    /// </summary>
    internal sealed class OwnerLeaseRenewalProbe
    {
        private volatile TaskCompletionSource _renewed = NewSignal();
        private volatile bool _armed;

        private volatile TaskCompletionSource _settled = NewSignal();

        internal OwnerLeaseRenewalProbe(ZLinkLocationRuntime locations)
        {
            locations.OwnerLeaseRenewed += _ =>
            {
                if (_armed)
                {
                    _renewed.TrySetResult();
                    _settled.TrySetResult();
                }
            };
            locations.OwnerLeaseRenewalFailed += () =>
            {
                if (_armed)
                    _settled.TrySetResult();
            };
        }

        /// <summary>Counts only renewals that complete after this call.</summary>
        internal void Arm()
        {
            _renewed = NewSignal();
            _settled = NewSignal();
            _armed = true;
        }

        /// <summary>
        /// Makes the heartbeat loop due. A loop operation in flight finishes first, then the loop
        /// submits the next operation without waiting for a timer because its schedule has passed.
        /// </summary>
        internal static void MakeHeartbeatDue(
            ControllableTimeProvider time,
            ZLinkLocationOptions options
        ) => time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);

        internal bool Renewed => _renewed.Task.IsCompleted;

        internal Task RenewedAsync() => _renewed.Task.WaitAsync(TimeSpan.FromSeconds(5));

        /// <summary>Waits until a heartbeat operation ends in a renewal or a reported failure.</summary>
        internal Task SettledAsync() => _settled.Task.WaitAsync(TimeSpan.FromSeconds(5));

        private static TaskCompletionSource NewSignal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class OutageLeaseStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        internal Func<ValueTask>? AfterMembershipCommit;
        internal Func<ValueTask>? BeforeAuthorityRead;
        internal Func<ValueTask>? AfterAuthorityRead;
        internal Func<
            Func<ValueTask<ZLinkObjectReserveResult>>,
            ValueTask<ZLinkObjectReserveResult>
        >? OnReserve;
        internal Func<
            IReadOnlyList<ZLinkMeshNodeDescriptor>,
            CancellationToken,
            ValueTask
        >? AfterMeshNodeRead;
        internal int DiscardedCleanupCalls;

        public override ValueTask<bool> CleanupDiscardedAuthorityAsync(
            ZLinkAuthorityKey key,
            ZLinkAuthoritySnapshot discarded,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref DiscardedCleanupCalls);
            return inner.CleanupDiscardedAuthorityAsync(key, discarded, owner, cancellationToken);
        }

        internal Func<ValueTask>? BeforeRecoveryCas;
        internal ZLinkMeshNodeDescriptor? RecoveryDescriptor;
        internal int MeshListReads;
        internal long OriginalLease;
        internal bool HoldRecoveryDescriptor;
        internal bool HoldDescriptorBeforeApply;
        internal bool RejectRecoveryDescriptor;
        internal bool LoseRecoveryDescriptorReply;
        internal bool LoseRecoveryCasReply;
        internal bool FailRecoveryCasBeforeApplyOnce;
        internal bool HoldRecoveryCas;
        internal ZLinkAuthorityKey? HeldRecoveryAuthority;
        internal TaskCompletionSource RecoveryCasHeld { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int ReplacementWrites;
        internal TaskCompletionSource SecondReplacementWriteStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal System.Collections.Concurrent.ConcurrentQueue<string> RecoveryOrder { get; } =
            new();
        internal TaskCompletionSource RecoveryDescriptorStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRecoveryDescriptor { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource RecoveryCasStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRecoveryCas { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        )
        {
            var recovery = OriginalLease > 0 && descriptor.LeaseGeneration > OriginalLease;
            if (recovery)
            {
                Assert.Equal(ZLinkLocationWriteIntent.Renew, intent);
                RecoveryDescriptor = descriptor;
                RecoveryOrder.Enqueue("descriptor");
                RecoveryDescriptorStarted.TrySetResult();
                if (RejectRecoveryDescriptor)
                    return ZLinkLocationWriteResult.IgnoredStale;
                if (HoldRecoveryDescriptor && HoldDescriptorBeforeApply)
                    await ReleaseRecoveryDescriptor.Task;
            }
            var result = await inner.UpdateMeshNodeAsync(descriptor, intent, cancellationToken);
            if (recovery && HoldRecoveryDescriptor && !HoldDescriptorBeforeApply)
                await ReleaseRecoveryDescriptor.Task;
            if (recovery && LoseRecoveryDescriptorReply)
                throw new TimeoutException("Applied descriptor reply lost.");
            return result;
        }

        public override ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveMeshNodeAsync(key, owner, cancellationToken);

        public override async ValueTask<
            ZLinkLocationPage<ZLinkMeshNodeDescriptor>
        > ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref MeshListReads);
            var result = await inner.ListMeshNodesAsync(meshName, page, cancellationToken);
            if (AfterMeshNodeRead is { } afterRead)
                await afterRead(result.Items, cancellationToken);
            return result;
        }

        public override async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (BeforeAuthorityRead is { } before)
                await before();
            var result = await inner.ReadAuthorityAsync(key, cancellationToken);
            if (AfterAuthorityRead is { } after)
                await after();
            return result;
        }

        public override async ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            var recovery =
                mutation is ZLinkAuthorityMutation.Put
                {
                    GenerationTransition: ZLinkAuthorityGenerationTransition.Preserve,
                    TargetOwner: not null
                };
            if (recovery)
            {
                RecoveryOrder.Enqueue("cas");
                if (Interlocked.Increment(ref ReplacementWrites) == 2)
                    SecondReplacementWriteStarted.TrySetResult();
                RecoveryCasStarted.TrySetResult();
            }
            if (recovery && FailRecoveryCasBeforeApplyOnce)
            {
                FailRecoveryCasBeforeApplyOnce = false;
                throw new TimeoutException("CAS outcome remains unknown.");
            }
            if (recovery && BeforeRecoveryCas is { } before)
            {
                BeforeRecoveryCas = null;
                await before();
            }
            var result = await inner.CompareExchangeAuthorityAsync(
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            );
            if (
                mutation is ZLinkAuthorityMutation.Put membershipPut
                && ZLinkActorAuthorityPayloadCodec.TryDecode(
                    membershipPut.Payload.Span,
                    out var membership
                )
                && membership.CurrentSpotKind == ZLinkSpotKind.User
                && AfterMembershipCommit is { } afterMembership
            )
                await afterMembership();
            if (
                recovery
                && HoldRecoveryCas
                && (HeldRecoveryAuthority is null || HeldRecoveryAuthority == key)
            )
            {
                RecoveryCasHeld.TrySetResult();
                await ReleaseRecoveryCas.Task;
            }
            if (recovery && LoseRecoveryCasReply)
                throw new TimeoutException("Applied authority reply lost.");
            return result;
        }

        public override ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
            string prefix,
            ZLinkAuthorityScanCursor? cursor,
            int limit,
            CancellationToken cancellationToken = default
        ) => inner.ListAuthoritiesAsync(prefix, cursor, limit, cancellationToken);

        public override ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        ) =>
            OnReserve is { } onReserve
                ? onReserve(() => inner.ReserveAsync(request, cancellationToken))
                : inner.ReserveAsync(request, cancellationToken);

        public override ValueTask<ZLinkObjectCommitResult> CommitAsync(
            ZLinkObjectReservation reservation,
            ReadOnlyMemory<byte> readyPayload,
            CancellationToken cancellationToken = default
        ) => inner.CommitAsync(reservation, readyPayload, cancellationToken);

        public override ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
            ZLinkObjectReservation reservation,
            ZLinkObjectCreationCompletion completion,
            CancellationToken cancellationToken = default
        ) => inner.CompleteCreationAsync(reservation, completion, cancellationToken);

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationTerminalAsync(operation, cancellationToken);

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) => inner.AbortAsync(reservation, cancellationToken);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ulong?> GetMeshNodeChangeStampAsync(
            string meshName,
            CancellationToken cancellationToken = default
        ) => inner.GetMeshNodeChangeStampAsync(meshName, cancellationToken);

        internal bool Fail;
        internal bool Stale;
        internal bool HoldClaim;
        internal bool HoldRenew;
        internal bool ConflictClaim;
        internal bool HoldRead;
        internal bool FailRead;
        internal bool MissingRead;
        internal ZLinkOwnerLeaseReadResult? OwnerLeaseRead;
        internal int Claims;
        private int _readCalls;
        internal int ReadCalls => Volatile.Read(ref _readCalls);
        internal TaskCompletionSource ReadStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRead { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource RenewStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRenew { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _readCalls);
            if (HoldRead)
            {
                ReadStarted.TrySetResult();
                await ReleaseRead.Task;
            }
            if (FailRead)
                throw new InvalidOperationException("Provider read failed");
            if (MissingRead)
                return new ZLinkOwnerLeaseReadResult.Missing();
            if (OwnerLeaseRead is { } exact)
                return exact;
            return await inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);
        }

        internal TaskCompletionSource ClaimStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseClaim { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            Claims++;
            if (ConflictClaim)
                return new ZLinkOwnerLeaseClaimResult.Conflict();
            var result = await inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);
            if (HoldClaim)
            {
                ClaimStarted.TrySetResult();
                await ReleaseClaim.Task;
            }
            return result;
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Fail)
                throw new TimeoutException("Store unavailable");
            if (Stale)
                return new ZLinkOwnerLeaseRenewResult.Stale();
            var result = await inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
            if (HoldRenew)
            {
                RenewStarted.TrySetResult();
                await ReleaseRenew.Task;
            }
            return result;
        }
    }

    [Fact]
    public async Task ForceStop2646_Expired_Stop_Closes_Local_Heartbeat_Without_Store_Work()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var ownerStore = new CancelingOwnerCleanupStore(store);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromHours(1),
                OwnerLeaseTtl = TimeSpan.FromHours(2),
            },
            ownerStore
        );
        await runtime.StartAsync(RoutingId.From("expired-stop"));
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            runtime.StopAsync(cancellation.Token).AsTask()
        );
        Assert.False(runtime.GetHealthSnapshot().Healthy);
        Assert.False(ownerStore.RemovalStarted.Task.IsCompleted);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.DisposeAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Owner_confirmation_keeps_execution_paused_until_the_exact_read_finishes(
        bool claim
    )
    {
        var time = new ControllableTimeProvider();
        var options = new ZLinkLocationOptions();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationRepository(time));
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        // Start with a prior attempt but no token for claim, or a published lease for renew.
        store.ConflictClaim = claim;
        if (claim)
            await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() =>
                runtime.RenewOwnerLeaseOnceAsync().AsTask()
            );
        else
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

        store.Stale = !claim;
        store.HoldRead = true;
        time.AdvanceMonotonicWithoutTimers(
            options.OwnerLeaseRenewInterval + options.OwnerLeaseRenewTimeout + TimeSpan.FromTicks(1)
        );
        var renewal = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        try
        {
            await store.ReadStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, runtime.GetExecutionStatus(null));
            Assert.NotNull(runtime.ExecutionRight.PendingConfirmation);
        }
        finally
        {
            store.ReleaseRead.TrySetResult();
        }
        if (claim)
            await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() => renewal);
        else
            Assert.False(await renewal);
        Assert.Null(runtime.ExecutionRight.PendingConfirmation);
    }

    [Fact]
    public async Task A_renewal_after_the_deadline_still_reports_store_time()
    {
        var time = new ControllableTimeProvider();
        var options = new ZLinkLocationOptions();
        var inner = new ZLinkInMemoryLocationRepository(time);
        var store = new OutageLeaseStore(inner);
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.NotNull(runtime.ExecutionRight.CurrentStoreId);
        store.HoldRenew = true;
        time.Advance(
            options.OwnerLeaseRenewInterval + options.OwnerLeaseRenewTimeout + TimeSpan.FromTicks(1)
        );
        var requestedAt = time.GetUtcNow();
        var renewal = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        try
        {
            await store.RenewStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(runtime.ExecutionRight.PendingConfirmation);
            time.Advance(options.OwnerLeaseRenewTimeout);
            Assert.False(await renewal.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Null(runtime.ExecutionRight.PendingConfirmation);
            Assert.False(runtime.ExecutionRight.HasStoreTimeReached(requestedAt));
        }
        finally
        {
            store.ReleaseRenew.TrySetResult();
        }
        Assert.True(
            SpinWait.SpinUntil(
                () => runtime.ExecutionRight.HasStoreTimeReached(requestedAt),
                TimeSpan.FromSeconds(5)
            )
        );
    }

    [Fact]
    public async Task Owner_Lease_Renew_Tracks_Health_And_Recovers_After_Store_Failure()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var flaky = new FlakyOwnerLeaseStore(store);
        await using var runtime = NewRuntime(flaky, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.GetHealthSnapshot().Healthy);
        Assert.Null(runtime.LastError);

        // Fail-static: a store outage is recorded, never thrown, and the
        // next successful renew clears the error.
        flaky.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.False(runtime.GetHealthSnapshot().Healthy);
        Assert.NotNull(runtime.LastError);

        flaky.Fail = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.GetHealthSnapshot().Healthy);
        Assert.Null(runtime.LastError);
    }

    [Fact]
    public async Task Owner_Lease_Admission_Uses_The_Confirmed_Token()
    {
        var time = new ManualTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationRepository(time));
        await using var runtime = NewRuntime(store, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var owner = runtime.OwnerToken;

        store.Stale = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(owner, runtime.AdmissionOwnerToken);
    }

    [Fact]
    public async Task Owner_Admission_Uses_The_Monotonic_Fencing_Deadline()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseTtl = TimeSpan.FromSeconds(15),
            OwnerLeaseFencingMargin = TimeSpan.FromSeconds(5),
        };
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        var cleanupToken = runtime.OwnerToken;

        // Wait past renewInterval + renewTimeout to trigger rule-4 stall close.
        time.AdvanceMonotonicOnly(
            options.OwnerLeaseRenewInterval + options.OwnerLeaseRenewTimeout + TimeSpan.FromTicks(1)
        );
        Assert.False(runtime.IsOwnerAdmissionOpen);
        var closed = Assert.Throws<ZLinkFrameworkException>(() => _ = runtime.AdmissionOwnerToken);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);
        Assert.Equal(cleanupToken, runtime.OwnerToken);

        // A later exact-token renewal establishes a new shared deadline.
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);

        // Location runtime §5.1 rule 4: a forward wall-clock jump closes for confirmation
        // without discarding the lease; the next renewal reopens it.
        time.AdvanceWallClockOnly(TimeSpan.FromHours(1));
        Assert.False(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(cleanupToken, runtime.OwnerToken);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
    }

    [Fact]
    public async Task Owner_Lease_Claim_Timeout_RechecksAndInstallsTheConfirmedLease()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var ambiguous = new AmbiguousCommittedClaimStore(store);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25) },
            ambiguous
        );

        var renewed = await runtime
            .RenewOwnerLeaseOnceAsync()
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(1));

        Assert.True(renewed);
        Assert.Equal(1, ambiguous.ClaimCalls);
        Assert.Equal(1, ambiguous.ReadCalls);
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(runtime.OwnerId, runtime.OwnerToken.OwnerId);
    }

    [Fact]
    public async Task ClaimExhaustingTheRenewDeadline_DoesNotStartConfirmationRead()
    {
        var time = new ControllableTimeProvider();
        var timeout = TimeSpan.FromMilliseconds(25);
        var store = new NonCooperativeClaimStore();
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = timeout },
            store,
            time
        );

        var renew = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        Assert.False(renew.IsCompleted);
        Assert.Equal(0, store.ReadCalls);
        time.Advance(timeout);
        Assert.False(await renew.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.Equal(0, store.ReadCalls);
        // The single one-shot timer remains armed for the execution right's next ValidUntil.
        Assert.Equal(1, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Tokenless_ClaimConflict_RechecksAndConvergesOnTheSameOwnerLease()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var ambiguous = new AmbiguousCommittedClaimStore(store, hiddenReads: 1);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25) },
            ambiguous,
            time
        );

        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.False(runtime.IsOwnerAdmissionOpen);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(2, ambiguous.ClaimCalls);
        Assert.Equal(2, ambiguous.ReadCalls);
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(runtime.OwnerId, runtime.OwnerToken.OwnerId);
    }

    [Fact]
    public async Task Startup_ClaimTimeout_CompletesWithoutAnAdmissionDeadline()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var hanging = new HangingOwnerLeaseStore(store);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25),
                OwnerLeaseRenewInterval = TimeSpan.FromHours(1),
            },
            hanging
        );

        await runtime
            .StartAsync(RoutingId.From("timeout-node"))
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(1));

        Assert.False(runtime.IsOwnerAdmissionOpen);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Authority_Reservation_Race_Gives_One_Winner_Across_Runtimes()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        await using var runtimeA = NewRuntime(store, time);
        await using var runtimeB = NewRuntime(store, time);
        await runtimeA.RenewOwnerLeaseOnceAsync();
        await runtimeB.RenewOwnerLeaseOnceAsync();

        await RegisterObjectNodeAsync(runtimeA);
        var requestA = AuthorityReservation(
            runtimeA,
            "actor:play:actor-1",
            ZLinkPlacementObjectKind.Actor,
            "player"
        );
        var requestB = requestA with { TargetOwner = runtimeB.OwnerToken };

        var winner = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(requestA)
        );
        var rejected = Assert.IsType<ZLinkObjectReserveResult.Conflict>(
            await store.ReserveAsync(requestB)
        );
        var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(rejected.Current).Snapshot;
        Assert.Equal(ZLinkPlacementAllocationState.Reserved, current.Allocation.State);
        Assert.Equal(runtimeA.OwnerId, current.OwnerId);
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(winner.Reservation, new byte[] { 0x21 })
        );

        Assert.Equal(runtimeA.OwnerId, committed.Snapshot.OwnerId);
    }

    [Fact]
    public async Task Authority_Cas_Rejects_A_Stale_Writer_After_A_Newer_Commit()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        await using var runtime = NewRuntime(store, time);
        await runtime.RenewOwnerLeaseOnceAsync();
        await RegisterObjectNodeAsync(runtime);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                AuthorityReservation(
                    runtime,
                    "actor:play:actor-1",
                    ZLinkPlacementObjectKind.Actor,
                    "player"
                )
            )
        );
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(reserved.Reservation, new byte[] { 0x31 })
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await store.CompareExchangeAuthorityAsync(
                reserved.Reservation.Key,
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x32 },
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await store.CompareExchangeAuthorityAsync(
                reserved.Reservation.Key,
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x33 },
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
    }

    [Fact]
    public async Task Shutdown_Removes_Owner_Lease_Then_Bulk_Removes_Rows()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        await using var runtime = NewRuntime(store, time);
        await runtime.StartAsync(RoutingId.From("node-1"));
        await RegisterObjectNodeAsync(runtime);
        await CommitAuthorityAsync(
            runtime,
            "actor:play:actor-1",
            ZLinkPlacementObjectKind.Actor,
            "player"
        );
        await CommitAuthorityAsync(
            runtime,
            "spot:play:spot-1",
            ZLinkPlacementObjectKind.UserSpot,
            "game"
        );

        await runtime.StopAsync();

        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("actor:play:actor-1"))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("spot:play:spot-1"))
        );
        Assert.Single((await store.ListMeshNodesAsync("play", default)).Items);
    }

    [Fact]
    public async Task StopAsync_Propagates_Caller_Cancellation_And_Remains_Safe_To_Dispose()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var ownerStore = new CancelingOwnerCleanupStore(inner);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromHours(1),
                OwnerLeaseTtl = TimeSpan.FromHours(2),
            },
            ownerStore
        );
        await runtime.StartAsync(RoutingId.From("cancel-stop-node"));
        using var cancellation = new CancellationTokenSource();

        var stop = runtime.StopAsync(cancellation.Token).AsTask();
        await ownerStore.RemovalStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stop);
        Assert.False(runtime.GetHealthSnapshot().Healthy);
        Assert.Equal(0, ownerStore.RenewCalls);

        await runtime.StopAsync(CancellationToken.None);
        await runtime.DisposeAsync();
        Assert.Equal(0, ownerStore.RenewCalls);
    }

    [Fact]
    public async Task Drain_Cleanup_Failure_Keeps_Lease_Heartbeat_Until_Retry_Succeeds()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new FailOnceOwnerCleanupStore(inner);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(10),
            OwnerLeaseTtl = TimeSpan.FromSeconds(15),
        };
        var runtime = new ZLinkLocationRuntime(options, store);
        await runtime.StartAsync(RoutingId.From("node-1"));

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await runtime.CleanupOwnerForDrainAsync(CancellationToken.None)
        );
        await store.HeartbeatAfterFailure.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );

        await runtime.CleanupOwnerForDrainAsync(CancellationToken.None);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Drain_Cleanup_Removes_Every_Owner_Row_And_The_Owner_Lease()
    {
        var store = new ZLinkInMemoryLocationRepository();
        var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), store);
        await runtime.StartAsync(RoutingId.From("node-drain"));
        await RegisterObjectNodeAsync(runtime);
        await CommitAuthorityAsync(
            runtime,
            "actor:play:actor-1",
            ZLinkPlacementObjectKind.Actor,
            "player"
        );
        await CommitAuthorityAsync(
            runtime,
            "spot:play:spot-drain",
            ZLinkPlacementObjectKind.UserSpot,
            "game"
        );

        await runtime.CleanupOwnerForDrainAsync(CancellationToken.None);

        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("actor:play:actor-1"))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("spot:play:spot-drain"))
        );
        Assert.Single((await store.ListMeshNodesAsync("play", default)).Items);
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Startup_WithoutAnOwnerLease_BlocksAdmission_AndHeartbeatClaimsAfterRecovery()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var flaky = new FlakyOwnerLeaseStore(store) { Fail = true };
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(5),
                OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25),
            },
            flaky,
            time
        );

        await runtime.StartAsync(RoutingId.From("node-1"));
        Assert.False(runtime.IsOwnerAdmissionOpen);
        var closed = Assert.Throws<ZLinkFrameworkException>(() => _ = runtime.AdmissionOwnerToken);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);
        Assert.Equal("The owner lease admission is not open yet.", closed.Message);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );

        var renewed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runtime.OwnerLeaseRenewed += _ => renewed.TrySetResult();
        flaky.Fail = false;
        await renewed.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Startup_ClaimConflict_IsAnError()
    {
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            new TerminalClaimStore(new ZLinkOwnerLeaseClaimResult.Conflict())
        );

        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() =>
            runtime.StartAsync(RoutingId.From("conflict-node")).AsTask()
        );
    }

    [Fact]
    public async Task Startup_ClaimConflict_RemainsAnErrorWhenConfirmationReadTimesOut()
    {
        var time = new ControllableTimeProvider();
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25),
        };
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationRepository(time))
        {
            ConflictClaim = true,
            HoldRead = true,
        };
        var runtime = new ZLinkLocationRuntime(options, store, time);
        await using var runtimeDispose = time.DisposeWithRealTimeAdvance(runtime);
        var budgetCreated = time.WaitForNextTimerAsync(options.OwnerLeaseRenewTimeout);
        var startup = runtime.StartAsync(RoutingId.From("conflict-read-timeout-node")).AsTask();
        try
        {
            await Task.WhenAll(budgetCreated, store.ReadStarted.Task)
                .WaitAsync(TimeSpan.FromSeconds(1));
            time.AdvanceMonotonic(options.OwnerLeaseRenewTimeout);
            await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() =>
                startup.WaitAsync(TimeSpan.FromSeconds(1))
            );
            Assert.Equal(1, store.ReadCalls);
        }
        finally
        {
            store.ReleaseRead.TrySetResult();
        }
    }

    [Fact]
    public async Task Startup_ClaimGenerationExhausted_IsAnError()
    {
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            new TerminalClaimStore(new ZLinkOwnerLeaseClaimResult.GenerationExhausted())
        );

        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() =>
            runtime.StartAsync(RoutingId.From("exhausted-node")).AsTask()
        );
    }

    [Fact]
    public async Task Restart_UsesFreshOwnerGeneration_AndReportsStoppedLeaseUnhealthy()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        await using var runtime = NewRuntime(store, time);

        await runtime.StartAsync(RoutingId.From("stable-node"));
        var firstOwner = runtime.OwnerId;
        Assert.True(runtime.GetHealthSnapshot().Healthy);

        await runtime.StopAsync();
        Assert.False(runtime.GetHealthSnapshot().Healthy);

        await runtime.StartAsync(RoutingId.From("stable-node"));
        Assert.NotEqual(firstOwner, runtime.OwnerId);
        Assert.True(runtime.GetHealthSnapshot().Healthy);
        await runtime.StopAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FirstHeartbeat_IsDueFromTheInitialLeaseOperationStart(bool claimFails)
    {
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(100),
        };
        var time = new HeartbeatTimeProvider(options.OwnerLeaseRenewTimeout);
        await using var runtime = new ZLinkLocationRuntime(
            options,
            new FlakyOwnerLeaseStore(new ZLinkInMemoryLocationRepository(time))
            {
                Fail = claimFails,
            },
            time
        );
        runtime.OwnerLeaseRenewed += _ => time.Timestamp = 50;
        runtime.OwnerLeaseRenewalFailed += () => time.Timestamp = 50;

        await runtime.StartAsync(RoutingId.From("first-heartbeat-node"));

        var first = await time.FirstTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(TimeSpan.FromMilliseconds(50), first.DueTime);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Heartbeat_RenewsWhenDeadlinePassesDuringTimerRegistration(bool atRegistration)
    {
        var options = new ZLinkLocationOptions();
        var time = new ControllableTimeProvider();
        var runtime = new ZLinkLocationRuntime(
            options,
            new ZLinkInMemoryLocationRepository(time),
            time
        );
        await using var runtimeDispose = time.DisposeWithRealTimeAdvance(runtime);
        var probe = new OwnerLeaseRenewalProbe(runtime);
        runtime.OwnerLeaseRenewed += OnInitialClaim;

        await runtime.StartAsync(RoutingId.From("heartbeat-registration-node"));
        await probe.RenewedAsync();
        Assert.Equal(options.OwnerLeaseRenewInterval.Ticks, time.GetTimestamp());

        void OnInitialClaim(ZLinkOwnerLeaseRenewal _)
        {
            runtime.OwnerLeaseRenewed -= OnInitialClaim;
            probe.Arm();
            if (atRegistration)
                time.AdvanceMonotonicBeforeNextTimerRegistration(options.OwnerLeaseRenewInterval);
            else
                time.AdvanceMonotonicAfterNextTimestampRead(options.OwnerLeaseRenewInterval);
        }
    }

    [Fact]
    public async Task Heartbeat_UsesActualStartAfterLateTimer_AndWaitsForInFlightRenewal()
    {
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(100),
        };
        var time = new HeartbeatTimeProvider(options.OwnerLeaseRenewTimeout);
        var inner = new ZLinkInMemoryLocationRepository(time);
        var store = new BlockingHeartbeatStore(inner, blockedRenewCall: 1);
        var runtime = new ZLinkLocationRuntime(options, store, time);
        try
        {
            await runtime.StartAsync(RoutingId.From("late-heartbeat-node"));
            var first = await time.FirstTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
            time.Timestamp = 150;
            first.Fire();
            await store.HeartbeatStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(time.SecondTimer.Task.IsCompleted);
            Assert.Equal(1, store.RenewCalls);
            time.Timestamp = 200;
            store.ReleaseHeartbeat.TrySetResult();
            var second = await time.SecondTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(50), second.DueTime);
        }
        finally
        {
            store.ReleaseHeartbeat.TrySetResult();
            await runtime.DisposeAsync();
        }
    }

    [Fact]
    public async Task DisposeAsync_WaitsForInFlightHeartbeatBeforeCleaningOwnerResources()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new BlockingHeartbeatStore(inner);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(5),
                OwnerLeaseTtl = TimeSpan.FromSeconds(15),
            },
            store
        );
        await runtime.StartAsync(RoutingId.From("dispose-node"));
        await store.HeartbeatStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var firstDispose = runtime.DisposeAsync().AsTask();
        var secondDispose = runtime.DisposeAsync().AsTask();
        await Task.Delay(25);
        Assert.False(firstDispose.IsCompleted);
        Assert.False(secondDispose.IsCompleted);

        store.ReleaseHeartbeat.TrySetResult();
        await Task.WhenAll(firstDispose, secondDispose).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, store.RenewCalls);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
    }

    [Fact]
    public async Task DisposeAsync_PreventsQueuedStartFromCreatingANewRuntimeGeneration()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var store = new BlockingHeartbeatStore(inner);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(5),
                OwnerLeaseTtl = TimeSpan.FromSeconds(15),
            },
            store
        );
        await runtime.StartAsync(RoutingId.From("dispose-race-node"));
        await store.HeartbeatStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var stop = runtime.StopAsync().AsTask();
        await Task.Delay(25);
        Assert.False(stop.IsCompleted);
        var queuedStart = runtime.StartAsync(RoutingId.From("forbidden-generation")).AsTask();
        var dispose = runtime.DisposeAsync().AsTask();
        var repeatedDispose = runtime.DisposeAsync().AsTask();
        Assert.Same(dispose, repeatedDispose);

        store.ReleaseHeartbeat.TrySetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => queuedStart);
        await dispose.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, store.RenewCalls);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await runtime.StartAsync(RoutingId.From("after-dispose"))
        );
    }

    [Fact]
    public async Task SynchronousServiceProviderDispose_FullyDisposesLocationRuntime()
    {
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(5),
            OwnerLeaseTtl = TimeSpan.FromSeconds(15),
        };
        var time = new HeartbeatTimeProvider(options.OwnerLeaseRenewTimeout);
        var store = new ZLinkInMemoryLocationRepository(time);
        var runtime = new ZLinkLocationRuntime(options, store, time);
        var provider = new ServiceCollection().AddSingleton(_ => runtime).BuildServiceProvider();
        _ = provider.GetRequiredService<ZLinkLocationRuntime>();

        await runtime.StartAsync(RoutingId.From("sync-dispose-node"));
        var heartbeatTimer = await time.FirstTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );

        await Task.Run(provider.Dispose).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        Assert.True(heartbeatTimer.IsDisposed);
        Assert.Equal(0, time.ActiveTimerCount);

        var repeatedDispose = runtime.DisposeAsync().AsTask();
        Assert.True(repeatedDispose.IsCompletedSuccessfully);
        await repeatedDispose.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task InMemory_Registration_Resolves_Resolvers_Query_And_Shared_Store()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options => options.UseTestLocationStore());
        await using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<IZLinkMeshNodeLocationResolver>());
        Assert.NotNull(provider.GetRequiredService<ZLinkLocationAddressResolvers>());
        Assert.NotNull(provider.GetRequiredService<IZLinkLocationRuntimeQuery>());

        // The unified store is registered as one shared service instance.
        var first = provider.GetRequiredService<IZLinkLocationRepository>();
        var second = provider.GetRequiredService<IZLinkLocationRepository>();
        Assert.Same(first, second);
    }

    private static async ValueTask RegisterObjectNodeAsync(ZLinkLocationRuntime runtime)
    {
        var descriptor = InMemoryLocationStoreTests.MeshNode(
            runtime.OwnerId,
            nodeRid: "node-1"
        ) with
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "node-1-entry-test",
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    HasSnapshotAdapter: false,
                    Limit: 0
                ),
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.UserSpot,
                    "game",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    HasSnapshotAdapter: false,
                    Limit: 0
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 0),
                new ZLinkPopulationCapacity(0, 0, 0),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.UserSpot, "game", 0, 0, 0)]
            ),
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await runtime.WriteDescriptorAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
    }

    private static ZLinkObjectReservationRequest AuthorityReservation(
        ZLinkLocationRuntime runtime,
        string key,
        ZLinkPlacementObjectKind kind,
        string stableType
    )
    {
        return new ZLinkObjectReservationRequest(
            kind,
            new ZLinkAuthorityKey(key),
            stableType,
            ReadOnlyMemory<byte>.Empty,
            new ZLinkMeshNodeDescriptorKey("play", RoutingId.From("node-1")),
            1,
            runtime.OwnerToken,
            new byte[] { 0x10 },
            kind == ZLinkPlacementObjectKind.Actor
                ? new ZLinkCapacityVector(1, 0, null)
                : new ZLinkCapacityVector(0, 1, new ZLinkSpotTypeCapacityDelta(kind, stableType, 1))
        );
    }

    private static async ValueTask CommitAuthorityAsync(
        ZLinkLocationRuntime runtime,
        string key,
        ZLinkPlacementObjectKind kind,
        string stableType
    )
    {
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await runtime.Store.ReserveAsync(AuthorityReservation(runtime, key, kind, stableType))
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await runtime.Store.CommitAsync(reserved.Reservation, new byte[] { 0x20 })
        );
    }

    private static ZLinkLocationRuntime NewRuntime(
        IZLinkLocationRepository store,
        ManualTimeProvider time
    ) => new(new ZLinkLocationOptions(), store, time);

    private sealed class FlakyOwnerLeaseStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        public bool Fail { get; set; }

        public override async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Fail)
                throw new InvalidOperationException("store unreachable");
            return await inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);
        }

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) =>
            Fail
                ? throw new InvalidOperationException("store unreachable")
                : inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);
    }

    private sealed class TerminalClaimStore(ZLinkOwnerLeaseClaimResult result)
        : ZLinkLocationStoreTestDouble
    {
        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(result);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                new ZLinkOwnerLeaseReadResult.Missing()
            );
    }

    private sealed class HangingOwnerLeaseStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private readonly TaskCompletionSource<ZLinkOwnerLeaseClaimResult> claim = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<ZLinkOwnerLeaseRenewResult> renewal = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => new(claim.Task);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => new(renewal.Task);

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);
    }

    private sealed class NonCooperativeClaimStore : ZLinkLocationStoreTestDouble
    {
        private readonly TaskCompletionSource<ZLinkOwnerLeaseClaimResult> _claim = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<ZLinkOwnerLeaseReadResult> _read = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private int _readCalls;

        public int ReadCalls => Volatile.Read(ref _readCalls);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => new(_claim.Task);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _readCalls);
            return new ValueTask<ZLinkOwnerLeaseReadResult>(_read.Task);
        }
    }

    private sealed class AmbiguousCommittedClaimStore(
        IZLinkLocationRepository inner,
        int hiddenReads = 0
    ) : ZLinkLocationStoreTestDouble
    {
        private int _claimCalls;
        private int _readCalls;

        public int ClaimCalls => Volatile.Read(ref _claimCalls);

        public int ReadCalls => Volatile.Read(ref _readCalls);

        public override async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            var call = Interlocked.Increment(ref _claimCalls);
            var result = await inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);
            if (call == 1)
                throw new TimeoutException("claim response was lost");
            return result;
        }

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            var call = Interlocked.Increment(ref _readCalls);
            return call <= hiddenReads
                ? ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                    new ZLinkOwnerLeaseReadResult.Missing()
                )
                : inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);
        }
    }

    // Captures the heartbeat delay timers. Renew deadlines run on the same
    // clock with the renew timeout as due time; they are not heartbeat timers.
    private sealed class HeartbeatTimeProvider(TimeSpan renewTimeout) : TimeProvider
    {
        private int _timerCount;
        private readonly System.Collections.Concurrent.ConcurrentBag<HeartbeatTimer> _timers =
            new();
        public long Timestamp { get; set; }
        public override long TimestampFrequency => 1000;
        public int ActiveTimerCount => _timers.Count(static timer => !timer.IsDisposed);

        public override long GetTimestamp() => Timestamp;

        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch;

        public TaskCompletionSource<HeartbeatTimer> FirstTimer { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<HeartbeatTimer> SecondTimer { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var timer = new HeartbeatTimer(callback, state, dueTime);
            _timers.Add(timer);
            if (dueTime == renewTimeout || dueTime == Timeout.InfiniteTimeSpan)
                return timer;
            if (Interlocked.Increment(ref _timerCount) == 1)
                FirstTimer.TrySetResult(timer);
            else
                SecondTimer.TrySetResult(timer);
            return timer;
        }
    }

    private sealed class HeartbeatTimer(TimerCallback callback, object? state, TimeSpan dueTime)
        : ITimer
    {
        private int _disposed;

        public TimeSpan DueTime { get; } = dueTime;
        public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

        public void Fire() => callback(state);

        public bool Change(TimeSpan dueTime, TimeSpan period) => false;

        public void Dispose() => Interlocked.Exchange(ref _disposed, 1);

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class BlockingHeartbeatStore(
        IZLinkLocationRepository inner,
        int blockedRenewCall = 2
    ) : ZLinkLocationStoreTestDouble
    {
        private int _renewCalls;

        public TaskCompletionSource HeartbeatStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseHeartbeat { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int RenewCalls => Volatile.Read(ref _renewCalls);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Interlocked.Increment(ref _renewCalls) == blockedRenewCall)
            {
                HeartbeatStarted.TrySetResult();
                await ReleaseHeartbeat.Task.ConfigureAwait(false);
            }

            return await inner
                .RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private sealed class CancelingOwnerCleanupStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _renewCalls;

        public TaskCompletionSource RemovalStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int RenewCalls => Volatile.Read(ref _renewCalls);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _renewCalls);
            return inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
        }

        public override async ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        )
        {
            RemovalStarted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            return ZLinkOwnerLeaseReleaseResult.Stale;
        }
    }

    private sealed class FailOnceOwnerCleanupStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _fail = 1;
        private int _renewals;

        public TaskCompletionSource HeartbeatAfterFailure { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) =>
            Interlocked.Exchange(ref _fail, 0) != 0
                ? throw new InvalidOperationException("owner cleanup unavailable")
                : inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        ) => inner.UpdateMeshNodeAsync(descriptor, intent, cancellationToken);

        public override ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveMeshNodeAsync(key, owner, cancellationToken);

        public override ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        ) => inner.ListMeshNodesAsync(meshName, page, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Interlocked.Increment(ref _renewals) >= 2)
                HeartbeatAfterFailure.TrySetResult();
            return inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAuthorityAsync(key, cancellationToken);

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        ) =>
            inner.CompareExchangeAuthorityAsync(
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            );

        public override ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
            string prefix,
            ZLinkAuthorityScanCursor? cursor,
            int limit,
            CancellationToken cancellationToken = default
        ) => inner.ListAuthoritiesAsync(prefix, cursor, limit, cancellationToken);

        public override ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ReserveAsync(request, cancellationToken);

        public override ValueTask<ZLinkObjectCommitResult> CommitAsync(
            ZLinkObjectReservation reservation,
            ReadOnlyMemory<byte> readyPayload,
            CancellationToken cancellationToken = default
        ) => inner.CommitAsync(reservation, readyPayload, cancellationToken);

        public override ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
            ZLinkObjectReservation reservation,
            ZLinkObjectCreationCompletion completion,
            CancellationToken cancellationToken = default
        ) => inner.CompleteCreationAsync(reservation, completion, cancellationToken);

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationTerminalAsync(operation, cancellationToken);

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) => inner.AbortAsync(reservation, cancellationToken);

        public override ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
            ZLinkAggregatePrepareRequest request,
            CancellationToken cancellationToken = default
        ) => inner.PrepareAggregateAsync(request, cancellationToken);

        public override ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.CommitAggregateAsync(fence, cancellationToken);

        public override ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.AbortAggregateAsync(fence, cancellationToken);
    }
}
