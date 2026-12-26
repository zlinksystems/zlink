using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class ExecutionRightHostTests
{
    private static readonly ZLinkStoreId StoreA = ZLinkStoreId.Read([
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
        11,
        12,
        13,
        14,
        15,
        16,
    ]);

    [Fact]
    public async Task EmptiedStoreRejoinsWithNewOwnerId()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(backing, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var firstOwnerId = runtime.OwnerId;
        var firstTerm = runtime.CurrentTerm;
        Assert.True(runtime.IsOwnerAdmissionOpen);

        // Replace the store with an empty one (Store ID becomes Missing).
        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.StoreIdKey),
                    new ZLinkStoreMutation.Delete(
                        ZLinkProviderLocationRepository.OwnerKey(firstOwnerId)
                    ),
                    new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.OwnerCounterKey),
                ]
            )
        );

        time.Advance(options.OwnerLeaseRenewInterval);
        // Renewal fails with missing lease -> exact read confirms loss -> re-claim hits StoreChanged.
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.CurrentTerm > firstTerm);
        Assert.NotEqual(firstOwnerId, runtime.OwnerId);
        Assert.False(runtime.IsOwnerAdmissionOpen);

        // Next interval rejoins from scratch under the new OwnerId.
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await backing.ReadAsync(ZLinkProviderLocationRepository.OwnerKey(firstOwnerId))
        );
        Assert.IsType<ZLinkStoreReadResult.Found>(
            await backing.ReadAsync(ZLinkProviderLocationRepository.OwnerKey(runtime.OwnerId))
        );
    }

    [Fact]
    public async Task StoreRegressionDiscardsAndRejoinsWithNewOwnerId()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(backing, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);

        // Advance owner counter to 5 before this host joins.
        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Put(
                        ZLinkProviderLocationRepository.OwnerCounterKey,
                        Encoding.UTF8.GetBytes("5"),
                        null
                    ),
                ]
            )
        );

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var firstOwnerId = runtime.OwnerId;
        var firstTerm = runtime.CurrentTerm;

        // Roll the counter back to 3 while keeping the same Store ID, and drop the lease.
        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Put(
                        ZLinkProviderLocationRepository.OwnerCounterKey,
                        Encoding.UTF8.GetBytes("3"),
                        null
                    ),
                    new ZLinkStoreMutation.Delete(
                        ZLinkProviderLocationRepository.OwnerKey(firstOwnerId)
                    ),
                ]
            )
        );

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.CurrentTerm > firstTerm);
        Assert.NotEqual(firstOwnerId, runtime.OwnerId);

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
    }

    [Fact]
    public async Task OutOfOrderParallelOwnerCounterReadsDoNotTriggerRegression()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var firstStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirst = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reads = 0;
        var store = new InterceptingLocationStore(backing)
        {
            OnReadAsync = async (key, token, next) =>
            {
                if (key == ZLinkProviderLocationRepository.OwnerCounterKey)
                {
                    var index = Interlocked.Increment(ref reads);
                    if (index == 1)
                    {
                        var slow = await next(key, token);
                        firstStarted.SetResult();
                        await releaseFirst.Task.WaitAsync(token);
                        return slow;
                    }
                }
                return await next(key, token);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var changed = 0;
        repository.BindStoreObserver((_, _) => { }, () => Interlocked.Increment(ref changed));

        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Put(
                        ZLinkProviderLocationRepository.OwnerCounterKey,
                        Encoding.UTF8.GetBytes("3"),
                        null
                    ),
                ]
            )
        );
        Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(CancellationToken.None)
        );

        var firstClaim = repository
            .ClaimOwnerLeaseAsync("owner-1", TimeSpan.FromSeconds(30))
            .AsTask();
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));

        // Second claim sees 3 and raises counter to 4 (and 5 after write).
        var secondClaim = await repository.ClaimOwnerLeaseAsync(
            "owner-2",
            TimeSpan.FromSeconds(30)
        );
        Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(secondClaim);

        // First claim resumes with its stale read of 3; it began before max was raised.
        releaseFirst.SetResult();
        var firstResult = await firstClaim;
        Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(firstResult);
        Assert.Equal(0, Volatile.Read(ref changed));
    }

    [Fact]
    public async Task OtherObjectHostListControlsAloneRule()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);

        // No other object host exists anywhere in the namespace -> stays open past isolation timeout.
        runtime.ReportSameMeshObjectHosts(false);
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await runtime.WaitForObjectHostScanAsync().WaitAsync(TimeSpan.FromSeconds(5));

        store.FailAll = true;
        var isolation = ZLinkLocationTimeRules.IsolationTimeout(options);
        var elapsed = TimeSpan.Zero;
        while (elapsed + options.OwnerLeaseRenewInterval < isolation)
        {
            time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);
            elapsed += options.OwnerLeaseRenewInterval;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        }
        time.AdvanceMonotonic(isolation - elapsed);
        Assert.True(runtime.IsOwnerAdmissionOpen);

        // Another MeshName publishes an Object Server descriptor and one renewal succeeds.
        store.FailAll = false;
        var otherOwner = await store.Inner.ClaimLiveOwnerAsync(
            "other-owner",
            TimeSpan.FromMinutes(10)
        );
        var otherNode = new ZLinkMeshNodeDescriptor(
            "other-mesh",
            RoutingId.From("other-host"),
            1,
            1,
            "tcp://127.0.0.1:9000",
            new Dictionary<string, int>(),
            "plaintext",
            otherOwner.OwnerId,
            otherOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "other-entry",
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        await store.Inner.UpdateMeshNodeAsync(otherNode, ZLinkLocationWriteIntent.NewClaim);

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await runtime.WaitForObjectHostScanAsync().WaitAsync(TimeSpan.FromSeconds(5));

        store.FailAll = true;
        elapsed = TimeSpan.Zero;
        while (elapsed + options.OwnerLeaseRenewInterval < isolation)
        {
            time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);
            elapsed += options.OwnerLeaseRenewInterval;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.True(runtime.IsOwnerAdmissionOpen);
        }
        time.AdvanceMonotonic(isolation - elapsed);
        Assert.False(runtime.IsOwnerAdmissionOpen);
    }

    [Fact]
    public async Task RenewalConflictWithStillOwnTokenDoesNotDiscard()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(backing, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var token = runtime.OwnerToken;
        var term = runtime.CurrentTerm;

        var firstWriteEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirstReply = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondReadStaleVersion = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var ownerReads = 0;
        var renewWrites = 0;
        var exactReadsAfterConflict = 0;
        var racingOwnerId = string.Empty;
        ZLinkStoreReadResult.Found? preARead = null;
        var observedStore = new InterceptingLocationStore(backing)
        {
            OnReadAsync = async (key, ct, next) =>
            {
                if (
                    !string.IsNullOrEmpty(racingOwnerId)
                    && key == ZLinkProviderLocationRepository.OwnerKey(racingOwnerId)
                )
                {
                    var index = Interlocked.Increment(ref ownerReads);
                    var actual = await next(key, ct);
                    if (index == 1 && actual is ZLinkStoreReadResult.Found found)
                    {
                        preARead = found;
                        return actual;
                    }
                    if (index == 2 && preARead is not null)
                    {
                        secondReadStaleVersion.TrySetResult();
                        return preARead;
                    }
                    if (index >= 3)
                        Interlocked.Increment(ref exactReadsAfterConflict);
                    return actual;
                }
                return await next(key, ct);
            },
            OnWriteAsync = async (batch, ct, next) =>
            {
                var result = await next(batch, ct);
                if (
                    !string.IsNullOrEmpty(racingOwnerId)
                    && batch
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(put =>
                            put.Key == ZLinkProviderLocationRepository.OwnerKey(racingOwnerId)
                        )
                    && Interlocked.Increment(ref renewWrites) == 1
                )
                {
                    firstWriteEntered.SetResult();
                    await releaseFirstReply.Task.WaitAsync(CancellationToken.None);
                }
                return result;
            },
        };
        var racingRepository = new ZLinkProviderLocationRepository(observedStore, time);
        await using var racingRuntime = new ZLinkLocationRuntime(options, racingRepository, time);
        Assert.True(await racingRuntime.RenewOwnerLeaseOnceAsync());
        var racingToken = racingRuntime.OwnerToken;
        racingOwnerId = racingToken.OwnerId;
        var racingTerm = racingRuntime.CurrentTerm;
        Interlocked.Exchange(ref renewWrites, 0);

        // Start renewal A; its write commits but its reply is held.
        time.Advance(options.OwnerLeaseRenewInterval);
        var renewalA = racingRuntime.RenewOwnerLeaseOnceAsync().AsTask();
        await firstWriteEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        // Start renewal B using the pre-A version so B deterministically gets CAS Conflict,
        // exact-reads its own live token, and returns false (AttemptUnresolved) without discard.
        var renewalB = racingRuntime.RenewOwnerLeaseOnceAsync().AsTask();
        await secondReadStaleVersion.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var bResult = await renewalB;
        Assert.False(bResult);
        Assert.True(Volatile.Read(ref exactReadsAfterConflict) >= 1);
        Assert.Equal(racingTerm, racingRuntime.CurrentTerm);
        Assert.True(racingRuntime.IsOwnerAdmissionOpen);

        releaseFirstReply.SetResult();
        var aResult = await renewalA;
        Assert.True(aResult);
        Assert.Equal(racingTerm, racingRuntime.CurrentTerm);
        Assert.True(racingRuntime.IsOwnerAdmissionOpen);
        Assert.Equal(racingToken, racingRuntime.OwnerToken);
    }

    [Fact]
    public async Task PutMissingMigrationKeyLostReplyWithStoreReplacementThrowsStoreChanged()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var formatWrites = 0;
        var store = new InterceptingLocationStore(backing)
        {
            OnWriteAsync = async (batch, ct, next) =>
            {
                if (
                    batch
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(put => put.Key.Value == "zlink:v12:format")
                    && Interlocked.Increment(ref formatWrites) == 1
                )
                {
                    // Replace the Store ID and simulate a lost reply.
                    await next(
                        new(
                            [],
                            [
                                new ZLinkStoreMutation.Put(
                                    ZLinkProviderLocationRepository.StoreIdKey,
                                    StoreA.ToBytes(),
                                    null
                                ),
                            ]
                        ),
                        ct
                    );
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "simulated lost format write reply"
                    );
                }
                return await next(batch, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var changed = 0;
        repository.BindStoreObserver((_, _) => { }, () => Interlocked.Increment(ref changed));

        var result = await repository.PrepareStoreAsync(CancellationToken.None);
        Assert.IsType<ZLinkStorePreparationResult.StoreChanged>(result);
    }

    [Fact]
    public async Task ExecutionRightJudgmentChangeAndNotificationShareOneState()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        var observations = new List<(bool Notified, bool CurrentOpen)>();
        runtime.OwnerAdmissionChanged += open =>
            observations.Add((open, runtime.IsOwnerAdmissionOpen));

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        // Force a stall close (rule 4).
        time.AdvanceMonotonic(
            options.OwnerLeaseRenewInterval + options.OwnerLeaseRenewTimeout + TimeSpan.FromTicks(1)
        );
        Assert.False(runtime.IsOwnerAdmissionOpen);

        // Renew to clear the stall confirmation.
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);

        Assert.NotEmpty(observations);
        Assert.All(observations, item => Assert.Equal(item.Notified, item.CurrentOpen));
        Assert.Contains(observations, item => item.Notified);
        Assert.Contains(observations, item => !item.Notified);
    }

    [Fact]
    public async Task StoppedStoreKeepsExecutionOpenAndUpdatesReachabilityFromLastCall()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.True(runtime.IsStoreReachable);

        store.FailAll = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.False(runtime.IsStoreReachable);
        Assert.Throws<InvalidOperationException>(runtime.EnsureRelocationAdmissionOpen);

        // Any subsequent successful Store read turns reachability back to true.
        store.FailAll = false;
        _ = await store.ReadOwnerLeaseAsync(runtime.OwnerId);
        Assert.True(runtime.IsStoreReachable);
    }

    [Fact]
    public async Task SameTokenRenewalDoesNotReadObjectAuthorities()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var authorityReads = 0;
        var store = new InterceptingLocationStore(backing)
        {
            OnReadAsync = (key, ct, next) =>
            {
                if (key.Value.StartsWith("authority\0", StringComparison.Ordinal))
                    Interlocked.Increment(ref authorityReads);
                return next(key, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var token = runtime.OwnerToken;
        var actor = new ZLinkActorRuntimeState("steady");
        actor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
        runtime.CaptureExecutions = () => new HashSet<object> { actor };

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(token, runtime.OwnerToken);
        Assert.Equal(0, Volatile.Read(ref authorityReads));
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(actor));
    }

    [Fact]
    public async Task SameLifecycleDescriptorReplacesWithoutWait()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(backing, time);

        var oldOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync("old-owner", TimeSpan.FromSeconds(10))
            )
            .Token;
        var rid = RoutingId.From("same-node");
        var descriptor = new ZLinkMeshNodeDescriptor(
            "mesh",
            rid,
            42,
            1,
            "tcp://127.0.0.1:9001",
            new Dictionary<string, int>(),
            "plaintext",
            oldOwner.OwnerId,
            oldOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        var first = await repository.UpdateMeshNodeAsync(
            descriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, first.Status);

        // Expire the old owner lease; same lifecycle generation skips release wait.
        time.Advance(TimeSpan.FromSeconds(11));
        var newOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync("new-owner", TimeSpan.FromSeconds(30))
            )
            .Token;
        var replacement = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                OwnerId = newOwner.OwnerId,
                LeaseGeneration = newOwner.LeaseGeneration,
                DescriptorRevision = 2,
                UpdatedAt = time.GetUtcNow(),
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, replacement.Status);
    }

    [Fact]
    public async Task AloneHostClosesAndDiscardsAfterGrace()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var term = runtime.CurrentTerm;
        Assert.True(runtime.IsOwnerAdmissionOpen);

        store.FailAll = true;
        var isolation = ZLinkLocationTimeRules.IsolationTimeout(options);
        var elapsed = TimeSpan.Zero;
        while (elapsed + options.OwnerLeaseRenewInterval < isolation)
        {
            time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);
            elapsed += options.OwnerLeaseRenewInterval;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.True(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(term, runtime.CurrentTerm);
        }
        time.AdvanceMonotonic(isolation - elapsed - TimeSpan.FromMilliseconds(1));
        Assert.True(runtime.IsOwnerAdmissionOpen);

        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(1));
        Assert.False(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(term, runtime.CurrentTerm);

        // News arriving before the 15-second grace ends reopens without discarding.
        time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);
        Assert.Equal(term, runtime.CurrentTerm);
        store.FailAll = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(term, runtime.CurrentTerm);

        // Staying alone for isolation + 15 seconds discards once.
        store.FailAll = true;
        var total = isolation + ZLinkExecutionRight.AloneDiscardDelay;
        elapsed = TimeSpan.Zero;
        while (elapsed + options.OwnerLeaseRenewInterval < total)
        {
            time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);
            elapsed += options.OwnerLeaseRenewInterval;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        }
        time.AdvanceMonotonic(total - elapsed);
        Assert.False(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(term + 1, runtime.CurrentTerm);
    }

    [Fact]
    public async Task StallConfirmsBeforeNextTurn()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var actor = new ZLinkActorRuntimeState("stall-actor");
        actor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(actor));

        // Exceed renewInterval + renewTimeout without starting the next renewal.
        time.AdvanceMonotonic(
            options.OwnerLeaseRenewInterval + options.OwnerLeaseRenewTimeout + TimeSpan.FromTicks(1)
        );
        Assert.Equal(ZLinkObjectExecutionStatus.Paused, runtime.GetExecutionStatus(actor));
        Assert.NotNull(runtime.ExecutionRight.PendingConfirmation);

        // Completing a renewal with no peers finishes the confirmation and reopens.
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Null(runtime.ExecutionRight.PendingConfirmation);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(actor));
    }

    [Fact]
    public async Task SameTokenAfterExpiryDiscardRunsOnlyNewObjects()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var token = runtime.OwnerToken;
        var oldActor = new ZLinkActorRuntimeState("old-actor");
        oldActor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(oldActor));

        // Confirm Store time reaching expiry -> rule 2 discards without losing the Store token.
        runtime.ExecutionRight.StoreAnswered(
            new(store.Inner.StoreId, time.GetUtcNow() + options.OwnerLeaseTtl)
        );
        Assert.Equal(
            ZLinkObjectExecutionStatus.OwnershipLost,
            runtime.GetExecutionStatus(oldActor)
        );

        // Same-token renewal succeeds; old object stays lost, new object runs on the new term.
        // Advance just short of TTL so the Store lease is still live while the renewed expiresAt
        // moves beyond the confirmed Store time.
        time.Advance(options.OwnerLeaseTtl - TimeSpan.FromSeconds(1));
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(token, runtime.OwnerToken);
        var newActor = new ZLinkActorRuntimeState("new-actor");
        newActor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
        Assert.Equal(
            ZLinkObjectExecutionStatus.OwnershipLost,
            runtime.GetExecutionStatus(oldActor)
        );
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(newActor));
    }

    [Fact]
    public async Task IsolationScanCreatedAfterAttemptStartIsSkipped()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(backing, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var actor = new ZLinkActorRuntimeState("newer-actor");
        var key = ZLinkAuthorityKeyCodec.EncodeActor(actor.ActorId);
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        await backing.WriteAsync(new([], [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)]));
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);

        var discarded = new HashSet<object>();
        runtime.ExecutionsDiscarded += executions => discarded.UnionWith(executions);
        // Simulate an object created during the renewal attempt that reads this isolation scan.
        runtime.CaptureExecutions = () =>
        {
            actor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
            return new HashSet<object> { actor };
        };

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.DoesNotContain(actor, discarded);
    }

    [Fact]
    public async Task StoppedStoreKeepsAgedRouteCacheUntilStoreReturns()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions { RouteCacheMaxAge = TimeSpan.FromSeconds(2) };
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        var tracker = new ZLinkOwnerLeaseTracker(store, options, time);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            tracker,
            null,
            options,
            time,
            runtime
        );

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var owner = runtime.OwnerToken;
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("cached-spot");
        var node = new ZLinkMeshNodeDescriptor(
            "mesh",
            RoutingId.From("owner-node"),
            1,
            1,
            "tcp://127.0.0.1:9010",
            new Dictionary<string, int>(),
            "plaintext",
            owner.OwnerId,
            owner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "entry-1",
            State = ZLinkFrameworkRuntimeState.Serving,
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.UserSpot,
                    "spot",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    false,
                    0,
                    false
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 0),
                new ZLinkPopulationCapacity(0, 0, 0),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.UserSpot, "spot", 0, 0, 0)]
            ),
        };
        await store.Inner.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.Inner.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.UserSpot,
                    spotKey,
                    "spot",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", node.Rid),
                    1,
                    owner,
                    ZLinkUserSpotAuthorityPayloadCodec.Encode(
                        new ZLinkUserSpotAuthorityPayload(
                            ZLinkUserSpotAuthorityState.Creating,
                            "spot",
                            "cached-spot",
                            owner.OwnerId,
                            checked((ulong)owner.LeaseGeneration),
                            "mesh",
                            node.Rid,
                            1
                        )
                    ),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, "spot", 1)
                    )
                )
            )
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.Inner.CommitAsync(
                reserved.Reservation,
                ZLinkUserSpotAuthorityPayloadCodec.Encode(
                    new ZLinkUserSpotAuthorityPayload(
                        ZLinkUserSpotAuthorityState.Ready,
                        "spot",
                        "cached-spot",
                        owner.OwnerId,
                        checked((ulong)owner.LeaseGeneration),
                        "mesh",
                        node.Rid,
                        1
                    )
                )
            )
        );

        var lookup = new ZLinkSpotLocationKey("cached-spot");
        var first = await resolvers.ResolveSpotRowAsync(
            lookup,
            0,
            static (row, _) => (Hit: true, Row: row),
            async (k, _) =>
            {
                var (row, _, _) = await resolvers.ReadSpotRowWithStatusAsync(k, default);
                return (Hit: false, Row: row!);
            }
        );
        Assert.False(first.Hit);
        Assert.NotNull(first.Row);

        // Stop the Store and advance past RouteCacheMaxAge; cache stays usable.
        store.FailAll = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        time.Advance(options.RouteCacheMaxAge + TimeSpan.FromSeconds(1));
        var duringOutage = await resolvers.ResolveSpotRowAsync(
            lookup,
            0,
            static (row, _) => (Hit: true, Row: row),
            static (_, _) =>
                ValueTask.FromResult((Hit: false, Row: (ZLinkResolvedSpotLocation)null!))
        );
        Assert.True(duringOutage.Hit);
        Assert.NotNull(duringOutage.Row);
    }

    [Fact]
    public async Task OldStoreReplyAfterStoreReplacementDoesNotReportNewStoreTime()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var futureTime = time.GetUtcNow() + TimeSpan.FromHours(1);
        var targetKey = ZLinkProviderLocationRepository.OwnerKey("late-owner");
        var intercepted = false;
        var store = new InterceptingLocationStore(backing)
        {
            OnReadAsync = async (key, ct, next) =>
            {
                if (!intercepted && key == targetKey)
                {
                    intercepted = true;
                    entered.SetResult();
                    await release.Task.WaitAsync(ct);
                    return new ZLinkStoreReadResult.Missing(futureTime);
                }
                return await next(key, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var reported = new List<(ZLinkStoreId StoreId, DateTimeOffset StoreNow)>();
        repository.BindStoreObserver((id, now) => reported.Add((id, now)), () => { });

        // Join Store A and start a read through ProviderBoundary before Store replacement.
        Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(CancellationToken.None)
        );
        var oldStoreId = (await repository.ReadStoreIdAsync(CancellationToken.None))!.Value;
        var lateRead = repository.ReadOwnerLeaseAsync("late-owner").AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        // Replace the Store with Store B while the old read is still in flight.
        repository.ForgetStore();
        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Put(
                        ZLinkProviderLocationRepository.StoreIdKey,
                        StoreA.ToBytes(),
                        null
                    ),
                ]
            )
        );
        Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(CancellationToken.None)
        );
        var newStoreId = (await repository.ReadStoreIdAsync(CancellationToken.None))!.Value;
        Assert.NotEqual(oldStoreId, newStoreId);
        reported.Clear();

        release.SetResult();
        _ = await lateRead;
        // Must report under the old Store ID captured before submit, never the new Store ID.
        Assert.DoesNotContain(reported, entry => entry.StoreId == newStoreId);
        Assert.Contains(
            reported,
            entry => entry.StoreId == oldStoreId && entry.StoreNow == futureTime
        );
    }

    [Fact]
    public async Task UnresponsiveStoreMarksReachabilityFalseOnDeadline()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var hang = new TaskCompletionSource<ZLinkStoreWriteResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var renewEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var hangNext = false;
        var store = new InterceptingLocationStore(backing)
        {
            OnWriteAsync = async (batch, ct, next) =>
            {
                if (
                    hangNext
                    && batch
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(put =>
                            put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal)
                        )
                )
                {
                    renewEntered.SetResult();
                    return await hang.Task.WaitAsync(ct);
                }
                return await next(batch, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(200),
        };
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsStoreReachable);

        hangNext = true;
        var renewal = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await renewEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        time.Advance(options.OwnerLeaseRenewTimeout);
        Assert.False(await renewal);
        Assert.False(runtime.IsStoreReachable);
        hang.TrySetCanceled();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreReplacementRepublishesDescriptorThroughReconciler(
        bool seedSameLifecycleRow
    )
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var failNextDescriptorWrite = false;
        var store = new InterceptingLocationStore(backing)
        {
            OnWriteAsync = (batch, ct, next) =>
            {
                if (
                    failNextDescriptorWrite
                    && batch
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(put => put.Key.Value.Contains("mesh-node\0", StringComparison.Ordinal))
                )
                {
                    failNextDescriptorWrite = false;
                    return ValueTask.FromException<ZLinkStoreWriteResult>(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "simulated transient descriptor write failure"
                        )
                    );
                }
                return next(batch, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        var rid = RoutingId.From("recover-node");
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var firstOwner = runtime.OwnerToken;
        var descriptor = new ZLinkMeshNodeDescriptor(
            "mesh",
            rid,
            42,
            1,
            "tcp://127.0.0.1:9001",
            new Dictionary<string, int>(),
            "plaintext",
            firstOwner.OwnerId,
            firstOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        var initial = await repository.UpdateMeshNodeAsync(
            descriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, initial.Status);

        var tracker = new ZLinkOwnerLeaseTracker(repository, options, time);
        var resolvers = new ZLinkStoreLocationResolvers(repository, tracker);
        var local = new ZLinkAutoConnectLocal(
            ZLinkLocationAutoConnectType.SpotMesh,
            ZLinkMeshName.FromBoundary("mesh", "mesh"),
            ZLinkLocationRole.Spot,
            rid,
            descriptor.Endpoint
        );
        var reconciler = new ZLinkAutoConnectReconciler(
            local,
            descriptor,
            runtime,
            resolvers,
            new NoOpAutoConnectExecutor(),
            options,
            time,
            initiallyPublished: true,
            initialStoreGeneration: initial.Generation
        );
        runtime.SubmitRecoveryDescriptorsAsync = async ct =>
        {
            var publication = await reconciler.SubmitOwnerRecoveryPublicationAsync(ct);
            return publication.Key is { } key
                ? new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>
                {
                    [key] = publication.Confirmation,
                }
                : new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>();
        };

        // Replace the Store (new empty Store ID and counter). Optionally leave our old-owner row
        // with the same LifecycleGeneration (and expired lease) to cover both Missing and
        // same-lifecycle replacement paths.
        await backing.WriteAsync(
            new(
                [],
                seedSameLifecycleRow
                    ?
                    [
                        new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.StoreIdKey),
                        new ZLinkStoreMutation.Delete(
                            ZLinkProviderLocationRepository.OwnerKey(firstOwner.OwnerId)
                        ),
                        new ZLinkStoreMutation.Delete(
                            ZLinkProviderLocationRepository.OwnerCounterKey
                        ),
                    ]
                    :
                    [
                        new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.StoreIdKey),
                        new ZLinkStoreMutation.Delete(
                            ZLinkProviderLocationRepository.OwnerKey(firstOwner.OwnerId)
                        ),
                        new ZLinkStoreMutation.Delete(
                            ZLinkProviderLocationRepository.OwnerCounterKey
                        ),
                        new ZLinkStoreMutation.Delete(
                            ZLinkProviderLocationRepository.MeshKey("mesh", rid)
                        ),
                    ]
            )
        );

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.NotEqual(firstOwner.OwnerId, runtime.OwnerId);
        Assert.False(runtime.IsOwnerAdmissionOpen);

        // Fail the first recovery write so the retry must still use NewClaim instead of Renew.
        failNextDescriptorWrite = true;
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.False(runtime.IsOwnerAdmissionOpen);

        // Next interval republishes through the real reconciler path and opens execution right.
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        var published = Assert.Single((await repository.ListMeshNodesAsync("mesh", default)).Items);
        Assert.Equal(runtime.OwnerId, published.OwnerId);
        Assert.Equal(runtime.OwnerToken.LeaseGeneration, published.LeaseGeneration);
        Assert.True(published.DescriptorRevision > 1);
    }

    [Fact]
    public async Task DrainCleanupDoesNotAllowHeartbeatToReclaimReleasedLease()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var releaseEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var claimsAfterReleaseStart = 0;
        var releasing = 0;
        var store = new InterceptingLocationStore(backing)
        {
            OnWriteAsync = async (batch, ct, next) =>
            {
                var isRelease = batch
                    .Mutations.OfType<ZLinkStoreMutation.Delete>()
                    .Any(delete =>
                        delete.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal)
                    );
                if (isRelease)
                {
                    Volatile.Write(ref releasing, 1);
                    var released = await next(batch, ct);
                    releaseEntered.TrySetResult();
                    await allowRelease.Task.WaitAsync(ct);
                    return released;
                }
                if (
                    Volatile.Read(ref releasing) != 0
                    && batch
                        .Conditions.OfType<ZLinkStoreCondition.Missing>()
                        .Any(condition =>
                            condition.Key.Value.StartsWith(
                                "owner-lease\0",
                                StringComparison.Ordinal
                            )
                        )
                )
                    Interlocked.Increment(ref claimsAfterReleaseStart);
                return await next(batch, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(50),
            OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(500),
            OwnerLeaseTtl = TimeSpan.FromSeconds(10),
        };
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        var rid = RoutingId.From("drain-node");
        await runtime.StartAsync(rid);
        var ownerId = runtime.OwnerId;

        var cleanupTask = runtime.CleanupOwnerForDrainAsync(CancellationToken.None).AsTask();
        await releaseEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // The Delete has already applied (lease is Missing) before CleanupOwnerForDrainAsync
        // clears _ownerToken or cancels the heartbeat. Drive two renewals so the first observes
        // Missing (clearing _ownerToken) and the second would re-claim if suppression were absent.
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await backing.ReadAsync(ZLinkProviderLocationRepository.OwnerKey(ownerId))
        );
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());

        allowRelease.SetResult();
        await cleanupTask.WaitAsync(TimeSpan.FromSeconds(5));
        await runtime.StopAsync(CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(0, Volatile.Read(ref claimsAfterReleaseStart));
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await backing.ReadAsync(ZLinkProviderLocationRepository.OwnerKey(ownerId))
        );
    }

    [Fact]
    public async Task WholeMeshScanCannotBlockHeartbeatRenewals()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var scanCalls = 0;
        var scanStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new InterceptingLocationStore(backing)
        {
            OnScanAsync = (request, ct, next) =>
            {
                if (request.Prefix == "mesh-node\0")
                {
                    Interlocked.Increment(ref scanCalls);
                    scanStarted.TrySetResult();
                    return ValueTask.FromResult<ZLinkStoreScanResult>(
                        new ZLinkStoreScanResult.Expired()
                    );
                }
                return next(request, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);

        // 1. Repository scan stops after bounded cursor-expiration retries.
        await Assert.ThrowsAsync<ZLinkLocationSnapshotExpiredException>(() =>
            repository.ListAllMeshNodeDescriptorsAsync(CancellationToken.None).AsTask()
        );
        Assert.Equal(4, Volatile.Read(ref scanCalls));

        // 2. A stalling namespace-wide scan never blocks subsequent heartbeat renewals.
        var stallStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var stalledStore = new InterceptingLocationStore(backing)
        {
            OnScanAsync = async (request, ct, next) =>
            {
                if (request.Prefix == "mesh-node\0")
                {
                    stallStarted.TrySetResult();
                    await Task.Delay(Timeout.Infinite, ct);
                }
                return await next(request, ct);
            },
        };
        var stalledRepository = new ZLinkProviderLocationRepository(stalledStore, time);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(100),
            OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(200),
            OwnerLeaseTtl = TimeSpan.FromSeconds(10),
        };
        await using var runtime = new ZLinkLocationRuntime(options, stalledRepository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var firstOwner = runtime.OwnerToken;

        // Publish our own Server descriptor without another Object Server in the same mesh
        // so renewal triggers the namespace-wide scan.
        var descriptor = new ZLinkMeshNodeDescriptor(
            "mesh",
            RoutingId.From("alone-scan"),
            1,
            1,
            "tcp://127.0.0.1:9002",
            new Dictionary<string, int>(),
            "plaintext",
            firstOwner.OwnerId,
            firstOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await stalledRepository.UpdateMeshNodeAsync(
                    descriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        runtime.ReportSameMeshObjectHosts(false);

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(
            await runtime.RenewOwnerLeaseOnceAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5))
        );
        await stallStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Subsequent renewals proceed immediately even while the scan is stalled.
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(
            await runtime.RenewOwnerLeaseOnceAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(firstOwner, runtime.OwnerToken);
    }

    [Fact]
    public async Task RenewConflictWithTimedOutExactReadMarksStoreUnreachableAndPreservesCache()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var conflictNextRenew = false;
        var hangNextOwnerRead = false;
        var exactReadEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var hang = new TaskCompletionSource<ZLinkStoreReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new InterceptingLocationStore(backing)
        {
            OnWriteAsync = (batch, ct, next) =>
            {
                if (
                    conflictNextRenew
                    && batch
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(put =>
                            put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal)
                        )
                )
                {
                    conflictNextRenew = false;
                    return ValueTask.FromResult<ZLinkStoreWriteResult>(
                        new ZLinkStoreWriteResult.Conflict(time.GetUtcNow())
                    );
                }
                return next(batch, ct);
            },
            OnReadAsync = async (key, ct, next) =>
            {
                if (
                    hangNextOwnerRead
                    && key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal)
                )
                {
                    hangNextOwnerRead = false;
                    exactReadEntered.SetResult();
                    return await hang.Task.WaitAsync(ct);
                }
                return await next(key, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(200),
            RouteCacheMaxAge = TimeSpan.FromSeconds(1),
            OwnerLeaseTtl = TimeSpan.FromSeconds(30),
        };
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsStoreReachable);

        // Seed a remote Spot route into the cache.
        var remoteOwner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync("remote-owner", TimeSpan.FromSeconds(30))
            )
            .Token;
        var remoteRid = RoutingId.From("remote-node");
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    new ZLinkMeshNodeDescriptor(
                        "mesh",
                        remoteRid,
                        10,
                        1,
                        "tcp://127.0.0.1:9010",
                        new Dictionary<string, int>(),
                        "plaintext",
                        remoteOwner.OwnerId,
                        remoteOwner.LeaseGeneration,
                        time.GetUtcNow()
                    )
                    {
                        ObjectRole = ZLinkMeshNodeObjectRole.Server,
                        EntrySpotId = "entry-1",
                        State = ZLinkFrameworkRuntimeState.Serving,
                        ObjectCapabilities =
                        [
                            new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.UserSpot,
                                "spot",
                                ZLinkObjectMaintenancePolicyKind.Recreate,
                                false,
                                0,
                                false
                            ),
                        ],
                        Capacity = new ZLinkPlacementCapacity(
                            new ZLinkPopulationCapacity(0, 0, 0),
                            new ZLinkPopulationCapacity(0, 0, 0),
                            [
                                new ZLinkSpotTypeCapacity(
                                    ZLinkPlacementObjectKind.UserSpot,
                                    "spot",
                                    0,
                                    0,
                                    0
                                ),
                            ]
                        ),
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("conflict-cached-spot");
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.UserSpot,
                    spotKey,
                    "spot",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("mesh", remoteRid),
                    10,
                    remoteOwner,
                    ZLinkUserSpotAuthorityPayloadCodec.Encode(
                        new ZLinkUserSpotAuthorityPayload(
                            ZLinkUserSpotAuthorityState.Creating,
                            "spot",
                            "conflict-cached-spot",
                            remoteOwner.OwnerId,
                            checked((ulong)remoteOwner.LeaseGeneration),
                            "mesh",
                            remoteRid,
                            1
                        )
                    ),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, "spot", 1)
                    )
                )
            )
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reserved.Reservation,
                ZLinkUserSpotAuthorityPayloadCodec.Encode(
                    new ZLinkUserSpotAuthorityPayload(
                        ZLinkUserSpotAuthorityState.Ready,
                        "spot",
                        "conflict-cached-spot",
                        remoteOwner.OwnerId,
                        checked((ulong)remoteOwner.LeaseGeneration),
                        "mesh",
                        remoteRid,
                        1
                    )
                )
            )
        );
        var tracker = new ZLinkOwnerLeaseTracker(repository, options, time);
        var resolvers = new ZLinkStoreLocationResolvers(
            repository,
            tracker,
            null,
            options,
            time,
            runtime
        );
        var lookup = new ZLinkSpotLocationKey("conflict-cached-spot");
        var first = await resolvers.ResolveSpotRowAsync(
            lookup,
            0,
            static (row, _) => (Hit: true, Row: row),
            async (k, _) =>
            {
                var (row, _, _) = await resolvers.ReadSpotRowWithStatusAsync(k, default);
                return (Hit: false, Row: row!);
            }
        );
        Assert.False(first.Hit);
        Assert.NotNull(first.Row);

        // Trigger Conflict (which sets reachable=true) followed by a timed-out exact read.
        conflictNextRenew = true;
        hangNextOwnerRead = true;
        var renewal = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await exactReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        time.Advance(options.OwnerLeaseRenewTimeout);
        Assert.False(await renewal.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(runtime.IsStoreReachable);
        hang.TrySetCanceled();

        // Advance past RouteCacheMaxAge while lease has not reached confirmed expiry; cache stays.
        time.Advance(options.RouteCacheMaxAge + TimeSpan.FromSeconds(1));
        var stillCached = await resolvers.ResolveSpotRowAsync(
            lookup,
            0,
            static (row, _) => (Hit: true, Row: row),
            static (_, _) =>
                ValueTask.FromResult((Hit: false, Row: (ZLinkResolvedSpotLocation)null!))
        );
        Assert.True(stillCached.Hit);
        Assert.NotNull(stillCached.Row);
    }

    [Fact]
    public async Task RelocatedActorActivatesOnRejoinedTermAndRunsTurn()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var locationRuntime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var initialTerm = locationRuntime.CurrentTerm;

        // Release the lease in the Store; the next renewal observes refusal, advances the term,
        // and rejoins with a new lease.
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await store.Inner.ReleaseOwnerLeaseAsync(locationRuntime.OwnerToken)
        );
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var rejoinedTerm = locationRuntime.CurrentTerm;
        Assert.True(rejoinedTerm > initialTerm);
        Assert.True(locationRuntime.IsOwnerAdmissionOpen);

        var services = new ServiceCollection()
            .AddSingleton(locationRuntime)
            .AddScoped<RelocationProbeActorFactory>()
            .BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
        };
        registration.SpotNodes["relocation-node"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "relocation-node",
            ActorFactories =
            {
                ["probe"] = new ZLinkActorFactoryRegistration(
                    typeof(RelocationProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(RelocationProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.RecreatePolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var hostRuntime = new ZLinkFrameworkRuntime(
            services,
            new NullBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var state = new ZLinkActorRuntimeState("relocated-actor", time, services: services);
        state._dispatchMailbox.ExecutionAllowed = () => state.ExecutionStatus;
        ZLinkActorContext EnsureContext() =>
            state.GetOrCreateContext(() =>
                new ZLinkActorContext(
                    hostRuntime,
                    state,
                    "mesh",
                    1UL,
                    state.SpotId,
                    new ZLinkBoundSessionService(hostRuntime)
                )
            );
        var coordinator = new ZLinkActorCreationCoordinator(
            hostRuntime,
            services,
            () => null,
            lifecycle: null,
            _ => EnsureContext(),
            (actor, actorState) =>
            {
                actorState.BindActorInstance(actor);
                var context = EnsureContext();
                if (actorState.TryBeginActorConfiguration())
                    actor.Configure();
                return context;
            },
            (_, _, _) => ValueTask.CompletedTask
        );

        var relocation = registration
            .SpotNodes["relocation-node"]
            .ActorFactories["probe"]
            .Relocation;
        var result = await coordinator.RelocateAndBindActorAsync(
            state,
            state.ActorId,
            "probe",
            relocation,
            ReadOnlyMemory<byte>.Empty,
            objectGeneration: 2UL,
            authorityOwnerGeneration: 2UL,
            ZLinkActorClaimMode.StagedRelocation,
            publishActorRef: false,
            CancellationToken.None
        );

        Assert.True(result.Created);
        Assert.Equal(rejoinedTerm, state.ExecutionTerm);
        Assert.Equal(locationRuntime.CurrentAttemptNumber, state.CreatedAttempt);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, state.ExecutionStatus);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, locationRuntime.GetExecutionStatus(state));

        using (
            var turn = await state
                ._dispatchMailbox.EnterAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        )
        {
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, state.ExecutionStatus);
        }
        _ = state.ClearAfterDestroy();
        Assert.Equal(ZLinkActorRuntimeState.NoExecutionTerm, state.ExecutionTerm);
        Assert.Equal(0, state.CreatedAttempt);
        await state._dispatchMailbox.DisposeAsync();
    }

    [Fact]
    public async Task PendingActorStateRemainsUsableAcrossSameTermDiscard()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var oldActor = new ZLinkActorRuntimeState("prior-actor", time);
        oldActor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
        var pendingActor = new ZLinkActorRuntimeState("pending-actor", time);
        Assert.Equal(ZLinkActorRuntimeState.NoExecutionTerm, pendingActor.ExecutionTerm);

        var discarded = new ConcurrentQueue<object>();
        var discardDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.CaptureExecutions = () => new HashSet<object> { oldActor, pendingActor };
        runtime.ExecutionsDiscarded += executions =>
        {
            foreach (var execution in executions)
                discarded.Enqueue(execution);
            discardDone.TrySetResult();
        };

        // Release the lease in the Store so renewal triggers a term transition and rejoins;
        // the initialized prior actor is discarded while the pending state without an
        // incarnation remains unaffected.
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await store.Inner.ReleaseOwnerLeaseAsync(runtime.OwnerToken)
        );
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await discardDone.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Contains(oldActor, discarded);
        Assert.DoesNotContain(pendingActor, discarded);

        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(pendingActor));

        pendingActor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(pendingActor));
    }

    [Fact]
    public async Task HighOriginClockKeepsDeadlineTimerAndLeaseEndAligned()
    {
        var startUptime = TimeSpan.FromDays(60);
        var time = new RecordingTimeProvider(startUptime);
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var token = runtime.OwnerToken;

        // Advance well past the 49.7-day Timer.Change limit so rule 4 schedules its confirmation timer.
        var nextChange = time.WaitForNextChangeAsync(TimeSpan.FromSeconds(5));
        time.AdvanceMonotonic(TimeSpan.FromDays(60));
        _ = runtime.ExecutionRight.Current;
        var lastDue = await nextChange;
        Assert.InRange(lastDue, TimeSpan.Zero, ZLinkExecutionRight.StallConfirmationLimit);

        // Complete confirmation and check that the deadline timer moves cleanly again.
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

        // End the lease and verify GetOwnerLeaseEndedElapsed uses the caller clock's zero origin.
        var endedAt = time.GetElapsedTime(0);
        runtime.ExecutionRight.LeaseLost(token);
        var elapsedAfterEnd = TimeSpan.FromSeconds(3);
        time.AdvanceMonotonic(elapsedAfterEnd);

        var reportedSameClock = runtime.GetOwnerLeaseEndedElapsed(token, time);
        Assert.Equal(endedAt, reportedSameClock);
        Assert.True(time.GetElapsedTime(0) >= reportedSameClock);

        var otherClock = new RecordingTimeProvider(TimeSpan.FromDays(10));
        var reportedOtherClock = runtime.GetOwnerLeaseEndedElapsed(token, otherClock);
        Assert.Equal(otherClock.GetElapsedTime(0) - elapsedAfterEnd, reportedOtherClock);
    }

    [Fact]
    public async Task SameRidInDifferentMeshAppliesOtherHostRule()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        var sharedRid = RoutingId.From("shared-host");
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        await runtime.StartAsync(sharedRid);

        var ownOwner = runtime.OwnerToken;
        var ownDescriptor = new ZLinkMeshNodeDescriptor(
            "mesh-a",
            sharedRid,
            1,
            1,
            "tcp://127.0.0.1:9100",
            new Dictionary<string, int>(),
            "plaintext",
            ownOwner.OwnerId,
            ownOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "entry-a",
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        await store.Inner.UpdateMeshNodeAsync(ownDescriptor, ZLinkLocationWriteIntent.NewClaim);

        // A second host in a different mesh shares the same RID with its own OwnerId.
        var otherOwner = await store.Inner.ClaimLiveOwnerAsync(
            "other-host-owner",
            TimeSpan.FromMinutes(10)
        );
        var otherDescriptor = ownDescriptor with
        {
            MeshName = "mesh-b",
            OwnerId = otherOwner.OwnerId,
            LeaseGeneration = otherOwner.LeaseGeneration,
            Endpoint = "tcp://127.0.0.1:9200",
        };
        await store.Inner.UpdateMeshNodeAsync(otherDescriptor, ZLinkLocationWriteIntent.NewClaim);

        // Listing mesh-a sees only self, so the background namespace scan runs on renewal.
        var tracker = new ZLinkOwnerLeaseTracker(store, options, time);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            tracker,
            null,
            options,
            time,
            runtime
        );
        await resolvers.ListLiveMeshNodesAsync("mesh-a");

        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await runtime.WaitForObjectHostScanAsync().WaitAsync(TimeSpan.FromSeconds(5));

        store.FailAll = true;
        var isolation = ZLinkLocationTimeRules.IsolationTimeout(options);
        var elapsed = TimeSpan.Zero;
        while (elapsed + options.OwnerLeaseRenewInterval < isolation)
        {
            time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);
            elapsed += options.OwnerLeaseRenewInterval;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.True(runtime.IsOwnerAdmissionOpen);
        }
        time.AdvanceMonotonic(isolation - elapsed);
        Assert.False(runtime.IsOwnerAdmissionOpen);
    }

    [Fact]
    public async Task ResolverMeshListingUsesOwnerIdAndKeepsOtherMeshPositive()
    {
        var time = new ControllableTimeProvider();
        var store = new ControllableOutageStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions();
        var sharedRid = RoutingId.From("resolver-shared");
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        await runtime.StartAsync(sharedRid);

        var ownOwner = runtime.OwnerToken;
        var otherOwner = await store.Inner.ClaimLiveOwnerAsync(
            "same-mesh-other-owner",
            TimeSpan.FromMinutes(10)
        );
        var selfMeshA = new ZLinkMeshNodeDescriptor(
            "mesh-a",
            sharedRid,
            1,
            1,
            "tcp://127.0.0.1:9300",
            new Dictionary<string, int>(),
            "plaintext",
            ownOwner.OwnerId,
            ownOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "entry-a",
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        var otherMeshA = new ZLinkMeshNodeDescriptor(
            "mesh-a",
            sharedRid,
            2,
            1,
            "tcp://127.0.0.1:9301",
            new Dictionary<string, int>(),
            "plaintext",
            otherOwner.OwnerId,
            otherOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "entry-a2",
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        var selfMeshB = selfMeshA with { MeshName = "mesh-b" };
        Assert.True(runtime.NamesOtherObjectHost([selfMeshA, otherMeshA]));
        Assert.False(runtime.NamesOtherObjectHost([selfMeshA]));

        var epoch = runtime.ExecutionRight.CurrentStoreEpoch;
        var storeId = runtime.ExecutionRight.CurrentStoreId;
        runtime.ReportMeshNodesListed("mesh-a", [otherMeshA], epoch, storeId);
        // Listing another mesh with only self does not clear mesh-a's positive entry.
        runtime.ReportMeshNodesListed("mesh-b", [selfMeshB], epoch, storeId);

        store.FailAll = true;
        var isolation = ZLinkLocationTimeRules.IsolationTimeout(options);
        var elapsed = TimeSpan.Zero;
        while (elapsed + options.OwnerLeaseRenewInterval < isolation)
        {
            time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);
            elapsed += options.OwnerLeaseRenewInterval;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        }
        time.AdvanceMonotonic(isolation - elapsed);
        Assert.False(runtime.IsOwnerAdmissionOpen);
    }

    [Fact]
    public async Task StaleMeshListingAfterStoreReplacementDoesNotSuppressNewStoreScan()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var scans = 0;
        var store = new InterceptingLocationStore(backing)
        {
            OnScanAsync = async (request, ct, next) =>
            {
                if (request.Prefix == "mesh-node\0")
                    Interlocked.Increment(ref scans);
                return await next(request, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

        var firstOwner = runtime.OwnerToken;
        var oldEpoch = runtime.ExecutionRight.CurrentStoreEpoch;
        var oldStoreId = runtime.ExecutionRight.CurrentStoreId;
        var otherDescriptor = new ZLinkMeshNodeDescriptor(
            "mesh-a",
            RoutingId.From("other-host"),
            1,
            1,
            "tcp://127.0.0.1:9300",
            new Dictionary<string, int>(),
            "plaintext",
            "other-owner-before-replacement",
            1,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "entry-a",
            State = ZLinkFrameworkRuntimeState.Serving,
        };

        // Replace the Store (new empty Store ID, owner row, and counter) so storeEpoch and storeId advance.
        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.StoreIdKey),
                    new ZLinkStoreMutation.Delete(
                        ZLinkProviderLocationRepository.OwnerKey(firstOwner.OwnerId)
                    ),
                    new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.OwnerCounterKey),
                ]
            )
        );
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.NotEqual(oldEpoch, runtime.ExecutionRight.CurrentStoreEpoch);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

        // Stale pre-replacement mesh-a listing with another host must be ignored.
        runtime.ReportMeshNodesListed("mesh-a", [otherDescriptor], oldEpoch, oldStoreId);

        // Listing mesh-b on the new Store with only self must keep _otherObjectHostsInSameMesh false
        // so the next renewal triggers the whole-mesh scan.
        var newEpoch = runtime.ExecutionRight.CurrentStoreEpoch;
        var newStoreId = runtime.ExecutionRight.CurrentStoreId;
        var selfDescriptor = otherDescriptor with
        {
            MeshName = "mesh-b",
            OwnerId = runtime.OwnerToken.OwnerId,
            LeaseGeneration = runtime.OwnerToken.LeaseGeneration,
        };
        runtime.ReportMeshNodesListed("mesh-b", [selfDescriptor], newEpoch, newStoreId);

        Volatile.Write(ref scans, 0);
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await runtime.WaitForObjectHostScanAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(Volatile.Read(ref scans) > 0);
    }

    [Fact]
    public async Task StoreReplacementDuringObjectHostScanDiscardsResult()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var scanStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseScan = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var gateNextMeshScan = false;
        var store = new InterceptingLocationStore(backing)
        {
            OnScanAsync = async (request, ct, next) =>
            {
                if (gateNextMeshScan && request.Prefix == "mesh-node\0")
                {
                    gateNextMeshScan = false;
                    scanStarted.TrySetResult();
                    await releaseScan.Task.WaitAsync(ct);
                    return new ZLinkStoreScanResult.Page(
                        new ZLinkStoreScanPage([], null, time.GetUtcNow())
                    );
                }
                return await next(request, ct);
            },
        };
        var repository = new ZLinkProviderLocationRepository(store, time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var firstOwner = runtime.OwnerToken;
        var oldEpoch = runtime.ExecutionRight.CurrentStoreEpoch;
        runtime.ReportSameMeshObjectHosts(false);

        gateNextMeshScan = true;
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        await scanStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Replace the Store while the empty scan from the prior Store is still in flight.
        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.StoreIdKey),
                    new ZLinkStoreMutation.Delete(
                        ZLinkProviderLocationRepository.OwnerKey(firstOwner.OwnerId)
                    ),
                    new ZLinkStoreMutation.Delete(ZLinkProviderLocationRepository.OwnerCounterKey),
                ]
            )
        );
        time.Advance(options.OwnerLeaseRenewInterval);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.NotEqual(oldEpoch, runtime.ExecutionRight.CurrentStoreEpoch);

        // Complete the old scan with an empty descriptor list; it must not disable rule 3.
        releaseScan.TrySetResult();
        await runtime.WaitForObjectHostScanAsync().WaitAsync(TimeSpan.FromSeconds(5));

        if (!runtime.IsOwnerAdmissionOpen)
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);

        // Simulate elapsed time past IsolationTimeout on the new Store; rule 3 remains active.
        var isolation = ZLinkLocationTimeRules.IsolationTimeout(options);
        time.AdvanceMonotonic(isolation);
        Assert.False(runtime.IsOwnerAdmissionOpen);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConcurrentCloseAndReopenResumesHeldExecution(bool late)
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);

        var actor = new ZLinkActorRuntimeState("held", time);
        actor.BeginExecutionIncarnation(runtime.CurrentTerm, runtime.CurrentAttemptNumber);
        runtime.CaptureExecutions = () => new HashSet<object> { actor };
        var resumed = 0;
        var resumedSignal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.ExecutionResumed += _ =>
        {
            if (Interlocked.Increment(ref resumed) > 0)
                resumedSignal.TrySetResult();
        };
        await Task.Delay(200);
        Interlocked.Exchange(ref resumed, 0);
        resumedSignal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        time.AdvanceMonotonicWithoutTimers(
            options.OwnerLeaseRenewInterval + options.OwnerLeaseRenewTimeout + TimeSpan.FromTicks(1)
        );
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var first = 0;
        Thread? closer = null;
        time.TimestampRead = () =>
        {
            if (!late || Thread.CurrentThread != closer || first != 0)
                return;
            var stack = new StackTrace().ToString();
            if (!stack.Contains("OnExecutionRightChanged"))
                return;
            first = 1;
            held.Set();
            release.Wait();
        };
        closer = new Thread(() => _ = runtime.IsOwnerAdmissionOpen);
        closer.Start();
        if (late)
            Assert.True(held.Wait(TimeSpan.FromSeconds(10)));
        else
            closer.Join();
        Assert.Equal(ZLinkObjectExecutionStatus.Paused, runtime.GetExecutionStatus(actor));

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(actor));
        release.Set();
        closer.Join();
        for (var i = 0; i < 3; i++)
        {
            time.Advance(options.OwnerLeaseRenewInterval);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        }
        await resumedSignal.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.GetExecutionStatus(actor));
        Assert.True(Volatile.Read(ref resumed) > 0);
    }

    private sealed class RelocationProbeActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;

        public void Configure() { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RelocationProbeActorFactory : IZLinkActorFactory
    {
        public ValueTask<IZLinkActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult<IZLinkActor>(new RelocationProbeActor(context));
    }

    private sealed class NullBackendAdapterFactory : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() => null!;

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() => null!;
    }

    private sealed class RecordingTimeProvider : TimeProvider
    {
        private readonly object _gate = new();
        private DateTimeOffset _utcNow = new(2026, 7, 2, 0, 0, 0, TimeSpan.Zero);
        private long _timestamp;
        private TaskCompletionSource<TimeSpan>? _nextChange;

        internal RecordingTimeProvider(TimeSpan initialTimestamp) =>
            _timestamp = initialTimestamp.Ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_gate)
                return _utcNow;
        }

        public override long GetTimestamp() => Volatile.Read(ref _timestamp);

        internal void AdvanceMonotonic(TimeSpan delta)
        {
            lock (_gate)
                _timestamp = checked(_timestamp + delta.Ticks);
        }

        internal async Task<TimeSpan> WaitForNextChangeAsync(TimeSpan timeout)
        {
            TaskCompletionSource<TimeSpan> waiter;
            lock (_gate)
                waiter = _nextChange ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            return await waiter.Task.WaitAsync(timeout);
        }

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) => new RecordingTimer(this);

        private sealed class RecordingTimer(RecordingTimeProvider owner) : ITimer
        {
            private bool _disposed;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (_disposed)
                    return false;
                if (dueTime == Timeout.InfiniteTimeSpan)
                    return true;
                lock (owner._gate)
                {
                    owner._nextChange?.TrySetResult(dueTime);
                    owner._nextChange = null;
                }
                return true;
            }

            public void Dispose() => _disposed = true;

            public ValueTask DisposeAsync()
            {
                _disposed = true;
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class NoOpAutoConnectExecutor : IZLinkAutoConnectExecutor
    {
        public bool Connect(ZLinkAutoConnectTarget target) => true;

        public bool Disconnect(ZLinkAutoConnectTarget target) => true;
    }

    private sealed class ControllableOutageStore(ZLinkInMemoryLocationStore inner)
        : IZLinkLocationRepository
    {
        private Action<ZLinkStoreId, DateTimeOffset>? _storeAnswered;
        private Action? _storeChanged;
        private int _reachable = 1;

        internal ZLinkInMemoryLocationStore Inner => inner;
        internal bool FailAll { get; set; }
        public bool IsStoreReachable => Volatile.Read(ref _reachable) != 0;

        public Func<ZLinkAuthorityKey, string?, ValueTask>? AuthorityObservedAsync
        {
            get => inner.AuthorityObservedAsync;
            set => inner.AuthorityObservedAsync = value;
        }

        public Func<
            ZLinkAuthorityKey,
            ZLinkAuthoritySnapshot?,
            ValueTask
        >? AuthorityReadObservedAsync
        {
            get => inner.AuthorityReadObservedAsync;
            set => inner.AuthorityReadObservedAsync = value;
        }

        public Func<ZLinkAuthorityKey, ValueTask>? AuthorityInvalidatedAsync
        {
            get => inner.AuthorityInvalidatedAsync;
            set => inner.AuthorityInvalidatedAsync = value;
        }

        public void BindStoreObserver(
            Action<ZLinkStoreId, DateTimeOffset> storeAnswered,
            Action storeChanged
        )
        {
            _storeAnswered = storeAnswered;
            _storeChanged = storeChanged;
        }

        public void ForgetStore() => ((IZLinkLocationRepository)inner).ForgetStore();

        public async ValueTask<ZLinkStorePreparationResult> PrepareStoreAsync(
            CancellationToken cancellationToken
        )
        {
            EnsureReachable();
            var result = await inner.PrepareStoreAsync(cancellationToken);
            Volatile.Write(ref _reachable, 1);
            if (result is ZLinkStorePreparationResult.StoreChanged)
                _storeChanged?.Invoke();
            return result;
        }

        public async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            EnsureReachable();
            var result = await inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);
            Volatile.Write(ref _reachable, 1);
            if (result is ZLinkOwnerLeaseClaimResult.Claimed claimed)
                _storeAnswered?.Invoke(StoreA, claimed.StoreNow);
            return result;
        }

        public async ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            EnsureReachable();
            var result = await inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);
            Volatile.Write(ref _reachable, 1);
            if (result is ZLinkOwnerLeaseReadResult.Found found)
                _storeAnswered?.Invoke(StoreA, found.StoreNow);
            return result;
        }

        public async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            EnsureReachable();
            var result = await inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
            Volatile.Write(ref _reachable, 1);
            if (result is ZLinkOwnerLeaseRenewResult.Renewed renewed)
                _storeAnswered?.Invoke(StoreA, renewed.StoreNow);
            return result;
        }

        public ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        ) => inner.UpdateMeshNodeAsync(descriptor, intent, cancellationToken);

        public ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveMeshNodeAsync(key, owner, cancellationToken);

        public ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        ) => inner.ListMeshNodesAsync(meshName, page, cancellationToken);

        public async ValueTask<
            IReadOnlyList<ZLinkMeshNodeDescriptor>
        > ListAllMeshNodeDescriptorsAsync(CancellationToken cancellationToken = default)
        {
            EnsureReachable();
            var result = await inner.ListAllMeshNodeDescriptorsAsync(cancellationToken);
            Volatile.Write(ref _reachable, 1);
            return result;
        }

        public ValueTask<ZLinkLocationWriteResult> UpdateClientServerAsync(
            ZLinkClientServerServerDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        ) => inner.UpdateClientServerAsync(descriptor, intent, cancellationToken);

        public ValueTask<ZLinkLocationWriteStatus> RemoveClientServerAsync(
            ZLinkClientServerServerDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveClientServerAsync(key, owner, cancellationToken);

        public ValueTask<
            ZLinkLocationPage<ZLinkClientServerServerDescriptor>
        > ListClientServersAsync(
            string channelName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        ) => inner.ListClientServersAsync(channelName, page, cancellationToken);

        public ValueTask<ZLinkLocationWriteResult> UpdateFanoutPublisherAsync(
            ZLinkFanoutPublisherDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        ) => inner.UpdateFanoutPublisherAsync(descriptor, intent, cancellationToken);

        public ValueTask<ZLinkLocationWriteStatus> RemoveFanoutPublisherAsync(
            ZLinkFanoutPublisherDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveFanoutPublisherAsync(key, owner, cancellationToken);

        public ValueTask<
            ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>
        > ListFanoutPublishersAsync(
            string channelName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        ) => inner.ListFanoutPublishersAsync(channelName, page, cancellationToken);

        public ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAuthorityAsync(key, cancellationToken);

        public ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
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

        public ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
            string prefix,
            ZLinkAuthorityScanCursor? cursor,
            int limit,
            CancellationToken cancellationToken = default
        ) => inner.ListAuthoritiesAsync(prefix, cursor, limit, cancellationToken);

        public ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ReserveAsync(request, cancellationToken);

        public ValueTask<ReadOnlyMemory<byte>?> ReadCreationRequestAsync(
            string reservationId,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationRequestAsync(reservationId, cancellationToken);

        public ValueTask<ZLinkObjectCommitResult> CommitAsync(
            ZLinkObjectReservation reservation,
            ReadOnlyMemory<byte> readyPayload,
            CancellationToken cancellationToken = default
        ) => inner.CommitAsync(reservation, readyPayload, cancellationToken);

        public ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
            ZLinkObjectReservation reservation,
            ZLinkObjectCreationCompletion completion,
            CancellationToken cancellationToken = default
        ) => inner.CompleteCreationAsync(reservation, completion, cancellationToken);

        public ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationTerminalAsync(operation, cancellationToken);

        public ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) => inner.AbortAsync(reservation, cancellationToken);

        public ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
            ZLinkAggregatePrepareRequest request,
            CancellationToken cancellationToken = default
        ) => inner.PrepareAggregateAsync(request, cancellationToken);

        public ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.CommitAggregateAsync(fence, cancellationToken);

        public ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.AbortAggregateAsync(fence, cancellationToken);

        public ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        private void EnsureReachable()
        {
            if (!FailAll)
                return;
            Volatile.Write(ref _reachable, 0);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "simulated store outage"
            );
        }
    }

    private sealed class InterceptingLocationStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal Func<
            ZLinkStoreKey,
            CancellationToken,
            Func<ZLinkStoreKey, CancellationToken, ValueTask<ZLinkStoreReadResult>>,
            ValueTask<ZLinkStoreReadResult>
        >? OnReadAsync { get; init; }

        internal Func<
            ZLinkStoreWriteRequest,
            CancellationToken,
            Func<ZLinkStoreWriteRequest, CancellationToken, ValueTask<ZLinkStoreWriteResult>>,
            ValueTask<ZLinkStoreWriteResult>
        >? OnWriteAsync { get; init; }

        internal Func<
            ZLinkStoreScanRequest,
            CancellationToken,
            Func<ZLinkStoreScanRequest, CancellationToken, ValueTask<ZLinkStoreScanResult>>,
            ValueTask<ZLinkStoreScanResult>
        >? OnScanAsync { get; init; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) =>
            OnReadAsync is { } read
                ? read(key, cancellationToken, inner.ReadAsync)
                : inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) =>
            OnWriteAsync is { } write
                ? write(request, cancellationToken, inner.WriteAsync)
                : inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) =>
            OnScanAsync is { } scan
                ? scan(request, cancellationToken, inner.ScanAsync)
                : inner.ScanAsync(request, cancellationToken);
    }
}
