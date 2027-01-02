using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class LocationStoreIdTests
{
    private static readonly ZLinkStoreKey StoreIdKey = new("store-id");
    private static readonly TimeSpan LeaseTtl = TimeSpan.FromSeconds(30);
    private readonly ManualTimeProvider _clock = new();

    [Fact]
    public async Task ReadingTheStoreIdNeverCreatesIt()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);

        Assert.Null(await repository.ReadStoreIdAsync(default));
        Assert.Empty(store.Writes);

        var created = await repository.ReadOrCreateStoreIdAsync(default);
        Assert.Equal(created, await repository.ReadStoreIdAsync(default));
        var stored = await ReadAsync(store, StoreIdKey);
        Assert.Equal(created.ToBytes(), stored.Bytes.ToArray());
        Assert.Equal(16, stored.Bytes.Length);
        Assert.Null(stored.ExpiresAt);
    }

    [Fact]
    public async Task HostsThatStartTogetherJoinOneStoreId()
    {
        const int hosts = 8;
        var store = NewStore();
        var everyHostRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var arrived = 0;
        store.BeforeWrite = async request =>
        {
            if (!Writes(request, StoreIdKey))
                return;
            if (Interlocked.Increment(ref arrived) == hosts)
                everyHostRead.SetResult();
            await everyHostRead.Task;
        };

        var joined = await Task.WhenAll(
            Enumerable
                .Range(0, hosts)
                .Select(async _ =>
                    await new ZLinkProviderLocationRepository(store, _clock).PrepareStoreAsync(
                        default
                    )
                )
        );

        var stored = ZLinkStoreId.Read((await ReadAsync(store, StoreIdKey)).Bytes.Span);
        Assert.All(
            joined,
            result =>
                Assert.Equal(
                    stored,
                    Assert.IsType<ZLinkStorePreparationResult.Ready>(result).StoreId
                )
        );
    }

    [Fact]
    public async Task ACreatedStoreIdWhoseResponseWasLostIsKept()
    {
        var store = NewStore();
        store.AfterWrite = request =>
            Writes(request, StoreIdKey)
                ? throw new IOException("lost response")
                : Task.CompletedTask;
        var repository = new ZLinkProviderLocationRepository(store, _clock);

        var created = await repository.ReadOrCreateStoreIdAsync(default);

        Assert.Equal(created, await repository.ReadStoreIdAsync(default));
        Assert.Single(store.Writes, request => Writes(request, StoreIdKey));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(15)]
    [InlineData(17)]
    public async Task AStoreIdOfAnotherLengthIsDamage(int length)
    {
        var store = NewStore();
        await PutAsync(store, StoreIdKey, new byte[length]);
        var repository = new ZLinkProviderLocationRepository(store, _clock);

        foreach (
            var use in new Func<Task>[]
            {
                async () => await repository.ReadStoreIdAsync(default),
                async () => await repository.PrepareStoreAsync(default),
                async () => await repository.ClaimOwnerLeaseAsync("owner", LeaseTtl),
            }
        )
            Assert.Equal(
                ZLinkFrameworkErrorKind.DataLost,
                (await Assert.ThrowsAsync<ZLinkFrameworkException>(use)).Kind
            );
        Assert.Equal(length, (await ReadAsync(store, StoreIdKey)).Bytes.Length);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AClaimInAReplacedStoreIsNamedAndWritesNothing(bool anotherHostJoinedFirst)
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await repository.PrepareStoreAsync(default);
        await ClaimAsync(repository, "owner");

        store.Replace(_clock);
        if (anotherHostJoinedFirst)
            await new ZLinkProviderLocationRepository(store, _clock).PrepareStoreAsync(default);
        var before = await KeysAsync(store);

        Assert.IsType<ZLinkOwnerLeaseClaimResult.StoreChanged>(
            await repository.ClaimOwnerLeaseAsync("owner", LeaseTtl)
        );
        Assert.Equal(before, await KeysAsync(store));
        Assert.DoesNotContain("owner-lease\0owner", before);
    }

    [Fact]
    public async Task AFormatBatchThatReachesAReplacedStoreIsNamedAndWritesNothing()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await PutAsync(store, StoreIdKey, ZLinkStoreId.Create().ToBytes());
        store.BeforeWrite = _ =>
        {
            store.BeforeWrite = null;
            store.Replace(_clock);
            return Task.CompletedTask;
        };

        Assert.IsType<ZLinkStorePreparationResult.StoreChanged>(
            await repository.PrepareStoreAsync(default)
        );
        Assert.Empty(await KeysAsync(store));

        // The process still remembers the old value, so it neither creates nor accepts another one.
        Assert.IsType<ZLinkStorePreparationResult.StoreChanged>(
            await repository.PrepareStoreAsync(default)
        );
        Assert.Empty(await KeysAsync(store));
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            (
                await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await repository.EnsureStoreFormatAsync(default)
                )
            ).Kind
        );
    }

    [Fact]
    public async Task AProcessThatForgotTheStoreJoinsTheNewOne()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        var first = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(default)
        );
        store.Replace(_clock);
        await PutAsync(store, new("zlink:v12:generation-floor"), "7"u8.ToArray());

        repository.ForgetStore();
        var second = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(default)
        );

        Assert.NotEqual(first.StoreId, second.StoreId);
        Assert.Equal(1, (await ClaimAsync(repository, "new-owner")).LeaseGeneration);
        Assert.Equal(
            "7"u8.ToArray(),
            (await ReadAsync(store, new("zlink:v12:generation-floor"))).Bytes.ToArray()
        );
    }

    [Fact]
    public async Task AClaimConflictInTheSameStoreIsTriedAgain()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await repository.PrepareStoreAsync(default);
        store.BeforeWrite = async _ =>
        {
            store.BeforeWrite = null;
            await ClaimAsync(new ZLinkProviderLocationRepository(store, _clock), "faster-owner");
        };

        Assert.Equal(2, (await ClaimAsync(repository, "owner")).LeaseGeneration);
    }

    [Fact]
    public async Task OnlyFormatAndClaimBatchesHoldTheStoreId()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        var ready = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(default)
        );
        Assert.True(store.Writes.Count > 1);
        Assert.All(store.Writes.Skip(1), HoldsStoreId);

        store.Writes.Clear();
        var token = await ClaimAsync(repository, "owner");
        HoldsStoreId(Assert.Single(store.Writes));

        store.Writes.Clear();
        Assert.IsType<ZLinkOwnerLeaseRenewResult.Renewed>(
            await repository.RenewOwnerLeaseAsync(token, LeaseTtl)
        );
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(token)
        );
        Assert.Equal(2, store.Writes.Count);
        Assert.DoesNotContain(
            store.Writes.SelectMany(write => write.Conditions),
            condition => condition is ZLinkStoreCondition.Value value && value.Key == StoreIdKey
        );

        void HoldsStoreId(ZLinkStoreWriteRequest request) =>
            Assert.Equal(
                ready.StoreId.ToBytes(),
                Assert
                    .Single(
                        request.Conditions.OfType<ZLinkStoreCondition.Value>(),
                        condition => condition.Key == StoreIdKey
                    )
                    .Expected.ToArray()
            );
    }

    [Fact]
    public async Task AHostWhoseStoreWasReplacedRejoinsWithANewOwnerId()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await using var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            repository,
            timeProvider: _clock
        );
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var previousOwnerId = runtime.OwnerId;

        store.Replace(_clock);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.NotEqual(previousOwnerId, runtime.OwnerId);
        Assert.Empty(await KeysAsync(store));

        // Step 2 (§5.1): automatic rejoin uses the new OwnerId; the old OwnerId never writes.
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var keys = await KeysAsync(store);
        Assert.DoesNotContain($"owner-lease\0{previousOwnerId}", keys);
        Assert.Contains($"owner-lease\0{runtime.OwnerId}", keys);
        Assert.Contains(StoreIdKey.Value, keys);
    }

    [Fact]
    public async Task AHostThatRejoinedAnotherStoreKeepsItsOwnership()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock))
        {
            IgnoreCancellation = true,
        };
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        var storeIdReadPaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseStoreIdRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var replacedBeforeFirstClaim = 0;
        var pausedFirstStoreIdCheck = 0;

        store.BeforeWrite = request =>
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal))
                && Interlocked.CompareExchange(ref replacedBeforeFirstClaim, 1, 0) == 0
            )
            {
                store.Replace(clock);
            }
            return Task.CompletedTask;
        };
        store.BeforeRead = async key =>
        {
            if (
                Volatile.Read(ref replacedBeforeFirstClaim) == 1
                && key == StoreIdKey
                && Interlocked.CompareExchange(ref pausedFirstStoreIdCheck, 1, 0) == 0
            )
            {
                storeIdReadPaused.TrySetResult();
                await releaseStoreIdRead.Task;
            }
        };

        var firstAttempt = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        try
        {
            await storeIdReadPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            clock.Advance(options.OwnerLeaseRenewTimeout);
            Assert.False(await firstAttempt.WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

            var storeBId = runtime.ExecutionRight.CurrentStoreId;
            var ownerBId = runtime.OwnerId;
            var ownerBToken = runtime.OwnerToken;
            var termB = runtime.CurrentTerm;
            Assert.NotNull(storeBId);
            Assert.True(runtime.IsOwnerAdmissionOpen);

            var replacedEvents = 0;
            runtime.StoreReplaced += () => Interlocked.Increment(ref replacedEvents);

            releaseStoreIdRead.TrySetResult();
            await runtime.LateClaimContinuationTestAccess.WaitAsync(TimeSpan.FromSeconds(5));
            var ownerAfter = runtime.OwnerId;

            Assert.Equal(0, Volatile.Read(ref replacedEvents));
            Assert.True(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.ExecutionRight.Check(termB));
            Assert.Equal(storeBId, runtime.ExecutionRight.CurrentStoreId);
            Assert.Equal(termB, runtime.CurrentTerm);
            Assert.Equal(ownerBId, ownerAfter);
            Assert.Equal(ownerBToken, runtime.OwnerToken);
        }
        finally
        {
            releaseStoreIdRead.TrySetResult();
        }
    }

    [Fact]
    public async Task AHostThatRejoinedAnotherStoreIgnoresStoreChangeFromAnEarlierPreparation()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock));
        await PutAsync(store, StoreIdKey, ZLinkStoreId.Create().ToBytes());
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        var storeIdReadPaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseStoreIdRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var replacedBeforeFormatWrite = 0;
        var pausedStoreIdCheck = 0;

        store.BeforeWrite = request =>
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value == "zlink:v12:format")
                && Interlocked.CompareExchange(ref replacedBeforeFormatWrite, 1, 0) == 0
            )
            {
                store.Replace(clock);
            }
            return Task.CompletedTask;
        };
        store.BeforeRead = async key =>
        {
            if (
                Volatile.Read(ref replacedBeforeFormatWrite) == 1
                && key == StoreIdKey
                && Interlocked.CompareExchange(ref pausedStoreIdCheck, 1, 0) == 0
            )
            {
                storeIdReadPaused.TrySetResult();
                await releaseStoreIdRead.Task;
            }
        };

        var preparation = repository.EnsureStoreFormatAsync(CancellationToken.None).AsTask();
        try
        {
            await storeIdReadPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));

            repository.ForgetStore();
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

            var storeBId = runtime.ExecutionRight.CurrentStoreId;
            var ownerBId = runtime.OwnerId;
            var ownerBToken = runtime.OwnerToken;
            var termB = runtime.CurrentTerm;
            Assert.NotNull(storeBId);
            Assert.True(runtime.IsOwnerAdmissionOpen);

            var replacedEvents = 0;
            runtime.StoreReplaced += () => Interlocked.Increment(ref replacedEvents);

            releaseStoreIdRead.TrySetResult();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await preparation.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            var ownerAfter = runtime.OwnerId;

            Assert.Equal(0, Volatile.Read(ref replacedEvents));
            Assert.True(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.ExecutionRight.Check(termB));
            Assert.Equal(storeBId, runtime.ExecutionRight.CurrentStoreId);
            Assert.Equal(termB, runtime.CurrentTerm);
            Assert.Equal(ownerBId, ownerAfter);
            Assert.Equal(ownerBToken, runtime.OwnerToken);
        }
        finally
        {
            releaseStoreIdRead.TrySetResult();
        }
    }

    [Fact]
    public async Task ALateClaimStoreChangeReplacesAnUnreplacedStoreOnce()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock))
        {
            IgnoreCancellation = true,
        };
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        var storeIdReadPaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseStoreIdRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var replacedBeforeFirstClaim = 0;
        var pausedFirstStoreIdCheck = 0;

        store.BeforeWrite = request =>
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal))
                && Interlocked.CompareExchange(ref replacedBeforeFirstClaim, 1, 0) == 0
            )
            {
                store.Replace(clock);
            }
            return Task.CompletedTask;
        };
        store.BeforeRead = async key =>
        {
            if (
                Volatile.Read(ref replacedBeforeFirstClaim) == 1
                && key == StoreIdKey
                && Interlocked.CompareExchange(ref pausedFirstStoreIdCheck, 1, 0) == 0
            )
            {
                storeIdReadPaused.TrySetResult();
                await releaseStoreIdRead.Task;
            }
        };

        var firstAttempt = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        try
        {
            await storeIdReadPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            clock.Advance(options.OwnerLeaseRenewTimeout);
            Assert.False(await firstAttempt.WaitAsync(TimeSpan.FromSeconds(5)));

            var storeAId = runtime.ExecutionRight.CurrentStoreId;
            var ownerAId = runtime.OwnerId;
            var termBefore = runtime.CurrentTerm;
            Assert.NotNull(storeAId);

            var replacedEvents = 0;
            var replacedSignal = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            runtime.StoreReplaced += () =>
            {
                Interlocked.Increment(ref replacedEvents);
                replacedSignal.TrySetResult();
            };

            releaseStoreIdRead.TrySetResult();
            await replacedSignal.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await runtime.LateClaimContinuationTestAccess.WaitAsync(TimeSpan.FromSeconds(5));
            var ownerAfter = runtime.OwnerId;

            Assert.Equal(1, Volatile.Read(ref replacedEvents));
            Assert.Null(runtime.ExecutionRight.CurrentStoreId);
            Assert.True(runtime.CurrentTerm > termBefore);
            Assert.NotEqual(ownerAId, ownerAfter);

            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.NotNull(runtime.ExecutionRight.CurrentStoreId);
            Assert.NotEqual(storeAId, runtime.ExecutionRight.CurrentStoreId);
        }
        finally
        {
            releaseStoreIdRead.TrySetResult();
        }
    }

    [Fact]
    public async Task ASingleStoreReplacementIsProcessedOnceAcrossObserverAndResult()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock));
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var storeAId = runtime.ExecutionRight.CurrentStoreId;
        var ownerAId = runtime.OwnerId;
        Assert.NotNull(storeAId);

        var replacedEvents = 0;
        runtime.StoreReplaced += () => Interlocked.Increment(ref replacedEvents);

        store.Replace(clock);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        var ownerAfter = runtime.OwnerId;

        Assert.Equal(1, Volatile.Read(ref replacedEvents));
        Assert.Null(runtime.ExecutionRight.CurrentStoreId);
        Assert.NotEqual(ownerAId, ownerAfter);
    }

    [Fact]
    public async Task ARejoinedStoreWithTheSameStoreIdKeepsItsOwnership()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock))
        {
            IgnoreCancellation = true,
        };
        var storeAId = ZLinkStoreId.Create();
        await PutAsync(store, StoreIdKey, storeAId.ToBytes());
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        var storeIdReadPaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseStoreIdRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var replacedBeforeFirstClaim = 0;
        var pausedFirstStoreIdCheck = 0;

        store.BeforeWrite = request =>
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal))
                && Interlocked.CompareExchange(ref replacedBeforeFirstClaim, 1, 0) == 0
            )
            {
                store.Replace(clock);
            }
            return Task.CompletedTask;
        };
        store.AfterRead = async key =>
        {
            if (
                Volatile.Read(ref replacedBeforeFirstClaim) == 1
                && key == StoreIdKey
                && Interlocked.CompareExchange(ref pausedFirstStoreIdCheck, 1, 0) == 0
            )
            {
                storeIdReadPaused.TrySetResult();
                await releaseStoreIdRead.Task;
            }
        };

        var firstAttempt = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        try
        {
            await storeIdReadPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            clock.Advance(options.OwnerLeaseRenewTimeout);
            Assert.False(await firstAttempt.WaitAsync(TimeSpan.FromSeconds(5)));

            // Move from first Store A to Store B.
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            var storeBId = runtime.ExecutionRight.CurrentStoreId;
            Assert.NotNull(storeBId);
            Assert.NotEqual(storeAId, storeBId);

            // Restore a backup that carries Store A's original Store ID (A -> B -> A).
            store.Replace(clock);
            await PutAsync(store, StoreIdKey, storeAId.ToBytes());
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

            Assert.Equal(storeAId, runtime.ExecutionRight.CurrentStoreId);
            var ownerA2Id = runtime.OwnerId;
            var ownerA2Token = runtime.OwnerToken;
            var termA2 = runtime.CurrentTerm;
            Assert.True(runtime.IsOwnerAdmissionOpen);

            var replacedEvents = 0;
            runtime.StoreReplaced += () => Interlocked.Increment(ref replacedEvents);

            releaseStoreIdRead.TrySetResult();
            await runtime.LateClaimContinuationTestAccess.WaitAsync(TimeSpan.FromSeconds(5));
            var ownerAfter = runtime.OwnerId;

            Assert.Equal(0, Volatile.Read(ref replacedEvents));
            Assert.True(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, runtime.ExecutionRight.Check(termA2));
            Assert.Equal(storeAId, runtime.ExecutionRight.CurrentStoreId);
            Assert.Equal(termA2, runtime.CurrentTerm);
            Assert.Equal(ownerA2Id, ownerAfter);
            Assert.Equal(ownerA2Token, runtime.OwnerToken);
        }
        finally
        {
            releaseStoreIdRead.TrySetResult();
        }
    }

    [Fact]
    public async Task APreparationReadBeforeReplacementJoinsTheCurrentStore()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock));
        var storeAId = ZLinkStoreId.Create();
        await PutAsync(store, StoreIdKey, storeAId.ToBytes());
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        var firstReadPaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirstRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var paused = 0;
        store.AfterRead = async key =>
        {
            if (key == StoreIdKey && Interlocked.CompareExchange(ref paused, 1, 0) == 0)
            {
                firstReadPaused.TrySetResult();
                await releaseFirstRead.Task;
            }
        };

        var earlyPrepare = repository.PrepareStoreAsync(CancellationToken.None).AsTask();
        try
        {
            await firstReadPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Another call joins Store A, claims ownership, then observes Store B replacement.
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Equal(storeAId, runtime.ExecutionRight.CurrentStoreId);

            var storeBId = ZLinkStoreId.Create();
            store.Replace(clock);
            await PutAsync(store, StoreIdKey, storeBId.ToBytes());
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Null(runtime.ExecutionRight.CurrentStoreId);

            // Releasing the earlier read must not join the replaced Store A.
            releaseFirstRead.TrySetResult();
            var prepared = await earlyPrepare.WaitAsync(TimeSpan.FromSeconds(5));
            var ready = Assert.IsType<ZLinkStorePreparationResult.Ready>(prepared);
            Assert.Equal(storeBId, ready.StoreId);

            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Equal(storeBId, runtime.ExecutionRight.CurrentStoreId);
        }
        finally
        {
            releaseFirstRead.TrySetResult();
        }
    }

    [Fact]
    public async Task AnAttemptPreparedBeforeStoreReplacementDoesNotClaimInTheNewStore()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock));
        var storeAId = ZLinkStoreId.Create();
        await PutAsync(store, StoreIdKey, storeAId.ToBytes());
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        var ownerAId = runtime.OwnerId;
        var formatWritePaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFormatWrite = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var paused = 0;
        store.AfterWrite = async request =>
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value == "zlink:v12:format")
                && Interlocked.CompareExchange(ref paused, 1, 0) == 0
            )
            {
                formatWritePaused.TrySetResult();
                await releaseFormatWrite.Task;
            }
        };

        var firstAttempt = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        try
        {
            await formatWritePaused.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Replace Store A with Store B and claim Store B with a new OwnerId.
            store.Replace(clock);
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());

            var storeBId = runtime.ExecutionRight.CurrentStoreId;
            var ownerBId = runtime.OwnerId;
            var ownerBToken = runtime.OwnerToken;
            Assert.NotNull(storeBId);
            Assert.NotEqual(storeAId, storeBId);
            Assert.NotEqual(ownerAId, ownerBId);
            Assert.True(runtime.IsOwnerAdmissionOpen);

            releaseFormatWrite.TrySetResult();
            Assert.False(await firstAttempt.WaitAsync(TimeSpan.FromSeconds(5)));

            // The old OwnerId must not have a lease written in Store B.
            var strayLease = await store.Inner.ReadAsync(
                new ZLinkStoreKey($"owner-lease\0{ownerAId}")
            );
            Assert.IsType<ZLinkStoreReadResult.Missing>(strayLease);
            var activeLease = await store.Inner.ReadAsync(
                new ZLinkStoreKey($"owner-lease\0{ownerBId}")
            );
            Assert.IsType<ZLinkStoreReadResult.Found>(activeLease);
            Assert.True(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(storeBId, runtime.ExecutionRight.CurrentStoreId);
            Assert.Equal(ownerBId, runtime.OwnerId);
            Assert.Equal(ownerBToken, runtime.OwnerToken);
        }
        finally
        {
            releaseFormatWrite.TrySetResult();
        }
    }

    [Fact]
    public async Task AClaimWithAnEarlierMembershipDoesNotWriteToTheCurrentStore()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock));
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var changed = 0;
        repository.BindStoreObserver((_, _) => { }, _ => Interlocked.Increment(ref changed));

        var readyA = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(CancellationToken.None)
        );
        Assert.NotNull(readyA.Membership);

        store.Replace(clock);
        repository.ForgetStore(readyA.Membership);
        var readyB = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(CancellationToken.None)
        );
        Assert.NotNull(readyB.Membership);
        Assert.NotEqual(readyA.StoreId, readyB.StoreId);

        var writesBefore = store.Writes.Count;
        var claim = await repository.ClaimOwnerLeaseAsync(
            "owner-from-a",
            LeaseTtl,
            readyA.Membership,
            CancellationToken.None
        );

        var storeChanged = Assert.IsType<ZLinkOwnerLeaseClaimResult.StoreChanged>(claim);
        Assert.Same(readyA.Membership, storeChanged.Membership);
        Assert.Equal(writesBefore, store.Writes.Count);
        Assert.Equal(0, Volatile.Read(ref changed));
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await store.Inner.ReadAsync(new ZLinkStoreKey("owner-lease\0owner-from-a"))
        );
    }

    [Fact]
    public async Task ARestartedRuntimeClaimsItsLeaseOnTheFirstAttemptInTheSameStore()
    {
        var clock = new ControllableTimeProvider();
        var store = new ReplaceableStore(ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock));
        var repository = new ZLinkProviderLocationRepository(store, clock);
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            repository,
            timeProvider: clock
        );

        var rid = RoutingId.From("restart-node");
        await runtime.StartAsync(rid);
        var firstStoreId = runtime.ExecutionRight.CurrentStoreId;
        var firstOwnerId = runtime.OwnerId;
        Assert.NotNull(firstStoreId);
        Assert.Equal(firstOwnerId, runtime.OwnerToken.OwnerId);
        Assert.True(runtime.IsOwnerAdmissionOpen);

        await runtime.StopAsync();

        await runtime.StartAsync(rid);
        Assert.Equal(firstStoreId, runtime.ExecutionRight.CurrentStoreId);
        var secondOwnerId = runtime.OwnerId;
        Assert.NotEqual(firstOwnerId, secondOwnerId);
        Assert.Equal(secondOwnerId, runtime.OwnerToken.OwnerId);
        Assert.True(runtime.IsOwnerAdmissionOpen);
    }

    private ReplaceableStore NewStore() =>
        new(ZLinkInMemoryLocationStore.CreateEmptyForTesting(_clock));

    private static bool Writes(ZLinkStoreWriteRequest request, ZLinkStoreKey key) =>
        request.Mutations.OfType<ZLinkStoreMutation.Put>().Any(put => put.Key == key);

    private static async Task<ZLinkLocationOwnerToken> ClaimAsync(
        ZLinkProviderLocationRepository repository,
        string ownerId
    ) =>
        Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync(ownerId, LeaseTtl)
            )
            .Token;

    private static async Task PutAsync(ReplaceableStore store, ZLinkStoreKey key, byte[] value) =>
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.Inner.WriteAsync(new([], [new ZLinkStoreMutation.Put(key, value, null)]))
        );

    private static async Task<ZLinkStoreValue> ReadAsync(
        ReplaceableStore store,
        ZLinkStoreKey key
    ) => Assert.IsType<ZLinkStoreReadResult.Found>(await store.Inner.ReadAsync(key)).Value;

    private static async Task<string[]> KeysAsync(ReplaceableStore store) =>
        Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.Inner.ScanAsync(new ZLinkStoreScanRequest("", null, 1000))
            )
            .Value.Items.Select(item => item.Key.Value)
            .ToArray();

    private sealed class ReplaceableStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal IZLinkLocationStore Inner { get; private set; } = inner;

        internal List<ZLinkStoreWriteRequest> Writes { get; } = [];

        internal Func<ZLinkStoreWriteRequest, Task>? BeforeWrite { get; set; }

        internal Func<ZLinkStoreWriteRequest, Task>? AfterWrite { get; set; }

        internal Func<ZLinkStoreKey, Task>? BeforeRead { get; set; }

        internal Func<ZLinkStoreKey, Task>? AfterRead { get; set; }

        internal bool IgnoreCancellation { get; set; }

        internal void Replace(TimeProvider clock) =>
            Inner = ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock);

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (BeforeRead is { } before)
                await before(key);
            var result = await Inner.ReadAsync(
                key,
                IgnoreCancellation ? CancellationToken.None : cancellationToken
            );
            if (AfterRead is { } after)
                await after(key);
            return result;
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            lock (Writes)
                Writes.Add(request);
            if (BeforeWrite is { } before)
                await before(request);
            var result = await Inner.WriteAsync(request, cancellationToken);
            if (AfterWrite is { } after)
                await after(request);
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => Inner.ScanAsync(request, cancellationToken);
    }
}
