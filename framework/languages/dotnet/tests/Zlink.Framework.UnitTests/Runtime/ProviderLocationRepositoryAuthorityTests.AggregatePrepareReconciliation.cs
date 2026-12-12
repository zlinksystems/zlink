using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.UnitTests.Runtime;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AggregatePublicationProbeAbortsOnlyItsOwnPreparedAttempt(bool replaced)
    {
        var (_, repository, aggregate) = await SeedInventoryFixtureAsync(1);
        var participant = Assert.Single(aggregate.Participants);
        var source = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(participant.Key)
            )
            .Snapshot;
        var authority = new LostAggregatePrepareReplyStore(repository, replaced);
        var relocation = new InMemoryRelocationStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(
            new AuditRuntimeFailureReporter(),
            authority,
            relocation
        );
        var request = new ZLinkAggregateRelocationRequest(
            aggregate.AggregateId,
            aggregate.AggregateGeneration,
            1,
            [
                new(
                    new(
                        participant.Key,
                        source.Allocation.ObjectKind,
                        source.ObjectGeneration,
                        source.AuthorityOwnerGeneration,
                        ReadOnlyMemory<byte>.Empty,
                        [],
                        []
                    ),
                    participant.ExpectedStoreVersion,
                    participant.OwnerTransition,
                    participant.AuthorityPayload,
                    participant.MembershipMutation
                ),
            ],
            aggregate.TargetDescriptor,
            aggregate.TargetDescriptorLifecycleGeneration,
            aggregate.Capacity,
            aggregate.TargetOwner,
            new(
                source.Allocation.Descriptor.Rid.ToHex(),
                source.Allocation.DescriptorLifecycleGeneration,
                source.OwnerId,
                checked((ulong)source.OwnerLeaseGeneration),
                source.StoreVersion
            )
        );

        var failure = await Assert.ThrowsAsync<IOException>(async () =>
            await coordinator.PublishAsync(request)
        );

        Assert.Same(authority.Failure, failure);
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
        if (replaced)
        {
            Assert.Contains(
                relocation.Payloads.Values,
                static payload => payload.AsSpan().StartsWith("ZLTM"u8)
            );
            Assert.Equal(
                ZLinkAggregateCommitResult.Committed,
                await repository.CommitAggregateAsync(fence, [], default, new(participant.Key, 2))
            );
        }
        else
        {
            Assert.Equal(
                ZLinkAggregateAbortResult.AlreadyAborted,
                await repository.AbortAggregateAsync(fence)
            );
            Assert.DoesNotContain(
                relocation.Payloads.Values,
                static payload => payload.AsSpan().StartsWith("ZLTM"u8)
            );
        }
    }

    private sealed class LostAggregatePrepareReplyStore(
        IZLinkLocationRepository repository,
        bool replaced
    ) : ZLinkLocationStoreTestDouble
    {
        internal IOException Failure { get; } = new("The aggregate prepare reply was lost.");

        public override async ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
            ZLinkAggregatePrepareRequest request,
            CancellationToken cancellationToken = default
        )
        {
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await repository.PrepareAggregateAsync(request, cancellationToken)
            );
            var prepared = request.Relocation!;
            if (replaced)
            {
                Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
                    await repository.PrepareAggregateAsync(
                        request with
                        {
                            Relocation = prepared with
                            {
                                Target = prepared.Target! with { AttemptGeneration = 2 },
                            },
                        },
                        cancellationToken
                    )
                );
            }
            var representative = Assert.Single(request.Participants).Key;
            var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(representative, cancellationToken)
            );
            Assert.Equal(
                Pb.RelocationPhase.Prepared,
                read.Snapshot.Relocation?.Phase
            );
            Assert.Equal(replaced ? 2UL : 1UL, read.Snapshot.Relocation?.Target?.AttemptGeneration);
            throw Failure;
        }

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) => repository.ReadAuthorityAsync(key, cancellationToken);

        public override ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => repository.AbortAggregateAsync(fence, cancellationToken);
    }

    public enum PrepareWrite
    {
        Claim,
        Participant,
        Publish,
    }

    [Theory]
    [InlineData(PrepareWrite.Claim)]
    [InlineData(PrepareWrite.Participant)]
    [InlineData(PrepareWrite.Publish)]
    public async Task AggregatePrepareReconciliationClassifiesLinkedDeadlineCancellation(
        PrepareWrite phase
    )
    {
        var (inner, _, request) = await SeedInventoryFixtureAsync(1);
        var time = new ControllableTimeProvider();
        using var caller = new CancellationTokenSource();
        var inspect = new InspectAuthorityBatchLocationStore(inner);
        var provider = new ApplyThenThrowLocationStore(inspect);
        var aggregateKey = new ZLinkStoreKey(
            AggregatePrefix(
                new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration)
            )
        );
        var timeout = TimeSpan.FromSeconds(5);
        var deadlineScheduled = false;
        OperationCanceledException? providerCancellation = null;
        var reconciliationReads = 0;
        inspect.Inspect = write =>
        {
            if (!IsPrepareWrite(write, aggregateKey, phase))
                return Task.CompletedTask;

            provider.ThrowAfterNextWrite = true;
            inspect.Inspect = null;
            inspect.BeforeRead = async (key, token) =>
            {
                var isConfirmation = phase switch
                {
                    PrepareWrite.Claim => key == aggregateKey,
                    PrepareWrite.Participant => key == aggregateKey,
                    _ => key.Value.Contains(":page:", StringComparison.Ordinal),
                };
                if (!isConfirmation && key != aggregateKey)
                    return;
                reconciliationReads++;
                if (reconciliationReads > (phase == PrepareWrite.Publish ? 2 : 1))
                    throw new IOException("The original reconciliation did not finish.");

                if (!isConfirmation)
                {
                    time.AdvanceMonotonic(TimeSpan.FromSeconds(4));
                    return;
                }

                using var linked = CancellationTokenSource.CreateLinkedTokenSource(token);
                var remaining = phase == PrepareWrite.Publish ? TimeSpan.FromSeconds(1) : timeout;
                deadlineScheduled = time.HasTimerDueIn(remaining);
                time.AdvanceMonotonic(remaining);
                if (!linked.IsCancellationRequested)
                    await Task.Delay(Timeout.InfiniteTimeSpan, linked.Token);
                providerCancellation = new OperationCanceledException(linked.Token);
                throw providerCancellation;
            };
            return Task.CompletedTask;
        };

        var repository = new ZLinkProviderLocationRepository(provider, time);
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository
                .PrepareAggregateAsync(request, caller.Token)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(15))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.NotNull(providerCancellation);
        Assert.Same(providerCancellation, failure.InnerException);
        Assert.True(deadlineScheduled);
        Assert.False(caller.IsCancellationRequested);
        Assert.Equal(phase == PrepareWrite.Publish ? 2 : 1, reconciliationReads);
    }

    [Theory]
    [InlineData(PrepareWrite.Claim)]
    [InlineData(PrepareWrite.Participant)]
    [InlineData(PrepareWrite.Publish)]
    public async Task AggregatePrepareReconciliationPreservesCallerCancellation(PrepareWrite phase)
    {
        var (inner, _, request) = await SeedInventoryFixtureAsync(1);
        var time = new ControllableTimeProvider();
        using var caller = new CancellationTokenSource();
        var inspect = new InspectAuthorityBatchLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(inspect, time);
        var aggregateKey = new ZLinkStoreKey(
            AggregatePrefix(
                new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration)
            )
        );
        if (phase == PrepareWrite.Publish)
        {
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await repository.PrepareAggregateAsync(request)
            );
            inspect.BeforeRead = (key, _) =>
            {
                if (key.Value.Contains(":page:", StringComparison.Ordinal))
                    caller.Cancel();
                return Task.CompletedTask;
            };
        }
        else
        {
            inspect.Inspect = write =>
            {
                if (IsPrepareWrite(write, aggregateKey, phase))
                {
                    if (phase == PrepareWrite.Participant)
                        inspect.BeforeRead = (key, _) =>
                            key == aggregateKey
                                ? Task.FromException(
                                    new IOException("The provider is unavailable.")
                                )
                                : Task.CompletedTask;
                    caller.Cancel();
                }
                return Task.CompletedTask;
            };
        }
        var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await repository
                .PrepareAggregateAsync(request, caller.Token)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(15))
        );
        Assert.Equal(caller.Token, failure.CancellationToken);
    }

    [Fact]
    public async Task AggregatePrepareReportsInternalDeadlineWithCauseWhenReplyIsLost()
    {
        var (inner, _, request) = await SeedInventoryFixtureAsync(1);
        var time = new ControllableTimeProvider();
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var inspect = new InspectAuthorityBatchLocationStore(inner);
        var provider = new ApplyThenThrowLocationStore(inspect);
        var aggregateKey = new ZLinkStoreKey(
            AggregatePrefix(
                new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration)
            )
        );
        inspect.Inspect = write =>
        {
            if (
                write
                    .Conditions.OfType<ZLinkStoreCondition.Version>()
                    .Any(condition => condition.Key == aggregateKey)
                && write
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key == aggregateKey)
            )
            {
                provider.ThrowAfterNextWrite = true;
                inspect.BeforeRead = (key, _) =>
                {
                    if (key != aggregateKey)
                        return Task.CompletedTask;
                    if (readStarted.TrySetResult())
                        return releaseRead.Task;
                    throw new IOException("The provider is unavailable.");
                };
            }
            return Task.CompletedTask;
        };

        var repository = new ZLinkProviderLocationRepository(provider, time);
        var prepare = repository.PrepareAggregateAsync(request).AsTask();
        var testLimit = TimeSpan.FromSeconds(15);

        try
        {
            await readStarted.Task.WaitAsync(testLimit);
            var timeout = TimeSpan.FromSeconds(5);
            var deadlineScheduled = time.HasTimerDueIn(timeout);
            time.AdvanceMonotonic(timeout);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await prepare.WaitAsync(testLimit)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            var cause = Assert.IsAssignableFrom<OperationCanceledException>(failure.InnerException);
            Assert.True(cause.CancellationToken.IsCancellationRequested);
            Assert.True(deadlineScheduled);
        }
        finally
        {
            releaseRead.TrySetResult();
        }
    }

    private static bool IsPrepareWrite(
        ZLinkStoreWriteRequest write,
        ZLinkStoreKey aggregateKey,
        PrepareWrite phase
    ) =>
        phase switch
        {
            PrepareWrite.Claim => write
                .Conditions.OfType<ZLinkStoreCondition.Missing>()
                .Any(condition => condition.Key == aggregateKey),
            PrepareWrite.Participant => write
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(put => put.Key.Value.Contains(":participant:", StringComparison.Ordinal)),
            _ => write
                .Conditions.OfType<ZLinkStoreCondition.Version>()
                .Any(condition => condition.Key == aggregateKey)
                && write
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key == aggregateKey),
        };
}
