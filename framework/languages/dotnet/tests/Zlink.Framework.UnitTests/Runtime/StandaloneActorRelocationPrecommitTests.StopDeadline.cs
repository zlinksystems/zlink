using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class StandaloneActorRelocationPrecommitTests
{
    [Fact]
    public async Task Target_disposal_follows_host_relocation_section_fourteen()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var prepared = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            inner
        ).PrepareTargetAsync(
            source.Captured,
            source.Envelope,
            source.Prepare,
            CancellationToken.None
        );
        var store = new PendingTargetStore();
        using var stop = new CancellationTokenSource();
        var pending = new ZLinkStandaloneActorRelocationPrecommitCoordinator(store)
            .AbortTargetAsync(
                prepared,
                source.Envelope,
                source.Prepare,
                static () => true,
                TimeSpan.Zero,
                stop.Token
            )
            .AsTask();
        Assert.Equal(1, store.Calls);
        Assert.False(pending.IsCompleted);
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await pending.WaitAsync(ReadBarrierTimeout)
        );
        store.Response.SetException(new IOException());
        Assert.Equal(1, store.Calls);
    }

    private sealed class PendingTargetStore : ZLinkLocationStoreTestDouble
    {
        internal int Calls;
        internal TaskCompletionSource<ZLinkAuthorityCompareExchangeResult> Response { get; } =
            new();

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref Calls);
            return new(Response.Task);
        }
    }

    // Relocation flow §9 (ZL-245): after cutover (preserveImmediately: false) Preserve must
    // wait for restoreDeadline, whereas before cutover (preserveImmediately: true) it starts
    // immediately without waiting for restoreDeadline.
    [Fact]
    public async Task Source_settlement_honors_preserveImmediately_before_restore_deadline()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new UndecidedPreserveStore(inner);
        using var restoreDeadline = new CancellationTokenSource();
        using var stopDeadline = new CancellationTokenSource();

        var cutoverSettlement = ZLinkStandaloneActorRelocationRuntime
            .SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.FromMilliseconds(5),
                restoreDeadline.Token,
                ReadyRoute,
                stopDeadline.Token,
                preserveImmediately: false
            )
            .AsTask();

        await Task.Delay(TimeSpan.FromMilliseconds(100));
        Assert.Equal(0, store.PreserveCalls);
        Assert.False(cutoverSettlement.IsCompleted);
        stopDeadline.Cancel();
        await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await cutoverSettlement.WaitAsync(ReadBarrierTimeout)
        );

        using var immediateStop = new CancellationTokenSource();
        var immediateSettlement = ZLinkStandaloneActorRelocationRuntime
            .SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                null,
                TimeSpan.FromMilliseconds(5),
                restoreDeadline.Token,
                ReadyRoute,
                immediateStop.Token,
                preserveImmediately: true
            )
            .AsTask();

        await store.PreserveAttempted.Task.WaitAsync(ReadBarrierTimeout);
        Assert.True(store.PreserveCalls >= 1);
        immediateStop.Cancel();
        await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await immediateSettlement.WaitAsync(ReadBarrierTimeout)
        );
    }

    // Host relocation §14 (#5797): a stop deadline that passes while the Preserve
    // fence cannot be decided ends the settlement. The source changes nothing in
    // the Store and never calls it again for that unit.
    [Fact]
    public async Task Source_settlement_stops_calling_the_Store_at_the_stop_deadline()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        var store = new UndecidedPreserveStore(inner);
        using var restoreDeadline = new CancellationTokenSource();
        using var stopDeadline = new CancellationTokenSource();
        restoreDeadline.Cancel();

        var settlement = ZLinkStandaloneActorRelocationRuntime
            .SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.FromMilliseconds(5),
                restoreDeadline.Token,
                ReadyRoute,
                stopDeadline.Token
            )
            .AsTask();

        // The Preserve fence is retried while the stop deadline is not reached.
        await store.Retried.Task.WaitAsync(ReadBarrierTimeout);
        stopDeadline.Cancel();
        await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await settlement.WaitAsync(ReadBarrierTimeout)
        );

        var callsAtStop = store.Calls;
        await Task.Delay(TimeSpan.FromMilliseconds(100));
        Assert.Equal(callsAtStop, store.Calls);
    }

    // Host relocation §14 (#5797): a Store failure that arrives after the stop
    // deadline is not treated as indeterminate and retried; the settlement ends.
    [Fact]
    public async Task Preserve_failure_after_the_stop_deadline_ends_the_settlement()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        using var restoreDeadline = new CancellationTokenSource();
        using var stopDeadline = new CancellationTokenSource();
        restoreDeadline.Cancel();
        var store = new StopThenFailPreserveStore(inner, stopDeadline);

        await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await ZLinkStandaloneActorRelocationRuntime
                .SettleSourceAsync(
                    store,
                    source.Key,
                    source.Steady,
                    source.RelocationId,
                    source.Target,
                    TimeSpan.MaxValue,
                    static () => true,
                    static _ => ValueTask.CompletedTask,
                    TimeSpan.FromMilliseconds(5),
                    restoreDeadline.Token,
                    ReadyRoute,
                    stopDeadline.Token
                )
                .AsTask()
                .WaitAsync(ReadBarrierTimeout)
        );
        Assert.Equal(1, store.Preserves);
    }

    [Fact]
    public async Task Authority_read_completing_at_stop_does_not_submit_Preserve()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        using var stopDeadline = new CancellationTokenSource();
        var store = new StopThenFailPreserveStore(inner, stopDeadline, stopAfterRead: true);

        await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.Zero,
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.Zero,
                CancellationToken.None,
                ReadyRoute,
                stopDeadline.Token
            )
        );
        Assert.Equal(0, store.Preserves);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Preserve_CAS_does_not_submit_an_owner_read_or_write_after_stop(
        int stopAfterRead
    )
    {
        using var stopDeadline = new CancellationTokenSource();
        var provider = new StopDuringPreserveProvider(
            new ZLinkInMemoryLocationStore(),
            stopDeadline,
            stopAfterRead
        );
        var store = new ZLinkProviderLocationRepository(provider);
        var source = await PrepareCapturedSourceAsync(store);
        provider.Arm();

        await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.Zero,
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.Zero,
                CancellationToken.None,
                ReadyRoute,
                stopDeadline.Token
            )
        );
        Assert.Equal(stopAfterRead, provider.Reads);
        Assert.Equal(0, provider.Writes);
    }

    [Fact]
    public async Task Active_settlement_read_observes_stop_before_the_Restore_deadline()
    {
        using var attempt = new CancellationTokenSource();
        using var stopDeadline = new CancellationTokenSource();
        var provider = new StopDuringPreserveProvider(
            new ZLinkInMemoryLocationStore(),
            stopDeadline,
            stopAfterRead: 1
        );
        var store = new ZLinkProviderLocationRepository(provider);
        var source = await PrepareCapturedSourceAsync(store);
        provider.Arm();

        await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.MaxValue,
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.Zero,
                attempt.Token,
                ReadyRoute,
                stopDeadline.Token
            )
        );

        Assert.False(attempt.IsCancellationRequested);
        Assert.True(provider.ReadObservedCancellation);
        Assert.Equal(1, provider.Reads);
        Assert.Equal(0, provider.Writes);
    }

    private sealed class StopDuringPreserveProvider(
        IZLinkLocationStore inner,
        CancellationTokenSource stopDeadline,
        int stopAfterRead
    ) : IZLinkLocationStore
    {
        private bool _armed;
        internal int Reads { get; private set; }
        internal int Writes { get; private set; }
        internal bool ReadObservedCancellation { get; private set; }

        internal void Arm() => _armed = true;

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.ReadAsync(key, cancellationToken);
            if (_armed && ++Reads == stopAfterRead)
            {
                stopDeadline.Cancel();
                ReadObservedCancellation = cancellationToken.IsCancellationRequested;
            }
            return result;
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (_armed)
                Writes++;
            return inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    [Fact]
    public async Task Preserve_success_arriving_at_stop_does_not_restart_settlement()
    {
        var inner = new ZLinkInMemoryLocationRepository();
        var source = await PrepareCapturedSourceAsync(inner);
        using var stopDeadline = new CancellationTokenSource();
        var store = new StopThenFailPreserveStore(inner, stopDeadline, preserveSucceeds: true);

        var stopped = await Assert.ThrowsAsync<ZLinkAuthorityUnsettledAtStopException>(async () =>
            await ZLinkStandaloneActorRelocationRuntime.SettleSourceAsync(
                store,
                source.Key,
                source.Steady,
                source.RelocationId,
                source.Target,
                TimeSpan.Zero,
                static () => true,
                static _ => ValueTask.CompletedTask,
                TimeSpan.Zero,
                CancellationToken.None,
                ReadyRoute,
                stopDeadline.Token
            )
        );
        Assert.Equal(ZLinkAuthorityStopFailureReason.SourcePreservedCleanupFailed, stopped.Reason);
        Assert.Equal(1, store.Preserves);
    }

    private sealed class StopThenFailPreserveStore(
        IZLinkLocationRepository inner,
        CancellationTokenSource stopDeadline,
        bool stopAfterRead = false,
        bool preserveSucceeds = false
    ) : ZLinkLocationStoreTestDouble
    {
        private int _preserves;

        internal int Preserves => Volatile.Read(ref _preserves);

        public override async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            var read = await inner.ReadAuthorityAsync(key, cancellationToken);
            if (stopAfterRead)
                stopDeadline.Cancel();
            return read;
        }

        public override async ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _preserves);
            if (preserveSucceeds)
            {
                var result = await inner.CompareExchangeAuthorityAsync(
                    key,
                    expectedStoreVersion,
                    mutation,
                    cancellationToken
                );
                Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(result);
                stopDeadline.Cancel();
                return result;
            }
            stopDeadline.Cancel();
            throw new IOException("The Store failed as the stop deadline passed.");
        }
    }

    private sealed class UndecidedPreserveStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _calls;
        private int _preserveCalls;

        internal int Calls => Volatile.Read(ref _calls);
        internal int PreserveCalls => Volatile.Read(ref _preserveCalls);

        internal TaskCompletionSource Retried { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource PreserveAttempted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (Interlocked.Increment(ref _calls) > 6)
                Retried.TrySetResult();
            return inner.ReadAuthorityAsync(key, cancellationToken);
        }

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _calls);
            Interlocked.Increment(ref _preserveCalls);
            PreserveAttempted.TrySetResult();
            throw new IOException("The Preserve response was lost.");
        }
    }
}
