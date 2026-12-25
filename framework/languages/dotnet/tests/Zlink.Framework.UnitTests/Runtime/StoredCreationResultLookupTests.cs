// SPDX-License-Identifier: Elastic-2.0

using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class StoredCreationResultLookupTests
{
    private static readonly ZLinkCreationOperationId Operation = new(
        RoutingId.From("source-node"),
        1,
        11,
        13
    );

    private static ZLinkCreationTerminalRecord CreatedRecord(DateTimeOffset now) =>
        new(
            Operation,
            ZLinkActorCreationTerminalCodec.Encode(
                new ActorCreateOperationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    new ActorCreateCompletion(
                        ActorCreateResult.Created,
                        new ActorRef("actor-1", 7, "mesh", RoutingId.From("target-node"))
                    )
                )
            ),
            now.AddMinutes(5),
            now
        );

    [Fact]
    public async Task StoredResultLookupReturnsRecordWhenReadCompletesInBudget()
    {
        var clock = new ManualTimeProvider();
        var expected = CreatedRecord(clock.GetUtcNow());
        var store = new ControlledTerminalReadStore(
            (_, _) =>
                new ValueTask<ZLinkCreationTerminalReadResult>(
                    new ZLinkCreationTerminalReadResult.Found(expected)
                )
        );
        using var deadline = new CancellationTokenSource();
        var original = new TimeoutException("reply channel closed");

        var record = await ZLinkObjectCreationDeadline.ReadStoredResultAfterLostReplyAsync(
            store,
            Operation,
            original,
            clock.GetUtcNow().AddSeconds(10),
            TimeSpan.FromSeconds(3),
            clock,
            deadline.Token,
            CancellationToken.None
        );

        Assert.Equal(1, store.ReadCount);
        Assert.NotNull(record);
        Assert.Equal(expected.Operation, record.Operation);
    }

    [Fact]
    public async Task StoredResultLookupReturnsNullWhenRecordIsMissing()
    {
        var clock = new ManualTimeProvider();
        var store = new ControlledTerminalReadStore(
            (_, _) =>
                new ValueTask<ZLinkCreationTerminalReadResult>(
                    new ZLinkCreationTerminalReadResult.Missing(clock.GetUtcNow())
                )
        );
        using var deadline = new CancellationTokenSource();
        var original = new TimeoutException("reply channel closed");

        var record = await ZLinkObjectCreationDeadline.ReadStoredResultAfterLostReplyAsync(
            store,
            Operation,
            original,
            clock.GetUtcNow().AddSeconds(10),
            TimeSpan.FromSeconds(3),
            clock,
            deadline.Token,
            CancellationToken.None
        );

        Assert.Equal(1, store.ReadCount);
        Assert.Null(record);
    }

    [Fact]
    public async Task StoredResultLookupSkipsReadWhenCallerCancelledBeforeStart()
    {
        var clock = new ManualTimeProvider();
        var store = new ControlledTerminalReadStore(
            (_, _) =>
                new ValueTask<ZLinkCreationTerminalReadResult>(
                    new ZLinkCreationTerminalReadResult.Found(CreatedRecord(clock.GetUtcNow()))
                )
        );
        using var caller = new CancellationTokenSource();
        caller.Cancel();
        using var deadline = new CancellationTokenSource();
        var original = new TimeoutException("reply channel closed");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ZLinkObjectCreationDeadline
                .ReadStoredResultAfterLostReplyAsync(
                    store,
                    Operation,
                    original,
                    clock.GetUtcNow().AddSeconds(10),
                    TimeSpan.FromSeconds(3),
                    clock,
                    deadline.Token,
                    caller.Token
                )
                .AsTask()
        );

        Assert.Equal(0, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupCancelsPromptlyWhenCallerCancelsDuringRead()
    {
        var clock = new ManualTimeProvider();
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var gate = new TaskCompletionSource<ZLinkCreationTerminalReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new ControlledTerminalReadStore(
            async (_, _) =>
            {
                readStarted.TrySetResult();
                return await gate.Task.ConfigureAwait(false);
            }
        );
        using var caller = new CancellationTokenSource();
        using var deadline = new CancellationTokenSource();
        var original = new TimeoutException("reply channel closed");

        var lookup = ZLinkObjectCreationDeadline
            .ReadStoredResultAfterLostReplyAsync(
                store,
                Operation,
                original,
                clock.GetUtcNow().AddSeconds(10),
                TimeSpan.FromSeconds(3),
                clock,
                deadline.Token,
                caller.Token
            )
            .AsTask();
        await readStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        caller.Cancel();
        gate.TrySetResult(
            new ZLinkCreationTerminalReadResult.Found(CreatedRecord(clock.GetUtcNow()))
        );

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => lookup);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupSkipsReadWhenDeadlineAlreadyReached()
    {
        var clock = new ManualTimeProvider();
        var store = new ControlledTerminalReadStore(
            (_, _) =>
                new ValueTask<ZLinkCreationTerminalReadResult>(
                    new ZLinkCreationTerminalReadResult.Found(CreatedRecord(clock.GetUtcNow()))
                )
        );
        using var deadline = new CancellationTokenSource();
        var original = new TimeoutException("reply channel closed");

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkObjectCreationDeadline
                .ReadStoredResultAfterLostReplyAsync(
                    store,
                    Operation,
                    original,
                    clock.GetUtcNow(),
                    TimeSpan.FromSeconds(3),
                    clock,
                    deadline.Token,
                    CancellationToken.None
                )
                .AsTask()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, thrown.Kind);
        Assert.Equal(0, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupReportsDeadlineWhenCallerDeadlineFiresDuringRead()
    {
        var clock = new ManualTimeProvider();
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new ControlledTerminalReadStore(
            async (_, ct) =>
            {
                readStarted.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                return new ZLinkCreationTerminalReadResult.Missing(clock.GetUtcNow());
            }
        );
        using var deadline = new CancellationTokenSource();
        var original = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            "peer disconnected"
        );

        var lookup = ZLinkObjectCreationDeadline
            .ReadStoredResultAfterLostReplyAsync(
                store,
                Operation,
                original,
                clock.GetUtcNow().AddSeconds(1),
                TimeSpan.FromSeconds(30),
                clock,
                deadline.Token,
                CancellationToken.None
            )
            .AsTask();
        await readStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        clock.Advance(TimeSpan.FromSeconds(1));
        deadline.Cancel();

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => lookup);
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, thrown.Kind);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupReportsDeadlineWhenAnswerArrivesAfterDeadline()
    {
        var clock = new ManualTimeProvider();
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var gate = new TaskCompletionSource<ZLinkCreationTerminalReadResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new ControlledTerminalReadStore(
            async (_, _) =>
            {
                readStarted.TrySetResult();
                return await gate.Task.ConfigureAwait(false);
            }
        );
        using var deadline = new CancellationTokenSource();
        var original = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            "peer disconnected"
        );

        var lookup = ZLinkObjectCreationDeadline
            .ReadStoredResultAfterLostReplyAsync(
                store,
                Operation,
                original,
                clock.GetUtcNow().AddSeconds(1),
                TimeSpan.FromSeconds(30),
                clock,
                deadline.Token,
                CancellationToken.None
            )
            .AsTask();
        await readStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        clock.Advance(TimeSpan.FromSeconds(1));
        gate.TrySetResult(
            new ZLinkCreationTerminalReadResult.Found(CreatedRecord(clock.GetUtcNow()))
        );

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => lookup);
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, thrown.Kind);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupReturnsOriginalFailureWhenRenewTimeoutElapsesFirst()
    {
        var clock = new ManualTimeProvider();
        var readStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var store = new ControlledTerminalReadStore(
            async (_, ct) =>
            {
                readStarted.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                return new ZLinkCreationTerminalReadResult.Missing(clock.GetUtcNow());
            }
        );
        using var deadline = new CancellationTokenSource();
        var original = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            "peer disconnected"
        );

        var lookup = ZLinkObjectCreationDeadline
            .ReadStoredResultAfterLostReplyAsync(
                store,
                Operation,
                original,
                clock.GetUtcNow().AddSeconds(30),
                TimeSpan.FromSeconds(3),
                clock,
                deadline.Token,
                CancellationToken.None
            )
            .AsTask();
        await readStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        clock.Advance(TimeSpan.FromSeconds(3));

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => lookup);
        Assert.Same(original, thrown);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupReturnsOriginalFailureWhenStoreIsUnreachable()
    {
        var clock = new ManualTimeProvider();
        var store = new ControlledTerminalReadStore(
            (_, _) =>
                ValueTask.FromException<ZLinkCreationTerminalReadResult>(
                    new IOException("store unreachable")
                )
        );
        using var deadline = new CancellationTokenSource();
        var original = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            "peer disconnected"
        );

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkObjectCreationDeadline
                .ReadStoredResultAfterLostReplyAsync(
                    store,
                    Operation,
                    original,
                    clock.GetUtcNow().AddSeconds(10),
                    TimeSpan.FromSeconds(3),
                    clock,
                    deadline.Token,
                    CancellationToken.None
                )
                .AsTask()
        );

        Assert.Same(original, thrown);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupPropagatesDataLost()
    {
        var clock = new ManualTimeProvider();
        var dataLost = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DataLost,
            "invalid terminal"
        );
        var store = new ControlledTerminalReadStore(
            (_, _) => ValueTask.FromException<ZLinkCreationTerminalReadResult>(dataLost)
        );
        using var deadline = new CancellationTokenSource();
        var original = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            "peer disconnected"
        );

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkObjectCreationDeadline
                .ReadStoredResultAfterLostReplyAsync(
                    store,
                    Operation,
                    original,
                    clock.GetUtcNow().AddSeconds(10),
                    TimeSpan.FromSeconds(3),
                    clock,
                    deadline.Token,
                    CancellationToken.None
                )
                .AsTask()
        );

        Assert.Same(dataLost, thrown);
        Assert.Equal(1, store.ReadCount);
    }

    [Fact]
    public async Task StoredResultLookupReturnsDeadlineWhenOriginalFailureIsDeadlineExceeded()
    {
        var clock = new ManualTimeProvider();
        var store = new ControlledTerminalReadStore(
            (_, _) =>
                new ValueTask<ZLinkCreationTerminalReadResult>(
                    new ZLinkCreationTerminalReadResult.Found(CreatedRecord(clock.GetUtcNow()))
                )
        );
        using var deadline = new CancellationTokenSource();
        var original = ZLinkObjectCreationDeadline.CreateDeadlineExceeded();

        var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkObjectCreationDeadline
                .ReadStoredResultAfterLostReplyAsync(
                    store,
                    Operation,
                    original,
                    clock.GetUtcNow().AddSeconds(10),
                    TimeSpan.FromSeconds(3),
                    clock,
                    deadline.Token,
                    CancellationToken.None
                )
                .AsTask()
        );

        Assert.Same(original, thrown);
        Assert.Equal(0, store.ReadCount);
    }

    private sealed class ControlledTerminalReadStore(
        Func<
            ZLinkCreationOperationId,
            CancellationToken,
            ValueTask<ZLinkCreationTerminalReadResult>
        > read
    ) : ZLinkLocationStoreTestDouble
    {
        private int _reads;

        internal int ReadCount => Volatile.Read(ref _reads);

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _reads);
            return read(operation, cancellationToken);
        }
    }
}
