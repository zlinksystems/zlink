using Etcdserverpb;
using Grpc.Core;

namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class EtcdSharedWriteTests
{
    private static readonly ZLinkStoreKey Capacity = new("capacity");

    private static ZLinkStoreWriteRequest Increment(long limit = 100) =>
        new(
            [new ZLinkStoreCondition.SumAtMost([Capacity], 1, limit)],
            [new ZLinkStoreMutation.Add(Capacity, 1)]
        );

    private static bool Applies(TxnRequest request) =>
        request.Success.Any(op => op.RequestPut is not null);

    // Hold the first decision so the following requests are queued together.
    private static async Task QueueBatch(
        FakeEtcdServer server,
        ZLinkEtcdLocationStore store,
        Action enqueue
    )
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.BeforeCall = (_, _, _) =>
        {
            entered.TrySetResult();
            return release.Task;
        };
        var first = store
            .WriteAsync(new([], [new ZLinkStoreMutation.Add(new("gate"), 1)]))
            .AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        server.BeforeCall = null;
        try
        {
            enqueue();
        }
        finally
        {
            release.TrySetResult();
        }
        await first;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnlyDependentDecisionsRetry(bool change)
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        server.Record("capacity", "1"u8.ToArray());
        server.Record("bad", "01"u8.ToArray());
        var other = new ZLinkStoreKey("other");
        server.Record("other", "1"u8.ToArray());
        await using var store = server.CreateStore();
        var tasks = new List<Task<ZLinkStoreWriteResult>>();
        var attempts = 0;
        await QueueBatch(
            server,
            store,
            () =>
            {
                tasks.Add(store.WriteAsync(Increment()).AsTask());
                tasks.Add(store.WriteAsync(Increment()).AsTask());
                tasks.Add(store.WriteAsync(Increment(3)).AsTask());
                tasks.Add(
                    store
                        .WriteAsync(
                            new(
                                [new ZLinkStoreCondition.Missing(other)],
                                [new ZLinkStoreMutation.Add(new("never"), 1)]
                            )
                        )
                        .AsTask()
                );
                tasks.Add(
                    store.WriteAsync(new([], [new ZLinkStoreMutation.Add(new("bad"), 1)])).AsTask()
                );
                tasks.Add(
                    store
                        .WriteAsync(
                            new([], [new ZLinkStoreMutation.Add(Capacity, long.MaxValue - 2)])
                        )
                        .AsTask()
                );
                server.BeforeCall = (_, message, _) =>
                {
                    if (message is TxnRequest txn && Applies(txn) && ++attempts == 2 && change)
                    {
                        server.Record("capacity", "1"u8.ToArray(), 1500);
                        server.Record("other", "0"u8.ToArray(), 1500);
                        server.Clock(2000);
                    }
                    return Task.CompletedTask;
                };
            }
        );
        var results = await Task.WhenAll(tasks);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(results[0]);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(results[1]);
        if (change)
            Assert.IsType<ZLinkStoreWriteResult.Applied>(results[2]);
        else
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(results[2]);
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(results[3]);
        Assert.IsType<ZLinkStoreWriteResult.Corrupt>(results[4]);
        Assert.IsType<ZLinkStoreWriteResult.Corrupt>(results[5]);
        Assert.Equal(change ? 3 : 2, attempts);
        Assert.Equal(2, server.WriteCount);
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(Capacity));
        Assert.Equal("3"u8.ToArray(), found.Value.Bytes.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CancelOnlyOneCaller(bool sent)
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        await using var store = server.CreateStore();
        using var stop = new CancellationTokenSource();
        Task<ZLinkStoreWriteResult> first = null!,
            second = null!;
        var gate = true;
        await QueueBatch(
            server,
            store,
            () =>
            {
                first = store.WriteAsync(Increment(), stop.Token).AsTask();
                second = store.WriteAsync(Increment(1)).AsTask();
                server.BeforeCall = (_, message, _) =>
                {
                    if (message is TxnRequest txn)
                    {
                        if (gate)
                            gate = false;
                        else if (Applies(txn) == sent)
                            stop.Cancel();
                    }
                    return Task.CompletedTask;
                };
            }
        );
        await Assert.ThrowsAnyAsync<Exception>(() => first);
        if (sent)
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(await second);
        else
            Assert.IsType<ZLinkStoreWriteResult.Applied>(await second);
        Assert.Equal(2, server.WriteCount);
    }

    [Fact]
    public async Task LostApplyFailsDependentConflict()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        await using var store = server.CreateStore();
        Task<ZLinkStoreWriteResult> first = null!,
            second = null!;
        var applies = 0;
        await QueueBatch(
            server,
            store,
            () =>
            {
                first = store.WriteAsync(Increment()).AsTask();
                second = store.WriteAsync(Increment(1)).AsTask();
                server.BeforeCall = (_, message, _) =>
                {
                    if (message is TxnRequest txn && Applies(txn) && ++applies == 2)
                        throw new RpcException(new Status(StatusCode.Internal, "lost"));
                    return Task.CompletedTask;
                };
            }
        );
        await Assert.ThrowsAnyAsync<IOException>(() => first);
        await Assert.ThrowsAnyAsync<IOException>(() => second);
    }

    [Fact]
    public async Task PutCompletesWhileAddApplyIsBlocked()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        await using var store = server.CreateStore();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.BeforeCall = (_, message, _) =>
        {
            if (message is TxnRequest txn && Applies(txn) && entered.TrySetResult())
                return release.Task;
            return Task.CompletedTask;
        };
        var add = store.WriteAsync(Increment()).AsTask();
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var put = store
                .WriteAsync(
                    new([], [new ZLinkStoreMutation.Put(new("owner"), new byte[] { 1 }, null)])
                )
                .AsTask();
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await put.WaitAsync(TimeSpan.FromSeconds(2))
            );
            Assert.False(add.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.IsType<ZLinkStoreWriteResult.Applied>(await add);
    }

    [Fact]
    public async Task MissingAfterPutSplitsCounterTransactions()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        await using var store = server.CreateStore();
        var x = new ZLinkStoreKey("x");
        Task<ZLinkStoreWriteResult> first = null!,
            second = null!;
        await QueueBatch(
            server,
            store,
            () =>
            {
                first = store
                    .WriteAsync(
                        new(
                            [],
                            [
                                new ZLinkStoreMutation.Add(Capacity, 1),
                                new ZLinkStoreMutation.Put(x, "1"u8.ToArray(), null),
                            ]
                        )
                    )
                    .AsTask();
                second = store
                    .WriteAsync(
                        new(
                            [new ZLinkStoreCondition.Missing(x)],
                            [new ZLinkStoreMutation.Add(Capacity, 1)]
                        )
                    )
                    .AsTask();
            }
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(await first);
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(await second);
        Assert.Equal(2, server.WriteCount);
    }

    [Fact]
    public async Task DeadlineBeforeApplyPreventsWrite()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        await using var store = server.CreateStore(timeout: TimeSpan.FromMilliseconds(250));
        server.BeforeCall = (_, _, context) => Task.Delay(1000, context.CancellationToken);
        await Assert.ThrowsAnyAsync<IOException>(() => store.WriteAsync(Increment()).AsTask());
        Assert.Equal(0, server.WriteCount);
    }

    [Fact]
    public async Task MissingConditionDoesNotHideMissingCounterPayload()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        server.Record("x", [1]);
        var y = new ZLinkStoreKey("y");
        var metadata = new byte[14];
        metadata[0] = 1;
        metadata[13] = 1;
        server.Seed(FakeEtcdServer.Key("test", "m", "y"), metadata);
        await using var store = server.CreateStore();
        Task<ZLinkStoreWriteResult> broken = null!,
            healthy = null!;
        await QueueBatch(
            server,
            store,
            () =>
            {
                broken = store
                    .WriteAsync(
                        new(
                            [new ZLinkStoreCondition.Missing(new("x"))],
                            [new ZLinkStoreMutation.Add(y, 1)]
                        )
                    )
                    .AsTask();
                healthy = store.WriteAsync(Increment()).AsTask();
            }
        );
        await Assert.ThrowsAnyAsync<IOException>(() => broken);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(await healthy);
    }

    private sealed class HoldContext : SynchronizationContext
    {
        private readonly Queue<(SendOrPostCallback Callback, object? State)> pending = new();

        public override void Post(SendOrPostCallback d, object? state)
        {
            lock (pending)
                pending.Enqueue((d, state));
        }

        public void ReleaseAll()
        {
            while (true)
            {
                (SendOrPostCallback Callback, object? State) item;
                lock (pending)
                {
                    if (pending.Count == 0)
                        return;
                    item = pending.Dequeue();
                }
                item.Callback(item.State);
            }
        }
    }

    [Fact]
    public async Task CancelledPutBeforeFirstRpcSkipsRpcAndDisposes()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        var store = server.CreateStore();
        using var stop = new CancellationTokenSource();
        var hold = new HoldContext();
        var previous = SynchronizationContext.Current;
        Task<ZLinkStoreWriteResult> write;
        SynchronizationContext.SetSynchronizationContext(hold);
        try
        {
            write = store
                .WriteAsync(
                    new([], [new ZLinkStoreMutation.Put(new("x"), new byte[] { 1 }, null)]),
                    stop.Token
                )
                .AsTask();
            stop.Cancel();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }
        hold.ReleaseAll();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => write);
        await store.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(
            0,
            server.Calls.Count(call => call.Method.Contains("Txn", StringComparison.Ordinal))
        );
    }
}
