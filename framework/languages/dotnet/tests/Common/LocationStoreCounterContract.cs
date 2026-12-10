using Xunit;
using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.Tests;

internal static class LocationStoreCounterContract
{
    internal static async Task VerifyAsync(IZLinkLocationStore store)
    {
        var active = new ZLinkStoreKey("capacity/active");
        var pending = new ZLinkStoreKey("capacity/pending");
        var authority = new ZLinkStoreKey("authority");
        var counterKeys = new[] { active, pending };
        var reserved = await store.WriteAsync(
            new(
                [new ZLinkStoreCondition.SumAtMost(counterKeys, 1, 1)],
                [new ZLinkStoreMutation.Add(pending, 1)]
            )
        );
        var pendingBefore = Assert.IsType<ZLinkStoreReadResult.Found>(
            await store.ReadAsync(pending)
        );
        Assert.Equal(
            Assert.IsType<ZLinkStoreWriteResult.Applied>(reserved).PutVersions[pending],
            pendingBefore.Value.Version
        );
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.SumAtMost(counterKeys, 1, 1)],
                    [new ZLinkStoreMutation.Add(pending, 1)]
                )
            )
        );
        Assert.IsType<ZLinkStoreWriteResult.Corrupt>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(authority, new byte[] { 0xff }, null),
                        new ZLinkStoreMutation.Add(pending, -2),
                    ]
                )
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(authority));
        Assert.Equal(
            pendingBefore.Value.Version,
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(pending)).Value.Version
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Add(pending, -1),
                        new ZLinkStoreMutation.Add(active, long.MaxValue),
                    ]
                )
            )
        );
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new([new ZLinkStoreCondition.SumAtMost(counterKeys, 1, long.MaxValue)], [])
            )
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.SumAtMost(counterKeys, long.MinValue, 0)],
                    [new ZLinkStoreMutation.Add(active, -1)]
                )
            )
        );
        Assert.Equal(
            "9223372036854775806"u8.ToArray(),
            Assert
                .IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(active))
                .Value.Bytes.ToArray()
        );
    }

    // counter.atomicity, 02-location-store-redis.ko.md §2:147–166.
    internal static async Task VerifyAtomicityAsync(IZLinkLocationStore store)
    {
        const int limit = 3;
        ZLinkStoreKey key = new("counter/bounded");
        var results = await RunTogether(
            8,
            _ =>
                store.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.SumAtMost([key], 1, limit)],
                        [new ZLinkStoreMutation.Add(key, 1)]
                    )
                )
        );
        Assert.Equal(limit, results.Count(result => result is ZLinkStoreWriteResult.Applied));
        Assert.All(
            results,
            result =>
                Assert.True(
                    result is ZLinkStoreWriteResult.Applied or ZLinkStoreWriteResult.Conflict
                )
        );
        var current = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key));
        Assert.Equal("3"u8.ToArray(), current.Value.Bytes.ToArray());

        foreach (var corrupt in new[] { "-1"u8.ToArray(), new byte[] { 0xff } })
        {
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(key, corrupt, null)]))
            );
            Assert.IsType<ZLinkStoreWriteResult.Corrupt>(
                await store.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.SumAtMost([key], 1, limit)],
                        [new ZLinkStoreMutation.Add(key, 1)]
                    )
                )
            );
        }

        ZLinkStoreKey unconditional = new("counter/unconditional");
        var adds = await RunTogether(
            ConcurrentSameKeyWrites,
            _ => store.WriteAsync(new([], [new ZLinkStoreMutation.Add(unconditional, 1)]))
        );
        Assert.All(adds, result => Assert.IsType<ZLinkStoreWriteResult.Applied>(result));
        current = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(unconditional));
        Assert.Equal(
            System.Text.Encoding.ASCII.GetBytes(
                ConcurrentSameKeyWrites.ToString(System.Globalization.CultureInfo.InvariantCulture)
            ),
            current.Value.Bytes.ToArray()
        );
    }

    // Same-key contention for the counter atomicity contract (02-location-store-redis.ko.md
    // §2:147-166). Same-key writes are serial by design, so this is a contention size, not a
    // throughput target (#6841 PM decision A). Direct connection, 1-minute load <= 16, 30 runs
    // each: PostgreSQL max 383.572 ms, etcd max 155.613 ms, Redis max 4.130 ms of the 5 s
    // operation timeout — /mnt/nas/work/logs/start/pgm3/logs/
    internal const int ConcurrentSameKeyWrites = 16;

    internal static async Task VerifyConcurrentBatchesAsync(IZLinkLocationStore store)
    {
        const int operations = ConcurrentSameKeyWrites;
        var key = new ZLinkStoreKey("capacity/pending");
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var batches = Enumerable
            .Range(0, operations)
            .Select(async index =>
            {
                var authority = new ZLinkStoreKey($"authority/{index}");
                await start.Task;
                return await store.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Missing(authority)],
                        [
                            new ZLinkStoreMutation.Put(authority, "opaque"u8.ToArray(), null),
                            new ZLinkStoreMutation.Add(key, 1),
                        ]
                    )
                );
            })
            .ToArray();

        start.SetResult();
        foreach (var result in await Task.WhenAll(batches))
            Assert.IsType<ZLinkStoreWriteResult.Applied>(result);
        var current = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key));
        Assert.Equal(
            System.Text.Encoding.ASCII.GetBytes(
                operations.ToString(System.Globalization.CultureInfo.InvariantCulture)
            ),
            current.Value.Bytes.ToArray()
        );
    }

    private static Task<ZLinkStoreWriteResult[]> RunTogether(
        int count,
        Func<int, ValueTask<ZLinkStoreWriteResult>> write
    )
    {
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = Enumerable
            .Range(0, count)
            .Select(async index =>
            {
                await start.Task;
                return await write(index);
            })
            .ToArray();
        start.SetResult();
        return Task.WhenAll(tasks);
    }
}
