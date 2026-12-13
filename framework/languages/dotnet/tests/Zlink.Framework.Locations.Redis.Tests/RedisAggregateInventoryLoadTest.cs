using System.Diagnostics;
using System.Text;
using StackExchange.Redis;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Locations.Redis.Tests;

public sealed class RedisAggregateInventoryLoadTest
{
    private const int MaximumBatchKeys = 2048;
    private const int MaximumBatchBytes = 4 * 1024 * 1024;
    [SkippableFact]
    public async Task Stores10100ParticipantsUnderLoadAndPause()
    {
        var endpoint = Environment.GetEnvironmentVariable("D26B_REDIS_ENDPOINT");
        Skip.If(string.IsNullOrWhiteSpace(endpoint), "Set D26B_REDIS_ENDPOINT to run the inventory load test.");
        var keyPrefix = $"d26b:inventory-load:{Guid.NewGuid():N}";
        await using var redisStore = new ZLinkRedisLocationStore(new ZLinkRedisLocationOptions
        {
            ConnectionString = endpoint,
            KeyPrefix = keyPrefix,
        });
        var store = new CountingStore(redisStore);
        var payload = new byte[] { 1 };
        var mutation = new byte[] { 2 };
        var participants = Enumerable.Range(0, 10_100)
            .Select(index => new ZLinkAggregateParticipant(
                ZLinkAuthorityKeyCodec.EncodeActor($"actor-{index:D5}"),
                "v1",
                ZLinkAuthorityGenerationTransition.Preserve,
                payload,
                mutation
            ))
            .ToArray();

        using var stop = new CancellationTokenSource();
        var workers = Enumerable.Range(0, 12).Select(_ => Task.Run(() =>
        {
            long value = 1;
            while (!stop.IsCancellationRequested)
                value = unchecked(value * 1664525 + 1013904223);
            GC.KeepAlive(value);
        })).ToArray();
        try
        {
            for (var attempt = 1; attempt <= 30; attempt++)
            {
                var fence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
                var started = Stopwatch.GetTimestamp();
                try
                {
                    await ZLinkAggregateInventory.SealAsync(store, "zlink:v11:", fence, participants, default);
                    Assert.Equal(22, store.WriteCount);
                    Assert.InRange(store.MaximumUniqueKeys, 1, MaximumBatchKeys);
                    Assert.InRange(store.MaximumEncodedBytes, 1, MaximumBatchBytes);
                    Console.WriteLine($"TRIAL attempt={attempt} elapsed_ms={Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} result=PASS");
                }
                catch (Exception error)
                {
                    Console.WriteLine($"TRIAL attempt={attempt} elapsed_ms={Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} result=FAIL error={error.GetType().Name}:{error.Message}");
                    throw;
                }
                finally
                {
                    await DeletePrefixAsync(redisStore, ZLinkAggregateInventory.KeyPrefix("zlink:v11:", fence));
                    store.Reset();
                }
            }

            var conflictFence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
            var conflictStore = new CountingStore(redisStore, conflictFirstWrite: true);
            await ZLinkAggregateInventory.SealAsync(
                conflictStore,
                "zlink:v11:",
                conflictFence,
                participants.Take(1).ToArray(),
                default
            );
            Assert.Equal(4, conflictStore.WriteCount);
            await DeletePrefixAsync(redisStore, ZLinkAggregateInventory.KeyPrefix("zlink:v11:", conflictFence));

            var differentFence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
            var differentStore = new CountingStore(
                redisStore,
                conflictFirstWrite: true,
                conflictingValue: new byte[] { 0xff }
            );
            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
                ZLinkAggregateInventory.SealAsync(
                    differentStore,
                    "zlink:v11:",
                    differentFence,
                    participants.Take(1).ToArray(),
                    default
                ).AsTask()
            );
            await DeletePrefixAsync(
                redisStore,
                ZLinkAggregateInventory.KeyPrefix("zlink:v11:", differentFence)
            );

            var byteFence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
            var byteLimited = Enumerable.Range(0, 18)
                .Select(index => new ZLinkAggregateParticipant(
                    ZLinkAuthorityKeyCodec.EncodeActor($"byte-limited-{index:D2}"),
                    "v1",
                    ZLinkAuthorityGenerationTransition.Preserve,
                    new byte[500 * 1024],
                    mutation
                ))
                .ToArray();
            var byteStore = new CountingStore(redisStore);
            await ZLinkAggregateInventory.SealAsync(byteStore, "zlink:v11:", byteFence, byteLimited, default);
            Assert.Equal(5, byteStore.WriteCount);
            Assert.True(byteStore.MaximumEncodedBytes > 1_000_000);
            Assert.InRange(byteStore.MaximumEncodedBytes, 1, MaximumBatchBytes);
            await DeletePrefixAsync(redisStore, ZLinkAggregateInventory.KeyPrefix("zlink:v11:", byteFence));

            var ready = Environment.GetEnvironmentVariable("D26B_PAUSE_READY_FILE");
            if (!string.IsNullOrWhiteSpace(ready))
            {
                await File.WriteAllTextAsync(ready, "ready");
                var release = Environment.GetEnvironmentVariable("D26B_PAUSE_RELEASE_FILE")
                    ?? throw new InvalidOperationException("D26B_PAUSE_RELEASE_FILE is required when a pause marker is configured.");
                while (!File.Exists(release)) await Task.Delay(5);
                var pauseFence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
                var pauseStarted = Stopwatch.GetTimestamp();
                try
                {
                    await ZLinkAggregateInventory.SealAsync(store, "zlink:v11:", pauseFence, participants, default);
                    Assert.Fail("CLIENT PAUSE should exceed the Store's fixed 5 second operation timeout.");
                }
                catch (Exception error)
                {
                    Assert.IsType<TimeoutException>(error);
                    Assert.InRange(Stopwatch.GetElapsedTime(pauseStarted).TotalMilliseconds, 4_500, 6_500);
                    Console.WriteLine($"PAUSE_TRIAL elapsed_ms={Stopwatch.GetElapsedTime(pauseStarted).TotalMilliseconds:F0} result=EXPECTED_TIMEOUT");
                }
                using (var connection = await ConnectionMultiplexer.ConnectAsync(endpoint))
                    Assert.True((await connection.GetDatabase().PingAsync()) > TimeSpan.Zero);
                await ZLinkAggregateInventory.SealAsync(store, "zlink:v11:", pauseFence, participants, default);
                Console.WriteLine("PAUSE_RECOVERY result=PASS");
                await DeletePrefixAsync(redisStore, ZLinkAggregateInventory.KeyPrefix("zlink:v11:", pauseFence));
            }
        }
        finally
        {
            stop.Cancel();
            await Task.WhenAll(workers);
        }
    }

    private static async Task DeletePrefixAsync(IZLinkLocationStore store, string prefix)
    {
        ZLinkStoreScanCursor? cursor = null;
        var keys = new List<ZLinkStoreKey>();
        do
        {
            var result = await store.ScanAsync(new(prefix, cursor, 1000));
            var page = Assert.IsType<ZLinkStoreScanResult.Page>(result);
            keys.AddRange(page.Value.Items.Select(static item => item.Key));
            cursor = page.Value.NextCursor;
        } while (cursor is not null);
        foreach (var batch in keys.Chunk(MaximumBatchKeys))
            await store.WriteAsync(new([], batch.Select(static key => (ZLinkStoreMutation)new ZLinkStoreMutation.Delete(key)).ToArray()));
    }

    private sealed class CountingStore(
        IZLinkLocationStore inner,
        bool conflictFirstWrite = false,
        byte[]? conflictingValue = null
    ) : IZLinkLocationStore
    {
        private int _writeCount;
        private int _maximumUniqueKeys;
        private long _maximumEncodedBytes;
        private int _conflictNext = conflictFirstWrite ? 1 : 0;

        internal int WriteCount => Volatile.Read(ref _writeCount);
        internal int MaximumUniqueKeys => Volatile.Read(ref _maximumUniqueKeys);
        internal long MaximumEncodedBytes => Volatile.Read(ref _maximumEncodedBytes);
        internal void Reset()
        {
            Volatile.Write(ref _writeCount, 0);
            Volatile.Write(ref _maximumUniqueKeys, 0);
            Volatile.Write(ref _maximumEncodedBytes, 0);
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(ZLinkStoreKey key, CancellationToken cancellationToken = default) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(ZLinkStoreWriteRequest request, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _writeCount);
            var conditionKeys = request.Conditions.OfType<ZLinkStoreCondition.Missing>().Select(static condition => condition.Key).ToArray();
            var mutationKeys = request.Mutations.OfType<ZLinkStoreMutation.Put>().Select(static mutation => mutation.Key).ToArray();
            var unique = conditionKeys.Concat(mutationKeys).Distinct().Count();
            var encoded = conditionKeys.Concat(mutationKeys).Sum(static key => Encoding.UTF8.GetByteCount(key.Value))
                + request.Mutations.OfType<ZLinkStoreMutation.Put>().Sum(static put => put.Bytes.Length);
            InterlockedExtensions.Max(ref _maximumUniqueKeys, unique);
            InterlockedExtensions.Max(ref _maximumEncodedBytes, encoded);
            if (Interlocked.Exchange(ref _conflictNext, 0) == 1)
            {
                var condition = request.Conditions[0];
                var key = ((ZLinkStoreCondition.Missing)condition).Key;
                var mutation = request.Mutations.Single(item => item is ZLinkStoreMutation.Put put && put.Key == key);
                if (conflictingValue is not null)
                    mutation = new ZLinkStoreMutation.Put(key, conflictingValue, null);
                _ = inner.WriteAsync(new([condition], [mutation]), cancellationToken).AsTask().GetAwaiter().GetResult();
                return ValueTask.FromResult<ZLinkStoreWriteResult>(new ZLinkStoreWriteResult.Conflict(DateTimeOffset.UtcNow));
            }
            return inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(ZLinkStoreScanRequest request, CancellationToken cancellationToken = default) => inner.ScanAsync(request, cancellationToken);
    }

    private static class InterlockedExtensions
    {
        internal static void Max(ref int location, int value)
        {
            var current = Volatile.Read(ref location);
            while (current < value)
            {
                var observed = Interlocked.CompareExchange(ref location, value, current);
                if (observed == current) return;
                current = observed;
            }
        }

        internal static void Max(ref long location, long value)
        {
            var current = Volatile.Read(ref location);
            while (current < value)
            {
                var observed = Interlocked.CompareExchange(ref location, value, current);
                if (observed == current) return;
                current = observed;
            }
        }
    }
}
