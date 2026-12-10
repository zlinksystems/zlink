using System.Diagnostics;
using System.Text;
using Xunit;
using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.Tests;

internal static partial class ProviderSpiContract
{
    private static readonly byte[] Binary = [0x00, 0xff, 0x7f];
    private static readonly byte[] Other = [0xff, 0x00, 0x7f];
    private static readonly TimeSpan Retention = TimeSpan.FromMinutes(2);
    internal static readonly TimeSpan OperationTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ShortRetention = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CompletionTimeout = TimeSpan.FromSeconds(2);

    // Location SPI §3–§6 and §10, 02-location-store-redis.ko.md:112–240,422–437.
    internal static readonly IReadOnlyDictionary<string, Func<LocationCase, Task>> LocationCases =
        new Dictionary<string, Func<LocationCase, Task>>
        {
            ["spi.exact-read-observation"] = ExactReadObservation,
            ["spi.expired-and-durable"] = ExpiredAndDurable,
            ["spi.atomic-conflict"] = AtomicConflict,
            ["spi.expired-version-conflict"] = ExpiredVersionConflict,
            ["spi.value-condition-identity"] = ValueConditionIdentity,
            ["spi.maximum-atomic-batch"] = MaximumAtomicBatch,
            ["spi.snapshot-validity"] = SnapshotValidity,
            ["spi.snapshot-clock"] = SnapshotClock,
            ["spi.cursor-page-bounds"] = CursorPageBounds,
            ["spi.unknown-commit-reconstruction"] = UnknownCommit,
            // Location SPI §3, 02-location-store-redis.ko.md:121.
            ["spi.retention-upper-bound"] = RetentionUpperBound,
            [CloseDrainsCase] = x =>
                CloseDrains(
                    (IAsyncDisposable)x.Store,
                    key => x.Store.ReadAsync(new(key)),
                    x.Proxy!,
                    CompleteReleasedRead
                ),
            ["store.close-from-completion"] = x =>
                CloseFromCompletion(
                    (IAsyncDisposable)x.Store,
                    key => x.Store.ReadAsync(new(key)),
                    x.Proxy!
                ),
        };

    internal sealed record LocationCase(
        IZLinkLocationStore Store,
        IZLinkLocationStore Observer,
        Func<DateTimeOffset, Task> AdvanceClock,
        ProviderResponseProxy? Proxy
    );

    internal static bool NeedsProxy(string id) =>
        id.Contains("reconstruction", StringComparison.Ordinal)
        || id.StartsWith("store.close-", StringComparison.Ordinal);

    private static async Task ExactReadObservation(LocationCase test)
    {
        ZLinkStoreKey key = new("exact");
        var missing = Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(key));
        Assert.NotEqual(default, missing.StoreNow);
        var retention = Retention + TimeSpan.FromTicks(1);
        var applied = await Put(test.Store, key, Binary, retention);
        var found = await Found(test.Store, key);
        Assert.Equal(Binary, found.Bytes.ToArray());
        Assert.Equal(applied.PutVersions[key], found.Version);
        Assert.Equal(applied.StoreNow + Retention + TimeSpan.FromMilliseconds(1), found.ExpiresAt);
        Assert.True(found.StoreNow >= applied.StoreNow);

        await Put(test.Store, key, Binary);
        Assert.Null((await Found(test.Store, key)).ExpiresAt);
    }

    private static async Task ExpiredAndDurable(LocationCase test)
    {
        ZLinkStoreKey expired = new("expired"),
            durable = new("durable");
        var written = await Put(test.Store, expired, Binary, ShortRetention);
        await Put(test.Store, durable, Binary);
        await test.AdvanceClock(written.StoreNow + ShortRetention);
        Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(expired));
        await Found(test.Store, durable);
        await Delete(test.Store, durable);
        Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(durable));
    }

    private static async Task AtomicConflict(LocationCase test)
    {
        ZLinkStoreKey first = new("a"),
            second = new("b"),
            absent = new("c"),
            created = new("d");
        var old = await Put(test.Store, first, Other);
        var current = await Put(test.Store, first, Binary);
        var untouched = await Put(test.Store, second, Other);
        ZLinkStoreMutation[] mutations =
        [
            new ZLinkStoreMutation.Put(first, Other, null),
            new ZLinkStoreMutation.Delete(second),
            new ZLinkStoreMutation.Put(created, Binary, null),
        ];
        ZLinkStoreCondition[] failingConditions =
        [
            new ZLinkStoreCondition.Missing(second),
            new ZLinkStoreCondition.Version(first, old.PutVersions[first]),
        ];
        foreach (var condition in failingConditions)
        {
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(
                await test.Store.WriteAsync(
                    new([new ZLinkStoreCondition.Missing(absent), condition], mutations)
                )
            );
            await AssertValue(test.Store, first, Binary, current.PutVersions[first]);
            await AssertValue(test.Store, second, Other, untouched.PutVersions[second]);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(absent));
            Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(created));
        }
        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await test.Store.WriteAsync(
                new(
                    [
                        new ZLinkStoreCondition.Missing(absent),
                        new ZLinkStoreCondition.Version(first, current.PutVersions[first]),
                    ],
                    mutations
                )
            )
        );
        Assert.NotEqual(current.PutVersions[first], applied.PutVersions[first]);
    }

    private static async Task ExpiredVersionConflict(LocationCase test)
    {
        ZLinkStoreKey key = new("expired"),
            witness = new("witness");
        var written = await Put(test.Store, key, Binary, ShortRetention);
        await test.AdvanceClock(written.StoreNow + ShortRetention);
        ZLinkStoreMutation[] mutations = [new ZLinkStoreMutation.Put(witness, Other, null)];
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await test.Store.WriteAsync(
                new([new ZLinkStoreCondition.Version(key, written.PutVersions[key])], mutations)
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(witness));
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await test.Store.WriteAsync(new([new ZLinkStoreCondition.Missing(key)], mutations))
        );
    }

    private static async Task ValueConditionIdentity(LocationCase test)
    {
        ZLinkStoreKey key = new("value"),
            witness = new("witness");
        var initial = await Put(test.Store, key, Binary);
        var rewritten = await Put(test.Store, key, Binary, Retention);
        Assert.NotEqual(initial.PutVersions[key], rewritten.PutVersions[key]);
        Assert.NotNull((await Found(test.Store, key)).ExpiresAt);
        ZLinkStoreCondition[] conditions = [new ZLinkStoreCondition.Value(key, Binary)];
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await test.Store.WriteAsync(new(conditions, []))
        );

        async Task Reject()
        {
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(
                await test.Store.WriteAsync(
                    new(conditions, [new ZLinkStoreMutation.Put(witness, Other, null)])
                )
            );
            Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(witness));
        }

        await Put(test.Store, key, Other);
        await Reject();
        await Delete(test.Store, key);
        await Reject();
        var written = await Put(test.Store, key, Binary, ShortRetention);
        await test.AdvanceClock(written.StoreNow + ShortRetention);
        await Reject();
    }

    private static async Task MaximumAtomicBatch(LocationCase test)
    {
        const string prefix = "batch/";
        var remaining = MaximumEncodedBatchBytes;
        var puts = Enumerable
            .Range(0, MaximumUniqueKeys)
            .Select(index =>
            {
                var key = new ZLinkStoreKey(FormattableString.Invariant($"{prefix}{index:D4}"));
                var length = Math.Min(
                    remaining - (MaximumUniqueKeys - index) * key.Value.Length,
                    MaximumSpiValueBytes
                );
                remaining -= length + key.Value.Length;
                var bytes = new byte[length];
                if (length != 0)
                    bytes[^1] = (byte)index;
                return new ZLinkStoreMutation.Put(key, bytes, null);
            })
            .ToArray();
        Assert.Equal(0, remaining);
        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await test.Store.WriteAsync(new([], puts))
        );
        Assert.Equal(
            puts.Select(put => put.Key),
            applied.PutVersions.Keys.OrderBy(key => key.Value, StringComparer.Ordinal)
        );

        Assert.All(
            applied.PutVersions.Values,
            version => Assert.False(string.IsNullOrEmpty(version.Value))
        );

        var actual = (await Scan(test.Store, prefix, MaximumPageItems))
            .SelectMany(page => page.Items)
            .ToArray();
        Assert.Equal(puts.Select(put => put.Key), actual.Select(item => item.Key));
        for (var index = 0; index < puts.Length; index++)
            Assert.True(puts[index].Bytes.Span.SequenceEqual(actual[index].Value.Bytes.Span));
    }

    private static async Task SnapshotValidity(LocationCase test)
    {
        ZLinkStoreKey first = new("scan/a"),
            changed = new("scan/b"),
            deleted = new("scan/c"),
            added = new("scan/d");
        await Put(test.Store, first, Binary);
        await Put(test.Store, changed, Binary);
        await Put(test.Store, deleted, Other);
        var page = await Page(test.Store, "scan/", 1, null);
        Assert.NotNull(page.NextCursor);
        await Put(test.Store, changed, Other);
        await Put(test.Store, added, Binary);
        await Delete(test.Store, deleted);
        var results = (await Scan(test.Store, "scan/", 1, page)).SelectMany(p => p.Items).ToArray();
        Assert.Equal(new[] { first, changed, deleted }, results.Select(item => item.Key));
        Assert.Equal(Binary, results[0].Value.Bytes.ToArray());
        Assert.Equal(Binary, results[1].Value.Bytes.ToArray());
        Assert.Equal(Other, results[2].Value.Bytes.ToArray());
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await test.Store.ScanAsync(new("scan/", new("invalid"), 1))
        );
    }

    private static async Task SnapshotClock(LocationCase test)
    {
        ZLinkStoreKey durable = new("clock/a"),
            expiring = new("clock/b");
        await Put(test.Store, durable, Other);
        var written = await Put(test.Store, expiring, Binary, ShortRetention);
        var first = await Page(test.Store, "clock/", 1, null);
        Assert.NotNull(first.NextCursor);
        await test.AdvanceClock(written.StoreNow + ShortRetention);

        Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(expiring));
        var pages = await Scan(test.Store, "clock/", 1, first);
        Assert.All(pages, page => Assert.Equal(first.StoreNow, page.StoreNow));
        var items = pages.SelectMany(page => page.Items).ToDictionary();
        Assert.Null(items[durable].ExpiresAt);
        Assert.Equal(written.StoreNow + ShortRetention, items[expiring].ExpiresAt);
        Assert.True(items[expiring].ExpiresAt > first.StoreNow);
    }

    private static async Task CursorPageBounds(LocationCase test)
    {
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await test.Store.ScanAsync(new("", new(new string('x', MaximumCursorBytes)), 1))
        );
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            test.Store.ScanAsync(new("", new(new string('x', MaximumCursorBytes + 1)), 1)).AsTask()
        );

        // An exact-width prefix can match only its equal key. A prefix one byte
        // shorter can match two distinct maximum-width keys and force a continuation.
        var nearMaximum = new string('é', MaximumKeyBytes / 2 - 1) + "x";
        ZLinkStoreKey full = new(nearMaximum + "a"),
            second = new(nearMaximum + "b");
        await Put(test.Store, full, Binary);
        await Put(test.Store, second, Other);
        await Page(test.Store, full.Value, 1, null);
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            test.Store.ScanAsync(new(full.Value + "x", null, 1)).AsTask()
        );
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            test.Store.ScanAsync(new("", new(""), 1)).AsTask()
        );
        Assert.Equal(
            new[] { full, second },
            (await Scan(test.Store, nearMaximum, 1)).SelectMany(p => p.Items).Select(i => i.Key)
        );

        const string prefix = "page/é/";
        var puts = Enumerable
            .Range(0, 5)
            .Select(index =>
            {
                var key = new ZLinkStoreKey(FormattableString.Invariant($"{prefix}{index:D4}"));
                var length =
                    index < 4
                        ? MaximumEncodedPageBytes / 4
                            - PageItemSize(Encoding.UTF8.GetByteCount(key.Value), 0)
                        : 1;
                return new ZLinkStoreMutation.Put(key, new byte[length], null);
            })
            .ToArray();
        foreach (var put in puts.Take(4))
            await Put(test.Store, put.Key, put.Bytes);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await test.Store.WriteAsync(new([], puts[4..]))
        );
        var pages = await Scan(test.Store, prefix, MaximumPageItems);
        var sizes = pages
            .Select(page =>
                page.Items.Sum(item =>
                    PageItemSize(
                        Encoding.UTF8.GetByteCount(item.Key.Value),
                        item.Value.Bytes.Length
                    )
                )
            )
            .ToArray();
        Assert.All(pages, page => Assert.InRange(page.Items.Count, 0, MaximumPageItems));
        Assert.All(sizes, size => Assert.InRange(size, 0, MaximumEncodedPageBytes));
        Assert.Equal(
            puts.Select(put => put.Key),
            pages.SelectMany(page => page.Items).Select(item => item.Key)
        );

        // This prefix exercises the item limit independently of the byte limit.
        var small = Enumerable
            .Range(0, MaximumPageItems + 1)
            .Select(index => new ZLinkStoreMutation.Put(
                new(FormattableString.Invariant($"items/{index:D4}")),
                Binary,
                null
            ))
            .ToArray();
        Assert.IsType<ZLinkStoreWriteResult.Applied>(await test.Store.WriteAsync(new([], small)));
        var itemPages = await Scan(test.Store, "items/", MaximumPageItems);
        Assert.All(itemPages, page => Assert.InRange(page.Items.Count, 0, MaximumPageItems));
        Assert.Equal(
            small.Select(put => put.Key),
            itemPages.SelectMany(page => page.Items).Select(item => item.Key)
        );
    }

    private static async Task UnknownCommit(LocationCase test)
    {
        ZLinkStoreKey key = new("unknown");
        var before = await Put(test.Observer, key, Binary);
        var payload = ProviderResponseProxy.WriteMarker.ToArray();
        var request = new ZLinkStoreWriteRequest(
            [new ZLinkStoreCondition.Version(key, before.PutVersions[key])],
            [new ZLinkStoreMutation.Put(key, payload, null)]
        );
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            test.Store.WriteAsync(request, cancelled.Token).AsTask()
        );
        await AssertValue(test.Observer, key, Binary, before.PutVersions[key]);

        await test.Store.ReadAsync(key);
        var proxy = test.Proxy!;
        proxy.HoldWriteResponse();
        var pending = test.Store.WriteAsync(request).AsTask();
        try
        {
            await proxy.ResponseHeld.WaitAsync(OperationTimeout);
            Assert.False(pending.IsCompleted);
            await AssertStoreFailure(() => pending);
            var after = await Found(test.Observer, key);
            Assert.Equal(payload, after.Bytes.ToArray());
            Assert.NotEqual(before.PutVersions[key], after.Version);
        }
        finally
        {
            proxy.Release();
        }
    }

    private static readonly DateTimeOffset MaximumExpiry = DateTimeOffset.FromUnixTimeMilliseconds(
        MaximumUnixTimeMilliseconds
    );

    private static async Task RetentionUpperBound(LocationCase test)
    {
        ZLinkStoreKey atLimit = new("at-limit"),
            aboveLimit = new("above-limit");
        var now = Assert
            .IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(atLimit))
            .StoreNow;
        var retention = MaximumExpiry - now;
        await Put(test.Store, atLimit, Binary, retention);
        Assert.Equal(MaximumExpiry, (await Found(test.Store, atLimit)).ExpiresAt);

        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            test
                .Store.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                aboveLimit,
                                Binary,
                                retention + TimeSpan.FromMilliseconds(1)
                            ),
                        ]
                    )
                )
                .AsTask()
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await test.Store.ReadAsync(aboveLimit));
    }

    // .NET authority and relocation SPI, 08-authority-relocation.ko.md:251.
    private static bool IsStoreFailure(Exception error) =>
        error is not (ArgumentException or OperationCanceledException);

    private static async Task AssertStoreFailure(Func<Task> operation)
    {
        var error = await Record.ExceptionAsync(operation);
        Assert.True(
            error is not null && IsStoreFailure(error),
            $"Expected Store failure, observed {error}"
        );
    }

    internal const string CloseDrainsCase = "store.close-drains";

    internal static Task CloseDrainsAtDeadline(LocationCase test) =>
        CloseDrains(
            (IAsyncDisposable)test.Store,
            key => test.Store.ReadAsync(new(key)),
            test.Proxy!,
            CompleteAtDeadline
        );

    private static async Task CloseDrains<T>(
        IAsyncDisposable store,
        Func<string, ValueTask<T>> read,
        ProviderResponseProxy proxy,
        Func<ProviderResponseProxy, Task, long, Task> completeRead
    )
    {
        await read("warm");
        proxy.HoldReadResponse();
        var started = Stopwatch.GetTimestamp();
        var pending = read(ProviderResponseProxy.HeldReadKey).AsTask();
        try
        {
            await proxy.ResponseHeld.WaitAsync(OperationTimeout);
            Assert.False(pending.IsCompleted);
            var close = store.DisposeAsync().AsTask();
            Assert.False(close.IsCompleted);
            await completeRead(proxy, pending, started);
            await close.WaitAsync(OperationTimeout);
            await AssertClosed(read, proxy);
        }
        finally
        {
            proxy.Release();
        }
    }

    private static Task CompleteReleasedRead(ProviderResponseProxy proxy, Task pending, long _)
    {
        proxy.Release();
        return pending;
    }

    private static async Task CompleteAtDeadline(
        ProviderResponseProxy proxy,
        Task pending,
        long started
    )
    {
        // Measure the held read's completion before checking its Store failure.
        var elapsed = await pending
            .ContinueWith(
                _ => Stopwatch.GetElapsedTime(started),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            )
            .WaitAsync(OperationTimeout + CompletionTimeout);
        // The provider timer can round to the preceding millisecond.
        Assert.InRange(
            elapsed,
            OperationTimeout - TimeSpan.FromMilliseconds(1),
            OperationTimeout + CompletionTimeout
        );
        await AssertStoreFailure(() => pending);
        proxy.Release();
    }

    private static async Task CloseFromCompletion<T>(
        IAsyncDisposable store,
        Func<string, ValueTask<T>> read,
        ProviderResponseProxy proxy
    )
    {
        await read("warm");
        proxy.HoldReadResponse();
        var pending = read(ProviderResponseProxy.HeldReadKey).AsTask();
        try
        {
            await proxy.ResponseHeld.WaitAsync(OperationTimeout);
            var closed = pending
                .ContinueWith(
                    async operation =>
                    {
                        await operation;
                        await store.DisposeAsync();
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                )
                .Unwrap();
            proxy.Release();
            await closed.WaitAsync(CompletionTimeout);
            await AssertClosed(read, proxy);
        }
        finally
        {
            proxy.Release();
        }
    }

    private static async Task AssertClosed<T>(
        Func<string, ValueTask<T>> read,
        ProviderResponseProxy proxy
    )
    {
        proxy.HoldReadRequest();
        await AssertStoreFailure(async () => await read(ProviderResponseProxy.HeldReadKey));
        await proxy.WaitForConnectionsClosedAsync().WaitAsync(OperationTimeout);
        Assert.True(proxy.HoldPending, "The Store forwarded a read after disposal.");
    }

    private static async Task<ZLinkStoreWriteResult.Applied> Put(
        IZLinkLocationStore store,
        ZLinkStoreKey key,
        ReadOnlyMemory<byte> bytes,
        TimeSpan? retention = null
    ) =>
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(key, bytes, retention)]))
        );

    private static async Task Delete(IZLinkLocationStore store, ZLinkStoreKey key) =>
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], [new ZLinkStoreMutation.Delete(key)]))
        );

    private static async Task<ZLinkStoreValue> Found(
        IZLinkLocationStore store,
        ZLinkStoreKey key
    ) => Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key)).Value;

    private static async Task AssertValue(
        IZLinkLocationStore store,
        ZLinkStoreKey key,
        byte[] bytes,
        ZLinkStoreVersion version
    )
    {
        var value = await Found(store, key);
        Assert.Equal(bytes, value.Bytes.ToArray());
        Assert.Equal(version, value.Version);
    }

    private static async Task<ZLinkStoreScanPage> Page(
        IZLinkLocationStore store,
        string prefix,
        int limit,
        ZLinkStoreScanCursor? cursor
    ) =>
        Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, cursor, limit)))
            .Value;

    private static async Task<List<ZLinkStoreScanPage>> Scan(
        IZLinkLocationStore store,
        string prefix,
        int limit,
        ZLinkStoreScanPage? first = null
    )
    {
        var page = first ?? await Page(store, prefix, limit, null);
        var pages = new List<ZLinkStoreScanPage> { page };
        while (page.NextCursor is { } cursor)
        {
            page = await Page(store, prefix, limit, cursor);
            pages.Add(page);
        }
        return pages;
    }

    internal static async Task LocationAsync(IZLinkLocationStore store)
    {
        var prefix = "spi/" + Guid.NewGuid().ToString("N") + "/";
        var first = new ZLinkStoreKey(prefix + "a");
        var second = new ZLinkStoreKey(prefix + "b");
        var third = new ZLinkStoreKey(prefix + "c");
        var absent = Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(first));
        var initial = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Missing(first)],
                    [new ZLinkStoreMutation.Put(first, "alpha"u8.ToArray(), null)]
                )
            )
        );
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(first)).Value;
        Assert.Equal("alpha"u8.ToArray(), found.Bytes.ToArray());
        using (var cancelled = new CancellationTokenSource())
        {
            cancelled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                store
                    .WriteAsync(
                        new(
                            [],
                            [new ZLinkStoreMutation.Put(second, "cancelled"u8.ToArray(), null)]
                        ),
                        cancelled.Token
                    )
                    .AsTask()
            );
            Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(second));
        }
        Assert.Equal(initial.PutVersions[first], found.Version);
        Assert.Null(found.ExpiresAt);
        Assert.True(found.StoreNow >= absent.StoreNow);
        Assert.True(initial.StoreNow <= found.StoreNow);

        var sameValue = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Value(first, "alpha"u8.ToArray())],
                    [
                        new ZLinkStoreMutation.Put(
                            first,
                            "alpha"u8.ToArray(),
                            TimeSpan.FromMinutes(2)
                        ),
                    ]
                )
            )
        );
        Assert.NotEqual(found.Version, sameValue.PutVersions[first]);
        var changedExpiry = Assert
            .IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(first))
            .Value;
        Assert.Equal("alpha"u8.ToArray(), changedExpiry.Bytes.ToArray());
        Assert.NotNull(changedExpiry.ExpiresAt);
        Assert.Equal(sameValue.PutVersions[first], changedExpiry.Version);
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(first, found.Version)],
                    [new ZLinkStoreMutation.Put(second, "bad"u8.ToArray(), null)]
                )
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(second));
        Assert.Equal(
            changedExpiry.Version,
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(first)).Value.Version
        );
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Value(first, "wrong"u8.ToArray())],
                    [new ZLinkStoreMutation.Put(second, "bad"u8.ToArray(), null)]
                )
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(second));

        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(second, "beta"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(
                            third,
                            "gamma"u8.ToArray(),
                            TimeSpan.FromSeconds(2)
                        ),
                    ]
                )
            )
        );
        var page1 = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.Equal(first, Assert.Single(page1.Items).Key);
        Assert.NotNull(page1.NextCursor);
        Assert.True(Encoding.UTF8.GetByteCount(page1.NextCursor.Value.Value) <= 4096);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], [new ZLinkStoreMutation.Delete(second)]))
        );
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Value(second, "beta"u8.ToArray())],
                    [new ZLinkStoreMutation.Put(second, "bad"u8.ToArray(), null)]
                )
            )
        );
        var snapshotExpiryDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(8);
        while (
            DateTime.UtcNow < snapshotExpiryDeadline
            && await store.ReadAsync(third) is ZLinkStoreReadResult.Found
        )
            await Task.Delay(200);
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(third));
        var page2 = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, page1.NextCursor, 1))
            )
            .Value;
        Assert.Equal(second, Assert.Single(page2.Items).Key);
        Assert.Equal(page1.StoreNow, page2.StoreNow);
        var page3 = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, page2.NextCursor, 1))
            )
            .Value;
        Assert.Equal(third, Assert.Single(page3.Items).Key);
        Assert.Equal(page1.StoreNow, page3.StoreNow);
        Assert.Equal("gamma"u8.ToArray(), Assert.Single(page3.Items).Value.Bytes.ToArray());
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(second));

        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            third,
                            "short"u8.ToArray(),
                            TimeSpan.FromSeconds(1)
                        ),
                    ]
                )
            )
        );
        var expiring = Assert
            .IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(third))
            .Value;
        Assert.NotNull(expiring.ExpiresAt);
        // Store time is advanced by the provider's manager, not the host clock.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(8);
        while (
            DateTime.UtcNow < deadline && await store.ReadAsync(third) is ZLinkStoreReadResult.Found
        )
            await Task.Delay(200);
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(third));
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Value(third, "short"u8.ToArray())],
                    [new ZLinkStoreMutation.Put(second, "bad"u8.ToArray(), null)]
                )
            )
        );
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(third, expiring.Version)],
                    [new ZLinkStoreMutation.Put(second, "bad"u8.ToArray(), null)]
                )
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(second));

        var batchPrefix = "spi-batch/" + Guid.NewGuid().ToString("N") + "/";
        var largeBatch = Enumerable
            .Range(0, 2048)
            .Select(index =>
                (ZLinkStoreMutation)
                    new ZLinkStoreMutation.Put(
                        new ZLinkStoreKey(batchPrefix + index.ToString("D4")),
                        new byte[index < 3 ? 1024 * 1024 : 450],
                        null
                    )
            )
            .ToArray();
        var committed = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], largeBatch))
        );
        Assert.Equal(2048, committed.PutVersions.Count);
        var last = new ZLinkStoreKey(batchPrefix + "2047");
        Assert.Equal(
            committed.PutVersions[last],
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(last)).Value.Version
        );
        var largePage = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(batchPrefix, null, 1000)))
            .Value;
        Assert.InRange(largePage.Items.Count, 1, 1000);
        Assert.NotNull(largePage.NextCursor);
        Assert.True(largePage.Items.Sum(item => item.Value.Bytes.Length) <= 4 * 1024 * 1024);
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(batchPrefix, new ZLinkStoreScanCursor("invalid"), 1000))
        );
        await LocationStoreCounterContract.VerifyAsync(store);
    }

    internal static async Task RelocationAsync(IZLinkRelocationStore store)
    {
        var reference = new ZLinkBlobReference("spi/" + Guid.NewGuid().ToString("N"));
        Assert.IsType<ZLinkBlobReadResult.Missing>(await store.ReadAsync(reference));
        var stored = Assert.IsType<ZLinkBlobPutResult.Stored>(
            await store.PutAsync(reference, "alpha"u8.ToArray(), TimeSpan.FromMinutes(2))
        );
        Assert.True(stored.ExpiresAt > stored.StoreNow);
        Assert.IsType<ZLinkBlobPutResult.AlreadyStored>(
            await store.PutAsync(reference, "alpha"u8.ToArray(), TimeSpan.FromMinutes(2))
        );
        Assert.IsType<ZLinkBlobPutResult.Conflict>(
            await store.PutAsync(reference, "bravo"u8.ToArray(), TimeSpan.FromMinutes(2))
        );
        var found = Assert.IsType<ZLinkBlobReadResult.Found>(await store.ReadAsync(reference));
        Assert.Equal("alpha"u8.ToArray(), found.Bytes.ToArray());
        Assert.True(found.ExpiresAt > found.StoreNow);
        Assert.IsType<ZLinkBlobRenewResult.Renewed>(
            await store.RenewAsync(reference, TimeSpan.FromMinutes(2))
        );
        Assert.Equal(
            "alpha"u8.ToArray(),
            Assert
                .IsType<ZLinkBlobReadResult.Found>(await store.ReadAsync(reference))
                .Bytes.ToArray()
        );
        await store.DeleteAsync(reference);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await store.ReadAsync(reference));
        await store.DeleteAsync(reference);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await store.ReadAsync(reference));
        Assert.IsType<ZLinkBlobRenewResult.Missing>(
            await store.RenewAsync(reference, TimeSpan.FromMinutes(2))
        );

        var maximum = new byte[64 * 1024 * 1024 + 23];
        maximum[0] = 0x51;
        maximum[^1] = 0xa7;
        var largeReference = new ZLinkBlobReference("spi/" + Guid.NewGuid().ToString("N"));
        Assert.IsType<ZLinkBlobPutResult.Stored>(
            await store.PutAsync(largeReference, maximum, TimeSpan.FromMinutes(2))
        );
        var largeRead = Assert.IsType<ZLinkBlobReadResult.Found>(
            await store.ReadAsync(largeReference)
        );
        Assert.True(largeRead.Bytes.Span.SequenceEqual(maximum));
        await store.DeleteAsync(largeReference);

        var shortReference = new ZLinkBlobReference("spi/" + Guid.NewGuid().ToString("N"));
        Assert.IsType<ZLinkBlobPutResult.Stored>(
            await store.PutAsync(shortReference, "short"u8.ToArray(), TimeSpan.FromSeconds(1))
        );
        var expiryDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(8);
        while (
            DateTime.UtcNow < expiryDeadline
            && await store.ReadAsync(shortReference) is ZLinkBlobReadResult.Found
        )
            await Task.Delay(200);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await store.ReadAsync(shortReference));
        Assert.IsType<ZLinkBlobRenewResult.Missing>(
            await store.RenewAsync(shortReference, TimeSpan.FromMinutes(2))
        );
    }
}
