using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class InMemoryProviderLocationStoreTests
{
    [Fact]
    public async Task RetentionUpperBoundIsCheckedBeforeAnyBatchMutation()
    {
        var store = new ZLinkInMemoryProviderLocationStore(new ManualTimeProvider());
        ZLinkStoreKey atLimit = new("at-limit"),
            valid = new("valid"),
            aboveLimit = new("above-limit");
        var now = Assert
            .IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(atLimit))
            .StoreNow;
        var maximumExpiry = DateTimeOffset.FromUnixTimeMilliseconds(
            ZLinkLocationStoreLimits.MaximumUnixTimeMilliseconds
        );
        var retention = maximumExpiry - now;
        ReadOnlyMemory<byte> bytes = new byte[] { 0xff };
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(atLimit, bytes, retention)]))
        );
        Assert.Equal(
            maximumExpiry,
            Assert
                .IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(atLimit))
                .Value.ExpiresAt
        );

        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            store
                .WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(valid, bytes, null),
                            new ZLinkStoreMutation.Put(
                                aboveLimit,
                                bytes,
                                retention + TimeSpan.FromMilliseconds(1)
                            ),
                        ]
                    )
                )
                .AsTask()
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(valid));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(aboveLimit));

        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            store
                .WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                aboveLimit,
                                bytes,
                                TimeSpan.FromMilliseconds(
                                    ZLinkLocationStoreLimits.MaximumUnixTimeMilliseconds + 1
                                )
                            ),
                        ]
                    ),
                    new CancellationToken(canceled: true)
                )
                .AsTask()
        );
    }

    [Fact]
    public async Task ScanCountsTheFixedPageItemOverhead()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var bytes = new byte[
            ZLinkLocationStoreLimits.MaximumEncodedPageBytes / 4
                - ZLinkLocationStoreLimits.PageItemSize(1, 0)
                + 1
        ];
        var keys = new[] { new ZLinkStoreKey("a"), new("b"), new("c"), new("d") };
        foreach (var key in keys)
        {
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(new([], [new ZLinkStoreMutation.Put(key, bytes, null)]))
            );
        }

        var scanned = new List<ZLinkStoreKey>();
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            var page = Assert
                .IsType<ZLinkStoreScanResult.Page>(
                    await store.ScanAsync(
                        new("", cursor, ZLinkLocationStoreLimits.MaximumPageItems)
                    )
                )
                .Value;
            Assert.InRange(
                page.Items.Sum(item =>
                    ZLinkLocationStoreLimits.PageItemSize(1, item.Value.Bytes.Length)
                ),
                0,
                ZLinkLocationStoreLimits.MaximumEncodedPageBytes
            );
            scanned.AddRange(page.Items.Select(item => item.Key));
            cursor = page.NextCursor;
        } while (cursor is not null);

        Assert.Equal(keys, scanned);
    }
}
