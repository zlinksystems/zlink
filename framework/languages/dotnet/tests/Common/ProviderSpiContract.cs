using System.Text;
using Xunit;
using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.Tests;

// Each provider project passes its public SPI instance to this contract.
internal static class ProviderSpiContract
{
    internal static async Task LocationAsync(IZLinkLocationStore store)
    {
        await VerifyScanKeyOrderAsync(store);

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
            .Select(index => new ZLinkStoreMutation.Put(
                new ZLinkStoreKey(batchPrefix + index.ToString("D4")),
                new byte[index < 3 ? 1024 * 1024 : 450],
                null
            ))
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
        Assert.Equal(
            largeBatch.Take(largePage.Items.Count).Select(mutation => mutation.Key),
            largePage.Items.Select(item => item.Key)
        );
        Assert.NotNull(largePage.NextCursor);
        Assert.True(largePage.Items.Sum(item => item.Value.Bytes.Length) <= 4 * 1024 * 1024);
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(batchPrefix, new ZLinkStoreScanCursor("invalid"), 1000))
        );
        await LocationStoreCounterContract.VerifyAsync(store);
    }

    internal static async Task VerifyScanKeyOrderAsync(IZLinkLocationStore store)
    {
        var prefix = "spi-order/" + Guid.NewGuid().ToString("N") + "/";
        var bmp = new ZLinkStoreKey(prefix + "\uFFFD");
        var supplementary = new ZLinkStoreKey(prefix + "\U0001F600");
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            supplementary,
                            "supplementary"u8.ToArray(),
                            null
                        ),
                        new ZLinkStoreMutation.Put(bmp, "bmp"u8.ToArray(), null),
                    ]
                )
            )
        );
        var page = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 2)))
            .Value;
        Assert.Equal(new[] { bmp, supplementary }, page.Items.Select(item => item.Key));
        Assert.Null(page.NextCursor);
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
