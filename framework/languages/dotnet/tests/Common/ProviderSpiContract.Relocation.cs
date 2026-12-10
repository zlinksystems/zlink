using Xunit;
using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.Tests;

internal static partial class ProviderSpiContract
{
    // Relocation SPI §9, 03-relocation-store-redis.ko.md:290–309.
    internal static readonly IReadOnlyDictionary<
        string,
        Func<RelocationCase, Task>
    > RelocationCases = new Dictionary<string, Func<RelocationCase, Task>>
    {
        ["relocation.put-identity"] = PutIdentity,
        ["relocation.maximum-blob"] = MaximumBlob,
        ["relocation.unknown-put-reconstruction"] = x => ReconstructPut(x, waitForDeadline: false),
        ["relocation.timeout-reconstruction"] = x => ReconstructPut(x, waitForDeadline: true),
        ["relocation.stable-read-bytes"] = StableReadBytes,
        ["relocation.renew-delete-expiry"] = RenewDeleteExpiry,
        ["relocation.orphan-expiry"] = OrphanExpiry,
        // Relocation SPI §3 and §9, 03-relocation-store-redis.ko.md:123,311.
        ["relocation.retention-upper-bound"] = RelocationRetentionUpperBound,
        ["relocation.reference-bounds"] = ReferenceBounds,
        // Location SPI §7, 02-location-store-redis.ko.md:250–254.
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

    internal sealed record RelocationCase(
        IZLinkRelocationStore Store,
        IZLinkRelocationStore Observer,
        Func<DateTimeOffset, Task> AdvanceClock,
        ProviderResponseProxy? Proxy
    );

    internal static Task CloseDrainsAtDeadline(RelocationCase test) =>
        CloseDrains(
            (IAsyncDisposable)test.Store,
            key => test.Store.ReadAsync(new(key)),
            test.Proxy!,
            CompleteAtDeadline
        );

    private static async Task PutIdentity(RelocationCase test)
    {
        ZLinkBlobReference reference = new("identity");
        var stored = Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(reference, Binary, ShortRetention)
        );
        Assert.True(stored.ExpiresAt > stored.StoreNow);
        // Relocation SPI §4.1, 03-relocation-store-redis.ko.md:166.
        var alreadyStored = Assert.IsType<ZLinkBlobPutResult.AlreadyStored>(
            await test.Store.PutAsync(reference, Binary, Retention)
        );
        Assert.Equal(alreadyStored.StoreNow + Retention, alreadyStored.ExpiresAt);
        Assert.Equal(
            alreadyStored.ExpiresAt,
            Assert
                .IsType<ZLinkBlobReadResult.Found>(await test.Store.ReadAsync(reference))
                .ExpiresAt
        );
        Assert.IsType<ZLinkBlobPutResult.Conflict>(
            await test.Store.PutAsync(reference, Other, Retention)
        );
    }

    // Direct connections at load <= 16: 64 MiB put/read took at most 556 ms
    // (four combinations, 30 runs each). The 5 s default gives about nine times
    // that duration. The overloaded host results reflect the test environment.
    // Measurements: /mnt/nas/work/logs/start/mbm1
    private static async Task MaximumBlob(RelocationCase test)
    {
        ZLinkBlobReference reference = new("maximum");
        var maximum = new byte[MaximumEncodedBlobBytes];
        maximum[0] = 0x51;
        maximum[^1] = 0xa7;
        Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(reference, maximum, Retention)
        );
        var read = Assert.IsType<ZLinkBlobReadResult.Found>(await test.Store.ReadAsync(reference));
        Assert.True(read.Bytes.Span.SequenceEqual(maximum));
    }

    private static async Task ReconstructPut(RelocationCase test, bool waitForDeadline)
    {
        ZLinkBlobReference reference = new("unknown");
        await test.Store.ReadAsync(reference);
        var payload = ProviderResponseProxy.WriteMarker.ToArray();
        var proxy = test.Proxy!;
        proxy.HoldWriteResponse();
        var pending = test.Store.PutAsync(reference, payload, Retention).AsTask();
        try
        {
            await proxy.ResponseHeld.WaitAsync(OperationTimeout);
            Assert.False(pending.IsCompleted);
            if (!waitForDeadline)
                proxy.Disconnect();
            await AssertStoreFailure(() => pending);

            if (waitForDeadline)
                Assert.IsType<ZLinkBlobPutResult.AlreadyStored>(
                    await test.Observer.PutAsync(reference, payload, Retention)
                );
            else
                Assert.Equal(
                    payload,
                    Assert
                        .IsType<ZLinkBlobReadResult.Found>(await test.Observer.ReadAsync(reference))
                        .Bytes.ToArray()
                );
        }
        finally
        {
            proxy.Release();
        }
    }

    private static async Task StableReadBytes(RelocationCase test)
    {
        ZLinkBlobReference reference = new("stable");
        await test.Store.PutAsync(reference, Binary, Retention);
        var read = Assert.IsType<ZLinkBlobReadResult.Found>(await test.Store.ReadAsync(reference));
        await test.Store.DeleteAsync(reference);
        await test.Store.PutAsync(reference, Other, Retention);
        Assert.Equal(Binary, read.Bytes.ToArray());
    }

    private static async Task RenewDeleteExpiry(RelocationCase test)
    {
        ZLinkBlobReference reference = new("renew");
        await test.Store.PutAsync(reference, Binary, Retention);
        for (var count = 0; count < 2; count++)
        {
            Assert.IsType<ZLinkBlobRenewResult.Renewed>(
                await test.Store.RenewAsync(reference, Retention)
            );
            Assert.Equal(
                Binary,
                Assert
                    .IsType<ZLinkBlobReadResult.Found>(await test.Store.ReadAsync(reference))
                    .Bytes.ToArray()
            );
        }

        await test.Store.DeleteAsync(reference);
        await test.Store.DeleteAsync(reference);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await test.Store.ReadAsync(reference));

        var stored = Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(reference, Binary, ShortRetention)
        );
        await test.AdvanceClock(stored.ExpiresAt);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await test.Store.ReadAsync(reference));
        Assert.IsType<ZLinkBlobRenewResult.Missing>(
            await test.Store.RenewAsync(reference, Retention)
        );
        Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(reference, Binary, Retention)
        );
    }

    private static async Task OrphanExpiry(RelocationCase test)
    {
        ZLinkBlobReference reference = new("orphan");
        var stored = Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(reference, Binary, ShortRetention)
        );
        await test.AdvanceClock(stored.ExpiresAt);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await test.Store.ReadAsync(reference));
    }

    private static async Task RelocationRetentionUpperBound(RelocationCase test)
    {
        ZLinkBlobReference atLimit = new("at-limit"),
            aboveLimit = new("above-limit");
        var now = Assert
            .IsType<ZLinkBlobReadResult.Missing>(await test.Store.ReadAsync(atLimit))
            .StoreNow;
        var retention = MaximumExpiry - now;
        var excessive = retention + TimeSpan.FromMilliseconds(1);
        var stored = Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(atLimit, Binary, retention)
        );
        Assert.Equal(MaximumExpiry, stored.ExpiresAt);

        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            test.Store.PutAsync(aboveLimit, Other, excessive).AsTask()
        );
        Assert.IsType<ZLinkBlobReadResult.Missing>(await test.Store.ReadAsync(aboveLimit));

        ZLinkBlobReference toRenew = new("renew-at-limit");
        await test.Store.PutAsync(toRenew, Binary, Retention);
        var renewed = Assert.IsType<ZLinkBlobRenewResult.Renewed>(
            await test.Store.RenewAsync(toRenew, retention)
        );
        Assert.Equal(MaximumExpiry, renewed.ExpiresAt);
        ZLinkBlobReference rejectedRenew = new("renew-above-limit");
        var original = Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(rejectedRenew, Binary, Retention)
        );
        Assert.NotEqual(MaximumExpiry, original.ExpiresAt);
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            test.Store.RenewAsync(rejectedRenew, excessive).AsTask()
        );
        var after = Assert.IsType<ZLinkBlobReadResult.Found>(
            await test.Store.ReadAsync(rejectedRenew)
        );
        Assert.Equal(Binary, after.Bytes.ToArray());
        Assert.Equal(original.ExpiresAt, after.ExpiresAt);
    }

    private static async Task ReferenceBounds(RelocationCase test)
    {
        ZLinkBlobReference valid = new(new string('é', MaximumReferenceBytes / 2 - 1) + "\0x");
        Assert.IsType<ZLinkBlobPutResult.Stored>(
            await test.Store.PutAsync(valid, Binary, Retention)
        );
        Assert.Equal(
            Binary,
            Assert
                .IsType<ZLinkBlobReadResult.Found>(await test.Store.ReadAsync(valid))
                .Bytes.ToArray()
        );
        Assert.IsType<ZLinkBlobRenewResult.Renewed>(await test.Store.RenewAsync(valid, Retention));
        await test.Store.DeleteAsync(valid);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await test.Store.ReadAsync(valid));

        var cancelled = new CancellationToken(canceled: true);
        foreach (var value in new[] { valid.Value + "x", "", null, "\ud800" })
        {
            ZLinkBlobReference invalid = new(value!);
            await Assert.ThrowsAnyAsync<ArgumentException>(() =>
                test.Store.PutAsync(invalid, Binary, Retention, cancelled).AsTask()
            );
            await Assert.ThrowsAnyAsync<ArgumentException>(() =>
                test.Store.ReadAsync(invalid, cancelled).AsTask()
            );
            await Assert.ThrowsAnyAsync<ArgumentException>(() =>
                test.Store.RenewAsync(invalid, Retention, cancelled).AsTask()
            );
            await Assert.ThrowsAnyAsync<ArgumentException>(() =>
                test.Store.DeleteAsync(invalid, cancelled).AsTask()
            );
        }
    }
}
