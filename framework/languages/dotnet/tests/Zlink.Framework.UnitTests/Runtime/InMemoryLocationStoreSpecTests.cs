using System.Globalization;
using System.Text;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Tests;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class InMemoryLocationStoreSpecTests
{
    private const string OwnerCounterKey = "zlink:v11:owner-counter";
    private const string GenerationFloorKey = "zlink:v12:generation-floor";

    [Fact]
    public Task ProviderSpiContractPasses() =>
        ProviderSpiContract.LocationAsync(new ZLinkInMemoryLocationStore());

    [Fact]
    public async Task SeparateInstancesIssueDifferentVersionsAndDoNotShareRecords()
    {
        var first = new ZLinkInMemoryLocationStore();
        var second = new ZLinkInMemoryLocationStore();
        var key = new ZLinkStoreKey("spec.isolation/key");

        var firstWrite = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await first.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(key, "one"u8.ToArray(), null)])
            )
        );
        var secondWrite = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await second.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(key, "two"u8.ToArray(), null)])
            )
        );

        Assert.NotEqual(firstWrite.PutVersions[key], secondWrite.PutVersions[key]);

        var onlyInFirst = new ZLinkStoreKey("spec.isolation/only-first");
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await first.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(onlyInFirst, "v"u8.ToArray(), null)])
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await second.ReadAsync(onlyInFirst));
    }

    [Fact]
    public async Task StoreNowFollowsMonotonicElapsedTimeAcrossSystemClockJumps()
    {
        var clock = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(clock);
        var key = new ZLinkStoreKey("spec.clock/key");

        var write = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            key,
                            "payload"u8.ToArray(),
                            TimeSpan.FromSeconds(10)
                        ),
                    ]
                )
            )
        );
        var originNow = write.StoreNow;

        clock.AdvanceWallClockOnly(TimeSpan.FromHours(2));
        var afterForwardJump = Assert.IsType<ZLinkStoreReadResult.Found>(
            await store.ReadAsync(key)
        );
        Assert.Equal(originNow, afterForwardJump.Value.StoreNow);

        clock.AdvanceWallClockOnly(TimeSpan.FromHours(-5));
        var afterBackwardJump = Assert.IsType<ZLinkStoreReadResult.Found>(
            await store.ReadAsync(key)
        );
        Assert.Equal(originNow, afterBackwardJump.Value.StoreNow);

        clock.AdvanceMonotonicOnly(TimeSpan.FromSeconds(4));
        var afterMonotonic = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key));
        Assert.Equal(originNow + TimeSpan.FromSeconds(4), afterMonotonic.Value.StoreNow);

        clock.AdvanceMonotonicOnly(TimeSpan.FromSeconds(6));
        var expired = Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(key));
        Assert.Equal(originNow + TimeSpan.FromSeconds(10), expired.StoreNow);
    }

    [Fact]
    public async Task FreshInstanceSeedsOnlyCounterKeysAndClampsPreEpochClockToOne()
    {
        var clock = new ManualTimeProvider();
        var expectedMillis = clock
            .GetUtcNow()
            .ToUnixTimeMilliseconds()
            .ToString(CultureInfo.InvariantCulture);
        var store = new ZLinkInMemoryLocationStore(clock);

        var scan = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(string.Empty, null, 100)))
            .Value;
        Assert.Null(scan.NextCursor);
        Assert.Equal(2, scan.Items.Count);
        Assert.Equal(OwnerCounterKey, scan.Items[0].Key.Value);
        Assert.Equal(expectedMillis, Encoding.UTF8.GetString(scan.Items[0].Value.Bytes.Span));
        Assert.Null(scan.Items[0].Value.ExpiresAt);
        Assert.Equal(GenerationFloorKey, scan.Items[1].Key.Value);
        Assert.Equal(expectedMillis, Encoding.UTF8.GetString(scan.Items[1].Value.Bytes.Span));
        Assert.Null(scan.Items[1].Value.ExpiresAt);

        var preEpochClock = new PreEpochTimeProvider(
            new DateTimeOffset(1969, 12, 31, 23, 59, 59, TimeSpan.Zero)
        );
        var preEpochStore = new ZLinkInMemoryLocationStore(preEpochClock);
        var preEpochScan = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await preEpochStore.ScanAsync(new(string.Empty, null, 100))
            )
            .Value;
        Assert.Null(preEpochScan.NextCursor);
        Assert.Equal(2, preEpochScan.Items.Count);
        Assert.Equal("1", Encoding.UTF8.GetString(preEpochScan.Items[0].Value.Bytes.Span));
        Assert.Equal("1", Encoding.UTF8.GetString(preEpochScan.Items[1].Value.Bytes.Span));
    }

    [Fact]
    public async Task NewInstanceAtLaterWallClockIssuesHigherObjectGeneration()
    {
        var firstClock = new PreEpochTimeProvider(
            DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000)
        );
        var firstStore = new ZLinkInMemoryLocationStore(firstClock);
        var firstRepo = new ZLinkProviderLocationRepository(firstStore, firstClock);
        var firstGen = await ReserveActorGenerationAsync(firstRepo, "actor-same-id");

        var secondClock = new PreEpochTimeProvider(
            DateTimeOffset.FromUnixTimeMilliseconds(checked((long)firstGen + 100))
        );
        var secondStore = new ZLinkInMemoryLocationStore(secondClock);
        var secondRepo = new ZLinkProviderLocationRepository(secondStore, secondClock);
        var secondGen = await ReserveActorGenerationAsync(secondRepo, "actor-same-id");

        Assert.True(secondGen > firstGen);
    }

    [Fact]
    public async Task ExpiryIndexDoesNotAccumulateOnRepeatedRenewalsAndReclaimsUnreadExpiredEntries()
    {
        var clock = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(clock);
        var renewed = new ZLinkStoreKey("spec.expiry/renewed");
        var unread = new ZLinkStoreKey("spec.expiry/unread");
        var probe = new ZLinkStoreKey("spec.expiry/probe");

        for (var i = 0; i < 100; i++)
        {
            clock.Advance(TimeSpan.FromMilliseconds(100));
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                renewed,
                                "lease"u8.ToArray(),
                                TimeSpan.FromSeconds(5)
                            ),
                        ]
                    )
                )
            );
        }
        Assert.Equal(1, await store.GetExpiryIndexCountForTestingAsync());

        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], [new ZLinkStoreMutation.Delete(renewed)]))
        );
        Assert.Equal(0, await store.GetExpiryIndexCountForTestingAsync());

        var baselineEntries = await store.GetEntryCountForTestingAsync();
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            unread,
                            "temp"u8.ToArray(),
                            TimeSpan.FromSeconds(2)
                        ),
                    ]
                )
            )
        );
        Assert.Equal(baselineEntries + 1, await store.GetEntryCountForTestingAsync());
        Assert.Equal(1, await store.GetExpiryIndexCountForTestingAsync());

        clock.Advance(TimeSpan.FromSeconds(3));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(probe));
        Assert.Equal(baselineEntries, await store.GetEntryCountForTestingAsync());
        Assert.Equal(0, await store.GetExpiryIndexCountForTestingAsync());
    }

    private sealed class ScanTimeProvider : TimeProvider
    {
        public TimeSpan AdvanceAfterRead { get; set; }
        public TimeSpan Elapsed { get; set; }

        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            var sampled = Elapsed.Ticks;
            Elapsed += AdvanceAfterRead;
            AdvanceAfterRead = TimeSpan.Zero;
            return sampled;
        }
    }

    [Fact]
    public async Task ScanRetentionStartsAfterBuildingTheFirstPage()
    {
        var clock = new ScanTimeProvider();
        var store = new ZLinkInMemoryLocationStore(clock);
        clock.AdvanceAfterRead = TimeSpan.FromSeconds(5);
        var first = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(string.Empty, null, 1)))
            .Value;
        Assert.NotNull(first.NextCursor);

        Assert.Equal(DateTimeOffset.UnixEpoch, first.StoreNow);
        clock.Elapsed += TimeSpan.FromSeconds(59);
        var second = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(string.Empty, first.NextCursor, 1))
            )
            .Value;
        Assert.Equal(first.StoreNow, second.StoreNow);
        Assert.Null(second.NextCursor);
    }

    [Fact]
    public async Task ScanSnapshotsAreRetainedOnlyWhenPaginatedAndEvictedAfterOneMinute()
    {
        var clock = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(clock);
        var prefix = "spec.scan/";
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(new(prefix + "a"), "1"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(new(prefix + "b"), "2"u8.ToArray(), null),
                    ]
                )
            )
        );

        var singlePage = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 10)))
            .Value;
        Assert.Null(singlePage.NextCursor);
        Assert.Equal(0, await store.GetActiveSnapshotCountForTestingAsync());

        var firstPage = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.NotNull(firstPage.NextCursor);
        Assert.Equal(1, await store.GetActiveSnapshotCountForTestingAsync());

        clock.Advance(TimeSpan.FromMinutes(1));
        var stillReadable = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, firstPage.NextCursor, 1))
            )
            .Value;
        Assert.Null(stillReadable.NextCursor);
        Assert.Equal(0, await store.GetActiveSnapshotCountForTestingAsync());

        var abandoned = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.NotNull(abandoned.NextCursor);
        Assert.Equal(1, await store.GetActiveSnapshotCountForTestingAsync());

        clock.Advance(TimeSpan.FromMinutes(1) + TimeSpan.FromMilliseconds(1));
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await store.ReadAsync(new ZLinkStoreKey("spec.scan/probe"))
        );
        Assert.Equal(0, await store.GetActiveSnapshotCountForTestingAsync());
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(prefix, abandoned.NextCursor, 1))
        );
    }

    [Fact]
    public async Task PublicConstructorSeedsOnlyCounterKeys()
    {
        var store = new ZLinkInMemoryLocationStore();

        var scan = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(string.Empty, null, 100)))
            .Value;
        Assert.Null(scan.NextCursor);
        Assert.Equal(2, scan.Items.Count);
        Assert.Equal(OwnerCounterKey, scan.Items[0].Key.Value);
        Assert.True(
            long.Parse(
                Encoding.UTF8.GetString(scan.Items[0].Value.Bytes.Span),
                CultureInfo.InvariantCulture
            ) >= 1
        );
        Assert.Null(scan.Items[0].Value.ExpiresAt);
        Assert.Equal(GenerationFloorKey, scan.Items[1].Key.Value);
        Assert.True(
            long.Parse(
                Encoding.UTF8.GetString(scan.Items[1].Value.Bytes.Span),
                CultureInfo.InvariantCulture
            ) >= 1
        );
        Assert.Null(scan.Items[1].Value.ExpiresAt);
    }

    [Fact]
    public async Task FailedWriteWithOverflowingRetentionDoesNotPartiallyApply()
    {
        var store = new ZLinkInMemoryLocationStore();
        var firstKey = new ZLinkStoreKey("spec.atomic/first");
        var secondKey = new ZLinkStoreKey("spec.atomic/second");

        await Assert.ThrowsAnyAsync<Exception>(async () =>
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(firstKey, "first"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(
                            secondKey,
                            "second"u8.ToArray(),
                            TimeSpan.MaxValue
                        ),
                    ]
                )
            )
        );

        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(firstKey));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(secondKey));
    }

    [Fact]
    public async Task ScanRejectsUnissuableCursorOffsetsWithoutInvalidatingSnapshot()
    {
        var store = new ZLinkInMemoryLocationStore();
        var prefix = "spec.cursor/";
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(new(prefix + "a"), "1"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(new(prefix + "b"), "2"u8.ToArray(), null),
                    ]
                )
            )
        );

        var firstPage = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.NotNull(firstPage.NextCursor);
        var cursorValue = firstPage.NextCursor.Value.Value;
        var snapshotId = cursorValue[..cursorValue.LastIndexOf(':')];

        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(prefix, new ZLinkStoreScanCursor($"{snapshotId}:0"), 1))
        );
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(prefix, new ZLinkStoreScanCursor($"{snapshotId}:2"), 1))
        );

        var secondPage = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, firstPage.NextCursor, 1))
            )
            .Value;
        Assert.Null(secondPage.NextCursor);
        Assert.Single(secondPage.Items);
        Assert.Equal(prefix + "b", secondPage.Items[0].Key.Value);
    }

    private static async Task<ulong> ReserveActorGenerationAsync(
        ZLinkProviderLocationRepository repo,
        string actorId
    )
    {
        var claimed = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await repo.ClaimOwnerLeaseAsync(
                "owner-1",
                TimeSpan.FromSeconds(30),
                CancellationToken.None
            )
        );
        var nodeRid = RoutingId.From("node-1");
        var descriptor = InMemoryLocationStoreTests.MeshNode(
            "owner-1",
            nodeRid: "node-1",
            leaseGeneration: claimed.Token.LeaseGeneration
        ) with
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "play-entry-00000000-0000-4000-a000-000000000001",
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
            ],
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await repo.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)).Status
        );
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repo.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    ZLinkAuthorityKeyCodec.EncodeActor(actorId),
                    "player",
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey("play", nodeRid),
                    descriptor.LifecycleGeneration,
                    claimed.Token,
                    new byte[] { 0x11 },
                    new ZLinkCapacityVector(1, 0, null)
                ),
                CancellationToken.None
            )
        );
        return reserved.Reservation.ObjectGeneration;
    }

    private sealed class PreEpochTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;

        public override long GetTimestamp() => 0;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
    }
}
