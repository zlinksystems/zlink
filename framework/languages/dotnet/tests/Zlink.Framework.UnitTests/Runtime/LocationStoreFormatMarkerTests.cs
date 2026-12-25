using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Tests;

namespace Zlink.Framework.UnitTests.Runtime;

// Location Store §8.1: the format marker decides before a host writes any key.
public sealed class LocationStoreFormatMarkerTests
{
    private const string StoreId = "store-id";
    private const string OwnerCounter = "zlink:v11:owner-counter";
    private const string GenerationFloor = "zlink:v12:generation-floor";
    private static readonly JsonElement Fixture = LocationContentionFixture.ReadScenario(
        "storeFormatCases"
    );
    private static readonly string Marker = Fixture.GetProperty("key").GetString()!;
    private static readonly string CurrentFormat = Fixture.GetProperty("value").GetString()!;
    private static readonly string EarlierVersionError = Fixture
        .GetProperty("earlierVersionError")
        .GetString()!;
    private static readonly string EarlierFormat = Fixture
        .GetProperty("cases")
        .GetProperty("earlierVersion")
        .GetProperty("expected")
        .GetProperty("format")
        .GetString()!;
    private const string UnrecognizedError = "The Location Store format is unrecognized.";

    public static TheoryData<string> CaseNames()
    {
        var names = new TheoryData<string>();
        foreach (var item in Fixture.GetProperty("cases").EnumerateObject())
            names.Add(item.Name);
        return names;
    }

    [Theory]
    [MemberData(nameof(CaseNames))]
    public async Task HostStartupFollowsTheStoreFormatMarker(string name)
    {
        var scenario = Fixture.GetProperty("cases").GetProperty(name);
        var expected = scenario.GetProperty("expected");
        var format = expected.GetProperty("format").GetString()!;
        var store = new RecordingStore();
        foreach (var row in scenario.GetProperty("rows").EnumerateArray())
            await PutAsync(store.Inner, row);
        var seeded = await SnapshotAsync(store.Inner);
        var markerSeeded = seeded.Any(row => row.Key == Marker);
        if (scenario.TryGetProperty("writtenBeforeMarker", out var earlier))
            store.BeforeMarkerWrite = () => PutAsync(store.Inner, earlier);

        if (expected.GetProperty("startup").GetString() == "configurationError")
        {
            var stopped = await AssertStartupStopsAsync(store, format);
            if (markerSeeded)
            {
                Assert.Empty(store.WrittenKeys);
                Assert.Equal(seeded, stopped);
            }
            return;
        }

        await using var host = Host(store);
        var hosted = FrameworkHostedService(host);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            var started = await SnapshotAsync(store.Inner);
            Assert.Equal(format, started.Single(row => row.Key == Marker).Value);
            Assert.Equal(CurrentFormat, format);
            // The host went on to claim its owner lease.
            Assert.Contains(started, row => row.Key == OwnerCounter);
            if (markerSeeded)
            {
                Assert.DoesNotContain(Marker, store.WrittenKeys);
                Assert.DoesNotContain(GenerationFloor, store.WrittenKeys);
                foreach (var row in seeded)
                    Assert.Contains(row, started);
            }
            else
            {
                Assert.Equal("1", started.Single(row => row.Key == GenerationFloor).Value);
                // The Store ID precedes the format keys, and all precede the first lease write.
                Assert.Equal(
                    new[] { StoreId, GenerationFloor, Marker },
                    store.WrittenKeys.Take(3)
                );
            }
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task HostStartsFromTheMarkerItReadsBack()
    {
        var store = new RecordingStore { FailAfterMarkerWrite = true };

        await using var host = Host(store);
        var hosted = FrameworkHostedService(host);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            var started = await SnapshotAsync(store.Inner);
            Assert.Equal(CurrentFormat, started.Single(row => row.Key == Marker).Value);
            Assert.Contains(started, row => row.Key == OwnerCounter);
            Assert.Equal(1, store.WrittenKeys.Count(key => key == Marker));
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task HostStopsOnAnEarlierMarkerItReadsBack()
    {
        var store = new RecordingStore { FailAfterMarkerWrite = true };
        var earlier = Fixture
            .GetProperty("cases")
            .GetProperty("earlierVersionStartsMeanwhile")
            .GetProperty("writtenBeforeMarker");
        store.BeforeMarkerWrite = () => PutAsync(store.Inner, earlier);

        await AssertStartupStopsAsync(store, earlier.GetProperty("value").GetString()!);
    }

    [Fact]
    public async Task HostLeavesTheOldRecordsOfAnEarlierStoreAsTheyAre()
    {
        var store = new RecordingStore();
        var earlier = Fixture.GetProperty("cases").GetProperty("earlierVersion");
        foreach (var row in earlier.GetProperty("rows").EnumerateArray())
            await PutAsync(store.Inner, row);
        // Records that a conversion would move.
        var old = LocationContentionFixture
            .ReadScenario("v11ConversionCases")
            .GetProperty("cases")
            .GetProperty("flatV11Capacity");
        foreach (var row in old.GetProperty("rows").EnumerateArray())
            await PutAsync(store.Inner, row);
        var seeded = await SnapshotAsync(store.Inner);
        Assert.True(seeded.Length > 1);

        var stopped = await AssertStartupStopsAsync(store, EarlierFormat);

        Assert.Empty(store.WrittenKeys);
        Assert.Equal(seeded, stopped);
    }

    [Fact]
    public async Task HostStopsOnAnUnknownMarkerBesideAGenerationFloor()
    {
        var cases = Fixture.GetProperty("cases");
        var store = new RecordingStore();
        foreach (var row in cases.GetProperty("currentFormat").GetProperty("rows").EnumerateArray())
            if (row.GetProperty("key").GetString() != Marker)
                await PutAsync(store.Inner, row);
        var unknown = cases.GetProperty("unknownFormat");
        foreach (var row in unknown.GetProperty("rows").EnumerateArray())
            await PutAsync(store.Inner, row);
        var seeded = await SnapshotAsync(store.Inner);
        Assert.Contains(seeded, row => row.Key == GenerationFloor);

        var stopped = await AssertStartupStopsAsync(
            store,
            unknown.GetProperty("expected").GetProperty("format").GetString()!
        );

        Assert.Empty(store.WrittenKeys);
        Assert.Equal(seeded, stopped);
    }

    [Fact]
    public async Task LeaseAttemptEndsWithTheStoreFailureOfAFormatWrite()
    {
        var store = new RecordingStore { UnappliedFormatWrites = int.MaxValue };
        // Cancels an attempt that sends more writes than this.
        using var limit = store.CancelAfter(writes: 8);
        var time = new ControllableTimeProvider();
        var repository = new ZLinkProviderLocationRepository(store, time);
        await using var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            repository,
            time
        );

        var failure = await Assert.ThrowsAnyAsync<ZLinkFrameworkException>(() =>
            repository.EnsureStoreFormatAsync(limit.Token).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(new[] { StoreId, GenerationFloor, GenerationFloor }, store.WrittenKeys);

        Assert.False(await runtime.RenewOwnerLeaseOnceAsync(limit.Token));
        Assert.Equal(failure.Message, runtime.GetHealthSnapshot().LeaseError);
        Assert.Equal(
            new[] { StoreId, GenerationFloor, GenerationFloor, GenerationFloor, GenerationFloor },
            store.WrittenKeys
        );
        Assert.All(await SnapshotAsync(store.Inner), row => Assert.Equal(StoreId, row.Key));

        // The next attempt goes on once the Store takes writes.
        store.UnappliedFormatWrites = 0;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var started = await SnapshotAsync(store.Inner);
        Assert.Equal(CurrentFormat, started.Single(row => row.Key == Marker).Value);
        Assert.Contains(started, row => row.Key == OwnerCounter);
    }

    [Fact]
    public async Task HostStartsAfterOneFormatWriteWithoutAnAnswer()
    {
        var store = new RecordingStore { UnappliedFormatWrites = 1 };

        await using var host = Host(store);
        var hosted = FrameworkHostedService(host);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            var started = await SnapshotAsync(store.Inner);
            Assert.Equal(CurrentFormat, started.Single(row => row.Key == Marker).Value);
            Assert.Contains(started, row => row.Key == OwnerCounter);
            Assert.Equal(
                new[] { StoreId, GenerationFloor, GenerationFloor, Marker },
                store.WrittenKeys.Take(4)
            );
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<StoredRow[]> AssertStartupStopsAsync(
        RecordingStore store,
        string format
    )
    {
        StoredRow[] stopped;
        await using (var host = Host(store))
        {
            var error = await Assert.ThrowsAsync<ZLinkConfigurationException>(() =>
                FrameworkHostedService(host).StartAsync(CancellationToken.None)
            );
            Assert.Equal(
                format == EarlierFormat ? EarlierVersionError : UnrecognizedError,
                error.Message
            );
            stopped = await SnapshotAsync(store.Inner);
            Assert.Equal(format, stopped.Single(row => row.Key == Marker).Value);
            // Nothing but the Store ID and format keys was sent to the Store.
            string[] formatKeys = [StoreId, GenerationFloor, Marker];
            Assert.All(store.WrittenKeys, key => Assert.Contains(key, formatKeys));
        }
        // Stopping the host adds nothing.
        Assert.Equal(stopped, await SnapshotAsync(store.Inner));
        return stopped;
    }

    private static ServiceProvider Host(IZLinkLocationStore store)
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            options.AddRouteMesh("store-format").Listen("tcp://127.0.0.1:0").Objects().Server();
        });
        return services.BuildServiceProvider();
    }

    private static IHostedService FrameworkHostedService(IServiceProvider services) =>
        services
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);

    private static async Task PutAsync(IZLinkLocationStore store, JsonElement row)
    {
        var key = new ZLinkStoreKey(row.GetProperty("key").GetString()!);
        var value = Encoding.UTF8.GetBytes(row.GetProperty("value").GetString()!);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Missing(key)],
                    [new ZLinkStoreMutation.Put(key, value, null)]
                )
            )
        );
    }

    private sealed record StoredRow(string Key, string Value, string Version);

    private static async Task<StoredRow[]> SnapshotAsync(IZLinkLocationStore store)
    {
        var page = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new("", null, 1000)))
            .Value;
        Assert.Null(page.NextCursor);
        return page
            .Items.Select(item => new StoredRow(
                item.Key.Value,
                Encoding.UTF8.GetString(item.Value.Bytes.Span),
                item.Value.Version.Value
            ))
            .OrderBy(row => row.Key, StringComparer.Ordinal)
            .ToArray();
    }

    private sealed class RecordingStore : IZLinkLocationStore
    {
        private readonly List<string> _writtenKeys = [];
        private Func<Task>? _beforeMarkerWrite;
        private CancellationTokenSource? _limit;
        private int _writeLimit;
        private int _writes;
        private int _formatWrites;

        public ZLinkInMemoryProviderLocationStore Inner { get; } = new();

        // The marker write reaches the Store and then throws.
        public bool FailAfterMarkerWrite { get; init; }

        // Format key writes up to this count throw and store nothing.
        public int UnappliedFormatWrites { get; set; }

        public CancellationTokenSource CancelAfter(int writes)
        {
            _writeLimit = writes;
            return _limit = new CancellationTokenSource();
        }

        public Func<Task>? BeforeMarkerWrite
        {
            set => _beforeMarkerWrite = value;
        }

        // Keys of every mutation the host sent, in order.
        public string[] WrittenKeys
        {
            get
            {
                lock (_writtenKeys)
                    return [.. _writtenKeys];
            }
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => Inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => Inner.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var keys = request.Mutations.Select(KeyOf).ToArray();
            var isFormatWrite = keys.Contains(GenerationFloor) || keys.Contains(Marker);
            int sent;
            int formatSent = 0;
            lock (_writtenKeys)
            {
                _writtenKeys.AddRange(keys);
                sent = ++_writes;
                if (isFormatWrite)
                    formatSent = ++_formatWrites;
            }
            if (_limit is { } limit && sent > _writeLimit)
                limit.Cancel();
            if (isFormatWrite && formatSent <= UnappliedFormatWrites)
                throw new IOException("The write did not return.");
            if (!keys.Contains(Marker))
                return await Inner.WriteAsync(request, cancellationToken);

            if (Interlocked.Exchange(ref _beforeMarkerWrite, null) is { } before)
                await before();
            var result = await Inner.WriteAsync(request, cancellationToken);
            if (FailAfterMarkerWrite)
                throw new IOException("The marker write did not return.");
            return result;
        }

        private static string KeyOf(ZLinkStoreMutation mutation) =>
            mutation switch
            {
                ZLinkStoreMutation.Put put => put.Key.Value,
                ZLinkStoreMutation.Delete delete => delete.Key.Value,
                ZLinkStoreMutation.Add add => add.Key.Value,
                _ => throw new InvalidOperationException(),
            };
    }
}
