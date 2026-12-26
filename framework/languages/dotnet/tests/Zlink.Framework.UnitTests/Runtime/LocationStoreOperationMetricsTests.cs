using System.Diagnostics.Metrics;
using System.Text.Json;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class LocationStoreOperationMetricsTests
{
    [Fact]
    public async Task Failed_Owner_Claim_Is_CompareExchange_Not_LeaseRenew()
    {
        var samples = new List<string>();
        using var listener = Listen(samples);
        var provider = new FailingProvider { FailReads = false, Failure = null };
        var repository = new ZLinkProviderLocationRepository(provider);
        await repository.EnsureStoreFormatAsync(CancellationToken.None);
        provider.Failure = new IOException("backend unavailable");
        await using var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), repository);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(["compare_exchange"], samples);
        AssertClosed(samples);
    }

    [Theory]
    [InlineData("read")]
    [InlineData("lease_renew")]
    [InlineData("release")]
    public async Task Owner_Store_Failures_Use_Their_Operation(string operation)
    {
        var samples = new List<string>();
        using var listener = Listen(samples);
        var provider = new FailingProvider { Failure = null };
        var repository = new ZLinkProviderLocationRepository(provider);
        await using var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), repository);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        provider.Failure = new IOException("backend unavailable");
        if (operation == "lease_renew")
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        else if (operation == "read")
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await ZLinkLocationStoreRead.ExecuteAsync(
                    null,
                    "owner",
                    default,
                    token => repository.ReadOwnerLeaseAsync(runtime.OwnerId, token)
                )
            );
        else
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.RemoveDescriptorAsync(
                    new ZLinkMeshNodeDescriptorKey("mesh", Systems.Zlink.RoutingId.From("node"))
                )
            );
        Assert.Equal([operation], samples);
        AssertClosed(samples);
    }

    [Fact]
    public async Task Owner_Input_And_Codec_Failures_Do_Not_Count()
    {
        foreach (
            var failure in new Exception[]
            {
                new ArgumentException("input"),
                new System.Text.Json.JsonException("codec"),
            }
        )
        {
            var samples = new List<string>();
            using var listener = Listen(samples);
            var store = new CallerFailureStore(failure);
            await using var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), store);
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Empty(samples);
        }
    }

    [Fact]
    public async Task Normal_Claim_Conflict_Does_Not_Count_But_Confirmation_Backend_Failure_Is_Read()
    {
        var samples = new List<string>();
        using var listener = Listen(samples);
        var store = new ConflictingClaimStore();
        await using var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), store);
        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(async () =>
            await runtime.RenewOwnerLeaseOnceAsync()
        );
        Assert.Empty(samples);
        store.FailRead = true;
        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(async () =>
            await runtime.RenewOwnerLeaseOnceAsync()
        );
        Assert.Equal(["read"], samples);
        AssertClosed(samples);
    }

    private sealed class ConflictingClaimStore : ZLinkLocationStoreTestDouble
    {
        public bool FailRead { get; set; }

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkOwnerLeaseClaimResult>(
                new ZLinkOwnerLeaseClaimResult.Conflict()
            );

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) =>
            FailRead
                ? throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "backend unavailable"
                )
                : ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                    new ZLinkOwnerLeaseReadResult.Missing()
                );
    }

    private sealed class CallerFailureStore(Exception failure) : ZLinkLocationStoreTestDouble
    {
        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => throw failure;

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                new ZLinkOwnerLeaseReadResult.Missing()
            );
    }

    private static IDisposable Listen(List<string> samples)
    {
        var listener = new MeterListener();
        var instruments = new List<Instrument>();
        listener.InstrumentPublished = (instrument, current) =>
        {
            if (
                instrument.Meter.Name == "zlink.framework"
                && instrument.Name == "zlink.location.store.errors"
            )
            {
                instruments.Add(instrument);
                current.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>(
            (instrument, value, tags, state) =>
            {
                foreach (var tag in tags)
                    if (tag.Key == "operation")
                        samples.Add((string)tag.Value!);
            }
        );
        listener.Start();
        return new ListenerScope(listener, instruments);
    }

    private sealed class ListenerScope(MeterListener listener, List<Instrument> instruments)
        : IDisposable
    {
        public void Dispose()
        {
            foreach (var instrument in instruments)
                listener.DisableMeasurementEvents(instrument);
            listener.Dispose();
        }
    }

    private static void AssertClosed(IEnumerable<string> samples)
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        const string relative = "framework/runtime/protocol/fixtures/runtime-metrics-v1.json";
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, relative)))
            directory = directory.Parent;
        Assert.NotNull(directory);
        using var fixture = JsonDocument.Parse(
            File.ReadAllText(Path.Combine(directory.FullName, relative))
        );
        var allowed = fixture
            .RootElement.GetProperty("metrics")
            .EnumerateArray()
            .Single(row => row.GetProperty("name").GetString() == "zlink.location.store.errors")
            .GetProperty("labelValues")
            .GetProperty("operation")
            .EnumerateArray()
            .Select(value => value.GetString())
            .ToArray();
        Assert.All(samples, sample => Assert.Contains(sample, allowed));
    }

    private sealed class FailingProvider : IZLinkLocationStore
    {
        private readonly ZLinkInMemoryProviderLocationStore inner = new();
        public bool FailReads { get; init; } = true;
        public Exception? Failure { get; set; } = new IOException("backend unavailable");

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) =>
            Failure is not null && FailReads
                ? throw Failure
                : inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => Failure is not null ? throw Failure : inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
