using System.Diagnostics;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Locations.Postgresql;
using Xunit;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[Collection("postgresql")]
public sealed class PostgresqlOperationLatencyTests
{
    [Fact]
    public async Task MeasureOperationLatency()
    {
        var path = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_OPERATION_BENCHMARK_LOG");
        if (path is null) return;
        var options = new ZLinkPostgresqlLocationOptions
        {
            ConnectionString = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_CONNECTION_STRING")!,
            Namespace = "p6841i-test",
            OperationTimeout = TimeSpan.FromSeconds(20)
        };
        await using var store = new ZLinkPostgresqlLocationStore(options);
        await using var relocation = new ZLinkPostgresqlRelocationStore(options);
        var key = new ZLinkStoreKey("benchmark/" + Guid.NewGuid().ToString("N"));
        var reference = new ZLinkBlobReference("benchmark/" + Guid.NewGuid().ToString("N"));
        var write = new ZLinkStoreWriteRequest([], [new ZLinkStoreMutation.Put(key, "x"u8.ToArray(), null)]);
        for (var run = 0; run < 5; run++)
        {
            await Measure("read", run, () => store.ReadAsync(key).AsTask());
            await Measure("write", run, () => store.WriteAsync(write).AsTask());
            await Measure("relocation_read", run, () => relocation.ReadAsync(reference).AsTask());
        }

        async Task Measure(string operation, int run, Func<Task> action)
        {
            for (var i = 0; i < 100; i++) await action();
            var samples = new double[1000];
            for (var i = 0; i < samples.Length; i++)
            {
                var start = Stopwatch.GetTimestamp();
                await action();
                samples[i] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            }
            Array.Sort(samples);
            await File.AppendAllTextAsync(path,
                $"{operation} run={run + 1} n=1000 median_ms={samples[499]:F4} p99_ms={samples[989]:F4}{Environment.NewLine}");
        }
    }
}
