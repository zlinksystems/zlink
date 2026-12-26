namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class EtcdStoreUnavailableTests
{
    [Fact]
    public async Task Closed_endpoint_fails_store_reads_and_writes_within_the_operation_timeout()
    {
        await using var store = new ZLinkEtcdLocationStore(options =>
        {
            options.Namespace = "unavailable";
            options.Endpoints.Add("http://127.0.0.1:1");
            options.OperationTimeout = TimeSpan.FromMilliseconds(250);
        });
        var elapsed = System.Diagnostics.Stopwatch.StartNew();

        await Assert.ThrowsAnyAsync<IOException>(() => store.ReadAsync(new("key")).AsTask());
        await Assert.ThrowsAnyAsync<IOException>(() =>
            store
                .WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Missing(new("key"))],
                        [new ZLinkStoreMutation.Put(new("key"), new byte[] { 1 }, null)]
                    )
                )
                .AsTask()
        );

        Assert.True(elapsed.Elapsed < TimeSpan.FromSeconds(3), elapsed.Elapsed.ToString());
    }

    [Fact]
    public void Empty_namespace_is_rejected_at_construction()
    {
        Assert.Throws<ArgumentException>(() =>
            new ZLinkEtcdLocationStore(options => options.Endpoints.Add("http://127.0.0.1:1"))
        );
    }
}
