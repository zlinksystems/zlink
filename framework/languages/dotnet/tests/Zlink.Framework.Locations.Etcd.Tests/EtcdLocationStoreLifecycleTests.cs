namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class EtcdLocationStoreLifecycleTests
{
    [Fact]
    public void Operation_timeout_defaults_and_rejects_non_positive_values()
    {
        Assert.Equal(TimeSpan.FromSeconds(5), new ZLinkEtcdLocationOptions().OperationTimeout);

        Assert.Throws<ArgumentException>(() =>
            new ZLinkEtcdLocationStore(options =>
            {
                options.Namespace = "invalid-timeout";
                options.Endpoints.Add("http://127.0.0.1:2379");
                options.OperationTimeout = TimeSpan.Zero;
            })
        );
    }

    [Fact]
    public async Task Store_snapshots_location_options_at_construction()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock(ns: "before");
        var options = new ZLinkEtcdLocationOptions { Namespace = "before" };
        options.Endpoints.Add(server.Endpoint);
        var store = new ZLinkEtcdLocationStore(options);

        options.Namespace = "after";
        options.Endpoints.Clear();
        options.Endpoints.Add("http://127.0.0.1:1");

        try
        {
            Assert.IsType<ZLinkStoreReadResult.Missing>(
                await store.ReadAsync(new ZLinkStoreKey("snapshot"))
            );
        }
        finally
        {
            await store.DisposeAsync();
        }
    }
}
