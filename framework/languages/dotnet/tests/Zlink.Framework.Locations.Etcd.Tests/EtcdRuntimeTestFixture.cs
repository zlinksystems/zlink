namespace Zlink.Framework.Locations.Etcd.Tests;

/// <summary>Runs Store-agnostic Framework integration tests against an isolated in-process etcd model.</summary>
public sealed class EtcdRuntimeTestFixture : IAsyncLifetime
{
    private FakeEtcdServer? server;
    private int storeIndex;

    public bool Available => server is not null;
    public string SkipReason => "The in-process etcd fixture did not start.";
    internal FakeEtcdServer Server =>
        server ?? throw new InvalidOperationException("Fixture is not initialized.");

    public async Task InitializeAsync() => server = await FakeEtcdServer.StartAsync();

    public ZLinkEtcdLocationStore CreateStore() => CreateStore(out _);

    public ZLinkEtcdLocationStore CreateStore(out string ns)
    {
        ns =
            Environment.GetEnvironmentVariable("ZLINK_ETCD_TEST_NAMESPACE")
            ?? $"runtime-{Interlocked.Increment(ref storeIndex)}-{Guid.NewGuid():N}";
        return CreateConfiguredStore(
            Environment.GetEnvironmentVariable("ZLINK_ETCD_TEST_ENDPOINT"),
            ns
        );
    }

    public ZLinkEtcdLocationStore CreateStore(string ns)
    {
        return CreateConfiguredStore(
            Environment.GetEnvironmentVariable("ZLINK_ETCD_TEST_ENDPOINT"),
            ns
        );
    }

    internal ZLinkEtcdLocationStore CreateConfiguredStore(string? endpoint, string ns)
    {
        if (endpoint is null)
        {
            var current = Server;
            current.Clock(ns: ns);
            return current.CreateStore(ns);
        }

        return new ZLinkEtcdLocationStore(options =>
        {
            options.Namespace = ns;
            options.Endpoints.Add(endpoint);
            options.OperationTimeout = TimeSpan.FromSeconds(5);
        });
    }

    public Task DisposeAsync() => server?.DisposeAsync().AsTask() ?? Task.CompletedTask;
}

[CollectionDefinition(Name)]
public sealed class EtcdRuntimeTestCollection : ICollectionFixture<EtcdRuntimeTestFixture>
{
    public const string Name = "etcd-runtime-store";
}
