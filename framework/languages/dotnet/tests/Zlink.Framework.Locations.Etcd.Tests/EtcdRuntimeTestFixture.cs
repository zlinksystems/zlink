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
        ns = $"runtime-{Interlocked.Increment(ref storeIndex)}-{Guid.NewGuid():N}";
        var current = server ?? throw new InvalidOperationException("Fixture is not initialized.");
        current.Clock(ns: ns);
        return current.CreateStore(ns);
    }

    public ZLinkEtcdLocationStore CreateStore(string ns)
    {
        var current = Server;
        current.Clock(ns: ns);
        return current.CreateStore(ns);
    }

    public Task DisposeAsync() => server?.DisposeAsync().AsTask() ?? Task.CompletedTask;
}

[CollectionDefinition(Name)]
public sealed class EtcdRuntimeTestCollection : ICollectionFixture<EtcdRuntimeTestFixture>
{
    public const string Name = "etcd-runtime-store";
}
