namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Raw location store registration collected by the options builder.
/// </summary>
internal sealed class ZLinkLocationRegistration(Func<TimeProvider>? timeProvider = null)
{
    private ZLinkInMemoryProviderLocationStore? _inMemoryStore;
    private readonly Dictionary<object, ZLinkStoreLifetime> _lifetimes = new(
        ReferenceEqualityComparer.Instance
    );
    private CancellationToken _shutdownDeadline;

    internal bool HandedOffStoreCalls =>
        _lifetimes.Values.Any(static lifetime => lifetime.HandedOff);

    internal void BindStoreDeadline(CancellationToken deadline)
    {
        _shutdownDeadline = deadline;
        foreach (var lifetime in _lifetimes.Values)
            lifetime.BindDeadline(deadline);
    }

    internal async ValueTask CloseStoresAsync() =>
        await Task.WhenAll(_lifetimes.Values.Select(static lifetime => lifetime.CloseAsync()))
            .ConfigureAwait(false);

    private ZLinkStoreLifetime GetLifetime(object provider)
    {
        if (_lifetimes.TryGetValue(provider, out var existing))
            return existing;
        var lifetime = new ZLinkStoreLifetime(provider);
        lifetime.BindDeadline(_shutdownDeadline);
        _lifetimes.Add(provider, lifetime);
        return lifetime;
    }

    internal IZLinkLocationRepository? _repository;
    private IZLinkRelocationRepository? _relocationRepository;
    private TimeSpan? _sessionRelocationSealTimeoutAtStartup;

    public bool UseInMemoryStores { get; set; }

    /// <summary>The opaque provider instance used by the private repository
    /// adapter.</summary>
    public IZLinkLocationStore? StoreInstance { get; set; }

    public IZLinkRelocationStore? RelocationStoreInstance { get; set; }

    public ZLinkLocationOptions Options { get; } = new();

    internal TimeSpan SessionRelocationSealTimeoutAtStartup =>
        _sessionRelocationSealTimeoutAtStartup ?? Options.SessionRelocationSealTimeout;

    public bool Enabled => UseInMemoryStores || StoreInstance is not null;

    internal bool HasExplicitStore => StoreInstance is not null;

    internal void CaptureStartupOptions()
    {
        _sessionRelocationSealTimeoutAtStartup ??= Options.SessionRelocationSealTimeout;
    }

    internal IZLinkLocationRepository? ResolveStore()
    {
        if (_repository is not null)
            return _repository;
        if (StoreInstance is not null)
            return _repository ??= new ZLinkProviderLocationRepository(
                StoreInstance,
                timeProvider?.Invoke(),
                Options.OwnerLeaseFencingMargin,
                GetLifetime(StoreInstance)
            );
        if (!UseInMemoryStores)
            return null;
        _inMemoryStore ??= new ZLinkInMemoryProviderLocationStore();
        return _repository ??= new ZLinkProviderLocationRepository(
            _inMemoryStore,
            timeProvider?.Invoke(),
            Options.OwnerLeaseFencingMargin
        );
    }

    internal IZLinkRelocationRepository? ResolveRelocationStore()
    {
        if (_relocationRepository is not null)
            return _relocationRepository;
        if (RelocationStoreInstance is null)
            return null;
        return _relocationRepository ??= new ZLinkProviderRelocationRepository(
            RelocationStoreInstance,
            GetLifetime(RelocationStoreInstance)
        );
    }
}
