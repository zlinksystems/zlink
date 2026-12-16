namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Raw location store registration collected by the options builder.
/// </summary>
internal sealed class ZLinkLocationRegistration
{
    private readonly Func<TimeProvider>? _timeProvider;
    private readonly Lazy<Task> _closeStores;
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

    internal ZLinkLocationRegistration(Func<TimeProvider>? timeProvider = null)
    {
        _timeProvider = timeProvider;
        _closeStores = new(CloseRegisteredStoresAsync);
    }

    internal ValueTask CloseStoresAsync() => new(_closeStores.Value);

    private Task CloseRegisteredStoresAsync()
    {
        if (StoreInstance is { } store)
            GetLifetime(store);
        if (RelocationStoreInstance is { } relocationStore)
            GetLifetime(relocationStore);
        return Task.WhenAll(_lifetimes.Values.Select(static lifetime => lifetime.CloseAsync()));
    }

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
                _timeProvider?.Invoke(),
                Options.OwnerLeaseFencingMargin,
                GetLifetime(StoreInstance)
            );
        if (!UseInMemoryStores)
            return null;
        _inMemoryStore ??= new ZLinkInMemoryProviderLocationStore();
        return _repository ??= new ZLinkProviderLocationRepository(
            _inMemoryStore,
            _timeProvider?.Invoke(),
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
