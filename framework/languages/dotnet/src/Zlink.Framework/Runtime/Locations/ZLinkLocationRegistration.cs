namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Raw location store registration collected by the options builder.
/// </summary>
internal sealed class ZLinkLocationRegistration
{
    private readonly Func<TimeProvider>? _timeProvider;
    private readonly Lazy<Task> _closeStores;
    private readonly object _storeGate = new();
    private int _explicitStoresTransferred;
    private readonly Dictionary<object, ZLinkStoreLifetime> _lifetimes = new(
        ReferenceEqualityComparer.Instance
    );

    // Test seam: while holding every lifetime gate, run the action only if no Store call is pending,
    // so the idle check and the action are one step. Returns null when a call is still pending.
    internal Task? RunIfStoreIdle(Func<Task> action)
    {
        lock (_storeGate)
        {
            var entered = new List<ZLinkStoreLifetime>();
            try
            {
                var idle = true;
                foreach (var lifetime in _lifetimes.Values)
                {
                    idle &= lifetime.EnterGateAndIsIdle();
                    entered.Add(lifetime);
                }
                return idle ? action() : null;
            }
            finally
            {
                foreach (var lifetime in entered)
                    lifetime.ExitGate();
            }
        }
    }

    private long _shutdownDeadlineUtcTicks;

    internal CancellationTokenSource ShutdownDeadline { get; } = new();

    internal void SetShutdownDeadlineWallTime(DateTimeOffset wallTime) =>
        Volatile.Write(ref _shutdownDeadlineUtcTicks, wallTime.UtcTicks);

    internal bool TryGetShutdownDeadlineWallTime(out DateTimeOffset wallTime)
    {
        var ticks = Volatile.Read(ref _shutdownDeadlineUtcTicks);
        if (ticks == 0)
        {
            wallTime = default;
            return false;
        }
        wallTime = new DateTimeOffset(ticks, TimeSpan.Zero);
        return true;
    }

    internal bool HandedOffStoreCalls
    {
        get
        {
            lock (_storeGate)
                return _lifetimes.Values.Any(static lifetime => lifetime.HandedOff);
        }
    }

    internal ZLinkLocationRegistration(Func<TimeProvider>? timeProvider = null)
    {
        _timeProvider = timeProvider;
        _closeStores = new(CloseRegisteredStoresAsync);
    }

    internal void StopRenewals()
    {
        ZLinkStoreLifetime[] stores;
        lock (_storeGate)
            stores = [.. _lifetimes.Values];
        foreach (var store in stores)
            store.StopRenewals();
    }

    internal ValueTask CloseStoresAsync() => new(_closeStores.Value);

    private Task CloseRegisteredStoresAsync()
    {
        ZLinkStoreLifetime[] lifetimes;
        lock (_storeGate)
        {
            if (StoreInstance is { } store)
                GetLifetime(store);
            if (RelocationStoreInstance is { } relocationStore)
                GetLifetime(relocationStore);
            lifetimes = [.. _lifetimes.Values];
        }
        return Task.WhenAll(lifetimes.Select(static lifetime => lifetime.CloseAsync()));
    }

    private ZLinkStoreLifetime GetLifetime(object provider)
    {
        if (_lifetimes.TryGetValue(provider, out var existing))
            return existing;
        var lifetime = new ZLinkStoreLifetime(provider);
        lifetime.BindDeadline(ShutdownDeadline.Token);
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

    public ZLinkLocationOptions Options { get; private init; } = new();

    internal ZLinkLocationRegistration CreateHostRegistration(Func<TimeProvider> timeProvider)
    {
        if (
            (StoreInstance is not null || RelocationStoreInstance is not null)
            && Interlocked.Exchange(ref _explicitStoresTransferred, 1) != 0
        )
            throw new ZLinkConfigurationException(
                "This registration has already transferred its Store instances to a host."
            );

        return new ZLinkLocationRegistration(timeProvider)
        {
            Options = Options,
            UseInMemoryStores = UseInMemoryStores,
            StoreInstance = StoreInstance,
            RelocationStoreInstance = RelocationStoreInstance,
            _sessionRelocationSealTimeoutAtStartup = _sessionRelocationSealTimeoutAtStartup,
        };
    }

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
        if (Volatile.Read(ref _repository) is { } repository)
            return repository;
        if (!Enabled)
            return null;
        lock (_storeGate)
        {
            if (_repository is not null)
                return _repository;
            if (StoreInstance is { } store)
            {
                Volatile.Write(
                    ref _repository,
                    new ZLinkProviderLocationRepository(
                        store,
                        _timeProvider?.Invoke(),
                        ZLinkLocationTimeRules.ReleaseWait(Options),
                        GetLifetime(store)
                    )
                );
            }
            else if (UseInMemoryStores)
            {
                Volatile.Write(
                    ref _repository,
                    new ZLinkProviderLocationRepository(
                        new ZLinkInMemoryProviderLocationStore(),
                        _timeProvider?.Invoke(),
                        ZLinkLocationTimeRules.ReleaseWait(Options)
                    )
                );
            }
            return _repository;
        }
    }

    internal IZLinkRelocationRepository? ResolveRelocationStore()
    {
        if (Volatile.Read(ref _relocationRepository) is { } repository)
            return repository;
        if (RelocationStoreInstance is null)
            return null;
        lock (_storeGate)
        {
            if (_relocationRepository is null && RelocationStoreInstance is { } store)
            {
                Volatile.Write(
                    ref _relocationRepository,
                    new ZLinkProviderRelocationRepository(store, GetLifetime(store))
                );
            }
            return _relocationRepository;
        }
    }
}
