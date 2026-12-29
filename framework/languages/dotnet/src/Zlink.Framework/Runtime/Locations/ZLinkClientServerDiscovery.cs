using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.Runtime.Locations;

internal sealed class ZLinkClientServerDiscovery : IAsyncDisposable
{
    private readonly IZLinkLocationRepository _store;
    private readonly ZLinkLocationRuntime _locationRuntime;
    private readonly ZLinkLocationOptions _options;
    private readonly ZLinkOwnerLeaseTracker? _leases;
    private readonly List<ClientLoop> _clients = [];
    private readonly List<LocalServer> _servers = [];

    internal ZLinkClientServerDiscovery(
        IZLinkLocationRepository store,
        ZLinkLocationRuntime locationRuntime,
        ZLinkLocationOptions options,
        ZLinkOwnerLeaseTracker? leases
    )
    {
        _store = store;
        _locationRuntime = locationRuntime;
        _options = options;
        _leases = leases;
    }

    internal async ValueTask StartAsync(
        ZLinkFrameworkComponentState state,
        CancellationToken cancellationToken
    )
    {
        foreach (var (channelName, registration) in state.Registration.Channels)
        {
            if (
                registration.HasClientServerServer
                && state.ClientServerServerBundles.TryGetValue(channelName, out var serverBundle)
            )
            {
                var server = new LocalServer(
                    serverBundle.ClientServerServer
                        ?? throw new InvalidOperationException(
                            "ClientServer server identity is not initialized."
                        ),
                    _locationRuntime
                );
                _locationRuntime.OwnerAdmissionChanged += server.OnOwnerAdmissionChanged;
                server.SyncOwnerAdmission();
                try
                {
                    await PublishAsync(server, ZLinkLocationWriteIntent.NewClaim, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch
                {
                    _locationRuntime.OwnerAdmissionChanged -= server.OnOwnerAdmissionChanged;
                    server.MarkDisposed();
                    server.ReleasePublishGateRef();
                    throw;
                }
                _servers.Add(server);
            }

            if (
                registration.HasClientServerClient
                && state.ClientServerClientRuntimes.TryGetValue(channelName, out var clientRuntime)
            )
            {
                var loop = new ClientLoop(
                    channelName,
                    _store,
                    clientRuntime,
                    _options,
                    _leases,
                    state.ErrorSink,
                    _leases?.TimeProvider ?? _locationRuntime.TimeProvider
                );
                await loop.StartAsync(cancellationToken).ConfigureAwait(false);
                _clients.Add(loop);
            }
        }
    }

    internal async ValueTask<bool> MarkDrainingAsync(CancellationToken cancellationToken)
    {
        var published = true;
        foreach (var server in _servers)
        {
            await server.Identity.MarkDrainingAsync().ConfigureAwait(false);
            var result = await PublishAsync(
                    server,
                    ZLinkLocationWriteIntent.Renew,
                    cancellationToken
                )
                .ConfigureAwait(false);
            published &= result.Status == ZLinkLocationWriteStatus.Stored;
        }

        return published;
    }

    internal ValueTask<bool> MarkRetiringAsync(CancellationToken cancellationToken) =>
        PublishStateAsync(static identity => identity.MarkRetiringAsync(), cancellationToken);

    internal ValueTask<bool> MarkServingAsync(CancellationToken cancellationToken) =>
        PublishStateAsync(static identity => identity.MarkServingAsync(), cancellationToken);

    private async ValueTask<bool> PublishStateAsync(
        Func<
            ZLinkClientServerServerIdentity,
            ValueTask<ZLinkClientServerServerIdentity.Snapshot>
        > transition,
        CancellationToken cancellationToken
    )
    {
        var published = true;
        foreach (var server in _servers)
        {
            await transition(server.Identity).ConfigureAwait(false);
            var result = await PublishAsync(
                    server,
                    ZLinkLocationWriteIntent.Renew,
                    cancellationToken
                )
                .ConfigureAwait(false);
            published &= result.Status == ZLinkLocationWriteStatus.Stored;
        }
        return published;
    }

    internal void SetLocalWeight(string channelName, int weight)
    {
        ZLinkSocketConfig.ValidatePeerWeight(weight);
        var server = _servers.SingleOrDefault(candidate =>
            string.Equals(candidate.ChannelName, channelName, StringComparison.Ordinal)
        );
        if (server is null)
            return;
        _ = PublishWeightAsync(server);
    }

    private async Task PublishWeightAsync(LocalServer server)
    {
        try
        {
            await PublishAsync(server, ZLinkLocationWriteIntent.Renew, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch
        {
            // The transport revision is already active. A later lifecycle
            // publication reconciles a transient store failure.
        }
    }

    public ValueTask DisposeAsync() => DisposeAsync(CancellationToken.None);

    internal async ValueTask DisposeAsync(CancellationToken cancellationToken)
    {
        var failures = new List<Exception>();
        foreach (var client in _clients)
            try
            {
                await client.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        _clients.Clear();

        foreach (var server in _servers)
        {
            _locationRuntime.OwnerAdmissionChanged -= server.OnOwnerAdmissionChanged;
            server.MarkDisposed();
            await server.PublishGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                _ = await _store
                    .RemoveClientServerAsync(
                        new ZLinkClientServerServerDescriptorKey(
                            server.ChannelName,
                            server.Identity.ServerRid
                        ),
                        _locationRuntime.OwnerToken,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
            finally
            {
                server.PublishGate.Release();
                server.ReleasePublishGateRef();
            }
        }

        _servers.Clear();

        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
            throw new AggregateException(failures);
    }

    private async ValueTask<ZLinkLocationWriteResult> PublishAsync(
        LocalServer server,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken
    )
    {
        // Serialize descriptor publications per server so an in-flight Serving
        // weight publication can never race or supersede a subsequent Draining
        // publication (and a newer revision already written by an earlier call
        // never triggers a spurious IgnoredStale failure).
        if (!server.TryEnterPublishGate())
            return ZLinkLocationWriteResult.IgnoredStale;
        try
        {
            await server.PublishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (server.IsDisposed)
                    return ZLinkLocationWriteResult.IgnoredStale;
                var owner = _locationRuntime.TryGetLiveOwnerToken(out var token)
                    ? token
                    : throw _locationRuntime.OwnerAdmissionClosed();
                var snapshot = await server.Identity.ReadAsync().ConfigureAwait(false);
                if (
                    intent == ZLinkLocationWriteIntent.Renew
                    && snapshot.Revision <= server.PublishedRevision
                    && server.PublishedOwner == owner
                )
                    return ZLinkLocationWriteResult.Stored(
                        1,
                        _locationRuntime.TimeProvider.GetUtcNow()
                    );

                var descriptor = new ZLinkClientServerServerDescriptor(
                    server.ChannelName,
                    server.Identity.ServerRid,
                    server.Identity.LifecycleGeneration,
                    snapshot.Revision,
                    server.Identity.AdvertisedEndpoint,
                    snapshot.DescriptorWeight,
                    snapshot.State,
                    server.Identity.SecurityIdentity,
                    owner.OwnerId,
                    owner.LeaseGeneration,
                    default
                );
                var result = await ZLinkDescriptorPublicationUnconfirmedException
                    .WriteAsync(
                        token => _store.UpdateClientServerAsync(descriptor, intent, token),
                        _options.OwnerLeaseRenewTimeout,
                        cancellationToken,
                        _locationRuntime.TimeProvider
                    )
                    .ConfigureAwait(false);
                if (
                    result.Status == ZLinkLocationWriteStatus.RejectedConflict
                    && intent == ZLinkLocationWriteIntent.NewClaim
                )
                    result = await ZLinkDescriptorPublicationUnconfirmedException
                        .WriteAsync(
                            token =>
                                _store.UpdateClientServerAsync(
                                    descriptor,
                                    ZLinkLocationWriteIntent.Takeover,
                                    token
                                ),
                            _options.OwnerLeaseRenewTimeout,
                            cancellationToken,
                            _locationRuntime.TimeProvider
                        )
                        .ConfigureAwait(false);
                if (result.Status != ZLinkLocationWriteStatus.Stored)
                    throw new ZLinkConfigurationException(
                        $"ClientServer server descriptor '{server.ChannelName}' could not be published."
                    );
                server.PublishedRevision = snapshot.Revision;
                server.PublishedOwner = owner;
                return result;
            }
            finally
            {
                server.PublishGate.Release();
            }
        }
        finally
        {
            server.ReleasePublishGateRef();
        }
    }

    private sealed class LocalServer
    {
        private const int DisposedBit = int.MinValue;
        private readonly Func<bool> _announcedAdmission;
        private int _gateState = 1;

        internal LocalServer(
            ZLinkClientServerServerIdentity identity,
            ZLinkLocationRuntime locationRuntime
        )
        {
            Identity = identity;
            // Reads the single ER.Current.IsOpen state reported by OwnerAdmissionChanged (#708).
            _announcedAdmission = () => locationRuntime.IsOwnerAdmissionOpen;
            OnOwnerAdmissionChanged = _ => SyncOwnerAdmission();
        }

        internal ZLinkClientServerServerIdentity Identity { get; }
        internal string ChannelName => Identity.ChannelName.Value;
        internal Action<bool> OnOwnerAdmissionChanged { get; }
        internal SemaphoreSlim PublishGate { get; } = new(1, 1);
        internal ulong PublishedRevision { get; set; }
        internal ZLinkLocationOwnerToken PublishedOwner { get; set; }
        internal bool IsDisposed => (Volatile.Read(ref _gateState) & DisposedBit) != 0;

        internal bool TryEnterPublishGate()
        {
            while (true)
            {
                var current = Volatile.Read(ref _gateState);
                if ((current & DisposedBit) != 0)
                    return false;
                if (Interlocked.CompareExchange(ref _gateState, current + 1, current) == current)
                    return true;
            }
        }

        internal void MarkDisposed() => Interlocked.Or(ref _gateState, DisposedBit);

        internal void ReleasePublishGateRef()
        {
            if ((Interlocked.Decrement(ref _gateState) & ~DisposedBit) == 0)
                PublishGate.Dispose();
        }

        internal void SyncOwnerAdmission() => Identity.SyncOwnerAdmission(_announcedAdmission);
    }

    private sealed class ClientLoop(
        string channelName,
        IZLinkLocationRepository store,
        ZLinkClientServerClientRuntime runtime,
        ZLinkLocationOptions options,
        ZLinkOwnerLeaseTracker? leases,
        IZLinkRuntimeFailureReporter errorSink,
        TimeProvider timeProvider
    ) : IAsyncDisposable
    {
        private readonly Dictionary<
            (RoutingId ServerRid, ulong LifecycleGeneration),
            ulong
        > _observedRevisions = [];
        private bool _storeReadFailed;
        private long? _storeRecoveredAt;
        private CancellationTokenSource? _stop;
        private Task? _loop;

        internal async ValueTask StartAsync(CancellationToken cancellationToken)
        {
            await ReconcileAsync(cancellationToken).ConfigureAwait(false);
            _stop = new CancellationTokenSource();
            _loop = Task.Run(() => RunAsync(_stop.Token), CancellationToken.None);
        }

        private async Task RunAsync(CancellationToken cancellationToken)
        {
            using var timer = new PeriodicTimer(options.PollingInterval, timeProvider);
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
                try
                {
                    await ReconcileAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception exception)
                {
                    // Fail-static: retain the last successful connection set.
                    _storeReadFailed = true;
                    _storeRecoveredAt = null;
                    errorSink.ReportRuntimeTaskException(
                        $"client-server-discovery:{channelName}",
                        exception
                    );
                }
        }

        private async ValueTask ReconcileAsync(CancellationToken cancellationToken)
        {
            var scanStartedAt = timeProvider.GetTimestamp();
            var rows = await ListAllAsync(cancellationToken).ConfigureAwait(false);
            var desired = new List<ZLinkClientServerServerDescriptor>(rows.Count);
            foreach (var row in rows)
            {
                if (
                    row.ServerRid.Size == 0
                    || row.LifecycleGeneration == 0
                    || row.DescriptorRevision == 0
                    || string.IsNullOrWhiteSpace(row.Endpoint)
                    || row.Weight is < 0 or > ZLinkSocketConfig.MaximumPeerWeight
                )
                    continue;
                if (
                    leases is not null
                    && !await leases
                        .IsOwnerTokenLiveAsync(
                            new ZLinkLocationOwnerToken(row.OwnerId, row.LeaseGeneration),
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    continue;

                var revisionKey = (row.ServerRid, row.LifecycleGeneration);
                if (
                    _observedRevisions.TryGetValue(revisionKey, out var observed)
                    && row.DescriptorRevision < observed
                )
                    continue;
                _observedRevisions[revisionKey] = row.DescriptorRevision;
                desired.Add(row);
            }

            if (_storeReadFailed)
            {
                _storeReadFailed = false;
                _storeRecoveredAt = timeProvider.GetTimestamp();
            }
            var retainMissingEndpoints =
                _storeRecoveredAt is { } recoveredAt
                && timeProvider.GetElapsedTime(recoveredAt, scanStartedAt) < options.OwnerLeaseTtl;
            if (!retainMissingEndpoints)
                _storeRecoveredAt = null;

            await runtime
                .ReplaceAutomaticAsync(desired, retainMissingEndpoints)
                .ConfigureAwait(false);
        }

        private async ValueTask<IReadOnlyList<ZLinkClientServerServerDescriptor>> ListAllAsync(
            CancellationToken cancellationToken
        )
        {
            var result = new List<ZLinkClientServerServerDescriptor>();
            string? continuation = null;
            do
            {
                var page = await store
                    .ListClientServersAsync(
                        channelName,
                        new ZLinkPageRequest(
                            ZLinkPageRequestPolicy.DiscoveryPageSize,
                            continuation
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                // Location Store rows are accepted from outside the process
                // (another node's own write path, potentially another
                // language or an older build); normalize here so downstream
                // Ordinal comparisons against the admission wire value
                // cannot fail on notation alone.
                // Location Store rows are accepted from outside the process
                // (another node's own write path, potentially another
                // language or an older build); normalize here so downstream
                // Ordinal comparisons against the admission wire value
                // cannot fail on notation alone.
                result.AddRange(
                    page.Items.Select(static row =>
                        row with
                        {
                            Endpoint = ZLinkEndpointNotation.Normalize(row.Endpoint),
                        }
                    )
                );
                continuation = page.ContinuationToken;
            } while (continuation is not null);
            return result;
        }

        public async ValueTask DisposeAsync()
        {
            if (_stop is not null)
            {
                await _stop.CancelAsync().ConfigureAwait(false);
                if (_loop is not null)
                    try
                    {
                        await _loop.ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) { }
                _stop.Dispose();
                _stop = null;
                _loop = null;
            }
            await runtime.ReplaceAutomaticAsync([]).ConfigureAwait(false);
        }
    }
}
