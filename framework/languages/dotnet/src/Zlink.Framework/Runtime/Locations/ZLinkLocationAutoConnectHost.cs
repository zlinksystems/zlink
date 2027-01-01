using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Locations;

internal sealed class ZLinkRetiringPublicationRollbackException(IReadOnlyList<Exception> failures)
    : Exception(
        "A partial Retiring publication could not be restored to Serving.",
        failures.Count == 1 ? failures[0] : new AggregateException(failures)
    );

/// <summary>
/// Builds one reconcile loop per auto-connect capability from the framework
/// registration and the started runtime state. Dialing capabilities get an
/// executor over the channel's core socket surface; advertise-only
/// capabilities (publishers) run the same loop with a
/// never-called executor so their peer row is published and removed by the
/// same lifecycle. Core discovery is never involved.
/// </summary>
internal sealed class ZLinkLocationAutoConnectHost
    : IAsyncDisposable,
        IZLinkAutoConnectTopologyQuery,
        IDisposable
{
    private readonly ZLinkLocationRuntime _runtime;
    private readonly IZLinkMeshNodeLocationResolver _peers;
    private readonly ZLinkLocationOptions _options;
    private readonly IZLinkLocationRepository _store;
    private readonly IZLinkLocationWatchStore? _watchStore;
    private readonly ZLinkOwnerLeaseTracker? _leaseTracker;
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private readonly List<ZLinkAutoConnectLoop> _loops = [];
    private readonly List<ZLinkAutoConnectReconciler> _reconcilers = [];
    private readonly System.Collections.Concurrent.ConcurrentDictionary<
        ZLinkMeshName,
        ZLinkAutoConnectReconciler
    > _routeMeshReconcilers = new();
    private readonly System.Collections.Concurrent.ConcurrentDictionary<
        (ZLinkLocationAutoConnectType Type, ZLinkMeshName MeshName, ZLinkLocationRole Role),
        ZLinkAutoConnectReconciler
    > _localReconcilers = new();
    private readonly System.Collections.Concurrent.ConcurrentDictionary<
        (ZLinkLocationAutoConnectType Type, ZLinkMeshName MeshName, ZLinkLocationRole Role),
        ZLinkAutoConnectLoop
    > _localLoops = new();

    // _lifecycleGate serializes the external start/stop/dispose protocol. The
    // dispose-task memoization itself is component state and belongs to _lane.
    private readonly ZLinkStateLane _lane = new();
    private ZLinkClientServerDiscovery? _clientServerDiscovery;
    private ZLinkFanoutDiscovery? _fanoutDiscovery;
    private DeferredStart? _deferredStart;
    private int _disposed;
    private Task? _disposeTask;
    private readonly ZLinkDrainAdmissionGate? _discoveryAdmission;
    private readonly CancellationToken _discoveryDeadline;

    internal void WakeDiscoveryForShutdown()
    {
        foreach (var loop in _localLoops.Values)
            loop.Wake();
    }

    internal ZLinkLocationAutoConnectHost(
        ZLinkLocationRuntime runtime,
        IZLinkMeshNodeLocationResolver peers,
        ZLinkLocationOptions options,
        IZLinkLocationWatchStore? watchStore = null,
        TimeProvider? timeProvider = null,
        ZLinkOwnerLeaseTracker? leaseTracker = null,
        IZLinkLocationRepository? store = null,
        ZLinkDrainAdmissionGate? discoveryAdmission = null,
        CancellationToken discoveryDeadline = default
    )
    {
        _runtime = runtime;
        _peers = peers;
        _options = options;
        _store = store ?? runtime.Store;
        _watchStore = watchStore;
        _leaseTracker = leaseTracker;
        _time = timeProvider ?? TimeProvider.System;
        _discoveryAdmission = discoveryAdmission;
        _discoveryDeadline = discoveryDeadline;
        _runtime.DeferInitialPublication = true;
        _runtime.OwnerLeaseRenewed += OnOwnerLeaseRenewed;
    }

    /// <summary>
    /// Starts this generation's descriptor publication. <paramref name="published"/>
    /// runs once every local descriptor is published. Location runtime §5: a
    /// host without an owner lease defers the whole start, so it stays
    /// Preparing until the start resumes after the lease is claimed. A
    /// publication the Store does not confirm defers it the same way; only a
    /// settled rejection fails the start.
    /// </summary>
    internal async ValueTask StartAsync(
        ZLinkFrameworkComponentState state,
        CancellationToken cancellationToken = default,
        Action? published = null,
        Func<Exception, ValueTask>? startupFailure = null
    )
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (
                _loops.Count != 0
                || _clientServerDiscovery is not null
                || _fanoutDiscovery is not null
            )
                return;
            // Decision ②: a live owner lease is required before publishing descriptors;
            // decision ① stays false until publication is confirmed.
            if (!_runtime.HasOwnerLease)
            {
                Interlocked.Exchange(
                    ref _deferredStart,
                    new DeferredStart(state, published, startupFailure)
                );
                if (_runtime.HasOwnerLease)
                    ResumeDeferredDescriptorPublication();
                return;
            }
            Interlocked.Exchange(ref _deferredStart, null);
            // Location runtime §5: MeshNodes of a host that started without
            // an owner lease run their owner-bound startup step here, once the
            // lease is held, before their descriptors are published.
            try
            {
                var ownerBoundStarted = true;
                foreach (var node in state.SpotNodes.Values)
                    if (!await node.StartOwnerBoundAsync().ConfigureAwait(false))
                        ownerBoundStarted = false;
                if (!ownerBoundStarted)
                {
                    Interlocked.Exchange(
                        ref _deferredStart,
                        new DeferredStart(state, published, startupFailure)
                    );
                    return;
                }
                var registration = state.Registration;
                if (
                    registration.Channels.Values.Any(static channel =>
                        channel.ClientServerRole is not null
                    )
                )
                {
                    _clientServerDiscovery = new ZLinkClientServerDiscovery(
                        _store,
                        _runtime,
                        _options,
                        _leaseTracker
                    );
                    await _clientServerDiscovery
                        .StartAsync(state, cancellationToken)
                        .ConfigureAwait(false);
                }

                if (
                    registration.Channels.Values.Any(static channel =>
                        channel.AutoConnectType == ZLinkLocationAutoConnectType.Fanout
                        && (
                            channel.Publisher is not null
                            || channel.Subscriber?.AcquisitionMode
                                == ZLinkPeerAcquisitionMode.AutoConnect
                        )
                    )
                )
                {
                    _fanoutDiscovery = new ZLinkFanoutDiscovery(
                        _store,
                        _runtime,
                        _options,
                        _leaseTracker
                    );
                    await _fanoutDiscovery
                        .StartAsync(state, cancellationToken)
                        .ConfigureAwait(false);
                }

                foreach (var (name, spot) in registration.SpotNodes)
                {
                    if (!state.SpotNodes.TryGetValue(name, out var node) || spot.Router is null)
                        continue;
                    if (node.StartupState is not { } startupState)
                        continue;

                    var meshName = ZLinkMeshName.FromBoundary(
                        spot.SpotMeshChannelName ?? spot.SpotNodeName,
                        nameof(spot.SpotMeshChannelName)
                    );
                    AddLoop(
                        state.ErrorSink,
                        ZLinkLocationAutoConnectType.SpotMesh,
                        meshName,
                        ZLinkLocationRole.Spot,
                        startupState,
                        new SpotRouterExecutor(
                            node,
                            spot.Router.AcquisitionMode == ZLinkPeerAcquisitionMode.AutoConnect
                        ),
                        retainRemovedMembers: spot.Router.AcquisitionMode
                            == ZLinkPeerAcquisitionMode.Manual,
                        objectRole: spot.ObjectRole,
                        hasChannelMemberships: spot.ChannelMemberships.Any(static membership =>
                            membership.IsServer
                        )
                    );
                }

                foreach (var loop in _loops)
                    await loop.StartAsync(cancellationToken).ConfigureAwait(false);
                foreach (var loop in _loops)
                {
                    if (!await loop.MarkServingAsync(cancellationToken).ConfigureAwait(false))
                        throw new ZLinkConfigurationException(
                            "The claimed MeshNode descriptor could not enter Serving state: "
                                + (loop.LocalWriteStatus?.ToString() ?? "not written")
                                + "."
                        );
                }
            }
            catch (Exception startFailure)
            {
                try
                {
                    await DisposeGenerationAsync().ConfigureAwait(false);
                }
                catch (Exception cleanupFailure)
                {
                    throw new AggregateException(startFailure, cleanupFailure);
                }

                if (startFailure is not ZLinkDescriptorPublicationUnconfirmedException)
                    throw;
                // Location runtime §5: the Store did not confirm the descriptor
                // publication, so the host stays Preparing and the next owner
                // lease renew resumes this start, as for a host without a lease.
                state.ErrorSink.ReportRuntimeTaskException(
                    "location-descriptor-publication",
                    startFailure
                );
                Interlocked.Exchange(
                    ref _deferredStart,
                    new DeferredStart(state, published, startupFailure)
                );
                return;
            }
            _runtime.SubmitRecoveryDescriptorsAsync = token =>
                SubmitRecoveryDescriptorsAsync(state, token);
            _runtime.NotifyDescriptorPublished(
                await _runtime.GetOwnerTokenAsync().ConfigureAwait(false)
            );
            published?.Invoke();
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask StopAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;
        await _lifecycleGate.WaitAsync().ConfigureAwait(false);
        try
        {
            await DisposeGenerationAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask<bool> MarkDrainingAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var published = true;
            if (_clientServerDiscovery is not null)
                published &= await _clientServerDiscovery
                    .MarkDrainingAsync(cancellationToken)
                    .ConfigureAwait(false);
            if (_fanoutDiscovery is not null)
                published &= await _fanoutDiscovery
                    .MarkDrainingAsync(cancellationToken)
                    .ConfigureAwait(false);
            foreach (var reconciler in _reconcilers)
                published &= await reconciler
                    .MarkDrainingAsync(cancellationToken)
                    .ConfigureAwait(false);
            return published;
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask<bool> MarkRetiringAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            try
            {
                var published = true;
                if (_clientServerDiscovery is not null)
                    published &= await _clientServerDiscovery
                        .MarkRetiringAsync(cancellationToken)
                        .ConfigureAwait(false);
                if (_fanoutDiscovery is not null)
                    published &= await _fanoutDiscovery
                        .MarkRetiringAsync(cancellationToken)
                        .ConfigureAwait(false);
                foreach (var reconciler in _reconcilers)
                    published &= await reconciler
                        .MarkRetiringAsync(cancellationToken)
                        .ConfigureAwait(false);
                if (published)
                    return true;
            }
            catch (Exception publicationFailure)
            {
                var rollbackFailures = await RestoreServingAsync().ConfigureAwait(false);
                if (rollbackFailures.Count != 0)
                {
                    rollbackFailures.Insert(0, publicationFailure);
                    throw new ZLinkRetiringPublicationRollbackException(rollbackFailures);
                }
                throw;
            }

            var failures = await RestoreServingAsync().ConfigureAwait(false);
            if (failures.Count != 0)
                throw new ZLinkRetiringPublicationRollbackException(failures);
            return false;

            async ValueTask<List<Exception>> RestoreServingAsync()
            {
                var failures = new List<Exception>();
                if (_clientServerDiscovery is not null)
                    await RestoreAsync(_clientServerDiscovery.MarkServingAsync)
                        .ConfigureAwait(false);
                if (_fanoutDiscovery is not null)
                    await RestoreAsync(_fanoutDiscovery.MarkServingAsync).ConfigureAwait(false);
                foreach (var loop in _loops)
                    await RestoreAsync(loop.MarkServingAsync).ConfigureAwait(false);
                return failures;

                async ValueTask RestoreAsync(Func<CancellationToken, ValueTask<bool>> restore)
                {
                    try
                    {
                        if (!await restore(CancellationToken.None).ConfigureAwait(false))
                            failures.Add(
                                new InvalidOperationException(
                                    "A descriptor did not confirm its Serving rollback."
                                )
                            );
                    }
                    catch (Exception error)
                    {
                        failures.Add(error);
                    }
                }
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask<bool> MarkServingAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var restored = true;
            if (_clientServerDiscovery is not null)
                restored &= await _clientServerDiscovery
                    .MarkServingAsync(cancellationToken)
                    .ConfigureAwait(false);
            if (_fanoutDiscovery is not null)
                restored &= await _fanoutDiscovery
                    .MarkServingAsync(cancellationToken)
                    .ConfigureAwait(false);
            foreach (var loop in _loops)
                restored &= await loop.MarkServingAsync(cancellationToken).ConfigureAwait(false);
            return restored;
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask FreezeOwnerWritesAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            foreach (var reconciler in _reconcilers)
                await reconciler.FreezeOwnerWritesAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    public ValueTask DisposeAsync()
    {
        var (task, start) = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_disposeTask is null)
                {
                    Volatile.Write(ref _disposed, 1);
                    var gate = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    using (ExecutionContext.SuppressFlow())
                        _disposeTask = DisposeCoreAsync(gate.Task);
                    return (_disposeTask!, gate);
                }
                return (_disposeTask!, (TaskCompletionSource?)null);
            })
        );
        start?.TrySetResult();
        return new ValueTask(task);
    }

    public void Dispose() => Task.Run(() => DisposeAsync().AsTask()).GetAwaiter().GetResult();

    private async Task DisposeCoreAsync(Task started)
    {
        await started.ConfigureAwait(false);
        _runtime.OwnerLeaseRenewed -= OnOwnerLeaseRenewed;
        _runtime.SubmitRecoveryDescriptorsAsync = null;
        await _lifecycleGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            await DisposeGenerationAsync().ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
            _lifecycleGate.Dispose();
        }
    }

    private async ValueTask DisposeGenerationAsync(CancellationToken cancellationToken = default)
    {
        Interlocked.Exchange(ref _deferredStart, null);
        var clientServerDiscovery = _clientServerDiscovery;
        _clientServerDiscovery = null;
        var fanoutDiscovery = _fanoutDiscovery;
        _fanoutDiscovery = null;
        var loops = _loops.ToArray();
        _loops.Clear();
        _reconcilers.Clear();
        _routeMeshReconcilers.Clear();
        _localLoops.Clear();
        List<Exception>? failures = null;
        if (clientServerDiscovery is not null)
        {
            try
            {
                await clientServerDiscovery.DisposeAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }
        if (fanoutDiscovery is not null)
        {
            try
            {
                await fanoutDiscovery.DisposeAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }
        foreach (var loop in loops)
        {
            try
            {
                await loop.DisposeAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }

        if (failures is { Count: 1 })
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures is { Count: > 1 })
            throw new AggregateException(failures);
    }

    private async ValueTask<
        IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>
    > SubmitRecoveryDescriptorsAsync(
        ZLinkFrameworkComponentState state,
        CancellationToken cancellationToken
    )
    {
        var owner = await _runtime.GetOwnerTokenAsync().ConfigureAwait(false);
        foreach (var node in state.SpotNodes.Values)
            node.RefreshOwnerFence(owner);
        var confirmations = new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>();
        foreach (var reconciler in _reconcilers)
        {
            var publication = await reconciler
                .SubmitOwnerRecoveryPublicationAsync(cancellationToken)
                .ConfigureAwait(false);
            if (publication.Key is { } key)
                confirmations.Add(key, publication.Confirmation);
        }
        return confirmations;
    }

    private void OnOwnerLeaseRenewed(ZLinkOwnerLeaseRenewal _renewal) =>
        ResumeDeferredDescriptorPublication();

    private void ResumeDeferredDescriptorPublication()
    {
        var deferred = Interlocked.Exchange(ref _deferredStart, null);
        if (deferred is null || Volatile.Read(ref _disposed) != 0)
            return;
        _ = ResumeDescriptorPublicationAsync(deferred);
    }

    private async Task ResumeDescriptorPublicationAsync(DeferredStart deferred)
    {
        try
        {
            await StartAsync(
                    deferred.State,
                    CancellationToken.None,
                    deferred.Published,
                    deferred.StartupFailure
                )
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (
                exception is Zlink.Framework.Contracts.Errors.ZLinkConfigurationException
                && deferred.StartupFailure is { } startupFailure
            )
            {
                // Startup cleanup can dispose the generation before it returns.
                // Keep failure notification bound to the generation that failed.
                var reportFailure = deferred.State.ErrorSink.CaptureRuntimeTaskReporter();
                var failureHandling = startupFailure(exception);
                reportFailure("location-descriptor-publication", exception);
                try
                {
                    await failureHandling.ConfigureAwait(false);
                }
                catch (Exception failureHandlingException)
                {
                    reportFailure(
                        "location-descriptor-publication-failure-handling",
                        failureHandlingException
                    );
                }
                return;
            }
            if (
                Volatile.Read(ref _disposed) == 0
                && exception is not Zlink.Framework.Contracts.Errors.ZLinkConfigurationException
            )
                Interlocked.CompareExchange(ref _deferredStart, deferred, null);
            deferred.State.ErrorSink.ReportRuntimeTaskException(
                "location-descriptor-publication",
                exception
            );
        }
    }

    private sealed record DeferredStart(
        ZLinkFrameworkComponentState State,
        Action? Published,
        Func<Exception, ValueTask>? StartupFailure
    );

    private void AddLoop(
        IZLinkRuntimeFailureReporter errorSink,
        ZLinkLocationAutoConnectType type,
        ZLinkMeshName meshName,
        ZLinkLocationRole role,
        ZLinkMeshNodeStartupState startupState,
        IZLinkAutoConnectExecutor executor,
        bool retainRemovedMembers,
        ZLinkMeshNodeObjectRole objectRole,
        bool hasChannelMemberships
    )
    {
        // MeshNode descriptors always require a physical node identity.
        if (startupState.RoutingId.Size == 0)
            return;

        // The startup state owns the published descriptor, including its
        // object capabilities (ZLinkMeshNodeDescriptorFactory).
        var local = new ZLinkAutoConnectLocal(
            type,
            meshName,
            role,
            startupState.RoutingId,
            startupState.Descriptor.Endpoint,
            objectRole,
            hasChannelMemberships
        );
        var reconciler = new ZLinkAutoConnectReconciler(
            local,
            startupState.Descriptor,
            _runtime,
            _peers,
            executor,
            _options,
            _time,
            retainRemovedMembers,
            initiallyPublished: true,
            initialStoreGeneration: startupState.StoreGeneration,
            errorSink: errorSink
        );
        _reconcilers.Add(reconciler);
        _localReconcilers[(type, meshName, role)] = reconciler;
        if (type is ZLinkLocationAutoConnectType.RouteMesh or ZLinkLocationAutoConnectType.SpotMesh)
            _routeMeshReconcilers[meshName] = reconciler;
        var loop = new ZLinkAutoConnectLoop(
            errorSink,
            reconciler,
            local,
            _options,
            _store,
            _watchStore,
            _time,
            _leaseTracker,
            _discoveryAdmission,
            _discoveryDeadline
        );
        _loops.Add(loop);
        _localLoops[(type, meshName, role)] = loop;
    }

    internal ZLinkFrameworkRuntimeState? LocalSpotDescriptorState(string meshName)
    {
        var key = (
            ZLinkLocationAutoConnectType.SpotMesh,
            ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
            ZLinkLocationRole.Spot
        );
        return _localReconcilers.TryGetValue(key, out var reconciler)
            ? reconciler.LocalDescriptorState
            : null;
    }

    internal async ValueTask ReconcilePeerAsync(
        string meshName,
        RoutingId peer,
        CancellationToken cancellationToken
    )
    {
        var meshKey = ZLinkMeshName.FromBoundary(meshName, nameof(meshName));
        if (_routeMeshReconcilers.TryGetValue(meshKey, out var reconciler))
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                _discoveryDeadline
            );
            await reconciler
                .ReconcilePeerAsync(peer, deadline.Token, _discoveryAdmission)
                .ConfigureAwait(false);
        }
    }

    public ZLinkRouteMeshTargetClassification ClassifyRouteMeshTarget(
        string meshName,
        RoutingId nodeRid
    )
    {
        var meshKey = ZLinkMeshName.FromBoundary(meshName, nameof(meshName));
        return _routeMeshReconcilers.TryGetValue(meshKey, out var reconciler)
            ? reconciler.ClassifyTarget(nodeRid)
            : ZLinkRouteMeshTargetClassification.Unknown;
    }

    // Manual routing can still own a discovery loop for descriptor publication.
    internal bool ObservesMesh(string meshName) =>
        _routeMeshReconcilers.ContainsKey(ZLinkMeshName.FromBoundary(meshName, nameof(meshName)));

    public IReadOnlyList<ZLinkRouteMeshPeerIdentity>? GetCompleteRouteMeshPeers(string meshName)
    {
        var meshKey = ZLinkMeshName.FromBoundary(meshName, nameof(meshName));
        return _routeMeshReconcilers.TryGetValue(meshKey, out var reconciler)
            ? reconciler.CompleteMeshPeers()
            : null;
    }

    /// <summary>
    /// The one place a runtime mutation of the local descriptor lands: it
    /// applies the mutation on the owning reconciler and wakes that
    /// capability's publishing loop, so the new descriptor revision reaches
    /// the Location Store without waiting for the next polling tick. Peers
    /// read the store, so a deferred publication is a window in which they
    /// still act on the superseded descriptor.
    /// </summary>
    private void MutateLocalDescriptor(
        ZLinkLocationAutoConnectType type,
        string meshName,
        ZLinkLocationRole role,
        Action<ZLinkAutoConnectReconciler> mutation
    )
    {
        var key = (type, ZLinkMeshName.FromBoundary(meshName, nameof(meshName)), role);
        if (!_localReconcilers.TryGetValue(key, out var reconciler))
            return;

        mutation(reconciler);
        if (_localLoops.TryGetValue(key, out var loop))
            loop.Wake();
    }

    internal void SetLocalWeight(
        ZLinkLocationAutoConnectType type,
        string meshName,
        ZLinkLocationRole role,
        uint weight
    ) =>
        MutateLocalDescriptor(
            type,
            meshName,
            role,
            reconciler => reconciler.SetLocalWeight(weight)
        );

    internal void SetLocalPlacementWeight(string meshName, int weight) =>
        MutateLocalDescriptor(
            ZLinkLocationAutoConnectType.SpotMesh,
            meshName,
            ZLinkLocationRole.Spot,
            reconciler => reconciler.SetLocalPlacementWeight(weight)
        );

    internal void SetLocalActivationConcurrency(string meshName, int active) =>
        MutateLocalDescriptor(
            ZLinkLocationAutoConnectType.SpotMesh,
            meshName,
            ZLinkLocationRole.Spot,
            reconciler => reconciler.SetLocalActivationConcurrency(active)
        );

    internal void SetLocalChannelWeight(string meshName, string channelName, int weight) =>
        MutateLocalDescriptor(
            ZLinkLocationAutoConnectType.SpotMesh,
            meshName,
            ZLinkLocationRole.Spot,
            reconciler => reconciler.SetLocalChannelWeight(channelName, weight)
        );

    internal void SetClientServerWeight(string channelName, int weight)
    {
        _clientServerDiscovery?.SetLocalWeight(channelName, weight);
    }

    internal ValueTask<bool> SetLocalWeightAsync(
        ZLinkLocationAutoConnectType type,
        string meshName,
        ZLinkLocationRole role,
        uint weight,
        CancellationToken cancellationToken
    )
    {
        var meshKey = ZLinkMeshName.FromBoundary(meshName, nameof(meshName));
        if (!_localReconcilers.TryGetValue((type, meshKey, role), out var reconciler))
            return ValueTask.FromResult(true);
        return type == ZLinkLocationAutoConnectType.SpotMesh
            ? reconciler.SetAllLocalChannelWeightsAsync(weight, cancellationToken)
            : reconciler.SetLocalWeightAsync(weight, cancellationToken);
    }

    private sealed class SpotRouterExecutor(ZLinkSpotNodeRuntime node, bool connectRouter)
        : IZLinkAutoConnectExecutor
    {
        public bool Connect(ZLinkAutoConnectTarget target)
        {
            node.ObserveRequestSourceFence(target);
            node.ObservePeerExpectation(target);
            if (!connectRouter || !target.InitiatesConnection)
                return true;
            return node.ConnectPeerAuto(
                target.NodeRid,
                target.Endpoint,
                ZLinkTransportSecurityIdentity.ToAdmissionIdentity(target.SecurityIdentity),
                target.LifecycleGeneration
            );
        }

        public void RefreshTarget(ZLinkAutoConnectTarget target)
        {
            node.ObserveRequestSourceFence(target);
            node.ObservePeerExpectation(target);
        }

        public void PruneMissingOwners() => node.PruneMissingOwners();

        public void ForgetTarget(ZLinkAutoConnectTarget target) =>
            node.ForgetPeerExpectation(target);

        public bool Disconnect(ZLinkAutoConnectTarget target)
        {
            var disconnected = node.DisconnectPeerAuto(target.NodeRid, target.Endpoint);
            if (disconnected)
                node.ForgetPeerExpectation(target);
            return disconnected;
        }

        public bool DisconnectBeforeAdmission(ZLinkAutoConnectTarget target)
        {
            bool disconnected;
            if (target.InitiatesConnection && !connectRouter)
                disconnected = true;
            else
                disconnected = node.DisconnectPeerBeforeAdmission(target);
            if (disconnected)
                node.ForgetPeerExpectation(target);
            return disconnected;
        }
    }
}
