namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotNodeInitializer(
    IServiceProvider services,
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkRegistration registration,
    ZLinkLocationLifecycle? locationLifecycle,
    ZLinkOwnerLeaseTracker? leaseTracker,
    ZLinkDispatchErrorReporter dispatchErrors
)
{
    private static readonly TimeSpan NodeConvergencePollInterval = TimeSpan.FromMilliseconds(10);

    public async ValueTask InitializeAsync(ZLinkFrameworkComponentState state)
    {
        if (registration.SpotNodes.Count == 0)
            return;

        foreach (var spotNodeRegistration in registration.SpotNodes.Values)
        {
            var entrySpotId = CreateEntrySpotId(spotNodeRegistration);
            // Core requires the mesh membership name at construction; SpotMeshChannelName
            // is the meshName from AddRouteMesh(meshName) (falls back to the node name).
            var meshName =
                spotNodeRegistration.SpotMeshChannelName ?? spotNodeRegistration.SpotNodeName;
            var node = state.Context.CreateSpotNode(meshName);
            var nodeRoutingId = PrepareNodeRoutingId(spotNodeRegistration);
            node.SetRoutingId(nodeRoutingId);
            node.SetDefaultRequestTimeout(
                spotNodeRegistration.DefaultRequestTimeout ?? registration.DefaultRequestTimeout
            );
            // Spec 27 §4: infrastructure relays on this node follow the live
            // diagnostics level when deciding whether to keep inbound flow
            // fields on re-encoded envelopes.
            node.SetFlowTracer(runtime.Flow);
            node.SetLogicalMulticastDispatchErrors(dispatchErrors, meshName);
            // Spec 30 §14 step 1: once shutdown seals host admission, the
            // node starts no new peer admission. The host's drain gate is the
            // single seal owner; the node only consults it.
            node.SetPeerAdmissionSealGate(() => runtime.DrainAdmission.IsSealedForShutdown);
            node.SetObjectRole(spotNodeRegistration.ObjectRole);

            var routerEndpoint = spotNodeRegistration.Router is { } routerRegistration
                ? ZLinkNetworkEndpointResolver.Bind(
                    routerRegistration.BindEndpoint,
                    routerRegistration.ListenPort,
                    routerRegistration.BindHost,
                    registration.NetworkOptions
                )
                : null;
            var hasRouterBind = routerEndpoint is { Length: > 0 };
            if (spotNodeRegistration.Router is { } router)
            {
                node.ApplyRouterSocketConfig(router.SocketConfig);
                node.SetRouterReceiveTimeout(router.SocketConfig.ReceiveTimeout);
            }
            foreach (var membership in spotNodeRegistration.ChannelMemberships)
            {
                if (!membership.IsServer)
                    continue;
                node.AddChannel(membership.ChannelName);
                node.SetChannelWeight(membership.ChannelName, (uint)membership.Weight);
            }

            ZLinkSpotNodeRuntime? nodeRuntime = null;
            try
            {
                // The descriptor is built here and claimed by the owner-bound
                // startup step once the advertised endpoint is known.
                ZLinkMeshNodeStartupState? startupState = null;
                if (RequiresDescriptorClaim(spotNodeRegistration))
                {
                    if (locationLifecycle is null)
                        throw new ZLinkConfigurationException(
                            $"MeshNode '{spotNodeRegistration.SpotNodeName}' requires a Location Store."
                        );
                    startupState = new ZLinkMeshNodeStartupState(
                        nodeRoutingId,
                        entrySpotId,
                        ZLinkMeshNodeDescriptorFactory.Create(
                            registration,
                            spotNodeRegistration,
                            nodeRoutingId,
                            node.MeshStatus().LifecycleGeneration,
                            endpoint: string.Empty,
                            entrySpotId,
                            descriptorRevision: 1,
                            ZLinkFrameworkRuntimeState.Preparing
                        ),
                        StoreGeneration: 0
                    );
                }

                if (hasRouterBind)
                    node.SetRouterBind(routerEndpoint!);

                nodeRuntime = new ZLinkSpotNodeRuntime(
                    services,
                    runtime,
                    registration,
                    spotNodeRegistration,
                    node,
                    state.TimerScheduler,
                    meshName,
                    locationLifecycle,
                    startupState,
                    entrySpotId,
                    leaseTracker
                );
                state.SpotNodes.Add(spotNodeRegistration.SpotNodeName, nodeRuntime);

                // Native ingress may begin as soon as Start binds the router.
                // The runtime above has already installed operation targets and
                // node-route handlers; application records remain in bounded
                // mailboxes until the owner-bound step activates ingress.
                node.Start();

                string? actualEndpoint = null;
                if (hasRouterBind)
                {
                    var boundRouter = spotNodeRegistration.Router!;
                    actualEndpoint =
                        ZLinkNetworkEndpointResolver.Advertise(
                            node.Status().LocalEndpoint ?? routerEndpoint!,
                            boundRouter.AdvertiseHost,
                            boundRouter.BindHost,
                            registration.NetworkOptions
                        )
                        ?? throw new ZLinkConfigurationException(
                            $"MeshNode '{spotNodeRegistration.SpotNodeName}' did not expose an advertised endpoint."
                        );
                    node.SetRouterAdvertisedEndpoint(actualEndpoint);
                }

                if (startupState is not null)
                    nodeRuntime.UpdateStartupState(
                        startupState with
                        {
                            Descriptor = startupState.Descriptor with
                            {
                                Endpoint = actualEndpoint!,
                            },
                        }
                    );

                if (actualEndpoint is not null)
                    await state
                        .ListenerRecords.RecordAsync(
                            ZLinkListenerKind.RouteMesh,
                            spotNodeRegistration.SpotNodeName,
                            actualEndpoint
                        )
                        .ConfigureAwait(false);

                // Location runtime §5: a host that finished its Location
                // startup without an owner lease defers the owner-bound step;
                // the auto-connect host runs it after the heartbeat claims.
                // A descriptor claim the Store does not confirm defers the step
                // the same way: the auto-connect host repeats it on the next renew.
                // Decision ②: owner-bound startup needs a live owner lease; decision ① stays
                // closed until descriptor publication is confirmed.
                if (locationLifecycle is null || locationLifecycle.HasOwnerLease)
                    try
                    {
                        await nodeRuntime.StartOwnerBoundAsync().ConfigureAwait(false);
                    }
                    catch (ZLinkDescriptorPublicationUnconfirmedException claimFailure)
                    {
                        state.ErrorSink.ReportRuntimeTaskException(
                            "location-descriptor-publication",
                            claimFailure
                        );
                    }
            }
            catch (Exception initializationFailure)
            {
                state.SpotNodes.Remove(spotNodeRegistration.SpotNodeName);
                var failures = new ZLinkFailureCollector(initializationFailure);
                if (
                    nodeRuntime?.StartupState is { StoreGeneration: not 0 } claimed
                    && locationLifecycle is not null
                )
                {
                    await failures
                        .CaptureAsync(async () =>
                        {
                            _ = await locationLifecycle
                                .RemoveMeshNodeDescriptorAsync(
                                    new ZLinkMeshNodeDescriptorKey(
                                        claimed.Descriptor.MeshName,
                                        claimed.RoutingId
                                    )
                                )
                                .ConfigureAwait(false);
                        })
                        .ConfigureAwait(false);
                }
                if (nodeRuntime is not null)
                {
                    failures.Capture(nodeRuntime.DisableShutdownLinger);
                    await failures.CaptureAsync(nodeRuntime.DisposeAsync).ConfigureAwait(false);
                }
                else
                {
                    failures.Capture(node.DisableShutdownLinger);
                    await failures.CaptureAsync(node.DisposeAsync).ConfigureAwait(false);
                }
                failures.ThrowIfAny();
                throw new InvalidOperationException(
                    "Unreachable after startup cleanup failure propagation."
                );
            }
        }
    }

    //  An object role or automatic discovery needs the descriptor published in the Location Store
    //  regardless of where the routing ID came from. Skipping the claim for an explicit routing ID
    //  left an object-role node invisible as a Spot target: peers saw it Ready, but no compatible
    //  User Spot target was ever found. A reclaim that collides with a live owner is already
    //  handled below as RejectedConflict, which is the same outcome an automatic RID produces.
    private static bool RequiresDescriptorClaim(ZLinkSpotNodeRegistration registration) =>
        registration.ObjectRoleSelected
        || registration.Router?.AcquisitionMode == ZLinkPeerAcquisitionMode.AutoConnect;

    internal static void ConnectManualPeers(
        ZLinkSpotNodeRegistration registration,
        ZLinkSpotNodeRuntime nodeRuntime
    )
    {
        if (registration.Router is { AcquisitionMode: ZLinkPeerAcquisitionMode.Manual } router)
            nodeRuntime.OwnManualConnectionAttachment(
                router.ManualConnections.Attach(
                    endpoint =>
                    {
                        _ = router.PeerRoutingIds.TryGetValue(endpoint, out var peerRid)
                            ? nodeRuntime.ConnectPeerAsync(
                                peerRid,
                                endpoint,
                                CancellationToken.None
                            )
                            : nodeRuntime.ConnectPeerAsync(endpoint, CancellationToken.None);
                    },
                    endpoint =>
                    {
                        if (router.PeerRoutingIds.TryGetValue(endpoint, out var peerRid))
                            nodeRuntime.DisconnectPeerManual(endpoint, peerRid);
                        else
                            nodeRuntime.DisconnectPeerManual(endpoint);
                    }
                )
            );
    }

    internal static async ValueTask ResolveManualPeerRoutingIdsAsync(
        ZLinkSpotNodeRegistration nodeRegistration,
        string meshName,
        RoutingId localRoutingId,
        ZLinkFrameworkRegistration registration,
        ZLinkLocationLifecycle? locationLifecycle,
        ZLinkOwnerLeaseTracker? leaseTracker
    )
    {
        if (
            locationLifecycle is null
            || !nodeRegistration.ObjectRoleSelected
            || nodeRegistration.Router
                is not { AcquisitionMode: ZLinkPeerAcquisitionMode.Manual } router
            || router.ManualConnections.Count == 0
        )
            return;

        var unresolved = router
            .ManualConnections.ListConnections()
            .Where(endpoint => !router.PeerRoutingIds.ContainsKey(endpoint))
            .ToHashSet(StringComparer.Ordinal);
        if (unresolved.Count == 0)
            return;
        var leases =
            leaseTracker
            ?? throw new InvalidOperationException(
                "Manual object peer resolution requires owner lease tracking."
            );

        var timeout = nodeRegistration.DefaultRequestTimeout ?? registration.DefaultRequestTimeout;
        using var deadline = new CancellationTokenSource(timeout);
        while (unresolved.Count != 0)
        {
            var descriptors = await locationLifecycle
                .ListMeshNodesAsync(meshName, deadline.Token)
                .ConfigureAwait(false);
            foreach (
                var descriptor in descriptors.OrderBy(
                    static candidate => candidate.Rid,
                    ZLinkRoutingIdOrder.Instance
                )
            )
            {
                if (
                    descriptor.Rid == localRoutingId
                    || !unresolved.Contains(descriptor.Endpoint)
                    || !await leases
                        .IsOwnerTokenLiveAsync(
                            new ZLinkLocationOwnerToken(
                                descriptor.OwnerId,
                                descriptor.LeaseGeneration
                            ),
                            deadline.Token
                        )
                        .ConfigureAwait(false)
                )
                    continue;
                unresolved.Remove(descriptor.Endpoint);
                router.PeerRoutingIds[descriptor.Endpoint] = descriptor.Rid;
            }
            if (unresolved.Count != 0)
                await Task.Delay(NodeConvergencePollInterval, deadline.Token).ConfigureAwait(false);
        }
    }

    internal static RoutingId PrepareNodeRoutingId(ZLinkSpotNodeRegistration registration)
    {
        if (registration.RoutingId.Size > 0)
            return registration.RoutingId;

        if (registration.PreparedRoutingId.Size > 0)
            return registration.PreparedRoutingId;

        var prefix = registration.RoutingIdPrefix ?? registration.SpotNodeName;
        registration.PreparedRoutingId = RoutingId.From($"{prefix}-{Guid.NewGuid():D}");
        return registration.PreparedRoutingId;
    }

    private static string CreateEntrySpotId(ZLinkSpotNodeRegistration registration)
    {
        var prefix = registration.RoutingIdPrefix ?? registration.SpotNodeName;
        try
        {
            return ZLinkSpotId.CreateEntrySpotId(prefix);
        }
        catch (ArgumentException error)
        {
            throw new ZLinkConfigurationException(
                $"MeshNode '{registration.SpotNodeName}' cannot produce a valid Entry Spot ID: "
                    + error.Message
            );
        }
    }
}
