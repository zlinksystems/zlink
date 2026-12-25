package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendObject;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotRouteBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestCalls;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobReceiveFlowController;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.transport.ZLinkListenerIdentity;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

final class ZLinkChannelSocketRegistry {
    /** The stop budget when the caller gave no deadline. */
    static final Duration DEFAULT_STOP_BUDGET = Duration.ofSeconds(30);

    private static final Logger LOGGER =
            Logger.getLogger(ZLinkChannelSocketRegistry.class.getName());
    private final Map<String, ChannelRegistration> registrations = new ConcurrentHashMap<>();
    private final ZLinkApplicationJobQueue applicationJobQueue;

    final ZLinkStateLane stateLane;

    private final Map<ZLinkBackendObject, ZLinkApplicationJobReceiveFlowController.Registration>
            receiveFlowRegistrations = new IdentityHashMap<>();
    private final Map<String, ZLinkClientServerClientRuntime> clientServerClients =
            new ConcurrentHashMap<>();
    // Bound listener records: written when a listener finishes binding. The listener status query
    // reads only this map.
    private final Map<ListenerKey, String> listenerEndpoints = new HashMap<>();
    private final Map<String, ZLinkBackendRouterSocket> servers = new HashMap<>();
    private final Map<String, ZLinkClientServerServerState> clientServerServers =
            new ConcurrentHashMap<>();
    private final Map<String, RoutingId> serverRoutingIds = new HashMap<>();
    private final Map<String, ZLinkBackendPublisherSocket> publishers = new HashMap<>();
    private final Map<String, RoutingId> publisherRoutingIds = new HashMap<>();
    private final Map<String, ZLinkBackendSubscriberSocket> subscribers = new HashMap<>();
    private volatile Map<String, RouteRouterRecord> routeRouters = Map.of();
    private final Map<String, ZLinkClientServerServerDescriptor> clientServerServerDescriptors =
            new HashMap<>();
    private final Map<String, Object> routeSocketLocks = new HashMap<>();
    private final Map<String, ZLinkBackendSpotRouteBridge> spotRouteBridges =
            new ConcurrentHashMap<>();
    private final Map<String, ZLinkInternalSpotNode> spotRouterNodes = new ConcurrentHashMap<>();
    private final List<ZLinkBackendObject> ownedSockets = new ArrayList<>();
    private final LongSupplier requestNanoTime;
    private final BooleanSupplier closing;

    private record TopologySignal(Runnable changed, Runnable shutdown) {}

    private final List<TopologySignal> topologySignals = new CopyOnWriteArrayList<>();

    ZLinkStateLane operationLane() {
        return stateLane;
    }

    ZLinkChannelSocketRegistry() {
        this(null);
    }

    ZLinkChannelSocketRegistry(ZLinkApplicationJobQueue applicationJobQueue) {
        this(applicationJobQueue, System::nanoTime, () -> false);
    }

    ZLinkChannelSocketRegistry(
            ZLinkApplicationJobQueue applicationJobQueue,
            LongSupplier requestNanoTime,
            BooleanSupplier closing) {
        this(applicationJobQueue, requestNanoTime, closing, new ZLinkStateLane());
    }

    ZLinkChannelSocketRegistry(
            ZLinkApplicationJobQueue applicationJobQueue,
            LongSupplier requestNanoTime,
            BooleanSupplier closing,
            ZLinkStateLane stateLane) {
        this.applicationJobQueue = applicationJobQueue;
        this.requestNanoTime = requestNanoTime;
        this.closing = closing;
        this.stateLane = java.util.Objects.requireNonNull(stateLane, "stateLane");
    }

    void rejectPendingAdmission() {
        var nodes =
                inStateLane(
                        () -> {
                            topologySignals.forEach(signal -> signal.shutdown().run());
                            return List.copyOf(spotRouterNodes.values());
                        });
        for (var node : nodes) {
            var operations = node.operationRegistry();
            if (operations != null) operations.closeAsync();
        }
    }

    /** Completes when no reply waits for send space, or at the deadline, which drops the rest. */
    CompletionStage<Void> finishClientServerReplies(long deadlineNanos) {
        return CompletableFuture.allOf(
                clientServerServers.values().stream()
                        .map(ZLinkClientServerServerState::replies)
                        .filter(java.util.Objects::nonNull)
                        .map(replies -> replies.finishBy(deadlineNanos).toCompletableFuture())
                        .toArray(CompletableFuture[]::new));
    }

    /** Drops every reply that waits for send space, and each later one that would wait. */
    void abandonClientServerReplies() {
        for (ZLinkClientServerServerState server : clientServerServers.values()) {
            ZLinkClientServerReplyQueue replies = server.replies();
            if (replies != null) replies.abandon();
        }
    }

    /** Ends the pending sends and requests of every ClientServer client. */
    void releaseClientServerClientWaits() {
        clientServerClients.values().forEach(ZLinkClientServerClientRuntime::releaseWaits);
    }

    void onTopologyChanged(Runnable signal) {
        topologySignals.add(new TopologySignal(signal, () -> {}));
    }

    void signalTopologyChanged() {
        topologySignals.forEach(signal -> signal.changed().run());
    }

    private <T> T inTopologyTurn(Supplier<T> work) {
        T result = inStateLane(work);
        signalTopologyChanged();
        return result;
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.isOnLane() ? work.get() : stateLane.awaitTurn(work);
    }

    void registerChannel(ChannelRegistration registration) {
        inStateLane(
                () -> {
                    registrations.put(registration.name(), registration);
                    return null;
                });
    }

    ChannelRegistration registration(String channelName) {
        return inStateLane(() -> registrations.get(channelName));
    }

    /** Lock-free registration lookup for post-start hot paths (0 state-lane turns). */
    ChannelRegistration registrationFast(String channelName) {
        return registrations.get(channelName);
    }

    boolean isClosing() {
        return closing.getAsBoolean();
    }

    void registerClientServerClient(String channelName, ZLinkClientServerClientRuntime client) {
        clientServerClients.put(channelName, client);
        signalTopologyChanged();
    }

    /** Lock-free single-DEALER lookup for ClientServer hot paths (0 state-lane turns). */
    ZLinkClientServerClientRuntime clientServerClient(String channelName) {
        return clientServerClients.get(channelName);
    }

    CompletionStage<Void> awaitSentRequests() {
        return CompletableFuture.allOf(
                clientServerClients.values().stream()
                        .map(client -> client.awaitSentRequests().toCompletableFuture())
                        .toArray(CompletableFuture[]::new));
    }

    void replaceClientServerAutomaticDescriptors(
            String channelName, List<ZLinkClientServerServerDescriptor> liveDescriptors) {
        ZLinkClientServerClientRuntime client = clientServerClients.get(channelName);
        if (client != null) {
            client.replaceAutomaticDescriptors(liveDescriptors);
        }
    }

    void registerServer(String channelName, RoutingId routingId, ZLinkBackendRouterSocket socket) {
        registerServer(channelName, routingId, socket, socket.peerWeight());
    }

    void registerServer(
            String channelName,
            RoutingId routingId,
            ZLinkBackendRouterSocket socket,
            int initialWeight) {
        registerReceiveFlow(socket);
        ZLinkClientServerServerState serverState =
                new ZLinkClientServerServerState(channelName, socket, initialWeight);
        inTopologyTurn(
                () -> {
                    servers.put(channelName, socket);
                    clientServerServers.put(channelName, serverState);
                    serverRoutingIds.put(channelName, routingId);
                    ownedSockets.add(socket);
                    return null;
                });
    }

    ZLinkClientServerServerState clientServerServerState(String channelName) {
        return clientServerServers.get(channelName);
    }

    void markClientServerDraining() {
        markClientServerDraining(null);
    }

    void markClientServerDraining(Long deadlineNanos) {
        for (ZLinkClientServerServerState serverState : List.copyOf(clientServerServers.values())) {
            serverState.markDraining();
            if (deadlineNanos != null) {
                ZLinkClientServerReplyQueue replies = serverState.replies();
                if (replies != null) replies.stopBy(deadlineNanos);
            }
        }
        signalTopologyChanged();
    }

    void setClientServerFenced(boolean fenced) {
        for (ZLinkClientServerServerState serverState : List.copyOf(clientServerServers.values())) {
            serverState.setFenced(fenced);
        }
        signalTopologyChanged();
    }

    void setClientServerFencedSync(boolean fenced) {
        for (ZLinkClientServerServerState serverState : List.copyOf(clientServerServers.values())) {
            serverState.setFencedSync(fenced);
        }
        signalTopologyChanged();
    }

    void registerPublisher(
            String channelName, RoutingId routingId, ZLinkBackendPublisherSocket socket) {
        inTopologyTurn(
                () -> {
                    publishers.put(channelName, socket);
                    publisherRoutingIds.put(channelName, routingId);
                    ownedSockets.add(socket);
                    return null;
                });
    }

    void registerSubscriber(String channelName, ZLinkBackendSubscriberSocket socket) {
        inTopologyTurn(
                () -> {
                    subscribers.put(channelName, socket);
                    ownedSockets.add(socket);
                    return null;
                });
    }

    void registerRouteRouter(String channelName, ZLinkBackendRouterSocket socket) {
        registerReceiveFlow(socket);
        inStateLane(
                () -> {
                    var routes = new HashMap<>(routeRouters);
                    routes.put(channelName, new RouteRouterRecord(socket, List.of()));
                    routeSocketLocks.put(channelName, new Object());
                    ownedSockets.add(socket);
                    routeRouters = Map.copyOf(routes);
                    return null;
                });
    }

    void bindRouteRouter(String channelName, String endpoint) {
        inStateLane(
                () -> {
                    RouteRouterRecord record = routeRouters.get(channelName);
                    record.socket().bind(endpoint);
                    String boundEndpoint =
                            ZLinkListenerIdentity.advertisedEndpoint(
                                    record.socket().lastEndpoint(), null);
                    List<String> endpoints = new ArrayList<>(record.boundEndpoints());
                    endpoints.add(boundEndpoint);
                    var routes = new HashMap<>(routeRouters);
                    routes.put(
                            channelName,
                            new RouteRouterRecord(record.socket(), List.copyOf(endpoints)));
                    routeRouters = Map.copyOf(routes);
                    return null;
                });
    }

    /** Starts one RouteMesh channel operation (or reports missing ClientServer Client role). */
    <T> CompletionStage<T> submitToChannel(
            String channelName,
            Duration timeoutOverride,
            Duration defaultTimeout,
            BiFunction<ZLinkInternalSpotNode, Duration, CompletionStage<T>> meshSubmit,
            Consumer<Throwable> rejectedSubmission) {
        long started =
                ZLinkRequestCalls.startTime(timeoutOverride, defaultTimeout, requestNanoTime);
        return selectAndSubmit(
                () -> {
                    ChannelRegistration registration = registrations.get(channelName);
                    Duration timeout =
                            requestTimeoutCore(channelName, timeoutOverride, defaultTimeout);
                    ZLinkInternalSpotNode node = spotRouterNodes.get(channelName);
                    if (node != null)
                        return nodeSubmission(
                                node,
                                () ->
                                        meshSubmit.apply(
                                                node,
                                                ZLinkRequestCalls.remainingTimeout(
                                                        timeout, started, requestNanoTime)));
                    if (registration != null
                            && registration.kind() == ChannelKind.CLIENT_SERVER
                            && registration.clientServerServerEnabled()) {
                        throw new ZLinkConfigurationException(
                                ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                                "ClientServer Client role is not registered for this channel: "
                                        + channelName);
                    }
                    throw new ZLinkConfigurationException(
                            ZLinkFrameworkErrorKind.NOT_FOUND,
                            "channel has no request route: " + channelName);
                },
                rejectedSubmission);
    }

    /** Starts a direct node operation without exporting the selected transport. */
    <T> CompletionStage<T> submitToNode(
            String channelName,
            Duration timeoutOverride,
            Duration defaultTimeout,
            BiFunction<ZLinkBackendRouterSocket, Duration, CompletionStage<T>> routerSubmit,
            BiFunction<ZLinkInternalSpotNode, Duration, CompletionStage<T>> nodeSubmit,
            Consumer<Throwable> rejectedSubmission) {
        long started =
                ZLinkRequestCalls.startTime(timeoutOverride, defaultTimeout, requestNanoTime);
        return prepareAndSubmit(
                () -> {
                    Duration timeout =
                            requestTimeoutCore(channelName, timeoutOverride, defaultTimeout);
                    RouteRouterRecord router = routeRouters.get(channelName);
                    if (router != null) {
                        var submitted =
                                routerSubmit.apply(
                                        router.socket(),
                                        ZLinkRequestCalls.remainingTimeout(
                                                timeout, started, requestNanoTime));
                        return () -> submitted;
                    }
                    ZLinkInternalSpotNode node = spotRouterNodes.get(channelName);
                    if (node != null) {
                        return nodeSubmission(
                                node,
                                () ->
                                        nodeSubmit.apply(
                                                node,
                                                ZLinkRequestCalls.remainingTimeout(
                                                        timeout, started, requestNanoTime)));
                    }
                    throw new ZLinkConfigurationException(
                            "route mesh channel is not configured: " + channelName);
                },
                rejectedSubmission,
                null);
    }

    /** Local owner, configured bridge, and registered node keep their existing precedence. */
    <T> CompletionStage<T> submitToSpot(
            String channelName,
            RoutingId targetNodeRid,
            Supplier<ZLinkInternalSpotNode> bridgeOwner,
            Function<ZLinkBackendSpotRouteBridge, CompletionStage<T>> bridgeSubmit,
            Function<ZLinkInternalSpotNode, CompletionStage<T>> nodeSubmit) {
        return selectAndSubmit(
                () -> {
                    if (bridgeOwner != null) {
                        ZLinkInternalSpotNode localNode = bridgeOwner.get();
                        if (localNode != null && localNode.routingId().equals(targetNodeRid)) {
                            return nodeSubmission(localNode, () -> nodeSubmit.apply(localNode));
                        }
                    }
                    ChannelRegistration registration = registrations.get(channelName);
                    if (registration != null && registration.kind() == ChannelKind.ROUTE_MESH) {
                        var bridge = requireSpotRouteBridgeCore(channelName, bridgeOwner);
                        return () -> bridgeSubmit.apply(bridge);
                    }
                    ZLinkInternalSpotNode node = spotRouterNodes.get(channelName);
                    if (node != null) {
                        return nodeSubmission(node, () -> nodeSubmit.apply(node));
                    }
                    throw new ZLinkConfigurationException(
                            "route mesh channel is not configured: " + channelName);
                });
    }

    Duration requestTimeoutFast(
            String channelName, Duration timeoutOverride, Duration defaultTimeout) {
        if (defaultTimeout == null && timeoutOverride == null) return null;
        if (timeoutOverride != null) return timeoutOverride;
        ChannelRegistration registration = registrations.get(channelName);
        return registration != null && registration.defaultRequestTimeout() != null
                ? registration.defaultRequestTimeout()
                : defaultTimeout;
    }

    private Duration requestTimeoutCore(
            String channelName, Duration timeoutOverride, Duration defaultTimeout) {
        return requestTimeoutFast(channelName, timeoutOverride, defaultTimeout);
    }

    private <T> Supplier<CompletionStage<T>> nodeSubmission(
            ZLinkInternalSpotNode node, Supplier<CompletionStage<T>> submission) {
        var sourceOwner = node.sourceTransportLane();
        var owner = sourceOwner != null ? sourceOwner : stateLane;
        if (owner == stateLane && owner.isOnLane()) {
            var submitted = submission.get();
            return () -> submitted;
        }
        return () -> {
            if (owner.isOnLane()) return submission.get();
            var flow = ZLinkFlowContext.current();
            if (ZLinkBlockingCalls.mayWaitForLaneTurn()) {
                return owner.awaitResult(() -> ZLinkFlowContext.call(flow, submission));
            }
            return owner.runNowOrQueue(() -> ZLinkFlowContext.call(flow, submission))
                    .thenCompose(stage -> stage);
        };
    }

    private <T> CompletionStage<T> selectAndSubmit(
            Supplier<Supplier<CompletionStage<T>>> selection) {
        return selectAndSubmit(selection, failure -> {});
    }

    private <T> CompletionStage<T> selectAndSubmit(
            Supplier<Supplier<CompletionStage<T>>> selection,
            Consumer<Throwable> rejectedSubmission) {
        return prepareAndSubmit(selection, rejectedSubmission, stateLane);
    }

    private <T> CompletionStage<T> prepareAndSubmit(
            Supplier<Supplier<CompletionStage<T>>> selection,
            Consumer<Throwable> rejectedSubmission,
            ZLinkStateLane selectorOwner) {
        ZLinkFlowContext.State flow = ZLinkFlowContext.current();
        Supplier<Supplier<CompletionStage<T>>> work =
                () -> {
                    try (var ignored =
                            flow == null
                                    ? ZLinkFlowContext.suppress()
                                    : ZLinkFlowContext.enter(flow)) {
                        if (closing.getAsBoolean())
                            throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                    "channel runtime is shutting down");
                        return selection.get();
                    } catch (RuntimeException | Error failure) {
                        rejectSubmission(flow, rejectedSubmission, failure);
                        return () -> java.util.concurrent.CompletableFuture.failedFuture(failure);
                    }
                };
        try {
            if (selectorOwner != null
                    && !selectorOwner.isOnLane()
                    && !ZLinkBlockingCalls.mayWaitForLaneTurn()) {
                return selectorOwner
                        .runNowOrQueue(work)
                        .exceptionally(
                                failure ->
                                        () -> failedSubmission(flow, rejectedSubmission, failure))
                        .thenCompose(
                                submission -> runSubmission(flow, rejectedSubmission, submission));
            }
            var submission =
                    selectorOwner == null || selectorOwner.isOnLane()
                            ? work.get()
                            : selectorOwner.awaitTurn(work);
            return runSubmission(flow, rejectedSubmission, submission);
        } catch (RuntimeException | Error failure) {
            return failedSubmission(flow, rejectedSubmission, failure);
        }
    }

    private static <T> CompletionStage<T> runSubmission(
            ZLinkFlowContext.State flow,
            Consumer<Throwable> rejectedSubmission,
            Supplier<CompletionStage<T>> submission) {
        try (var ignored =
                flow == null ? ZLinkFlowContext.suppress() : ZLinkFlowContext.enter(flow)) {
            return submission.get();
        } catch (RuntimeException | Error failure) {
            return failedSubmission(flow, rejectedSubmission, failure);
        }
    }

    private static <T> CompletionStage<T> failedSubmission(
            ZLinkFlowContext.State flow,
            Consumer<Throwable> rejectedSubmission,
            Throwable failure) {
        Throwable cause =
                failure instanceof CompletionException && failure.getCause() != null
                        ? failure.getCause()
                        : failure;
        rejectSubmission(flow, rejectedSubmission, cause);
        return java.util.concurrent.CompletableFuture.failedFuture(cause);
    }

    private static void rejectSubmission(
            ZLinkFlowContext.State flow,
            Consumer<Throwable> rejectedSubmission,
            Throwable failure) {
        try (var ignored =
                flow == null ? ZLinkFlowContext.suppress() : ZLinkFlowContext.enter(flow)) {
            rejectedSubmission.accept(failure);
        }
    }

    ZLinkBackendSpotRouteBridge requireSpotRouteBridge(
            String channelName, Supplier<ZLinkInternalSpotNode> bridgeOwner) {
        return stateLane.isOnLane()
                ? requireSpotRouteBridgeCore(channelName, bridgeOwner)
                : inStateLane(() -> requireSpotRouteBridgeCore(channelName, bridgeOwner));
    }

    private ZLinkBackendSpotRouteBridge requireSpotRouteBridgeCore(
            String channelName, Supplier<ZLinkInternalSpotNode> bridgeOwner) {
        ZLinkBackendSpotRouteBridge existing = spotRouteBridges.get(channelName);
        if (existing != null) {
            return existing;
        }
        if (bridgeOwner == null) {
            throw new ZLinkConfigurationException(
                    "routed SPOT egress requires a router-capable SPOT node");
        }
        ChannelRegistration registration = registrations.get(channelName);
        if (registration == null || registration.kind() != ChannelKind.ROUTE_MESH) {
            throw new ZLinkConfigurationException(
                    "SPOT route bridge requires a router channel: " + channelName);
        }
        RouteRouterRecord router = routeRouters.get(channelName);
        if (router == null) {
            throw new ZLinkConfigurationException(
                    "route mesh channel is not configured: " + channelName);
        }
        ZLinkBackendSpotRouteBridge bridge = bridgeOwner.get().createRouteBridge();
        bridge.attachRouterChannel(channelName, router.socket());
        spotRouteBridges.put(channelName, bridge);
        return bridge;
    }

    List<ClientServerTargetSnapshot> clientServerTargetSnapshots(String channelName) {
        // S7: when a channel has a Client role (CLIENT or CLIENT_AND_SERVER), report ONLY the
        // channel DEALER's Core observations without injecting a duplicate local-server row.
        ZLinkClientServerClientRuntime client = clientServerClients.get(channelName);
        if (client != null) {
            return client.targetSnapshots();
        }
        return inStateLane(() -> localServerTargetSnapshotCore(channelName));
    }

    private List<ClientServerTargetSnapshot> localServerTargetSnapshotCore(String channelName) {
        ZLinkClientServerServerDescriptor local = clientServerServerDescriptors.get(channelName);
        if (local == null) {
            return List.of();
        }
        ZLinkClientServerServerState serverState = clientServerServers.get(channelName);
        int weight = serverState != null ? serverState.effectiveWeight() : local.weight();
        ZLinkFrameworkRuntimeState hostState =
                serverState != null && serverState.isDraining()
                        ? ZLinkFrameworkRuntimeState.DRAINING
                        : local.state();
        boolean ready =
                hostState == ZLinkFrameworkRuntimeState.SERVING
                        && (serverState == null || serverState.isAcceptingWork());
        return List.of(
                new ClientServerTargetSnapshot(local.serverRid(), weight, hostState, ready, false));
    }

    void setClientServerServerDescriptor(
            String channelName, ZLinkClientServerServerDescriptor descriptor) {
        inTopologyTurn(
                () -> {
                    if (descriptor == null) {
                        clientServerServerDescriptors.remove(channelName);
                    } else {
                        clientServerServerDescriptors.put(channelName, descriptor);
                    }
                    return null;
                });
    }

    ZLinkClientServerServerDescriptor clientServerServerDescriptor(String channelName) {
        return inStateLane(() -> clientServerServerDescriptors.get(channelName));
    }

    int clientServerServerWeight(String channelName, int fallback) {
        return inStateLane(
                () -> {
                    ChannelRegistration registration = registrations.get(channelName);
                    return registration == null || !registration.clientServerServerEnabled()
                            ? fallback
                            : registration.serverSocketOptions().weight();
                });
    }

    void setClientServerServerWeight(String channelName, int weight) {
        inTopologyTurn(
                () -> {
                    ChannelRegistration registration = registrations.get(channelName);
                    if (registration == null || !registration.clientServerServerEnabled()) {
                        throw new ZLinkConfigurationException(
                                "client/server channel has no server: " + channelName);
                    }
                    registration.serverSocketOptions().weight(weight);
                    ZLinkClientServerServerDescriptor current =
                            clientServerServerDescriptors.get(channelName);
                    if (current == null || current.weight() == weight) {
                        return null;
                    }
                    ZLinkClientServerServerDescriptor updated =
                            new ZLinkClientServerServerDescriptor(
                                    current.channelName(),
                                    current.serverRid(),
                                    current.lifecycleGeneration(),
                                    current.descriptorRevision() + 1,
                                    current.endpoint(),
                                    weight,
                                    current.state(),
                                    current.securityIdentity(),
                                    current.ownerId(),
                                    current.leaseGeneration(),
                                    Instant.now());
                    clientServerServerDescriptors.put(channelName, updated);
                    return null;
                });
        ZLinkClientServerServerState serverState = clientServerServers.get(channelName);
        if (serverState != null) {
            serverState.configureWeight(weight);
        }
    }

    void initializeClientServerServerDescriptors(String ownerId) {
        List<ServerDescriptorInput> inputs =
                inStateLane(
                        () ->
                                servers.entrySet().stream()
                                        .map(
                                                entry ->
                                                        new ServerDescriptorInput(
                                                                entry.getKey(),
                                                                listenerEndpoints.get(
                                                                        new ListenerKey(
                                                                                ZLinkListenerKind
                                                                                        .CLIENT_SERVER,
                                                                                entry.getKey())),
                                                                serverRoutingIds.get(
                                                                        entry.getKey()),
                                                                registrations.get(entry.getKey())))
                                        .toList());
        List<ServerDescriptorValue> descriptors = new ArrayList<>();
        for (ServerDescriptorInput input : inputs) {
            ChannelRegistration registration = input.registration();
            String endpoint = input.endpoint();
            if (registration == null || endpoint == null) {
                continue;
            }
            descriptors.add(
                    new ServerDescriptorValue(
                            input.channelName(),
                            new ZLinkClientServerServerDescriptor(
                                    input.channelName(),
                                    input.routingId(),
                                    ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE),
                                    1,
                                    endpoint,
                                    registration.serverSocketOptions().weight(),
                                    ZLinkFrameworkRuntimeState.SERVING,
                                    "default",
                                    ownerId,
                                    1,
                                    Instant.EPOCH)));
        }
        inTopologyTurn(
                () -> {
                    for (ServerDescriptorValue descriptor : descriptors) {
                        clientServerServerDescriptors.put(
                                descriptor.channelName(), descriptor.descriptor());
                    }
                    return null;
                });
    }

    ZLinkBackendRouterSocket server(String channelName) {
        return inStateLane(() -> servers.get(channelName));
    }

    ZLinkBackendPublisherSocket publisher(String channelName) {
        return inStateLane(() -> publishers.get(channelName));
    }

    void recordListener(ZLinkListenerKind kind, String name, String endpoint) {
        inStateLane(
                () -> {
                    listenerEndpoints.put(new ListenerKey(kind, name), endpoint);
                    return null;
                });
    }

    void clearListenerRecords() {
        inStateLane(
                () -> {
                    listenerEndpoints.clear();
                    return null;
                });
    }

    String listenerEndpoint(ZLinkListenerKind kind, String name) {
        String endpoint = inStateLane(() -> listenerEndpoints.get(new ListenerKey(kind, name)));
        if (endpoint == null) {
            throw new ZLinkConfigurationException(kind + " listener is not bound: " + name);
        }
        return endpoint;
    }

    ZLinkBackendSubscriberSocket subscriber(String channelName) {
        return inStateLane(() -> subscribers.get(channelName));
    }

    ZLinkBackendRouterSocket routeRouter(String channelName) {
        return inStateLane(
                () -> {
                    RouteRouterRecord record = routeRouters.get(channelName);
                    return record == null ? null : record.socket();
                });
    }

    Object routeSocketLock(String channelName, Object fallback) {
        return inStateLane(() -> routeSocketLocks.getOrDefault(channelName, fallback));
    }

    Map<String, ZLinkBackendSpotRouteBridge> spotRouteBridges() {
        return spotRouteBridges;
    }

    ZLinkBackendSpotRouteBridge spotRouteBridge(String channelName) {
        return spotRouteBridges.get(channelName);
    }

    void registerSpotRouteBridge(String channelName, ZLinkBackendSpotRouteBridge bridge) {
        spotRouteBridges.put(channelName, bridge);
    }

    List<String> spotRouteBridgeChannelNames() {
        return List.copyOf(spotRouteBridges.keySet());
    }

    void registerSpotRouterNode(String channelName, ZLinkInternalSpotNode node) {
        inStateLane(
                () -> {
                    spotRouterNodes.put(channelName, node);
                    return null;
                });
    }

    ZLinkInternalSpotNode spotRouterNode(String channelName) {
        return inStateLane(() -> spotRouterNodes.get(channelName));
    }

    /** Returns the configured MeshName without adding a state-lane turn. */
    String requestMetricMeshName(String channelName) {
        ZLinkInternalSpotNode node = spotRouterNodes.get(channelName);
        if (node != null) {
            return node.name();
        }
        ChannelRegistration registration = registrations.get(channelName);
        return registration != null
                        && (registration.kind() == ChannelKind.CLIENT_SERVER
                                || registration.kind() == ChannelKind.ROUTE_MESH)
                ? registration.name()
                : null;
    }

    List<ZLinkChannelRuntime.AutoConnectSurface> autoConnectSurfaces() {
        AutoConnectSnapshot snapshot =
                inStateLane(
                        () ->
                                new AutoConnectSnapshot(
                                        List.copyOf(registrations.values()),
                                        Map.copyOf(clientServerClients),
                                        Map.copyOf(servers),
                                        Map.copyOf(serverRoutingIds),
                                        Map.copyOf(publishers),
                                        Map.copyOf(publisherRoutingIds),
                                        Map.copyOf(routeRouters),
                                        Map.copyOf(listenerEndpoints)));
        List<ZLinkChannelRuntime.AutoConnectSurface> surfaces = new ArrayList<>();
        for (ChannelRegistration channel : snapshot.registrations()) {
            addAutoConnectSurfaces(channel, surfaces, snapshot);
        }
        return List.copyOf(surfaces);
    }

    void closeSpotRouteBridges() {
        List<ZLinkBackendSpotRouteBridge> bridges = List.copyOf(spotRouteBridges.values());
        spotRouteBridges.clear();
        closeAll(bridges, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    void closeAll() {
        closeAll(null);
    }

    void closeAll(Long deadlineNanos) {
        rejectPendingAdmission();
        List<ChannelRegistration> registrationsToDetach =
                inStateLane(() -> List.copyOf(registrations.values()));
        for (ChannelRegistration registration : registrationsToDetach) {
            registration.detachRuntimeConnections();
        }
        List<ZLinkClientServerClientRuntime> csClients = List.copyOf(clientServerClients.values());
        clientServerClients.clear();
        for (ZLinkClientServerClientRuntime client : csClients) {
            client.close();
        }
        inStateLane(
                () -> {
                    clientServerServerDescriptors.clear();
                    return null;
                });
        Duration serverLinger = remainingServerLinger(deadlineNanos);
        for (ZLinkClientServerServerState serverState : List.copyOf(clientServerServers.values())) {
            ZLinkBackendRouterSocket router = serverState.detachRouter();
            if (router != null) {
                try {
                    router.setLinger(serverLinger);
                } catch (RuntimeException ignored) {
                }
            }
        }
        clientServerServers.clear();
        List<ZLinkBackendObject> owned =
                inStateLane(
                        () -> {
                            List<ZLinkBackendObject> snapshot = List.copyOf(ownedSockets);
                            ownedSockets.clear();
                            return snapshot;
                        });
        owned.forEach(this::deregisterReceiveFlow);
        closeAll(owned, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    static Duration remainingServerLinger(Long deadlineNanos) {
        if (deadlineNanos == null) {
            return DEFAULT_STOP_BUDGET;
        }
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0L) {
            return Duration.ZERO;
        }
        long millis =
                Math.max(
                        1L,
                        Math.min(
                                (long) Integer.MAX_VALUE,
                                (remainingNanos + 999_999L) / 1_000_000L));
        return Duration.ofMillis(millis);
    }

    private void registerReceiveFlow(ZLinkBackendRouterSocket socket) {
        if (applicationJobQueue == null) {
            return;
        }
        ZLinkApplicationJobReceiveFlowController.Registration registration =
                applicationJobQueue.registerReceiveFlowTarget(socket::setReceiveFlowState);
        ZLinkApplicationJobReceiveFlowController.Registration previous =
                inStateLane(() -> receiveFlowRegistrations.put(socket, registration));
        closeReceiveFlowRegistration(previous);
    }

    private void deregisterReceiveFlow(ZLinkBackendObject socket) {
        ZLinkApplicationJobReceiveFlowController.Registration registration =
                inStateLane(() -> receiveFlowRegistrations.remove(socket));
        closeReceiveFlowRegistration(registration);
    }

    private static void closeReceiveFlowRegistration(
            ZLinkApplicationJobReceiveFlowController.Registration registration) {
        if (registration != null) {
            registration.close();
        }
    }

    private void addAutoConnectSurfaces(
            ChannelRegistration channel,
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces,
            AutoConnectSnapshot snapshot) {
        if (channel.kind() == ChannelKind.CLIENT_SERVER) {
            addClientServerSurfaces(channel, surfaces, snapshot);
        } else if (channel.kind() == ChannelKind.FANOUT) {
            addFanoutSurfaces(channel, surfaces, snapshot);
        } else if (channel.kind() == ChannelKind.ROUTE_MESH) {
            addRouteSurfaces(channel, surfaces, snapshot);
        }
    }

    private void addClientServerSurfaces(
            ChannelRegistration channel,
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces,
            AutoConnectSnapshot snapshot) {
        ZLinkBackendRouterSocket server = snapshot.servers().get(channel.name());
        String serverEndpoint =
                snapshot.listenerEndpoints()
                        .get(new ListenerKey(ZLinkListenerKind.CLIENT_SERVER, channel.name()));
        if (server != null && serverEndpoint != null) {
            surfaces.add(
                    new ZLinkChannelRuntime.AutoConnectSurface(
                            ZLinkAutoConnectType.CLIENT_SERVER,
                            channel.name(),
                            ZLinkLocationRole.ROUTER,
                            snapshot.serverRoutingIds().get(channel.name()),
                            serverEndpoint,
                            server.peerWeight(),
                            null,
                            List.of()));
        }
        if (channel.clientEnabled()) {
            ZLinkClientServerClientRuntime client =
                    snapshot.clientServerClients().get(channel.name());
            surfaces.add(
                    new ZLinkChannelRuntime.AutoConnectSurface(
                            ZLinkAutoConnectType.CLIENT_SERVER,
                            channel.name(),
                            ZLinkLocationRole.DEALER,
                            channel.routingId(),
                            "",
                            100,
                            client == null ? null : client.dealer(),
                            channel.clientManualEndpoints()));
        }
    }

    private void addFanoutSurfaces(
            ChannelRegistration channel,
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces,
            AutoConnectSnapshot snapshot) {
        String publisherEndpoint =
                snapshot.listenerEndpoints()
                        .get(new ListenerKey(ZLinkListenerKind.FANOUT, channel.name()));
        if (snapshot.publishers().containsKey(channel.name()) && publisherEndpoint != null) {
            surfaces.add(
                    new ZLinkChannelRuntime.AutoConnectSurface(
                            ZLinkAutoConnectType.FANOUT,
                            channel.name(),
                            ZLinkLocationRole.PUB,
                            snapshot.publisherRoutingIds().get(channel.name()),
                            publisherEndpoint,
                            100,
                            null,
                            List.of()));
        }
        if (channel.automaticSubscriberEnabled()) {
            surfaces.add(
                    new ZLinkChannelRuntime.AutoConnectSurface(
                            ZLinkAutoConnectType.FANOUT,
                            channel.name(),
                            ZLinkLocationRole.SUB,
                            channel.routingId(),
                            "",
                            100,
                            null,
                            channel.subscriberManualEndpoints()));
        }
    }

    private void addRouteSurfaces(
            ChannelRegistration channel,
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces,
            AutoConnectSnapshot snapshot) {
        RouteRouterRecord record = snapshot.routeRouters().get(channel.name());
        if (record == null) {
            return;
        }
        ZLinkBackendRouterSocket router = record.socket();
        for (String endpoint : record.boundEndpoints()) {
            surfaces.add(
                    new ZLinkChannelRuntime.AutoConnectSurface(
                            ZLinkAutoConnectType.ROUTE_MESH,
                            channel.name(),
                            ZLinkLocationRole.ROUTER,
                            channel.routeRoutingId(),
                            endpoint,
                            router.peerWeight(),
                            router,
                            channel.routeManualEndpoints()));
        }
        if (record.boundEndpoints().isEmpty()) {
            surfaces.add(
                    new ZLinkChannelRuntime.AutoConnectSurface(
                            ZLinkAutoConnectType.ROUTE_MESH,
                            channel.name(),
                            ZLinkLocationRole.ROUTER,
                            channel.routeRoutingId(),
                            "",
                            router.peerWeight(),
                            router,
                            channel.routeManualEndpoints()));
        }
    }

    private static void closeAll(
            Iterable<? extends ZLinkBackendObject> closeables, Set<ZLinkBackendObject> closed) {
        for (ZLinkBackendObject closeable : closeables) {
            if (closeable != null && closed.add(closeable)) {
                try {
                    closeable.close();
                } catch (ZlinkCloseException failure) {
                    // A refused close leaves the socket open and the context waits for it.
                    LOGGER.log(
                            Level.WARNING,
                            "closing channel socket " + closeable.name() + " failed",
                            failure);
                }
            }
        }
    }

    record ClientServerTargetSnapshot(
            RoutingId nodeRid,
            int weight,
            ZLinkFrameworkRuntimeState hostState,
            boolean ready,
            boolean connecting) {}

    private record ListenerKey(ZLinkListenerKind kind, String name) {}

    private record ServerDescriptorInput(
            String channelName,
            String endpoint,
            RoutingId routingId,
            ChannelRegistration registration) {}

    private record ServerDescriptorValue(
            String channelName, ZLinkClientServerServerDescriptor descriptor) {}

    private record AutoConnectSnapshot(
            List<ChannelRegistration> registrations,
            Map<String, ZLinkClientServerClientRuntime> clientServerClients,
            Map<String, ZLinkBackendRouterSocket> servers,
            Map<String, RoutingId> serverRoutingIds,
            Map<String, ZLinkBackendPublisherSocket> publishers,
            Map<String, RoutingId> publisherRoutingIds,
            Map<String, RouteRouterRecord> routeRouters,
            Map<ListenerKey, String> listenerEndpoints) {}

    private record RouteRouterRecord(
            ZLinkBackendRouterSocket socket, List<String> boundEndpoints) {}
}
