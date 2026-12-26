package systems.zlink.framework.runtime.host;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.actors.ZLinkActorDirectory;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.actors.ZLinkActorClientRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorEntrySpotRoutePackets;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkStoreActorDirectory;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntime;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;

final class ZLinkFrameworkActorSubsystem {
    private final ZLinkActorRuntime actors;
    private final ZLinkActorDirectory actorDirectory;
    private final ZLinkActorClientRuntime actorClient;

    private ZLinkFrameworkActorSubsystem(
            ZLinkActorRuntime actors,
            ZLinkActorDirectory actorDirectory,
            ZLinkActorClientRuntime actorClient) {
        this.actors = actors;
        this.actorDirectory = actorDirectory;
        this.actorClient = actorClient;
    }

    static ZLinkFrameworkActorSubsystem create(
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider
                    backendFactory,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator.MutableServices runtimeHandlers,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkStreamCodec defaultStreamCodec,
            ZLinkChannelRuntime channels,
            ZLinkSpotRuntime spots,
            ZLinkLocationLifecycle locationLifecycle,
            ZLinkStoreLocationResolvers storeLocationResolvers,
            SpotTransportAddressResolver remoteAddressResolver,
            ZLinkLocationRepository locationStore,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMeshDrainCoordinator meshDrains,
            CompletionStage<Void> runtimeReady,
            java.util.function.LongSupplier joinNanoTime) {
        var legacyActorNode =
                registration.spotNodes().stream()
                        .filter(node -> !node.actorFactories().isEmpty())
                        .findFirst()
                        .orElse(null);
        var meshActorNode =
                registration.meshNodes().stream()
                        .filter(node -> !node.actorFactories().isEmpty())
                        .findFirst()
                        .orElseGet(
                                () ->
                                        registration.meshNodes().stream()
                                                .filter(node -> node.objectRoleEnabled())
                                                .findFirst()
                                                .orElse(null));
        String actorNodeName =
                legacyActorNode != null
                        ? legacyActorNode.nodeName()
                        : meshActorNode == null ? null : meshActorNode.meshName();
        var actorFactories =
                legacyActorNode != null
                        ? legacyActorNode.actorFactories()
                        : meshActorNode == null
                                ? Map.<String, Class<? extends ZLinkActorFactory>>of()
                                : meshActorNode.actorFactories();
        Map<String, Class<? extends ZLinkActorRelocationAdapter<?>>> transferAdapters =
                new LinkedHashMap<>();
        if (meshActorNode != null) {
            meshActorNode
                    .relocatableActorFactories()
                    .forEach(
                            (stableType, factory) -> {
                                if (factory.relocationPolicy()
                                        instanceof
                                        systems.zlink.framework.runtime.internal.configuration
                                                        .ZLinkObjectFactoryRegistration
                                                        .RelocationPolicy.PreserveState
                                                preserveState) {
                                    @SuppressWarnings("unchecked")
                                    Class<
                                                    ? extends
                                                            systems.zlink.framework.actors
                                                                            .ZLinkActorRelocationAdapter<
                                                                    ?>>
                                            adapter =
                                                    (Class<
                                                                    ? extends
                                                                            systems.zlink.framework
                                                                                            .actors
                                                                                            .ZLinkActorRelocationAdapter<
                                                                                    ?>>)
                                                            preserveState.adapterClass();
                                    transferAdapters.put(stableType, adapter);
                                }
                            });
        }
        ZLinkActorRuntime actors =
                spots != null && actorNodeName != null
                        ? new ZLinkActorRuntime(
                                spots.node(actorNodeName),
                                actorFactories,
                                transferAdapters,
                                registration.defaultRequestTimeout(),
                                registration.locations().options().messageFollowDuration(),
                                registration.locations().options(),
                                serializer,
                                runtimeHandlers,
                                defaultStreamCodec,
                                null,
                                registration.serialExecutor(),
                                joinNanoTime)
                        : null;
        ZLinkActorDirectory actorDirectory =
                actors != null
                        ? actors
                        : spots != null && storeLocationResolvers != null
                                ? new ZLinkStoreActorDirectory(storeLocationResolvers)
                                : null;
        if (actors != null) {
            actors.setMeshName(actorNodeName);
            if (legacyActorNode == null && meshActorNode != null) {
                actors.setActorRelocationPolicy(meshActorNode::isActorRelocationDisabled);
            }
            actors.setMetadataPolicy(
                    registration.metadataPolicy().sessionToActorKeys(),
                    registration.metadataPolicy().actorToSessionKeys());
            if (meshActorNode != null && locationStore != null) {
                var meshNode = meshNodes.get(meshActorNode.meshName());
                if (meshNode != null) {
                    var creation =
                            new systems.zlink.framework.runtime.actors
                                    .ZLinkActorCreationCoordinator(
                                    meshActorNode.meshName(),
                                    meshNode,
                                    channels.spotRequestOperations(),
                                    locationStore,
                                    storeLocationResolvers,
                                    actors,
                                    serializer,
                                    spots.activationAdmission(meshActorNode.meshName()),
                                    meshActorNode::acceptsNewActor);
                    meshNode.setActorCreateOperationHandler(creation);
                    actors.setCreationSubmitter(creation);
                    actors.setEntrySpotTargetSelector(creation::selectEntrySpotTarget);
                }
            }
        }
        ZLinkMessageFlowTracer flowTracer =
                new ZLinkMessageFlowTracer(
                        registration.dispatchOptions(),
                        handlerFactory,
                        registration.handlerExecutor(),
                        eventDispatcher);
        ZLinkActorClientRuntime actorClient =
                spots != null && storeLocationResolvers != null
                        ? new ZLinkActorClientRuntime(
                                spots::primaryNode,
                                storeLocationResolvers,
                                serializer,
                                registration.defaultRequestTimeout(),
                                runtimeReady,
                                flowTracer::captureEnabled)
                        : null;
        if (actorClient != null) actorClient.setFlowTracer(flowTracer);
        registerActorServices(runtimeHandlers, actorClient, actorDirectory, actors);
        wireActorRuntime(
                registration,
                handlerFactory,
                eventDispatcher,
                channels,
                spots,
                locationLifecycle,
                storeLocationResolvers,
                remoteAddressResolver,
                meshNodes,
                meshDrains,
                actors,
                flowTracer);
        return new ZLinkFrameworkActorSubsystem(actors, actorDirectory, actorClient);
    }

    ZLinkActorRuntime actors() {
        return actors;
    }

    ZLinkActorDirectory actorDirectory() {
        return actorDirectory;
    }

    ZLinkActorClientRuntime actorClient() {
        return actorClient;
    }

    private static void registerActorServices(
            ZLinkHandlerActivator.MutableServices runtimeHandlers,
            ZLinkActorClient actorClient,
            ZLinkActorDirectory actorDirectory,
            ZLinkActorRuntime actors) {
        if (actorClient != null) {
            runtimeHandlers.add(ZLinkActorClient.class, actorClient);
        }
        if (actorDirectory != null) {
            runtimeHandlers.add(ZLinkActorDirectory.class, actorDirectory);
        }
        if (actors != null) {
            runtimeHandlers.add(ZLinkActorManager.class, actors);
        }
    }

    private static void wireActorRuntime(
            ZLinkFrameworkRegistration registration,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkChannelRuntime channels,
            ZLinkSpotRuntime spots,
            ZLinkLocationLifecycle locationLifecycle,
            ZLinkStoreLocationResolvers storeLocationResolvers,
            SpotTransportAddressResolver remoteAddressResolver,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMeshDrainCoordinator meshDrains,
            ZLinkActorRuntime actors,
            ZLinkMessageFlowTracer flowTracer) {
        if (actors == null) {
            return;
        }

        var meshActorNode =
                registration.meshNodes().stream()
                        .filter(node -> !node.actorFactories().isEmpty())
                        .findFirst()
                        .orElseGet(
                                () ->
                                        registration.meshNodes().stream()
                                                .filter(node -> node.objectRoleEnabled())
                                                .findFirst()
                                                .orElse(null));
        actors.setLocationLifecycle(locationLifecycle);
        actors.setStoreLocationResolvers(storeLocationResolvers);
        meshNodes
                .values()
                .forEach(
                        node ->
                                node.setApplicationStreamCodecResolver(
                                        registration.codecs()::streamCodecForReceivedContentType));
        if (meshActorNode != null) {
            var meshNode = meshNodes.get(meshActorNode.meshName());
            if (meshNode != null) {
                actors.setMessageFollowNoticeSender(meshNode::sendMessageFollow);
                actors.setActorJoinCanonicalMeshNode(meshNode);
                try {
                    meshNode.spotNode()
                            .setMessageFollowRelayHandler(
                                    new ZLinkInternalSpotNode.MessageFollowRelayHandler() {
                                        @Override
                                        public boolean hasSource(String actorId) {
                                            return actors.hasMessageFollowSource(actorId);
                                        }

                                        @Override
                                        public ZLinkServiceM6BWireCodec.ActorRouteFence sourceFence(
                                                ZLinkBackendActorRef actor) {
                                            return actors.messageFollowSourceFence(actor);
                                        }

                                        @Override
                                        public boolean handle(
                                                RoutingId sourceNodeRid,
                                                long sourceNodeGeneration,
                                                ZLinkServiceM6BWireCodec.ActorMessage header,
                                                WireRecord acceptedJournalRecord,
                                                List<Message> parts,
                                                String contentType,
                                                Consumer<List<Message>> reply,
                                                Consumer<Throwable> failure,
                                                Runnable terminalRelease) {
                                            return actors.relayMessageFollow(
                                                    sourceNodeRid,
                                                    sourceNodeGeneration,
                                                    header,
                                                    acceptedJournalRecord,
                                                    parts,
                                                    contentType,
                                                    reply,
                                                    failure,
                                                    terminalRelease);
                                        }
                                    });
                } catch (UnsupportedOperationException ignored) {
                    // Alternate backends can expose actor runtime without the
                    // raw M6B service relay boundary.
                }
            }
        }
        if (storeLocationResolvers != null) {
            meshNodes
                    .values()
                    .forEach(
                            node ->
                                    node.setMessageFollowHandler(
                                            (sourceNodeRid, notice) -> {
                                                if (!acceptsMessageFollowNotice(
                                                        sourceNodeRid, notice)) {
                                                    return;
                                                }
                                                storeLocationResolvers.invalidateRouteIfMatches(
                                                        notice);
                                            }));
        }
        actors.setMessageFlowTracer(flowTracer);
        actors.setRoutedTransport(channels, () -> spots.primaryNode().entrySpot().spotId());
        if (remoteAddressResolver != null) {
            actors.setRemoteAddressResolver(remoteAddressResolver);
        }
        spots.attachActorRuntime(actors);
        java.util.stream.Stream.concat(
                        java.util.stream.Stream.of(spots.primaryNode()),
                        meshNodes.values().stream().map(node -> node.spotNode()))
                .distinct()
                .forEach(
                        node ->
                                node.setRemoteSessionBindingOwner(
                                        new ZLinkInternalSpotNode.RemoteSessionBindingOwner() {
                                            @Override
                                            public CompletionStage<Boolean> apply(
                                                    ZLinkInternalSpotNode ownerNode,
                                                    ZLinkBackendActorRef actor,
                                                    Function<
                                                                    ZLinkInternalSpotNode
                                                                            .RemoteSessionBindingTransition,
                                                                    CompletionStage<Boolean>>
                                                            transition) {
                                                return actors.applyRemoteSessionBindingAsync(
                                                        ownerNode, actor, transition);
                                            }

                                            @Override
                                            public CompletionStage<Boolean> restoreRelocated(
                                                    ZLinkInternalSpotNode ownerNode,
                                                    ZLinkBackendActorRef actor,
                                                    Function<
                                                                    ZLinkInternalSpotNode
                                                                            .RemoteSessionBindingTransition,
                                                                    CompletionStage<Boolean>>
                                                            transition) {
                                                return actors
                                                        .restoreRelocatedRemoteSessionBindingAsync(
                                                                ownerNode, actor, transition);
                                            }
                                        },
                                        registration.sessionReplacementCallbackTimeout()));
        // Canonical service-wire actorJoin(28) is decoded by the raw mesh
        // boundary, while admission remains in the Spot runtime so it shares
        // the S3 Location Store fence/type resolution with routed joins.
        meshNodes.forEach(
                (meshName, node) ->
                        node.setCanonicalActorJoinHandler(
                                (sourceNodeRid, join, payload) -> {
                                    var claim = meshDrains.tryClaim(meshName);
                                    if (claim == null) {
                                        return CompletableFuture.failedFuture(
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                                        "Actor join admission is sealed while the"
                                                                + " host is draining"));
                                    }
                                    return ZLinkHandlerStages.fromStageSupplier(
                                                    () ->
                                                            spots
                                                                    .admitCanonicalActorJoinForServiceWire(
                                                                            join,
                                                                            sourceNodeRid,
                                                                            payload))
                                            .whenComplete((ignored, failure) -> claim.close());
                                }));
        channels.registerRouteInternalRequestHandler(
                ZLinkActorEntrySpotRoutePackets.JOIN_ENTRY_SPOT_PACKET_NAME,
                actors::handleEntrySpotRouteJoin);
    }

    static boolean acceptsMessageFollowNotice(
            RoutingId sourceNodeRid,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec
                            .Notice
                    notice) {
        return sourceNodeRid != null
                && notice != null
                && sourceNodeRid.equals(notice.source().targetNodeRid());
    }
}
