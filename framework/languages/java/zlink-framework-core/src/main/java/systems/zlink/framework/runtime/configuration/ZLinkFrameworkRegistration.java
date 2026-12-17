package systems.zlink.framework.runtime.configuration;

import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.runtime.channels.ChannelKind;
import systems.zlink.framework.runtime.channels.ChannelRegistration;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerScanValidation;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerScanner;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandler;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerCatalog;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerSurface;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationAdapter;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationStore;
import systems.zlink.framework.runtime.locations.ZLinkLocationRegistration;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.runtime.spots.SpotNodeRegistration;
import systems.zlink.framework.runtime.streams.StreamNodeRegistration;
import systems.zlink.framework.streams.ZLinkStreamCompressionCodec;
import systems.zlink.framework.streams.ZLinkStreamCompressionCodecs;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.stream.Collectors;

public final class ZLinkFrameworkRegistration {
    private final ZLinkCodecRegistration codecs = new ZLinkCodecRegistration();
    private final ZLinkMetadataPolicyRegistration metadataPolicy =
            new ZLinkMetadataPolicyRegistration();
    private final ZLinkDispatchOptionsRegistration dispatchOptions =
            new ZLinkDispatchOptionsRegistration();
    private final ZLinkWorkerOptionsRegistration workers = new ZLinkWorkerOptionsRegistration();
    private final ZLinkInboundDispatchRegistration inboundDispatch =
            new ZLinkInboundDispatchRegistration();
    private final ZLinkLocationRegistration locations = new ZLinkLocationRegistration();
    private final List<ChannelRegistration> channels = new ArrayList<>();
    private final List<MeshNodeRegistration> meshNodes = new ArrayList<>();
    private final List<SpotNodeRegistration> spotNodes = new ArrayList<>();
    private final List<StreamNodeRegistration> streamNodes = new ArrayList<>();
    private final Set<Class<?>> handlerPackageMarkers = new LinkedHashSet<>();
    private final List<Class<? extends ZLinkHandlerFilter>> filters = new ArrayList<>();
    private final List<ZLinkSuspendInvocationAdapter> suspendHandlerInvokers = new ArrayList<>();
    private ZLinkStreamCompressionCodec streamCompressionCodec = ZLinkStreamCompressionCodecs.lz4();
    private Executor handlerExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private boolean closeHandlerExecutor = true;
    final ExecutorService serialExecutor;
    private Duration defaultRequestTimeout = Duration.ofSeconds(30);
    private Duration sessionReplacementCallbackTimeout = Duration.ofMillis(30_000);
    private ZLinkRelocationStore relocationStore;
    private long applicationVersion;
    private String maintenanceWave;

    public ZLinkFrameworkRegistration() {
        this(Executors.newVirtualThreadPerTaskExecutor());
    }

    ZLinkFrameworkRegistration(ExecutorService serialExecutor) {
        this.serialExecutor = java.util.Objects.requireNonNull(serialExecutor, "serialExecutor");
    }

    public Duration defaultRequestTimeout() {
        return defaultRequestTimeout;
    }

    void setDefaultRequestTimeout(Duration defaultRequestTimeout) {
        this.defaultRequestTimeout = defaultRequestTimeout;
    }

    public Duration sessionReplacementCallbackTimeout() {
        return sessionReplacementCallbackTimeout;
    }

    void setSessionReplacementCallbackTimeout(Duration sessionReplacementCallbackTimeout) {
        this.sessionReplacementCallbackTimeout = sessionReplacementCallbackTimeout;
    }

    public long applicationVersion() {
        return applicationVersion;
    }

    void setApplicationVersion(long applicationVersion) {
        this.applicationVersion = applicationVersion;
    }

    public Optional<String> maintenanceWave() {
        return Optional.ofNullable(maintenanceWave);
    }

    void setMaintenanceWave(String maintenanceWave) {
        this.maintenanceWave = maintenanceWave;
    }

    public ZLinkCodecRegistration codecs() {
        return codecs;
    }

    public ZLinkMetadataPolicyRegistration metadataPolicy() {
        return metadataPolicy;
    }

    public ZLinkDispatchOptionsRegistration dispatchOptions() {
        return dispatchOptions;
    }

    public ZLinkWorkerOptionsRegistration workers() {
        return workers;
    }

    public ZLinkInboundDispatchRegistration inboundDispatch() {
        return inboundDispatch;
    }

    public systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue
            applicationJobQueue() {
        return inboundDispatch.applicationJobQueue(handlerExecutor);
    }

    public ZLinkLocationRegistration locations() {
        return locations;
    }

    public List<ChannelRegistration> channels() {
        return channels;
    }

    public List<MeshNodeRegistration> meshNodes() {
        return meshNodes;
    }

    public List<SpotNodeRegistration> spotNodes() {
        return spotNodes;
    }

    public List<StreamNodeRegistration> streamNodes() {
        return streamNodes;
    }

    public Set<Class<?>> handlerPackageMarkers() {
        return handlerPackageMarkers;
    }

    public List<Class<? extends ZLinkHandlerFilter>> filters() {
        return filters;
    }

    public List<ZLinkSuspendInvocationAdapter> suspendHandlerInvokers() {
        return List.copyOf(suspendHandlerInvokers);
    }

    public ZLinkStreamCompressionCodec streamCompressionCodec() {
        return streamCompressionCodec;
    }

    public void useStreamCompression(ZLinkStreamCompressionCodec codec) {
        streamCompressionCodec = codec;
    }

    public Executor handlerExecutor() {
        return handlerExecutor;
    }

    public boolean closeHandlerExecutor() {
        return closeHandlerExecutor;
    }

    /** Executor owned by the framework runtime for serial queue turns. */
    public ExecutorService serialExecutor() {
        return serialExecutor;
    }

    public Set<Class<?>> applicationTypes() {
        return applicationTypes(false);
    }

    public Set<Class<?>> constructionTypes() {
        return applicationTypes(true);
    }

    private Set<Class<?>> applicationTypes(boolean constructionOnly) {
        Set<Class<?>> types = new LinkedHashSet<>();
        types.addAll(filters);
        for (ChannelRegistration channel : channels) {
            types.addAll(channel.handlerTypes());
        }
        for (MeshNodeRegistration meshNode : meshNodes) {
            types.addAll(
                    constructionOnly ? meshNode.constructionTypes() : meshNode.applicationTypes());
        }
        for (SpotNodeRegistration spotNode : spotNodes) {
            types.addAll(spotNode.spotFactories());
            types.addAll(spotNode.entrySpots());
            types.addAll(spotNode.actorFactories().values());
        }
        for (StreamNodeRegistration streamNode : streamNodes) {
            types.addAll(streamNode.applicationTypes());
        }
        for (ZLinkScannedHandler handler :
                ZLinkHandlerScanner.scan(handlerPackageMarkers).handlers()) {
            boolean selected =
                    channels.stream()
                                    .anyMatch(
                                            channel ->
                                                    channel.handlerGroups().stream()
                                                            .anyMatch(handler.groups()::contains))
                            || meshNodes.stream()
                                    .anyMatch(
                                            node ->
                                                    node.channelHandlerGroups().values().stream()
                                                            .flatMap(List::stream)
                                                            .anyMatch(handler.groups()::contains))
                            || (handler.spotType() != null && types.contains(handler.spotType()));
            if (selected) {
                types.add(handler.handlerType());
            }
        }
        return Set.copyOf(types);
    }

    void setLocationStore(ZLinkLocationStore store) {
        if (locations.storeInstance() != null) {
            throw new ZLinkConfigurationException("location store is already registered");
        }
        locations.setStoreInstance(store);
    }

    public ZLinkRelocationStore relocationStore() {
        return relocationStore;
    }

    void setRelocationStore(systems.zlink.framework.locationprovider.ZLinkRelocationStore store) {
        if (relocationStore != null) {
            throw new ZLinkConfigurationException("relocation store is already registered");
        }
        relocationStore =
                new systems.zlink.framework.runtime.internal.locations
                        .ZLinkProviderRelocationRepository(store, locations.lifetime(store));
    }

    void useVirtualThreadHandlers() {
        closeOwnedHandlerExecutor();
        handlerExecutor = Executors.newVirtualThreadPerTaskExecutor();
        closeHandlerExecutor = true;
    }

    void useHandlerExecutor(Executor executor) {
        if (executor == null) {
            throw new ZLinkConfigurationException("handler executor is required");
        }
        if (executor instanceof ThreadPoolExecutor pool) {
            var rejectionHandler = pool.getRejectedExecutionHandler();
            if (rejectionHandler instanceof ThreadPoolExecutor.DiscardPolicy
                    || rejectionHandler instanceof ThreadPoolExecutor.DiscardOldestPolicy) {
                throw new ZLinkConfigurationException(
                        "handler executor rejection policy must not discard tasks");
            }
        }
        closeOwnedHandlerExecutor();
        handlerExecutor = executor;
        closeHandlerExecutor = false;
    }

    void useSuspendHandlerInvoker(ZLinkSuspendInvocationAdapter invoker) {
        if (invoker == null) {
            throw new ZLinkConfigurationException("suspend handler invoker is required");
        }
        suspendHandlerInvokers.clear();
        suspendHandlerInvokers.add(invoker);
    }

    void validate() {
        if (locations.enabled()) {
            var locationOptions = locations.options();
            Duration renewTimeout = locationOptions.ownerLeaseRenewTimeout();
            Duration maximumRenewalTime =
                    locationOptions.ownerLeaseRenewInterval().compareTo(renewTimeout) > 0
                            ? locationOptions.ownerLeaseRenewInterval()
                            : renewTimeout;
            Duration fencedLifetime =
                    locationOptions
                            .ownerLeaseTtl()
                            .minus(locationOptions.ownerLeaseFencingMargin());
            if (maximumRenewalTime.compareTo(fencedLifetime) >= 0
                    || renewTimeout.compareTo(fencedLifetime.minus(maximumRenewalTime)) >= 0) {
                throw new ZLinkConfigurationException(
                        "max(ownerLeaseRenewInterval, ownerLeaseRenewTimeout) + "
                                + "ownerLeaseRenewTimeout must be shorter than "
                                + "ownerLeaseTtl - ownerLeaseFencingMargin.");
            }
        }
        StreamNodeRegistration.registerAdmissionQueueSpots(streamNodes, meshNodes);
        dispatchOptions.validate();
        workers.validate();
        inboundDispatch.applicationJobQueue(handlerExecutor);
        ZLinkScannedHandlerCatalog handlerCatalog = ZLinkHandlerScanner.scan(handlerPackageMarkers);
        Set<Class<?>> spotTypes = new LinkedHashSet<>();
        for (var node : spotNodes) {
            spotTypes.addAll(node.spotFactories());
            spotTypes.addAll(node.entrySpots());
        }
        for (var node : meshNodes) {
            spotTypes.addAll(node.spotFactories());
            spotTypes.addAll(node.entrySpots());
            node.relocatableInstanceSpotFactories()
                    .values()
                    .forEach(factory -> spotTypes.add(factory.spotType()));
        }
        for (var handler : handlerCatalog.handlers()) {
            if (handler.surface() != ZLinkScannedHandlerSurface.SPOT
                    || handler.spotType() == null) {
                continue;
            }
            var expectedOwner =
                    spotTypes.contains(handler.spotType())
                            ? handler.spotType()
                            : spotTypes.stream()
                                    .filter(handler.spotType()::isAssignableFrom)
                                    .findFirst()
                                    .orElse(null);
            if (expectedOwner != null) {
                ZLinkHandlerScanValidation.requireExactSpotType(
                        handler.handlerType(), expectedOwner, handler.spotType());
            }
        }

        for (ChannelRegistration channel : channels) {
            channel.validate(locations.enabled(), handlerCatalog);
        }
        Set<String> clientServerChannelNames =
                channels.stream()
                        .filter(channel -> channel.kind() == ChannelKind.CLIENT_SERVER)
                        .map(ChannelRegistration::name)
                        .collect(Collectors.toSet());
        int actorCapableNodes = 0;
        boolean objectRoleConfigured = false;
        boolean relocationStoreRequired = false;
        for (MeshNodeRegistration meshNode : meshNodes) {
            meshNode.validate();
            for (String channelName : meshNode.channelNames()) {
                if (clientServerChannelNames.contains(channelName)) {
                    throw new ZLinkConfigurationException(
                            "ChannelName '"
                                    + channelName
                                    + "' is registered on both RouteMesh and ClientServer physical"
                                    + " paths.");
                }
            }
            objectRoleConfigured |= meshNode.objectRoleEnabled();
            if (meshNode.objectRoleEnabled()
                    && !meshNode.objectServer()
                    && !meshNode.nodeHandlers().isEmpty()) {
                throw new ZLinkConfigurationException(
                        "Object Client cannot register application Node direct handlers: "
                                + meshNode.meshName());
            }
            relocationStoreRequired |= meshNode.requiresRelocationStore();
            if (!meshNode.actorFactories().isEmpty()) {
                actorCapableNodes++;
            }
        }
        for (SpotNodeRegistration spotNode : spotNodes) {
            spotNode.validate();
            if (!spotNode.actorFactories().isEmpty()) {
                actorCapableNodes++;
            }
        }
        if (actorCapableNodes > 1) {
            throw new ZLinkConfigurationException(
                    "actor factory registration is ambiguous because more than one mesh node owns"
                            + " actor factories");
        }
        if (objectRoleConfigured && !locations.enabled()) {
            throw new ZLinkConfigurationException(
                    "Mesh object Client or Server role requires a Location Store");
        }
        if (relocationStoreRequired && relocationStore == null) {
            throw new ZLinkConfigurationException(
                    "Relocatable factories or Instance Spot factories require a Relocation Store");
        }
        StreamNodeRegistration.validateAuthenticationAdmission(streamNodes, meshNodes);
        Set<String> streamSessionTypeNames = new LinkedHashSet<>();
        for (StreamNodeRegistration streamNode : streamNodes) {
            streamNode.validate(meshNodes);
            String sessionTypeName = streamNode.sessionType().getName();
            if (!streamSessionTypeNames.add(sessionTypeName)) {
                throw new ZLinkConfigurationException(
                        "stream session type is registered by multiple nodes: " + sessionTypeName);
            }
        }
    }

    private void closeOwnedHandlerExecutor() {
        if (closeHandlerExecutor && handlerExecutor instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception ex) {
                throw new ZLinkConfigurationException("failed to close handler executor", ex);
            }
        }
    }
}
