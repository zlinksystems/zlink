package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.transport.ZLinkListenerIdentity;

import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;

final class ZLinkChannelRuntimeConfigurator {
    private final ZLinkChannelBackendAdapter backend;
    private final ZLinkBackendContext context;
    private final ZLinkMonitoringBackendAdapter monitoringBackend;
    private final ZLinkChannelSocketRegistry sockets;
    private final ZLinkChannelDispatchRegistry dispatchRegistry;
    private final ZLinkChannelHandlerCatalog handlers;
    private final BiConsumer<String, ZLinkBackendRouterSocket> startRequestLoop;
    private final BiConsumer<String, ZLinkBackendRouterSocket> startRouteLoop;
    private final BiConsumer<String, ZLinkBackendSubscriberSocket> startSubscribeLoop;
    private final BiConsumer<String, Throwable> onClientServerReceiveFailure;
    private final LongSupplier nanoTime;

    ZLinkChannelRuntimeConfigurator(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            ZLinkMonitoringBackendAdapter monitoringBackend,
            ZLinkChannelSocketRegistry sockets,
            ZLinkChannelDispatchRegistry dispatchRegistry,
            ZLinkChannelHandlerCatalog handlers,
            BiConsumer<String, ZLinkBackendRouterSocket> startRequestLoop,
            BiConsumer<String, ZLinkBackendRouterSocket> startRouteLoop,
            BiConsumer<String, ZLinkBackendSubscriberSocket> startSubscribeLoop,
            BiConsumer<String, Throwable> onClientServerReceiveFailure,
            LongSupplier nanoTime) {
        this.backend = backend;
        this.context = context;
        this.monitoringBackend = monitoringBackend;
        this.sockets = sockets;
        this.dispatchRegistry = dispatchRegistry;
        this.handlers = handlers;
        this.startRequestLoop = startRequestLoop;
        this.startRouteLoop = startRouteLoop;
        this.startSubscribeLoop = startSubscribeLoop;
        this.onClientServerReceiveFailure = onClientServerReceiveFailure;
        this.nanoTime = nanoTime;
    }

    void configure(ChannelRegistration channel) {
        if (channel.kind() == ChannelKind.CLIENT_SERVER) {
            configureClientServer(channel);
        } else if (channel.kind() == ChannelKind.FANOUT) {
            configureFanout(channel);
        } else if (channel.kind() == ChannelKind.ROUTE_MESH) {
            configureRouteMesh(channel);
        }
    }

    private void configureClientServer(ChannelRegistration channel) {
        ZLinkClientServerClientRuntime client = null;
        if (channel.clientEnabled()) {
            ZLinkBackendDealerSocket dealer = backend.createDealerSocket(context);
            client =
                    new ZLinkClientServerClientRuntime(
                            channel.name(),
                            dealer,
                            sockets::signalTopologyChanged,
                            onClientServerReceiveFailure,
                            nanoTime,
                            monitoringBackend);
            sockets.registerClientServerClient(channel.name(), client);
            channel.clientConnections().attach(client.manualEndpointAdapter());
        }
        if (channel.serverBinds().isEmpty()) {
            return;
        }
        ZLinkBackendRouterSocket router = backend.createRouterSocket(context);
        router.setChannelName(channel.name());
        RoutingId serverRoutingId =
                channel.routingId() == null
                        ? RoutingId.from(UUID.randomUUID())
                        : channel.routingId();
        router.setRoutingId(serverRoutingId);
        applyServerSocketOptions(channel, router);
        // Apply the host's current absolute flow state before this ROUTER is
        // bound and therefore visible to ClientServer peers.
        router.enableClientServerMonitor();
        sockets.registerServer(
                channel.name(), serverRoutingId, router, channel.serverSocketOptions().weight());
        for (String endpoint : channel.serverBinds()) {
            backend.bindListener(channel.name(), endpoint, router::bind);
        }
        String boundEndpoint = router.lastEndpoint();
        String advertisedEndpoint =
                ZLinkListenerIdentity.advertisedEndpoint(
                        boundEndpoint, channel.clientServerAdvertiseHost());
        sockets.recordListener(ZLinkListenerKind.CLIENT_SERVER, channel.name(), advertisedEndpoint);
        dispatchRegistry.registerClientServer(
                channel.name(), handlers.sendHandlers(channel), handlers.requestHandlers(channel));
        startRequestLoop.accept(channel.name(), router);
        if (client != null) {
            client.setLocalServer(boundEndpoint, advertisedEndpoint);
        }
    }

    private void configureFanout(ChannelRegistration channel) {
        if (channel.publisherEnabled()) {
            ZLinkBackendPublisherSocket publisher =
                    backend.createPublisherSocket(context, channel.publisherSendTimeout());
            publisher.setChannelName(channel.name());
            RoutingId publisherRoutingId =
                    channel.routingId() == null
                            ? RoutingId.from(channel.routingIdPrefix() + "-" + UUID.randomUUID())
                            : channel.routingId();
            publisher.setRoutingId(publisherRoutingId);
            applyFanoutPublisherSocketOptions(channel, publisher);
            sockets.registerPublisher(channel.name(), publisherRoutingId, publisher);
            for (String endpoint : channel.publisherBinds()) {
                backend.bindListener(channel.name(), endpoint, publisher::bind);
            }
            if (!channel.publisherBinds().isEmpty()) {
                sockets.recordListener(
                        ZLinkListenerKind.FANOUT,
                        channel.name(),
                        ZLinkListenerIdentity.advertisedEndpoint(
                                publisher.lastEndpoint(), channel.fanoutAdvertiseHost()));
            }
        }
        if (!channel.subscriberEnabled()) {
            return;
        }
        if (channel.automaticSubscriberEnabled()) {
            dispatchRegistry.registerFanout(channel.name(), handlers.publishHandlers(channel));
            return;
        }
        dispatchRegistry.registerFanout(channel.name(), handlers.publishHandlers(channel));
    }

    private void configureRouteMesh(ChannelRegistration channel) {
        ZLinkBackendRouterSocket router = backend.createRouterSocket(context);
        router.setChannelName(channel.name());
        if (channel.routeRoutingId() != null) {
            router.setRoutingId(channel.routeRoutingId());
        }
        // RouteMesh does not expose a Framework message-size limit. Core owns
        // the frame boundary; Framework only applies the routing weight.
        router.setPeerWeight(channel.serverSocketOptions().weight());
        // Register before any configured route is attached or bound so a
        // PAUSED host never exposes a newly created RouteMesh ROUTER as RUNNING.
        sockets.registerRouteRouter(channel.name(), router);
        channel.routeConnections().attach(router);
        String channelName = channel.name();
        for (String endpoint : channel.routeBinds()) {
            backend.bindListener(
                    channelName,
                    endpoint,
                    address -> sockets.bindRouteRouter(channelName, address));
        }
        dispatchRegistry.registerRoute(
                channel.name(),
                handlers.routeSendHandlers(channel),
                handlers.routeRequestHandlers(channel));
        startRouteLoop.accept(channel.name(), router);
    }

    private static void applyFanoutPublisherSocketOptions(
            ChannelRegistration channel, ZLinkBackendPublisherSocket publisher) {
        publisher.setNoDrop(channel.noDrop());
    }

    private static void applyServerSocketOptions(
            ChannelRegistration channel, ZLinkBackendRouterSocket router) {
        var options = channel.serverSocketOptions();
        router.configureClientServerTcpLiveness();
        if (options.maxMessageSize() > 0) {
            router.setMaxMessageSize(options.maxMessageSize());
        }
        router.setPeerWeight(options.weight());
    }
}
