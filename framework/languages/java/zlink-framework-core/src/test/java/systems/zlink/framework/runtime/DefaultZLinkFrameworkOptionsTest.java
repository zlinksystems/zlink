package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.ZLinkHandlerFilterContext;
import systems.zlink.framework.ZLinkHandlerFilterNext;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.channels.ZLinkFanoutHandler;
import systems.zlink.framework.channels.ZLinkPublishMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.channels.ZLinkRouteRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteSendHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkUnhandledDispatchAction;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.handlers.ZLinkHandlerGroup;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkPublish;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkLegacyTopology;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamError;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class DefaultZLinkFrameworkOptionsTest {
    @Test
    void coreHwmOptionsAreAHostWideSingleContextConfiguration() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.configureInboundDispatch()
                .setCoreHwmProfile(
                        systems.zlink.framework.configuration.ZLinkCoreHwmProfile.THROUGHPUT);
        options.configureInboundDispatch().setCoreHwmMemoryLimitBytes(8L * 1024 * 1024);
        options.configureInboundDispatch().setCoreHwmBudgetBytes(4L * 1024 * 1024);

        var configured = options.registration().inboundDispatch();
        assertEquals(
                systems.zlink.framework.configuration.ZLinkCoreHwmProfile.THROUGHPUT,
                configured.coreHwmProfile());
        assertEquals(8L * 1024 * 1024, configured.coreHwmMemoryLimitBytes().orElseThrow());
        assertEquals(4L * 1024 * 1024, configured.coreHwmBudgetBytes().orElseThrow());
    }

    @Test
    void networkDefaultsConfigureMeshListenerAndAdvertisedEndpoint() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureNetwork().setBindHost("0.0.0.0");
        options.configureNetwork().setAdvertiseHost("mesh.example.test");

        options.addRouteMesh("game").listen(0);

        var mesh = options.registration().meshNodes().getFirst();
        assertEquals("tcp://0.0.0.0:0", mesh.bindEndpoint());
        assertEquals(
                "tcp://mesh.example.test:43120",
                systems.zlink.framework.runtime.internal.transport.ZLinkListenerIdentity
                        .advertisedEndpoint("tcp://0.0.0.0:43120", mesh.advertiseHost()));
    }

    @Test
    void wildcardMeshBindWithoutAdvertiseHostUsesIpv4Loopback() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureNetwork().setBindHost("0.0.0.0");

        options.addRouteMesh("game").listen(0);

        var mesh = options.registration().meshNodes().getFirst();
        assertEquals("tcp://0.0.0.0:0", mesh.bindEndpoint());
        assertEquals(
                "tcp://127.0.0.1:43120",
                systems.zlink.framework.runtime.internal.transport.ZLinkListenerIdentity
                        .advertisedEndpoint("tcp://0.0.0.0:43120", mesh.advertiseHost()));
    }

    @Test
    void applicationVersionAndMaintenanceWaveAreHostWide() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.setApplicationVersion(17);
        options.setMaintenanceWave("blue");

        assertEquals(17, options.registration().applicationVersion());
        assertEquals("blue", options.registration().maintenanceWave().orElseThrow());
        assertThrows(ZLinkConfigurationException.class, () -> options.setApplicationVersion(-1));
        assertThrows(
                ZLinkConfigurationException.class,
                () -> options.setMaintenanceWave("x".repeat(256)));
        options.setMaintenanceWave(null);
        assertTrue(options.registration().maintenanceWave().isEmpty());
    }

    @Test
    void retireTopologyGateUsesRegistrationRatherThanConnectionState() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addRouteMeshChannel(options, "manual-route")
                .enableClient("inproc://manual-route");
        options.addClientServerChannel("manual-client").client().connect("inproc://manual-client");
        options.addFanoutChannel("manual-subscriber").connect("inproc://manual-subscriber");
        options.addFanoutChannel("storeless-publisher")
                .enablePublisher("inproc://storeless-publisher");

        var channels = options.registration().channels();
        assertTrue(
                channels.stream()
                        .filter(value -> value.name().equals("manual-route"))
                        .findFirst()
                        .orElseThrow()
                        .blocksAutomaticRetire(true));
        assertTrue(
                channels.stream()
                        .filter(value -> value.name().equals("manual-client"))
                        .findFirst()
                        .orElseThrow()
                        .blocksAutomaticRetire(true));
        assertTrue(
                channels.stream()
                        .filter(value -> value.name().equals("manual-subscriber"))
                        .findFirst()
                        .orElseThrow()
                        .blocksAutomaticRetire(true));
        assertTrue(
                channels.stream()
                        .filter(value -> value.name().equals("storeless-publisher"))
                        .findFirst()
                        .orElseThrow()
                        .blocksAutomaticRetire(false));
    }

    @Test
    void routeMeshBuilderRegistersOneMeshNodeWithChannelsAndPeers() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        var mesh = options.addRouteMesh("game").listen("inproc://game");
        mesh.channelName("orders").server().setWeight(2);
        mesh.peerConnections().connect(RoutingId.from("game-2"), "inproc://game-2");

        var registration = options.registration().meshNodes().getFirst();
        registration.validate();
        assertEquals("game", registration.meshName());
        assertEquals("inproc://game", registration.bindEndpoint());
        assertEquals(List.of("orders"), registration.channelNames());
        assertEquals(RoutingId.from("game-2"), registration.peers().getFirst().expectedRoutingId());
    }

    @Test
    void routeMeshChannelWeightAcceptsContractBoundaries() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        var mesh = options.addRouteMesh("game");

        assertDoesNotThrow(() -> mesh.channelName("disabled").server().setWeight(0));
        assertDoesNotThrow(() -> mesh.channelName("maximum").server().setWeight(10_000));
        mesh.channelName("default").server();
        assertEquals(
                100, options.registration().meshNodes().getFirst().channelWeights().get("default"));
    }

    @Test
    void routeMeshClientChannelIsOutboundOnlyAndServerWeightZeroIsPublished() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        var mesh = options.addRouteMesh("game").listen("inproc://game");

        mesh.objects().client();
        mesh.channelName("outbound").client();
        mesh.channelName("disabled-server").server().setWeight(0);

        var registration = options.registration().meshNodes().getFirst();
        registration.validate();
        assertEquals(
                List.of("disabled-server", "outbound"),
                registration.channelNames().stream().sorted().toList());
        assertFalse(registration.channelWeights().containsKey("outbound"));
        assertEquals(0, registration.channelWeights().get("disabled-server"));
    }

    @Test
    void routeMeshChannelWeightRejectsValuesOutsideContractRange() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        var mesh = options.addRouteMesh("game");

        assertThrows(
                ZLinkConfigurationException.class,
                () -> mesh.channelName("negative").server().setWeight(-1));
        assertThrows(
                ZLinkConfigurationException.class,
                () -> mesh.channelName("too-large").server().setWeight(10_001));
    }

    @Test
    void routeMeshPlacementWeightUsesContractDefaultAndBoundaries() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        var mesh = options.addRouteMesh("game");
        var registration = options.registration().meshNodes().getFirst();

        assertEquals(100, registration.placementWeight());
        assertDoesNotThrow(() -> mesh.setPlacementWeight(0));
        assertEquals(0, registration.placementWeight());
        assertDoesNotThrow(() -> mesh.setPlacementWeight(10_000));
        assertEquals(10_000, registration.placementWeight());
        assertThrows(ZLinkConfigurationException.class, () -> mesh.setPlacementWeight(-1));
        assertThrows(ZLinkConfigurationException.class, () -> mesh.setPlacementWeight(10_001));
    }

    @Test
    void routeMeshBuilderRejectsDuplicateMeshName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addRouteMesh("game").listen("inproc://game");

        assertThrows(ZLinkConfigurationException.class, () -> options.addRouteMesh("game"));
    }

    @Test
    void addClientServerChannelRejectsDuplicateChannelName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addClientServerChannel("profile");
        }
        ;

        assertThrows(
                ZLinkConfigurationException.class,
                () -> {
                    var channel = options.addFanoutChannel("profile");
                });
    }

    @Test
    void setDefaultRequestTimeoutRejectsZero() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        assertThrows(
                ZLinkConfigurationException.class,
                () -> options.setDefaultRequestTimeout(Duration.ZERO));
    }

    @Test
    void sessionReplacementCallbackTimeoutDefaultsToThirtySecondsAndRejectsNonPositiveValues() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        assertEquals(Duration.ofMillis(30_000), options.sessionReplacementCallbackTimeout());
        options.setSessionReplacementCallbackTimeout(Duration.ofMillis(17));
        assertEquals(Duration.ofMillis(17), options.sessionReplacementCallbackTimeout());
        assertThrows(
                ZLinkConfigurationException.class,
                () -> options.setSessionReplacementCallbackTimeout(Duration.ZERO));
        assertThrows(
                ZLinkConfigurationException.class,
                () -> options.setSessionReplacementCallbackTimeout(Duration.ofMillis(-1)));
    }

    @Test
    void globalConfigurationMutatesRegistrationModel() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.codecs()
                .use(
                        codecs ->
                                codecs.addSerializer(
                                        "application/x-test", new ZLinkJsonMessageSerializer()));
        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var metadata = options.configureMetadata();
            metadata.allowSessionToActor("session-trace").allowActorToSession("actor-trace");
        }
        ;
        options.useFilter(TestFilter.class);
        options.configureDispatch().traceSampleRate(0.25d);

        assertTrue(options.registration().codecs().serializers().containsKey("application/x-test"));
        assertTrue(
                options.registration()
                        .handlerPackageMarkers()
                        .contains(DefaultZLinkFrameworkOptionsTest.class));
        assertTrue(
                options.registration()
                        .metadataPolicy()
                        .sessionToActorKeys()
                        .contains("session-trace"));
        assertTrue(
                options.registration()
                        .metadataPolicy()
                        .actorToSessionKeys()
                        .contains("actor-trace"));
        assertTrue(options.registration().filters().contains(TestFilter.class));
        assertEquals(0.25d, options.registration().dispatchOptions().diagnostics().sampleRate());
    }

    @Test
    void locationStoreConfigurationMutatesRegistrationModel() {
        DefaultZLinkFrameworkOptions instance = new DefaultZLinkFrameworkOptions();
        ZLinkLocationStore store = new ZLinkInMemoryLocationStore();
        instance.addLocationStore(store);
        assertEquals(store, instance.registration().locations().storeInstance());
    }

    @Test
    void builtInProtobufProvidesStreamCodecWithoutExtensionRegistration() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        var serializer =
                options.registration()
                        .codecs()
                        .serializerWithFallback(new ZLinkJsonMessageSerializer());
        assertEquals(
                ZLinkStreamCodec.PROTOBUF,
                ZLinkCodecRegistration.streamCodecForDeclaredType(
                        serializer,
                        com.google.protobuf.StringValue.class,
                        ZLinkStreamCodec.JSON));
    }

    @Test
    void singleRegisteredSerializerProvidesDefaultStreamCodec() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.codecs()
                .use(
                        codecs -> {
                            codecs.addSerializer(
                                    "application/x-test", new ZLinkJsonMessageSerializer());
                            codecs.addStreamCodec(
                                    "application/x-test", ZLinkStreamCodec.MESSAGE_PACK);
                        });

        assertEquals(
                ZLinkStreamCodec.MESSAGE_PACK,
                options.registration().codecs().streamCodecForCustomSerializer().orElseThrow());
    }

    @Test
    void configureDispatchRejectsReplyErrorForSendAndPublish() {
        DefaultZLinkFrameworkOptions send = new DefaultZLinkFrameworkOptions();
        {
            var dispatch = send.configureDispatch();
            dispatch.unhandled().setSend(ZLinkUnhandledDispatchAction.REPLY_ERROR);
        }
        ;

        assertThrows(ZLinkConfigurationException.class, send::validate);

        DefaultZLinkFrameworkOptions publish = new DefaultZLinkFrameworkOptions();
        {
            var dispatch = publish.configureDispatch();
            dispatch.unhandled().setPublish(ZLinkUnhandledDispatchAction.REPLY_ERROR);
        }
        ;

        assertThrows(ZLinkConfigurationException.class, publish::validate);
    }

    @Test
    void configureDispatchRejectsInvalidDiagnosticsSampleRate() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        {
            var dispatch = options.configureDispatch();
            dispatch.traceSampleRate(1.1d);
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelClientWithoutPeerAcquisitionPathIsRejected() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addClientServerChannel("profile").client();

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelClientWithManualConnectionIsAccepted() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addClientServerChannel("profile").client().connect("inproc://profile-server");

        options.validate();
    }

    @Test
    void clientServerChannelClientWithoutManualConnectionUsesLocationAutoConnect() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addClientServerChannel("profile").client();

        assertDoesNotThrow(options::validate);
    }

    @Test
    void clientServerChannelAllowsClientAndServerRolesTogether() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());

        options.addClientServerChannel("orders").client();
        var server = options.addClientServerChannel("orders").server().listen();
        server.addRequestHandler(EchoHandler.class, String.class, String.class);

        assertDoesNotThrow(options::validate);
        assertEquals(1, options.registration().channels().size());
    }

    @Test
    void clientServerChannelAllowsLocalOnlyRolesWithoutStoreOrManualEndpoint() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addClientServerChannel("orders").client();
        var server = options.addClientServerChannel("orders").server().listen();
        server.addRequestHandler(EchoHandler.class, String.class, String.class);

        assertDoesNotThrow(options::validate);
        assertEquals(1, options.registration().channels().size());
    }

    @Test
    void clientServerChannelRejectsDuplicateClientRole() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").client().connect("inproc://orders");
        options.addClientServerChannel("orders").client();

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelRejectsDuplicateServerRole() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").server().listen();
        options.addClientServerChannel("orders").server().listen();

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerAndRouteMeshChannelNameCollisionIsRejected() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders");

        assertThrows(
                ZLinkConfigurationException.class,
                () -> ZLinkLegacyTopology.addRouteMeshChannel(options, "orders"));
    }

    @Test
    void clientServerRolesAllowDifferentChannelNames() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").client().connect("inproc://orders");
        options.addClientServerChannel("billing").client().connect("inproc://billing");
        options.addClientServerChannel("shipping")
                .server()
                .listen()
                .addRequestHandler(EchoHandler.class, String.class, String.class);
        options.addClientServerChannel("inventory")
                .server()
                .listen()
                .addRequestHandler(EchoHandler.class, String.class, String.class);

        assertDoesNotThrow(options::validate);
    }

    @Test
    void routeMeshAndClientServerChannelNameCollisionIsRejectedInEitherOrder() {
        DefaultZLinkFrameworkOptions routeFirst = new DefaultZLinkFrameworkOptions();
        routeFirst.addRouteMesh("mesh-a").channelName("orders");
        routeFirst.addClientServerChannel("orders").client().connect("inproc://orders");
        assertThrows(ZLinkConfigurationException.class, routeFirst::validate);

        DefaultZLinkFrameworkOptions clientServerFirst = new DefaultZLinkFrameworkOptions();
        clientServerFirst.addClientServerChannel("orders").client().connect("inproc://orders");
        clientServerFirst.addRouteMesh("mesh-a").channelName("orders");
        assertThrows(ZLinkConfigurationException.class, clientServerFirst::validate);
    }

    @Test
    void routeMeshClientWithManualConnectionDoesNotRequireBindEndpoint() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "play");
            channel.enableClient("inproc://play-a");
        }
        ;

        options.validate();
    }

    @Test
    void spotPublisherClientUsesSpotMeshPubSubNode() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var mesh = ZLinkLegacyTopology.addSpotMesh(options, "game");
            {
                var node = mesh;
                node.enablePubSub("inproc://publisher");
            }
            ;
        }
        ;

        options.validate();
        assertEquals("game", options.registration().spotNodes().get(0).meshName());
    }

    @Test
    void spotRouterAndPubSubManualConnectionsMutateRegistrationModel() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        RoutingId nodeRid = RoutingId.from("spot-node-1");

        {
            var mesh = ZLinkLegacyTopology.addSpotMesh(options, "game");
            {
                var node = mesh;
                node.setRoutingId(nodeRid)
                        .enableRouter("inproc://spot-router-bind")
                        .connectRouter("inproc://spot-router-peer");
                node.enablePubSub("inproc://spot-pub-bind");
                node.connectPeerPub("inproc://spot-pub-peer");
            }
            ;
        }
        ;

        options.validate();
        assertEquals(nodeRid, options.registration().spotNodes().get(0).nodeRoutingId());
        assertEquals(
                "inproc://spot-router-peer",
                options.registration()
                        .spotNodes()
                        .get(0)
                        .routerManualConnections()
                        .get(0)
                        .endpoint());
        assertEquals(
                List.of("inproc://spot-pub-peer"),
                options.registration().spotNodes().get(0).pubSubManualConnections());
    }

    @Test
    void spotRouterAndPubSubManualConnectionsRejectBlankEndpoint() {
        DefaultZLinkFrameworkOptions router = new DefaultZLinkFrameworkOptions();
        assertThrows(
                ZLinkConfigurationException.class,
                () -> {
                    var mesh = ZLinkLegacyTopology.addSpotMesh(router, "game");
                    {
                        var node = mesh;
                        node.connectRouter(" ");
                    }
                    ;
                });

        DefaultZLinkFrameworkOptions pubSub = new DefaultZLinkFrameworkOptions();
        assertThrows(
                ZLinkConfigurationException.class,
                () -> {
                    var mesh = ZLinkLegacyTopology.addSpotMesh(pubSub, "game");
                    {
                        var node = mesh;
                        node.connectPeerPub(" ");
                    }
                    ;
                });
    }

    @Test
    void spotNodeRejectsReplacingRoutingId() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var mesh = ZLinkLegacyTopology.addSpotMesh(options, "game");
            {
                var node = mesh;
                node.setRoutingId(RoutingId.from("node-a"));
                assertThrows(
                        ZLinkConfigurationException.class,
                        () -> node.setRoutingId(RoutingId.from("node-b")));
            }
            ;
        }
        ;
    }

    @Test
    void entrySpotIdIsFrameworkIssuedAndStableForTheLifecycle() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var mesh = ZLinkLegacyTopology.addSpotMesh(options, "game");
            {
                var node = mesh;
                node.enableRouter("inproc://entry-router");
            }
            ;
        }
        ;

        options.validate();
        String first = options.registration().spotNodes().get(0).entrySpotId();
        String second = options.registration().spotNodes().get(0).entrySpotId();
        assertEquals(first, second);
        assertTrue(
                first.matches(
                        "game-entry-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}"
                                + "-[89ab][0-9a-f]{3}-[0-9a-f]{12}"));
    }

    @Test
    void entrySpotIdDiffersAcrossRegistrations() {
        DefaultZLinkFrameworkOptions first = new DefaultZLinkFrameworkOptions();
        DefaultZLinkFrameworkOptions second = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addSpotMesh(first, "game");
        ZLinkLegacyTopology.addSpotMesh(second, "game");

        assertTrue(
                !first.registration()
                        .spotNodes()
                        .get(0)
                        .entrySpotId()
                        .equals(second.registration().spotNodes().get(0).entrySpotId()));
    }

    @Test
    void objectServerEntrySpotIdUsesConfiguredRoutingIdPrefix() {
        var registration = new MeshNodeRegistration("game");
        registration.objects().server();
        registration.setRoutingIdPrefix("host-a");

        String entrySpotId = registration.entrySpotId();
        assertTrue(
                entrySpotId.matches(
                        "host-a-entry-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}"
                                + "-[89ab][0-9a-f]{3}-[0-9a-f]{12}"));
        assertEquals(entrySpotId, registration.entrySpotId());
    }

    @Test
    void clientServerChannelClientManualConnectionsAreAcceptedWithoutLocationAutoConnect() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addClientServerChannel("profile").client().connect("inproc://profile-server");

        assertDoesNotThrow(options::validate);
    }

    @Test
    void clientServerChannelServerWithoutListenIsRejectedAtStartup() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addClientServerChannel("profile").server();

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelServerWithoutRequestHandlerIsRejected() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addClientServerChannel("profile").server().listen();
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelRejectsDuplicateRequestHandlerPacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addRequestHandler(EchoHandler.class, String.class, String.class);
            channel.addRequestHandler(EchoHandler.class, String.class, String.class);
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelRejectsMappedGroupAndExplicitRequestDuplicatePacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addHandlerGroup("scanned-request");
            channel.addRequestHandler(EchoHandler.class, String.class, String.class);
        }
        ;

        ZLinkConfigurationException exception =
                assertThrows(ZLinkConfigurationException.class, options::validate);

        assertTrue(
                exception
                        .getMessage()
                        .contains("duplicate client/server request handler packet name"));
    }

    @Test
    void clientServerChannelRejectsDuplicateSendHandlerPacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addSendHandler(SendHandler.class, String.class);
            channel.addSendHandler(SendHandler.class, String.class);
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelServerWithOnlySendHandlerIsAccepted() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addSendHandler(SendHandler.class, String.class);
        }
        ;

        options.validate();
    }

    @Test
    void clientServerChannelServerWithBindIsAccepted() {
        DefaultZLinkFrameworkOptions accepted = new DefaultZLinkFrameworkOptions();
        {
            var channel = accepted.addClientServerChannel("profile").server().listen();
            channel.addRequestHandler(
                    AnnotatedEchoHandler.class, AnnotatedPacket.class, String.class);
        }
        ;

        accepted.validate();
    }

    @Test
    void fanoutChannelPublisherRejectsBlankEndpoint() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        assertThrows(
                ZLinkConfigurationException.class,
                () -> options.addFanoutChannel("events").enablePublisher(" "));
    }

    @Test
    void fanoutChannelPreservesRoutingIdPrefixThroughPublicBuilder() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addFanoutChannel("events")
                .setRoutingIdPrefix("events-publisher")
                .enablePublisher("inproc://events");

        assertDoesNotThrow(options::validate);
    }

    @Test
    void fanoutChannelSubscriberWithoutPeerAcquisitionPathIsRejected() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addFanoutChannel("events");
            channel.enableSubscriber();
            channel.addPublishHandler(EventHandler.class, String.class, "Event");
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void fanoutChannelSubscriberWithoutManualConnectionUsesLocationAutoConnect() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addLocationStore(new ZLinkInMemoryLocationStore());
        {
            var channel = options.addFanoutChannel("events");
            channel.enableSubscriber();
            channel.addPublishHandler(EventHandler.class, String.class, "Event");
        }
        ;

        assertDoesNotThrow(options::validate);
    }

    @Test
    void fanoutChannelSubscriberManualConnectionsAreAcceptedWithoutLocationAutoConnect() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addFanoutChannel("events");
            channel.connect("inproc://events");
            channel.addPublishHandler(EventHandler.class, String.class, "Event");
        }
        ;

        assertDoesNotThrow(options::validate);
    }

    @Test
    void fanoutManualSubscriberRemainsManualWhenLocationStoreIsRegistered() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addLocationStore(new ZLinkInMemoryLocationStore());
        {
            var channel = options.addFanoutChannel("events");
            channel.connect("inproc://events");
            channel.addPublishHandler(EventHandler.class, String.class, "Event");
        }
        ;

        assertDoesNotThrow(options::validate);
    }

    @Test
    void fanoutRejectsAutomaticAndManualSubscriberConfiguration() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addLocationStore(new ZLinkInMemoryLocationStore());
        {
            var channel = options.addFanoutChannel("events");
            channel.enableSubscriber();
            channel.subscriberConnections().connect("inproc://events");
            channel.addPublishHandler(EventHandler.class, String.class, "Event");
        }
        ;

        ZLinkConfigurationException failure =
                assertThrows(ZLinkConfigurationException.class, options::validate);
        assertTrue(failure.getMessage().contains("cannot combine automatic subscriber discovery"));
    }

    @Test
    void fanoutRejectsManualThenAutomaticSubscriberConfiguration() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var channel = options.addFanoutChannel("events");
        channel.connect("inproc://events");
        channel.enableSubscriber();
        channel.addPublishHandler(EventHandler.class, String.class, "Event");

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void fanoutChannelRejectsDuplicatePublishHandlerPacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = options.addFanoutChannel("events");
            channel.connect("inproc://events");
            channel.addPublishHandler(EventHandler.class, String.class, "Event");
            channel.addPublishHandler(EventHandler.class, String.class, "Event");
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void fanoutChannelRejectsMappedGroupAndExplicitPublishDuplicatePacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addFanoutChannel("events");
            channel.connect("inproc://events");
            channel.addHandlerGroup("scanned-publish");
            channel.addPublishHandler(EventHandler.class, String.class);
        }
        ;

        ZLinkConfigurationException exception =
                assertThrows(ZLinkConfigurationException.class, options::validate);

        assertTrue(exception.getMessage().contains("duplicate fanout publish handler packet name"));
    }

    @Test
    void fanoutChannelAcceptsMappedAttributedPublishHandlerLikeDotnet() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addFanoutChannel("events");
            channel.connect("inproc://events");
            channel.addHandlerGroup("scanned-attributed-publish");
        }
        ;

        assertDoesNotThrow(options::validate);
    }

    @Test
    void routeMeshChannelWithoutBindIsRejected() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void routeMeshChannelWithoutPeerAcquisitionPathIsRejected() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
            channel.enableClient();
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void routeMeshChannelClientWithoutManualConnectionUsesLocationAutoConnect() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addLocationStore(new ZLinkInMemoryLocationStore());
        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
            channel.enableClient();
        }
        ;

        assertDoesNotThrow(options::validate);
    }

    @Test
    void routeMeshChannelManualConnectionsAreAcceptedWithoutLocationAutoConnect() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
            channel.enableServer("inproc://route");
            channel.enableClient("inproc://route-peer");
        }
        ;

        assertDoesNotThrow(options::validate);
    }

    @Test
    void routeMeshChannelRejectsDuplicateRequestHandlerPacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
            channel.enableServer("inproc://route");
            channel.enableClient("inproc://route-peer");
            channel.addRequestHandler(RouteEchoHandler.class, String.class, String.class, "Echo");
            channel.addRequestHandler(RouteEchoHandler.class, String.class, String.class, "Echo");
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void routeMeshChannelRejectsMappedGroupAndExplicitRequestDuplicatePacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
            channel.enableServer("inproc://route");
            channel.enableClient("inproc://route");
            channel.addHandlerGroup("scanned-route");
            channel.addRequestHandler(RouteEchoHandler.class, String.class, String.class);
        }
        ;

        ZLinkConfigurationException exception =
                assertThrows(ZLinkConfigurationException.class, options::validate);

        assertTrue(
                exception
                        .getMessage()
                        .contains("duplicate route mesh request handler packet name"));
    }

    @Test
    void routeMeshChannelRejectsDuplicateSendHandlerPacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
            channel.enableServer("inproc://route");
            channel.enableClient("inproc://route-peer");
            channel.addSendHandler(RouteSendHandler.class, String.class);
            channel.addSendHandler(RouteSendHandler.class, String.class);
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void routeMeshChannelRejectsSendAndRequestWithSamePacketName() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        {
            var channel = ZLinkLegacyTopology.addRouteMeshChannel(options, "route");
            channel.enableServer("inproc://route");
            channel.enableClient("inproc://route-peer");
            channel.addSendHandler(RouteSendHandler.class, String.class, "Notify");
            channel.addRequestHandler(RouteEchoHandler.class, String.class, String.class, "Notify");
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void channelDeduplicatesHandlerGroupsLikeDotnet() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addHandlerGroup("scanned-request");
            channel.addHandlerGroup("scanned-request");
        }
        ;

        options.validate();
        assertEquals(
                List.of("scanned-request"),
                options.registration().channels().get(0).handlerGroups());
    }

    @Test
    void channelRejectsUnknownMappedHandlerGroup() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addHandlerGroup("missing-group");
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void fanoutChannelRejectsRequestHandlerGroup() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addFanoutChannel("events");
            channel.connect("inproc://events");
            channel.addHandlerGroup("scanned-request");
        }
        ;

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void clientServerChannelServerWithScannedHandlerGroupIsAccepted() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addHandlerGroup("scanned-request");
        }
        ;

        options.validate();
    }

    @Test
    void clientServerChannelServerWithRepeatedScannedHandlerGroupIsAccepted() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addHandlersFromPackageOf(DefaultZLinkFrameworkOptionsTest.class);
        {
            var channel = options.addClientServerChannel("profile").server().listen();
            channel.addHandlerGroup("scanned-secondary");
        }
        ;

        options.validate();
    }

    @Test
    void streamNodeRejectsMultipleSessionTypes() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        assertThrows(
                ZLinkConfigurationException.class,
                () -> {
                    var stream = options.addStreamNode("gateway");
                    stream.bind("inproc://gateway");
                    stream.registerSession(GameSession.class);
                    stream.registerSession(GameSession.class);
                });
    }

    @Test
    void streamNodesRejectTheSameSessionTypeAcrossOneHost() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addStreamNode("gateway-a")
                .bind("inproc://gateway-a")
                .registerSession(GameSession.class);
        options.addStreamNode("gateway-b")
                .bind("inproc://gateway-b")
                .registerSession(GameSession.class);

        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    @Test
    void streamNodeRejectsBlankTlsServerPaths() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        assertThrows(
                ZLinkConfigurationException.class,
                () -> {
                    var stream = options.addStreamNode("gateway");
                    stream.bind("tls://127.0.0.1:1");
                    stream.setTlsServer("", "server.key");
                });
        assertThrows(
                ZLinkConfigurationException.class,
                () -> {
                    var stream = options.addStreamNode("gateway2");
                    stream.bind("tls://127.0.0.1:2");
                    stream.setTlsServer("server.crt", "");
                });
    }

    @Test
    void streamActorDispatchRequiresConfiguredRouteMesh() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        options.addRouteMesh("game").listen("inproc://play-mesh");
        {
            var stream = options.addStreamNode("gateway");
            stream.bind("inproc://gateway");
            stream.enableActorDispatch();
            stream.registerSession(GameSession.class);
        }

        options.validate();

        DefaultZLinkFrameworkOptions missing = new DefaultZLinkFrameworkOptions();
        {
            var stream = missing.addStreamNode("gateway");
            stream.bind("inproc://gateway");
            stream.enableActorDispatch();
            stream.registerSession(GameSession.class);
        }
        assertThrows(ZLinkConfigurationException.class, missing::validate);
    }

    @Test
    void actorDispatchStreamsUseTheRootCanonicalSessionSealTimeout() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setSessionRelocationSealTimeout(Duration.ofMillis(17));
        options.addRouteMesh("game").listen("inproc://play-mesh");
        {
            var stream = options.addStreamNode("gateway-a");
            stream.bind("inproc://gateway-a");
            stream.enableActorDispatch();
            stream.registerSession(GameSession.class);
        }
        {
            var stream = options.addStreamNode("gateway-b");
            stream.bind("inproc://gateway-b");
            stream.enableActorDispatch();
            stream.registerSession(AlternateGameSession.class);
        }

        assertDoesNotThrow(options::validate);
        assertEquals(
                Duration.ofMillis(17), options.configureLocations().sessionRelocationSealTimeout());
    }

    @Test
    void spotNodeRequiresAtLeastOneBoundCapability() {
        DefaultZLinkFrameworkOptions empty = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addSpotMesh(empty, "empty");
        assertThrows(ZLinkConfigurationException.class, empty::validate);

        DefaultZLinkFrameworkOptions routerWithoutBind = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addSpotMesh(routerWithoutBind, "router")
                .connectRouter("inproc://peer-router");
        assertThrows(ZLinkConfigurationException.class, routerWithoutBind::validate);

        DefaultZLinkFrameworkOptions pubSubWithoutBind = new DefaultZLinkFrameworkOptions();
        ZLinkLegacyTopology.addSpotMesh(pubSubWithoutBind, "pubsub")
                .connectPeerPub("inproc://peer-pub");
        assertThrows(ZLinkConfigurationException.class, pubSubWithoutBind::validate);
    }

    public static final class EchoHandler implements ZLinkRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    @ZLinkPacket("AnnotatedEcho")
    public record AnnotatedPacket(String value) {}

    public static final class AnnotatedEchoHandler
            implements ZLinkRequestHandler<AnnotatedPacket, String> {
        @Override
        public CompletionStage<String> handle(
                AnnotatedPacket request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request.value());
        }
    }

    @ZLinkHandlerGroup("scanned-publish")
    public static final class EventHandler implements ZLinkFanoutHandler<String> {
        @Override
        public CompletionStage<Void> handle(String message, ZLinkPublishMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkHandlerGroup("scanned-attributed-publish")
    public static final class AttributedEventHandler {
        @ZLinkPublish(packetName = "AttributedEvent")
        public CompletionStage<Void> handle(String message, ZLinkPublishMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class SendHandler implements ZLinkSendHandler<String> {
        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkHandlerGroup("scanned-request")
    public static final class ScannedRequestHandler implements ZLinkRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    @ZLinkHandlerGroup("scanned-primary")
    @ZLinkHandlerGroup("scanned-secondary")
    public static final class MultiGroupScannedRequestHandler
            implements ZLinkRequestHandler<Integer, Integer> {
        @Override
        public CompletionStage<Integer> handle(Integer request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class RouteSendHandler implements ZLinkRouteSendHandler<String> {
        @Override
        public CompletionStage<Void> handle(String message, ZLinkRouteMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkHandlerGroup("scanned-route")
    public static final class RouteEchoHandler implements ZLinkRouteRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkRouteMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class TestSpot implements ZLinkSpot<ZLinkActor> {
        @Override
        public ZLinkSpotContext context() {
            return null;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TestFilter implements ZLinkHandlerFilter {
        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            return next.invoke();
        }
    }

    abstract static class TestLocationStore implements ZLinkLocationRepository {}

    public static final class GameSession implements ZLinkSession {
        @Override
        public ZLinkSessionContext context() {
            return null;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class AlternateGameSession implements ZLinkSession {
        @Override
        public ZLinkSessionContext context() {
            return null;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
