package systems.zlink.framework.runtime.binding;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;
import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import java.util.List;

final class ZLinkJavaRawMeshNodeIngressAdmissionTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateCannotEstablishAdmissionOnAReplacementRoute(boolean admittedRoute) throws Exception {
        var rid = RoutingId.from("ingress-peer");
        var local = descriptor(RoutingId.from("ingress-local"), 1);
        var topology = new ZLinkServiceTopologyRegistry(local);
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context);
                var node =
                        ZLinkJavaRawMeshNodeTesting.create(
                                "ingress",
                                port,
                                null,
                                local,
                                topology,
                                java.util.Map.of(),
                                Runnable::run)) {
            // A synthetic Received has route generation zero. The other connection is
            // still admitted in topology while Core delivers a replacement route's record.
            topology.admit(
                    descriptor(rid, 1),
                    admittedRoute ? "0" : "1",
                    ServiceRecord.HELLO_FIELD_NUMBER);
            var update =
                    new ZLinkServiceM6AWireCodec()
                            .encodeAdmission(
                                    ServiceRecord.UPDATE_FIELD_NUMBER, descriptor(rid, 2));
            node.dispatch(
                    new ZLinkJavaRawServicePort.Inbound(
                            rid, null, List.of(update), new Received()));
            assertEquals(
                    admittedRoute ? 2 : 1,
                    topology.peer(rid).orElseThrow().descriptor().descriptorRevision());
            assertEquals(
                    admittedRoute ? "0" : "1", topology.peer(rid).orElseThrow().connectionId());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {ServiceRecord.HELLO_FIELD_NUMBER, ServiceRecord.ADMIT_FIELD_NUMBER})
    void endedRouteHandshakeCannotRestoreAdmission(int command) throws Exception {
        var rid = RoutingId.from("ingress-peer");
        var local = descriptor(RoutingId.from("ingress-local"), 1);
        var topology = new ZLinkServiceTopologyRegistry(local);
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context);
                var router = port.openRouter(local.nodeRoutingId(), true);
                var node =
                        ZLinkJavaRawMeshNodeTesting.create(
                                "ingress",
                                port,
                                router,
                                local,
                                topology,
                                java.util.Map.of(),
                                Runnable::run);
                var remote = new ZLinkJavaRawServicePort(context)) {
            var endpoint = "inproc://ended-admission-" + java.util.UUID.randomUUID();
            router.bind(endpoint);
            var peer = remote.openRouter(rid);
            peer.connect(endpoint);
            remote.send(
                            peer,
                            local.nodeRoutingId(),
                            List.of(
                                    new ZLinkServiceM6AWireCodec()
                                            .encodeAdmission(command, descriptor(rid, 1))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            ZLinkJavaRawServicePort.Inbound inbound;
            do {
                assertTrue(port.waitForReadable(router, java.time.Duration.ofSeconds(2)));
                inbound = port.receiveNow(router);
                assertNotNull(inbound);
                if (inbound.frames().getFirst().length != 0) break;
                inbound.close();
            } while (true);
            try (var retained = inbound) {
                node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
                peer.close();
                long deadline = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
                do {
                    assertTrue(System.nanoTime() < deadline, "selected route must end");
                    port.waitForReady(router, java.time.Duration.ofMillis(10));
                    node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
                } while (!node.selectedRoutes.isEmpty());
                // Core ROUTER §10.1 permits buffered records after a selected pipe ends.
                // Receipt is not selection, so a pending handshake cannot restore admission.
                node.dispatch(retained);
                assertTrue(topology.peer(rid).isEmpty());
                assertNull(
                        ((systems.zlink.framework.runtime.internal.service
                                                .ZLinkServiceLivenessRegistry)
                                        node.liveness)
                                .connection(rid));
                assertFalse(node.helloExchanges.containsKey(rid));
            }
        }
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid, long revision) {
        return new ZLinkServiceNodeDescriptor(
                "ingress",
                rid,
                1,
                revision,
                "inproc://" + rid,
                List.of(),
                ZLinkServiceNodeDescriptor.State.SERVING,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                1,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                1,
                1,
                0,
                0,
                0);
    }
}
