package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.monitoring.ZLinkClientServerStatus;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.testsupport.ZLinkTestPorts;
import systems.zlink.framework.testsupport.ZLinkTestRepeat;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

/**
 * Contract tests for ClientServer single-DEALER-per-channel conversion (spec
 * 03-client-server-channel, 01-submit-and-completion §10.1/§11, 01-runtime-monitoring §5).
 */
final class ZLinkClientServerSingleDealerTest {
    public record EchoReq(String text) {}

    public record EchoRes(String text) {}

    public record PingNotice(String text) {}

    public static final class EchoHandler implements ZLinkRequestHandler<EchoReq, EchoRes> {
        static volatile String tag = "srv";
        static volatile CountDownLatch holdGate;
        static final AtomicInteger handled = new AtomicInteger();

        @Override
        public java.util.concurrent.CompletionStage<EchoRes> handle(
                EchoReq request, ZLinkMessageContext context) {
            handled.incrementAndGet();
            CountDownLatch gate = holdGate;
            if (gate != null) {
                try {
                    gate.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return CompletableFuture.completedFuture(new EchoRes(tag + ":" + request.text()));
        }
    }

    public static final class TagBHandler implements ZLinkRequestHandler<EchoReq, EchoRes> {
        @Override
        public java.util.concurrent.CompletionStage<EchoRes> handle(
                EchoReq request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new EchoRes("B:" + request.text()));
        }
    }

    public static final class PingHandler implements ZLinkSendHandler<PingNotice> {
        static volatile CountDownLatch received;

        @Override
        public java.util.concurrent.CompletionStage<Void> handle(
                PingNotice message, ZLinkMessageContext context) {
            CountDownLatch latch = received;
            if (latch != null) {
                latch.countDown();
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class LargeSendHandler implements ZLinkSendHandler<byte[]> {
        static volatile AtomicReference<byte[]> received;
        static volatile CountDownLatch latch;

        @Override
        public java.util.concurrent.CompletionStage<Void> handle(
                byte[] message, ZLinkMessageContext context) {
            AtomicReference<byte[]> target = received;
            if (target != null) {
                target.set(message);
            }
            CountDownLatch done = latch;
            if (done != null) {
                done.countDown();
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class LargeEchoHandler implements ZLinkRequestHandler<byte[], byte[]> {
        static volatile AtomicReference<byte[]> received;
        static volatile byte[] reply;

        @Override
        public java.util.concurrent.CompletionStage<byte[]> handle(
                byte[] request, ZLinkMessageContext context) {
            AtomicReference<byte[]> target = received;
            if (target != null) {
                target.set(request);
            }
            return CompletableFuture.completedFuture(reply);
        }
    }

    @Test
    void singleDealerPerChannelSendsNoFrameworkControlTrafficOnWire() throws Exception {
        try (Context ctx = Zlink.createContext();
                RouterSocket routerA = ctx.createRouterSocket();
                RouterSocket routerB = ctx.createRouterSocket();
                Poller poller = Zlink.createPoller()) {
            routerA.setRoutingId(RoutingId.from("raw-a"));
            routerB.setRoutingId(RoutingId.from("raw-b"));
            routerA.bind("tcp://127.0.0.1:*");
            routerB.bind("tcp://127.0.0.1:*");
            String epA = routerA.options().lastEndpoint();
            String epB = routerB.options().lastEndpoint();
            poller.add(
                    routerA,
                    1L,
                    PollEventFlags.POLLIN,
                    PollEventFlags.POLLOUT,
                    PollEventFlags.POLLCOMPLETION);
            poller.add(
                    routerB,
                    2L,
                    PollEventFlags.POLLIN,
                    PollEventFlags.POLLOUT,
                    PollEventFlags.POLLCOMPLETION);

            DefaultZLinkFrameworkOptions clientOpts = new DefaultZLinkFrameworkOptions();
            clientOpts.addClientServerChannel("work").client().connect(epA).connect(epB);

            try (ZLinkFrameworkRuntime client = start(clientOpts)) {
                awaitStatus(client, "work", st -> st.readyTargetCount() == 2);
                List<RoutingId> seenClientRids = new ArrayList<>();
                List<Integer> seenKinds = new ArrayList<>();
                int routerACount = 0;
                int routerBCount = 0;
                PollEvents events = new PollEvents(8);

                for (int i = 0; i < 6; i++) {
                    CompletableFuture<EchoRes> future =
                            client.client()
                                    .requestToChannel("work", new EchoReq("m" + i))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(EchoRes.class)
                                    .toCompletableFuture();
                    boolean replied = false;
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (!replied && System.nanoTime() < deadline) {
                        int n = poller.wait(events, Duration.ofMillis(20));
                        for (int e = 0; e < n; e++) {
                            boolean isRouterA = events.slot(e) == 1L;
                            RouterSocket r = isRouterA ? routerA : routerB;
                            try (Received recv = new Received()) {
                                if (!r.recv(recv, RecvFlags.DONT_WAIT)) continue;
                                byte kind = recv.singlePartOrThrow().dataBuffer().get(0);
                                seenKinds.add((int) kind);
                                seenClientRids.add(recv.getRoutingId().orElseThrow());
                                if (isRouterA) {
                                    routerACount++;
                                } else {
                                    routerBCount++;
                                }
                                var dec =
                                        ZLinkChannelEnvelope.decodeRecord(
                                                List.of(recv.singlePartOrThrow()), false);
                                List<Message> replyParts =
                                        ZLinkChannelEnvelope.encodeRecord(
                                                ZLinkChannelEnvelope.reply(dec.header()),
                                                Message.from("{\"text\":\"ok\"}"));
                                try {
                                    recv.reply().message(replyParts.getFirst()).submit();
                                } finally {
                                    Message.closeAll(replyParts);
                                }
                                replied = true;
                            } catch (Exception ignored) {
                            }
                        }
                    }
                    assertTrue(replied, "raw router must receive request #" + i);
                    assertEquals("ok", future.get(3, TimeUnit.SECONDS).text());
                }

                // Every frame received on wire must be CHANNEL (0x02), never SERVICE (0x01) hello.
                assertEquals(6, seenKinds.size());
                assertTrue(seenKinds.stream().allMatch(k -> k == ZLinkRecordCodec.CHANNEL));
                // Both routers must have received requests so single-DEALER identity is actually
                // tested across two distinct server connections.
                assertTrue(
                        routerACount > 0 && routerBCount > 0,
                        "both routerA and routerB must receive requests (a="
                                + routerACount
                                + ", b="
                                + routerBCount
                                + ")");
                // One DEALER per channel => all connections share the exact same client RoutingId.
                assertEquals(1, Set.copyOf(seenClientRids).size());
            }
        }
    }

    @Test
    void manualAndAutomaticSameEndpointWithDifferentNotationDeduplicatesToOneConnection()
            throws Exception {
        EchoHandler.tag = "A";
        EchoHandler.holdGate = null;
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();

        DefaultZLinkFrameworkOptions srvAOpts = new DefaultZLinkFrameworkOptions();
        srvAOpts.addLocationStore(store);
        srvAOpts.addClientServerChannel("dedup")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

        DefaultZLinkFrameworkOptions srvBOpts = new DefaultZLinkFrameworkOptions();
        srvBOpts.addLocationStore(store);
        srvBOpts.addClientServerChannel("dedup")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(TagBHandler.class, EchoReq.class, EchoRes.class);

        try (ZLinkFrameworkRuntime srvA = start(srvAOpts);
                ZLinkFrameworkRuntime srvB = start(srvBOpts)) {
            String epA = srvA.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "dedup").endpoint();
            int colon = epA.lastIndexOf(':');
            String altNotation = "TCP://127.0.0.1:0" + epA.substring(colon + 1) + "/";

            DefaultZLinkFrameworkOptions clientOpts = new DefaultZLinkFrameworkOptions();
            clientOpts.addLocationStore(store);
            clientOpts.configureLocations().setPollingInterval(Duration.ofMillis(50));
            clientOpts.addClientServerChannel("dedup").client().connect(altNotation);

            try (ZLinkFrameworkRuntime client = start(clientOpts)) {
                ZLinkClientServerClientRuntime clientRuntime =
                        ZLinkFrameworkRuntimeTestAccess.channels(client)
                                .clientServerClientRuntime("dedup");
                awaitCondition(
                        () -> {
                            ZLinkClientServerStatus status =
                                    client.clientServerRuntime().snapshot("dedup");
                            return clientRuntime.connectedEndpointCount() == 2
                                    && status.targets().size() == 2
                                    && status.targets().stream()
                                            .allMatch(
                                                    target ->
                                                            target.state() == ZLinkPeerState.READY
                                                                    && target.weight() > 0);
                        },
                        Duration.ofSeconds(30),
                        "expected automatic discovery alongside manual endpoint, deduplicated to 2"
                                + " READY connections");

                // Confirm requests reach BOTH server A (manual+auto dedup) and server B (auto
                // only).
                boolean sawA = false;
                boolean sawB = false;
                for (int i = 0; i < 40 && !(sawA && sawB); i++) {
                    String res =
                            client.client()
                                    .requestToChannel("dedup", new EchoReq("p"))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(EchoRes.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS)
                                    .text();
                    if (res.startsWith("A:")) sawA = true;
                    if (res.startsWith("B:")) sawB = true;
                }
                assertTrue(sawA, "requests must reach server A");
                assertTrue(sawB, "requests must reach server B via automatic discovery");
                assertEquals(2, clientRuntime.connectedEndpointCount());
            }
        }
    }

    @ZLinkTestRepeat.RepeatTest(10)
    void automaticChannelShutdown() throws Exception {
        EchoHandler.tag = "DRAIN";
        CountDownLatch replyGate = new CountDownLatch(1);
        EchoHandler.holdGate = replyGate;
        EchoHandler.handled.set(0);
        int port = ZLinkTestPorts.unused();
        String endpoint = "tcp://127.0.0.1:" + port;
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions serverOptions = new DefaultZLinkFrameworkOptions();
        serverOptions.addLocationStore(store);
        serverOptions
                .addClientServerChannel("drain-remove")
                .server()
                .setBindHost("127.0.0.1")
                .listen(port)
                .setWeight(100)
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

        ZLinkFrameworkRuntime server = start(serverOptions);
        try {
            DefaultZLinkFrameworkOptions clientOptions = new DefaultZLinkFrameworkOptions();
            clientOptions.addLocationStore(store);
            clientOptions.configureLocations().setPollingInterval(Duration.ofMillis(30));
            clientOptions.addClientServerChannel("drain-remove").client();
            try (ZLinkFrameworkRuntime client = start(clientOptions)) {
                ZLinkClientServerClientRuntime clientRuntime =
                        ZLinkFrameworkRuntimeTestAccess.channels(client)
                                .clientServerClientRuntime("drain-remove");
                awaitCondition(
                        () -> clientRuntime.connectedEndpointCount() == 1,
                        Duration.ofSeconds(5),
                        "client must connect to the stored server descriptor");

                var request =
                        client.client()
                                .requestToChannel("drain-remove", new EchoReq("final"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(EchoRes.class)
                                .toCompletableFuture();
                awaitCondition(
                        () -> EchoHandler.handled.get() > 0,
                        Duration.ofSeconds(3),
                        "server must admit the request before shutdown");

                ZLinkFrameworkRuntime closingServer = server;
                CompletableFuture<Void> close = CompletableFuture.runAsync(closingServer::close);
                awaitStatus(
                        client,
                        "drain-remove",
                        status ->
                                status.targets().size() == 1
                                        && status.targets().getFirst().weight() == 0);

                ZLinkProviderLocationRepository repository =
                        new ZLinkProviderLocationRepository(store);
                var descriptor =
                        repository
                                .listClientServers(
                                        "drain-remove",
                                        new systems.zlink.framework.locations.ZLinkPageRequest(
                                                32, null))
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .items()
                                .stream()
                                .filter(row -> row.endpoint().equals(endpoint))
                                .findFirst()
                                .orElseThrow();
                assertEquals(
                        ZLinkLocationWriteStatus.STORED,
                        repository
                                .removeClientServer(
                                        new systems.zlink.framework.runtime.internal.locations
                                                .ZLinkClientServerServerDescriptorKey(
                                                "drain-remove", descriptor.serverRid()),
                                        new ZLinkLocationOwnerToken(
                                                descriptor.ownerId(), descriptor.leaseGeneration()))
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                awaitCondition(
                        () -> {
                            try {
                                var remaining =
                                        repository
                                                .listClientServers(
                                                        "drain-remove",
                                                        new systems.zlink.framework.locations
                                                                .ZLinkPageRequest(32, null))
                                                .toCompletableFuture()
                                                .get(3, TimeUnit.SECONDS)
                                                .items();
                                return remaining.stream()
                                                .noneMatch(row -> row.endpoint().equals(endpoint))
                                        && clientRuntime.connectedEndpointCount() == 1
                                        && client
                                                .clientServerRuntime()
                                                .snapshot("drain-remove")
                                                .targets()
                                                .stream()
                                                .anyMatch(target -> target.weight() == 0);
                            } catch (Exception failure) {
                                throw new AssertionError(failure);
                            }
                        },
                        Duration.ofSeconds(3),
                        "client must reconcile the removed descriptor while retaining its drained"
                                + " connection");
                clientRuntime.replaceAutomaticDescriptors(List.of());
                assertEquals(
                        1,
                        clientRuntime.connectedEndpointCount(),
                        "empty automatic descriptor reconcile must keep the weight-0 draining"
                                + " connection");
                replyGate.countDown();

                assertEquals("DRAIN:final", request.get(5, TimeUnit.SECONDS).text());
                close.get(5, TimeUnit.SECONDS);
                server = null;
                awaitCondition(
                        () -> clientRuntime.connectedEndpointCount() == 0,
                        Duration.ofSeconds(3),
                        "removed registration must be forgotten after disconnect");

                try (ServerSocket listener = new ServerSocket()) {
                    listener.bind(new InetSocketAddress("127.0.0.1", port));
                    listener.setSoTimeout(500);
                    assertEquals(
                            0,
                            clientRuntime.connectedEndpointCount(),
                            "same-port listener must not trigger Core reconnect without a"
                                    + " descriptor");
                    assertThrows(
                            SocketTimeoutException.class,
                            () -> {
                                try (Socket ignored = listener.accept()) {
                                    // A Core reconnect attempt is a test failure; close the
                                    // accepted socket.
                                }
                            },
                            "Core must not attempt to reconnect to the same port without a"
                                    + " descriptor");
                }
            }
        } finally {
            replyGate.countDown();
            EchoHandler.holdGate = null;
            if (server != null) server.close();
        }
    }

    @ZLinkTestRepeat.RepeatTest(10)
    void automaticChannelMembership() throws Exception {
        EchoHandler.tag = "LEASE-A";
        EchoHandler.holdGate = null;
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions serverAOptions = new DefaultZLinkFrameworkOptions();
        serverAOptions
                .addClientServerChannel("lease-expiry")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .setWeight(100)
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);
        DefaultZLinkFrameworkOptions serverBOptions = new DefaultZLinkFrameworkOptions();
        serverBOptions
                .addClientServerChannel("lease-expiry")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .setWeight(100)
                .addRequestHandler(TagBHandler.class, EchoReq.class, EchoRes.class);

        try (ZLinkFrameworkRuntime serverA = start(serverAOptions);
                ZLinkFrameworkRuntime serverB = start(serverBOptions)) {
            String endpointA =
                    serverA.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "lease-expiry")
                            .endpoint();
            String endpointB =
                    serverB.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "lease-expiry")
                            .endpoint();
            ZLinkProviderLocationRepository repository = new ZLinkProviderLocationRepository(store);
            var ownerA =
                    (systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed)
                            repository
                                    .claimOwnerLease("lease-owner-a", Duration.ofSeconds(30))
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
            var ownerB =
                    (systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed)
                            repository
                                    .claimOwnerLease("lease-owner-b", Duration.ofSeconds(30))
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
            repository
                    .updateClientServer(
                            new ZLinkClientServerServerDescriptor(
                                    "lease-expiry",
                                    RoutingId.from("lease-server-a"),
                                    1,
                                    1,
                                    endpointA,
                                    100,
                                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState
                                            .SERVING,
                                    "default",
                                    ownerA.token().ownerId(),
                                    ownerA.token().leaseGeneration(),
                                    Instant.now()),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            repository
                    .updateClientServer(
                            new ZLinkClientServerServerDescriptor(
                                    "lease-expiry",
                                    RoutingId.from("lease-server-b"),
                                    1,
                                    1,
                                    endpointB,
                                    100,
                                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState
                                            .SERVING,
                                    "default",
                                    ownerB.token().ownerId(),
                                    ownerB.token().leaseGeneration(),
                                    Instant.now()),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);

            DefaultZLinkFrameworkOptions clientOptions = new DefaultZLinkFrameworkOptions();
            clientOptions.addLocationStore(store);
            clientOptions.configureLocations().setPollingInterval(Duration.ofMillis(30));
            clientOptions.addClientServerChannel("lease-expiry").client();
            try (ZLinkFrameworkRuntime client = start(clientOptions)) {
                ZLinkClientServerClientRuntime clientRuntime =
                        ZLinkFrameworkRuntimeTestAccess.channels(client)
                                .clientServerClientRuntime("lease-expiry");
                awaitCondition(
                        () -> {
                            ZLinkClientServerStatus status =
                                    client.clientServerRuntime().snapshot("lease-expiry");
                            return clientRuntime.connectedEndpointCount() == 2
                                    && status.targets().size() == 2
                                    && status.targets().stream()
                                            .allMatch(
                                                    target ->
                                                            target.state() == ZLinkPeerState.READY
                                                                    && target.weight() > 0);
                        },
                        Duration.ofSeconds(5),
                        "both real Core connections must be READY with positive weight before owner"
                                + " lease removal");

                assertEquals(
                        systems.zlink.framework.runtime.internal.locations
                                .ZLinkOwnerLeaseReleaseResult.RELEASED,
                        repository
                                .releaseOwnerLease(ownerA.token())
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                assertInstanceOf(
                        systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing
                                .class,
                        repository
                                .readOwnerLease(ownerA.token().ownerId())
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                assertInstanceOf(
                        systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewStale
                                .class,
                        repository
                                .renewOwnerLease(ownerA.token(), Duration.ofSeconds(30))
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(
                                        new ZLinkStoreKey(
                                                "client-server\0lease-expiry\0"
                                                        + RoutingId.from("lease-server-a").toHex()),
                                        () -> false)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS),
                        "released owner lease must leave the raw descriptor row in the Store");
                awaitCondition(
                        () -> clientRuntime.connectedEndpointCount() == 1,
                        Duration.ofSeconds(5),
                        "missing owner lease must remove the positive-weight automatic endpoint");
                EchoRes response =
                        client.client()
                                .requestToChannel("lease-expiry", new EchoReq("remaining"))
                                .timeout(Duration.ofSeconds(3))
                                .submit(EchoRes.class)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS);
                assertEquals("B:remaining", response.text());
            }
        }
    }

    @Test
    void sameProcessLoopbackManualEndpointMergesOnlyMatchingAddressFamilyAndUsesManualAddress()
            throws Exception {
        // Spec 03-client-server-channel §3.1:172-175 unit checks (no DNS lookup).
        assertTrue(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://0.0.0.0:7200", "tcp://localhost:7200"));
        assertTrue(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://0.0.0.0:7200", "tcp://127.0.0.1:7200"));
        assertTrue(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://[::]:7200", "tcp://[::1]:7200"));
        assertTrue(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://[::]:7200", "tcp://localhost:7200"));
        // Cross-family numeric loopback literals must NOT merge.
        assertFalse(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://127.0.0.1:7200", "tcp://[::1]:7200"));
        assertFalse(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://[::1]:7200", "tcp://127.0.0.1:7200"));
        // Non-loopback specific IP must NOT merge with localhost.
        assertFalse(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://10.0.0.5:7200", "tcp://localhost:7200"));
        // Different port must NOT merge.
        assertFalse(
                ZLinkClientServerClientRuntime.mergesSameProcessLoopback(
                        "tcp://0.0.0.0:7200", "tcp://localhost:7201"));

        int port = ZLinkTestPorts.unused();
        DefaultZLinkFrameworkOptions opts = new DefaultZLinkFrameworkOptions();
        opts.addClientServerChannel("local")
                .server()
                .setBindHost("0.0.0.0")
                .listen(port)
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);
        opts.addClientServerChannel("local").client().connect("tcp://localhost:" + port);

        EchoHandler.tag = "L";
        EchoHandler.holdGate = null;
        try (ZLinkFrameworkRuntime runtime = start(opts)) {
            ZLinkClientServerClientRuntime clientRuntime =
                    ZLinkFrameworkRuntimeTestAccess.channels(runtime)
                            .clientServerClientRuntime("local");
            assertEquals(
                    Set.of("tcp://localhost:" + port), clientRuntime.connectedEndpointsSnapshot());
            EchoRes reply =
                    runtime.client()
                            .requestToChannel("local", new EchoReq("hi"))
                            .timeout(Duration.ofSeconds(3))
                            .submit(EchoRes.class)
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            assertEquals("L:hi", reply.text());
        }
    }

    @Test
    void allZeroWeightServersWaitUntilPositiveWeightOrDeadline() throws Exception {
        EchoHandler.tag = "Z";
        EchoHandler.holdGate = null;
        PingHandler.received = new CountDownLatch(1);

        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.addClientServerChannel("zero")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .setWeight(0)
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class)
                .addSendHandler(PingHandler.class, PingNotice.class);

        try (ZLinkFrameworkRuntime srv = start(srvOpts)) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "zero").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("zero").client().connect(ep);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(
                        cli,
                        "zero",
                        st ->
                                st.readyTargetCount() == 1
                                        && st.targets().size() == 1
                                        && st.targets().getFirst().weight() == 0);

                // Weight 0 must WAIT and expire with DEADLINE_EXCEEDED, never immediate
                // UNAVAILABLE.
                long startNanos = System.nanoTime();
                CompletionException timeoutEx =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        cli.client()
                                                .requestToChannel("zero", new EchoReq("expire"))
                                                .timeout(Duration.ofMillis(250))
                                                .submit(EchoRes.class)
                                                .toCompletableFuture()
                                                .join());
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, timeoutEx.getCause())
                                .kind());
                assertTrue(elapsedMs >= 180, "must wait for deadline, elapsedMs=" + elapsedMs);

                // Submit pending send + request while weight == 0, then flip to weight 100.
                CompletableFuture<Void> pendingSend =
                        cli.client()
                                .sendToChannel("zero", new PingNotice("wake"))
                                .submit()
                                .toCompletableFuture();
                CompletableFuture<EchoRes> pendingReq =
                        cli.client()
                                .requestToChannel("zero", new EchoReq("wake"))
                                .timeout(Duration.ofSeconds(3))
                                .submit(EchoRes.class)
                                .toCompletableFuture();
                Thread.sleep(100);
                assertFalse(pendingReq.isDone(), "request must wait while weight == 0");

                srv.channelRuntimeOptions()
                        .clientServerChannel("zero")
                        .configureServerSocket()
                        .weight(100);
                pendingSend.get(3, TimeUnit.SECONDS);
                assertTrue(PingHandler.received.await(3, TimeUnit.SECONDS));
                assertEquals("Z:wake", pendingReq.get(3, TimeUnit.SECONDS).text());
            }
        }
    }

    @Test
    void pausedServerIsBypassedWhileBothServersAreReady() throws Exception {
        try (Context ctx = Zlink.createContext();
                RouterSocket routerA = ctx.createRouterSocket()) {
            routerA.setRoutingId(RoutingId.from("paused-a"));
            routerA.bind("tcp://127.0.0.1:*");
            var options = new DefaultZLinkFrameworkOptions();
            options.addClientServerChannel("pause")
                    .client()
                    .connect(routerA.options().lastEndpoint());
            options.addClientServerChannel("pause")
                    .server()
                    .setBindHost("127.0.0.1")
                    .listen()
                    .setWeight(0)
                    .addRequestHandler(TagBHandler.class, EchoReq.class, EchoRes.class);

            try (var runtime = start(options)) {
                awaitStatus(
                        runtime,
                        "pause",
                        st ->
                                st.readyTargetCount() == 2
                                        && st.isReady()
                                        && st.targets().stream().anyMatch(t -> t.weight() == 0));
                var dealer =
                        ZLinkFrameworkRuntimeTestAccess.channels(runtime)
                                .clientServerClientRuntime("pause")
                                .dealer();
                routerA.options().receiveFlowState(ReceiveFlowState.PAUSED);
                // Only A is eligible. A small probe waits once the DEALER sees PAUSED.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (true) {
                    assertTrue(System.nanoTime() < deadline, "DEALER did not observe PAUSED");
                    try (Message probe = Message.from("probe")) {
                        var admission = dealer.sendDirect(probe);
                        if (!ZLinkOneWayCalls.isImmediateAdmission(admission)) {
                            assertTrue(admission.toCompletableFuture().cancel(false));
                            break;
                        }
                    }
                    Thread.sleep(10);
                }
                runtime.channelRuntimeOptions()
                        .clientServerChannel("pause")
                        .configureServerSocket()
                        .weight(100);
                awaitStatus(
                        runtime,
                        "pause",
                        st ->
                                st.readyTargetCount() == 2
                                        && st.targets().stream().allMatch(t -> t.weight() == 100));
                for (int i = 0; i < 10; i++) {
                    EchoRes reply =
                            runtime.client()
                                    .requestToChannel("pause", new EchoReq("r" + i))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(EchoRes.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
                    assertEquals("B:r" + i, reply.text());
                }
            }
        }
    }

    @Test
    void pausedOrFullServerIsBypassedImmediatelyToHealthyServer() throws Exception {
        DefaultZLinkFrameworkOptions srvBOpts = new DefaultZLinkFrameworkOptions();
        srvBOpts.addClientServerChannel("bypass")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .setWeight(0)
                .addRequestHandler(TagBHandler.class, EchoReq.class, EchoRes.class);

        try (Context ctx = Zlink.createContext();
                RouterSocket routerA = ctx.createRouterSocket();
                ZLinkFrameworkRuntime srvB = start(srvBOpts)) {
            routerA.setRoutingId(RoutingId.from("blocked-a"));
            routerA.options().recvHwm(1);
            routerA.options().peerWeight(100);
            routerA.bind("tcp://127.0.0.1:*");
            String epA = routerA.options().lastEndpoint();
            String epB = srvB.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "bypass").endpoint();

            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("bypass").client().connect(epA).connect(epB);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(
                        cli,
                        "bypass",
                        st ->
                                st.readyTargetCount() == 2
                                        && st.targets().stream().anyMatch(t -> t.weight() == 0)
                                        && st.targets().stream().anyMatch(t -> t.weight() == 100));

                // Only the unread A can accept sends. Ignore transient stalls as TCP drains.
                var dealer =
                        ZLinkFrameworkRuntimeTestAccess.channels(cli)
                                .clientServerClientRuntime("bypass")
                                .dealer();
                byte[] payload = new byte[64 * 1024];
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (true) {
                    assertTrue(System.nanoTime() < deadline, "A never backpressured the DEALER");
                    try (Message probe = Message.from(payload)) {
                        var admission = dealer.sendDirect(probe);
                        if (ZLinkOneWayCalls.isImmediateAdmission(admission)) {
                            continue;
                        }
                        var pending = admission.toCompletableFuture();
                        try {
                            pending.get(100, TimeUnit.MILLISECONDS);
                        } catch (TimeoutException stillPending) {
                            assertTrue(pending.cancel(false));
                            break;
                        }
                    }
                }

                srvB.channelRuntimeOptions()
                        .clientServerChannel("bypass")
                        .configureServerSocket()
                        .weight(100);
                awaitStatus(
                        cli,
                        "bypass",
                        st ->
                                st.readyTargetCount() == 2
                                        && st.targets().stream().allMatch(t -> t.weight() == 100));
                for (int i = 0; i < 10; i++) {
                    EchoRes reply =
                            cli.client()
                                    .requestToChannel("bypass", new EchoReq("r" + i))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(EchoRes.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
                    assertEquals("B:r" + i, reply.text());
                }
                while (true) {
                    try (Received observed = new Received()) {
                        if (!routerA.recv(observed, RecvFlags.DONT_WAIT)) break;
                        assertArrayEquals(payload, observed.singlePartOrThrow().toByteArray());
                    }
                }
            }
        }
    }

    @Test
    void singleServerDisconnectFailsOnlyThatServersInflightRequestAsUnavailable() throws Exception {
        try (Context ctx = Zlink.createContext();
                RouterSocket routerA = ctx.createRouterSocket();
                RouterSocket routerB = ctx.createRouterSocket();
                Poller poller = Zlink.createPoller()) {
            routerA.setRoutingId(RoutingId.from("disc-a"));
            routerB.setRoutingId(RoutingId.from("disc-b"));
            routerA.bind("tcp://127.0.0.1:*");
            routerB.bind("tcp://127.0.0.1:*");
            String epA = routerA.options().lastEndpoint();
            String epB = routerB.options().lastEndpoint();
            poller.add(
                    routerA,
                    1L,
                    PollEventFlags.POLLIN,
                    PollEventFlags.POLLOUT,
                    PollEventFlags.POLLCOMPLETION);
            poller.add(
                    routerB,
                    2L,
                    PollEventFlags.POLLIN,
                    PollEventFlags.POLLOUT,
                    PollEventFlags.POLLCOMPLETION);

            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("disc").client().connect(epA).connect(epB);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(cli, "disc", st -> st.readyTargetCount() == 2);

                CompletableFuture<EchoRes> f1 =
                        cli.client()
                                .requestToChannel("disc", new EchoReq("one"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(EchoRes.class)
                                .toCompletableFuture();
                CompletableFuture<EchoRes> f2 =
                        cli.client()
                                .requestToChannel("disc", new EchoReq("two"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(EchoRes.class)
                                .toCompletableFuture();

                Received recA = null;
                Received recB = null;
                PollEvents events = new PollEvents(8);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while ((recA == null || recB == null) && System.nanoTime() < deadline) {
                    int n = poller.wait(events, Duration.ofMillis(20));
                    for (int i = 0; i < n; i++) {
                        if (events.slot(i) == 1L && recA == null) {
                            Received candidate = new Received();
                            if (routerA.recv(candidate, RecvFlags.DONT_WAIT)) {
                                recA = candidate;
                            } else {
                                candidate.close();
                            }
                        } else if (events.slot(i) == 2L && recB == null) {
                            Received candidate = new Received();
                            if (routerB.recv(candidate, RecvFlags.DONT_WAIT)) {
                                recB = candidate;
                            } else {
                                candidate.close();
                            }
                        }
                    }
                }
                assertNotNull(recA, "router A must receive one request");
                assertNotNull(recB, "router B must receive one request");

                var headerB =
                        ZLinkChannelEnvelope.decodeRecord(List.of(recB.singlePartOrThrow()), false)
                                .header();
                String payloadA =
                        StandardCharsets.UTF_8
                                .decode(
                                        ZLinkChannelEnvelope.decodeRecord(
                                                        List.of(recA.singlePartOrThrow()), false)
                                                .payload()
                                                .duplicate())
                                .toString();
                CompletableFuture<EchoRes> reqOnA = payloadA.contains("one") ? f1 : f2;
                CompletableFuture<EchoRes> reqOnB = payloadA.contains("one") ? f2 : f1;

                // Close router A without replying => A's in-flight request fails with UNAVAILABLE.
                recA.close();
                poller.remove(routerA);
                routerA.close();

                CompletionException exA =
                        assertThrows(
                                CompletionException.class,
                                () -> reqOnA.orTimeout(3, TimeUnit.SECONDS).join());
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(ZLinkFrameworkException.class, exA.getCause()).kind());

                // Router B replies normally => B's in-flight request succeeds.
                List<Message> replyB =
                        ZLinkChannelEnvelope.encodeRecord(
                                ZLinkChannelEnvelope.reply(headerB),
                                Message.from("{\"text\":\"from-B\"}"));
                try {
                    recB.reply().message(replyB.getFirst()).submit();
                } finally {
                    Message.closeAll(replyB);
                    recB.close();
                }
                assertEquals("from-B", reqOnB.get(3, TimeUnit.SECONDS).text());
            }
        }
    }

    @Test
    void oversizedSendAndRequestFailWithRejectedViaCoreMaxMessageSize() throws Exception {
        EchoHandler.tag = "S";
        EchoHandler.holdGate = null;

        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.addClientServerChannel("sized")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class)
                .addSendHandler(PingHandler.class, PingNotice.class);
        srvOpts.registration().channels().getFirst().serverSocketOptions().maxMessageSize(512);

        try (ZLinkFrameworkRuntime srv = start(srvOpts)) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "sized").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("sized").client().connect(ep);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(cli, "sized", ZLinkClientServerStatus::isReady);

                String large = "x".repeat(2048);
                CompletionException sendEx =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        cli.client()
                                                .sendToChannel("sized", new PingNotice(large))
                                                .submit()
                                                .toCompletableFuture()
                                                .join());
                assertEquals(
                        ZLinkFrameworkErrorKind.REJECTED,
                        assertInstanceOf(ZLinkFrameworkException.class, sendEx.getCause()).kind());

                CompletionException reqEx =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        cli.client()
                                                .requestToChannel("sized", new EchoReq(large))
                                                .timeout(Duration.ofSeconds(3))
                                                .submit(EchoRes.class)
                                                .toCompletableFuture()
                                                .join());
                assertEquals(
                        ZLinkFrameworkErrorKind.REJECTED,
                        assertInstanceOf(ZLinkFrameworkException.class, reqEx.getCause()).kind());
            }
        }
    }

    @Test
    void defaultUnconfiguredServerAndClientTransferSeventeenMiBPayloadsIntact() throws Exception {
        int size = 17 * 1024 * 1024;
        byte[] sendPayload = deterministicBytes(size, 31, 17);
        byte[] requestPayload = deterministicBytes(size, 17, 73);
        byte[] replyPayload = deterministicBytes(size, 13, 29);

        AtomicReference<byte[]> receivedSend = new AtomicReference<>();
        CountDownLatch sendLatch = new CountDownLatch(1);
        LargeSendHandler.received = receivedSend;
        LargeSendHandler.latch = sendLatch;

        AtomicReference<byte[]> receivedRequest = new AtomicReference<>();
        LargeEchoHandler.received = receivedRequest;
        LargeEchoHandler.reply = replyPayload;

        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.addClientServerChannel("large")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(LargeEchoHandler.class, byte[].class, byte[].class)
                .addSendHandler(LargeSendHandler.class, byte[].class);

        try (ZLinkFrameworkRuntime srv = start(srvOpts)) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "large").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("large").client().connect(ep);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(cli, "large", ZLinkClientServerStatus::isReady);

                cli.client()
                        .sendToChannel("large", sendPayload)
                        .submit()
                        .toCompletableFuture()
                        .join();
                assertTrue(
                        sendLatch.await(15, TimeUnit.SECONDS),
                        "timed out waiting for 17 MiB send payload");
                assertArrayEquals(sendPayload, receivedSend.get());

                byte[] actualReply =
                        cli.client()
                                .requestToChannel("large", requestPayload)
                                .timeout(Duration.ofSeconds(15))
                                .submit(byte[].class)
                                .toCompletableFuture()
                                .join();
                assertArrayEquals(requestPayload, receivedRequest.get());
                assertArrayEquals(replyPayload, actualReply);
            }
        } finally {
            LargeSendHandler.received = null;
            LargeSendHandler.latch = null;
            LargeEchoHandler.received = null;
            LargeEchoHandler.reply = null;
        }
    }

    private static byte[] deterministicBytes(int length, int multiplier, int offset) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) (i * multiplier + offset);
        }
        return bytes;
    }

    @Test
    void immediateAcceptedRequestRegistersZeroEntriesInOperationRegistry() throws Exception {
        EchoHandler.tag = "IMM";
        EchoHandler.holdGate = null;

        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.addClientServerChannel("imm")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

        try (ZLinkFrameworkRuntime srv = start(srvOpts)) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "imm").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("imm").client().connect(ep);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(cli, "imm", ZLinkClientServerStatus::isReady);
                ZLinkClientServerClientRuntime clientRuntime =
                        ZLinkFrameworkRuntimeTestAccess.channels(cli)
                                .clientServerClientRuntime("imm");
                long before = clientRuntime.backpressuredRegistrationCount();

                for (int i = 0; i < 100; i++) {
                    EchoRes reply =
                            cli.client()
                                    .requestToChannel("imm", new EchoReq("n" + i))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(EchoRes.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
                    assertEquals("IMM:n" + i, reply.text());
                }
                assertEquals(
                        before,
                        clientRuntime.backpressuredRegistrationCount(),
                        "immediate SubmitResult.OK requests must register 0 operation-registry entries");
            }
        }
    }

    /**
     * (spec 01-submit-and-completion §11): a blocking {@code thenAccept} callback registered before
     * completion on Request #1 must NOT block Request #2 on the same channel.
     */
    @Test
    void blockingThenAcceptOnFirstRequestDoesNotStallSecondRequestOnSameChannel() throws Exception {
        EchoHandler.tag = "ISO";
        EchoHandler.holdGate = null;

        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.addClientServerChannel("iso")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

        try (ZLinkFrameworkRuntime srv = start(srvOpts)) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "iso").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("iso").client().connect(ep);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(cli, "iso", ZLinkClientServerStatus::isReady);

                CountDownLatch callbackEntered = new CountDownLatch(1);
                CountDownLatch releaseCallback = new CountDownLatch(1);
                AtomicReference<String> firstReply = new AtomicReference<>();

                CompletableFuture<Void> req1Done =
                        cli.client()
                                .requestToChannel("iso", new EchoReq("first"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(EchoRes.class)
                                .thenAccept(
                                        reply -> {
                                            firstReply.set(reply.text());
                                            callbackEntered.countDown();
                                            try {
                                                releaseCallback.await(5, TimeUnit.SECONDS);
                                            } catch (InterruptedException interrupted) {
                                                Thread.currentThread().interrupt();
                                            }
                                        })
                                .toCompletableFuture();

                assertTrue(
                        callbackEntered.await(3, TimeUnit.SECONDS),
                        "Request #1 thenAccept must enter");

                // While Request #1's synchronous thenAccept is blocked, Request #2 on the SAME
                // channel MUST complete promptly without stalling the socket strand.
                EchoRes second =
                        cli.client()
                                .requestToChannel("iso", new EchoReq("second"))
                                .timeout(Duration.ofSeconds(3))
                                .submit(EchoRes.class)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS);
                assertEquals("ISO:second", second.text());

                releaseCallback.countDown();
                req1Done.get(3, TimeUnit.SECONDS);
                assertEquals("ISO:first", firstReply.get());
            }
        }
    }

    @Test
    void backpressuredRequestExpiresAtOriginalDeadlineEvenWhenAdmittedLateAndCancelsBindingWait()
            throws Exception {
        EchoHandler.tag = "BP";
        CountDownLatch slowHandler = new CountDownLatch(1);
        EchoHandler.holdGate = slowHandler;

        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.addClientServerChannel("bp")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .setWeight(0)
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

        try (ZLinkFrameworkRuntime srv = start(srvOpts)) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "bp").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("bp").client().connect(ep);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(
                        cli,
                        "bp",
                        st -> st.readyTargetCount() == 1 && st.targets().getFirst().weight() == 0);
                ZLinkClientServerClientRuntime clientRuntime =
                        ZLinkFrameworkRuntimeTestAccess.channels(cli)
                                .clientServerClientRuntime("bp");

                long started = System.nanoTime();
                var stage =
                        cli.client()
                                .requestToChannel("bp", new EchoReq("late-admit"))
                                .timeout(Duration.ofSeconds(2))
                                .submit(EchoRes.class);
                assertTrue(
                        clientRuntime.backpressuredRegistrationCount() >= 1,
                        "BACKPRESSURED request must register in backpressuredDeadlines");

                // Open server at +1000ms so binding admits late, while server holds reply past
                // 2000ms. A reset deadline would expire at least 2000ms after the admission,
                // the original one at most 1000ms after it.
                Thread.sleep(1000);
                srv.channelRuntimeOptions()
                        .clientServerChannel("bp")
                        .configureServerSocket()
                        .weight(100);
                stage.admitted().toCompletableFuture().get(2, TimeUnit.SECONDS);
                long admitElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

                CompletionException ex =
                        assertThrows(
                                CompletionException.class,
                                () -> stage.toCompletableFuture().join());
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                long postAdmitMs = elapsedMs - admitElapsedMs;
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, ex.getCause()).kind());
                assertTrue(
                        postAdmitMs < 1500 && elapsedMs < 2500,
                        "must expire near original 2000ms deadline, not reset to 2000ms after late"
                                + " admission (elapsedMs="
                                + elapsedMs
                                + ", admitElapsedMs="
                                + admitElapsedMs
                                + ", postAdmitMs="
                                + postAdmitMs
                                + ")");

                // Release slow server reply after expiration and confirm the channel stays healthy.
                slowHandler.countDown();
                EchoHandler.holdGate = null;
                assertTrue(stage.toCompletableFuture().isCompletedExceptionally());
                EchoRes afterExpiry =
                        cli.client()
                                .requestToChannel("bp", new EchoReq("after-expiry"))
                                .timeout(Duration.ofSeconds(3))
                                .submit(EchoRes.class)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS);
                assertEquals("BP:after-expiry", afterExpiry.text());
            }
        } finally {
            EchoHandler.holdGate = null;
        }
    }

    @Test
    void malformedAutomaticDescriptorEndpointIsIsolated() throws Exception {
        EchoHandler.tag = "ISO8";
        EchoHandler.holdGate = null;
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        List<String> loggedWarnings = new CopyOnWriteArrayList<>();
        java.util.logging.Logger clientLogger =
                java.util.logging.Logger.getLogger(ZLinkClientServerClientRuntime.class.getName());
        java.util.logging.Handler capture =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getLevel().intValue()
                                >= java.util.logging.Level.WARNING.intValue()) {
                            loggedWarnings.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        clientLogger.addHandler(capture);
        try {
            // Seed a malformed endpoint descriptor BEFORE starting the healthy server so the
            // client must encounter and isolate bad-srv while reconciling.
            var repo = new ZLinkProviderLocationRepository(store);
            ZLinkLocationOwnerToken badOwner =
                    assertInstanceOf(
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkOwnerLeaseClaimed.class,
                                    repo.claimOwnerLease("bad-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .join())
                            .token();
            repo.updateClientServer(
                            new ZLinkClientServerServerDescriptor(
                                    "s8",
                                    RoutingId.from("bad-srv"),
                                    1,
                                    1,
                                    "not-a-valid-endpoint",
                                    100,
                                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState
                                            .SERVING,
                                    "default",
                                    badOwner.ownerId(),
                                    badOwner.leaseGeneration(),
                                    Instant.now()),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .join();

            DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
            srvOpts.addLocationStore(store);
            srvOpts.addClientServerChannel("s8")
                    .server()
                    .setBindHost("127.0.0.1")
                    .listen()
                    .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

            try (ZLinkFrameworkRuntime srv = start(srvOpts)) {
                DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
                cliOpts.addLocationStore(store);
                cliOpts.configureLocations().setPollingInterval(Duration.ofMillis(50));
                cliOpts.addClientServerChannel("s8").client();

                try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                    awaitStatus(cli, "s8", ZLinkClientServerStatus::isReady);
                    EchoRes reply =
                            cli.client()
                                    .requestToChannel("s8", new EchoReq("healthy"))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(EchoRes.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
                    assertEquals("ISO8:healthy", reply.text());
                    assertTrue(
                            loggedWarnings.stream()
                                    .anyMatch(msg -> msg.contains("not-a-valid-endpoint")),
                            "malformed endpoint must actually be polled and isolated with a"
                                    + " WARNING log, got: "
                                    + loggedWarnings);
                }
            }
        } finally {
            clientLogger.removeHandler(capture);
        }
    }

    @Test
    void clientUnsolicitedServerDataIsLoggedAsProtocolErrorWithoutDispatch() throws Exception {
        List<String> loggedWarnings = new CopyOnWriteArrayList<>();
        java.util.logging.Logger clientLogger =
                java.util.logging.Logger.getLogger(ZLinkClientServerClientRuntime.class.getName());
        java.util.logging.Handler capture =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record != null && record.getMessage() != null) {
                            loggedWarnings.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        clientLogger.addHandler(capture);
        try (Context ctx = Zlink.createContext();
                RouterSocket router = ctx.createRouterSocket();
                Poller poller = Zlink.createPoller()) {
            router.setRoutingId(RoutingId.from("unsol-srv"));
            router.bind("tcp://127.0.0.1:*");
            String ep = router.options().lastEndpoint();
            poller.add(
                    router,
                    1L,
                    PollEventFlags.POLLIN,
                    PollEventFlags.POLLOUT,
                    PollEventFlags.POLLCOMPLETION);

            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.addClientServerChannel("unsol").client().connect(ep);

            try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
                awaitStatus(cli, "unsol", ZLinkClientServerStatus::isReady);
                ZLinkChannelRuntime chRuntime = ZLinkFrameworkRuntimeTestAccess.channels(cli);
                long errorsBefore = chRuntime.reportedDispatchErrorCount();

                // Send request #1 to discover client's RoutingId, push unsolicited DATA, then
                // reply.
                CompletableFuture<EchoRes> req1 =
                        cli.client()
                                .requestToChannel("unsol", new EchoReq("first"))
                                .timeout(Duration.ofSeconds(3))
                                .submit(EchoRes.class)
                                .toCompletableFuture();
                Received r1 = recvRouter(poller, router, Duration.ofSeconds(3));
                RoutingId clientRid = r1.getRoutingId().orElseThrow();
                var h1 =
                        ZLinkChannelEnvelope.decodeRecord(List.of(r1.singlePartOrThrow()), false)
                                .header();
                try (Message unsolicited =
                        Message.from("unsolicited-data".getBytes(StandardCharsets.UTF_8))) {
                    router.send(clientRid).message(unsolicited).submit();
                }
                List<Message> reply1 =
                        ZLinkChannelEnvelope.encodeRecord(
                                ZLinkChannelEnvelope.reply(h1), Message.from("{\"text\":\"r1\"}"));
                try {
                    r1.reply().message(reply1.getFirst()).submit();
                } finally {
                    Message.closeAll(reply1);
                    r1.close();
                }
                assertEquals("r1", req1.get(3, TimeUnit.SECONDS).text());

                awaitCondition(
                        () -> chRuntime.reportedDispatchErrorCount() > errorsBefore,
                        Duration.ofSeconds(3),
                        "unsolicited DATA on client DEALER must report PROTOCOL_ERROR");
                assertTrue(
                        loggedWarnings.stream()
                                .anyMatch(msg -> msg.contains("unexpected non-reply")),
                        "unsolicited DATA warning must be logged: " + loggedWarnings);

                // Connection remains open: a follow-up request still succeeds.
                CompletableFuture<EchoRes> req2 =
                        cli.client()
                                .requestToChannel("unsol", new EchoReq("second"))
                                .timeout(Duration.ofSeconds(3))
                                .submit(EchoRes.class)
                                .toCompletableFuture();
                Received r2 = recvRouter(poller, router, Duration.ofSeconds(3));
                var h2 =
                        ZLinkChannelEnvelope.decodeRecord(List.of(r2.singlePartOrThrow()), false)
                                .header();
                List<Message> reply2 =
                        ZLinkChannelEnvelope.encodeRecord(
                                ZLinkChannelEnvelope.reply(h2), Message.from("{\"text\":\"r2\"}"));
                try {
                    r2.reply().message(reply2.getFirst()).submit();
                } finally {
                    Message.closeAll(reply2);
                    r2.close();
                }
                assertEquals("r2", req2.get(3, TimeUnit.SECONDS).text());
            }
        } finally {
            clientLogger.removeHandler(capture);
        }
    }

    @Test
    void monitoringUsesDealerCoreObservationCountsZeroWeightReadyAndRecoversOnLocalhostRestart()
            throws Exception {
        EchoHandler.tag = "MON";
        EchoHandler.holdGate = null;

        // Part 1: CLIENT_AND_SERVER without Store — weight 0 and drain project weight 0 via DEALER.
        DefaultZLinkFrameworkOptions csOpts = new DefaultZLinkFrameworkOptions();
        csOpts.addClientServerChannel("mon-local").client();
        csOpts.addClientServerChannel("mon-local")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .setWeight(100)
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);
        try (ZLinkFrameworkRuntime cs = start(csOpts)) {
            ZLinkClientServerStatus initial =
                    awaitStatus(
                            cs,
                            "mon-local",
                            st ->
                                    st.isReady()
                                            && st.readyTargetCount() == 1
                                            && st.targets().size() == 1
                                            && st.targets().getFirst().weight() == 100);
            assertEquals(1, initial.targets().size());
            assertEquals(ZLinkPeerState.READY, initial.targets().getFirst().state());

            // Drain sets router peerWeight(0); DEALER observes weight 0 (readyTargetCount == 1,
            // isReady == false).
            ZLinkFrameworkRuntimeTestAccess.channels(cs).markClientServerDraining();
            ZLinkClientServerStatus drained =
                    awaitStatus(
                            cs,
                            "mon-local",
                            st ->
                                    !st.isReady()
                                            && st.readyTargetCount() == 1
                                            && st.targets().size() == 1
                                            && st.targets().getFirst().weight() == 0);
            assertEquals(0, drained.targets().getFirst().weight());
            assertEquals(ZLinkPeerState.READY, drained.targets().getFirst().state());
        }

        // Part 2 (M1, Core 31723f7418): localhost server restart recovers ready, new RID, and new
        // weight.
        int port = ZLinkTestPorts.unused();

        DefaultZLinkFrameworkOptions srv1Opts = new DefaultZLinkFrameworkOptions();
        srv1Opts.addClientServerChannel("mon-lh")
                .server()
                .setBindHost("127.0.0.1")
                .listen(port)
                .setWeight(100)
                .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);

        DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
        cliOpts.addClientServerChannel("mon-lh").client().connect("tcp://localhost:" + port);

        ZLinkFrameworkRuntime srv1 = start(srv1Opts);
        try (ZLinkFrameworkRuntime cli = start(cliOpts)) {
            ZLinkClientServerStatus s1 =
                    awaitStatus(
                            cli,
                            "mon-lh",
                            st ->
                                    st.isReady()
                                            && st.readyTargetCount() == 1
                                            && st.targets().size() == 1
                                            && st.targets().getFirst().weight() == 100);
            RoutingId rid1 = s1.targets().getFirst().nodeRid();
            assertNotNull(rid1);

            srv1.close();
            srv1 = null;
            awaitStatus(cli, "mon-lh", st -> !st.isReady() && st.readyTargetCount() == 0);

            DefaultZLinkFrameworkOptions srv2Opts = new DefaultZLinkFrameworkOptions();
            srv2Opts.addClientServerChannel("mon-lh")
                    .server()
                    .setBindHost("127.0.0.1")
                    .listen(port)
                    .setWeight(50)
                    .addRequestHandler(EchoHandler.class, EchoReq.class, EchoRes.class);
            try (ZLinkFrameworkRuntime srv2 = start(srv2Opts)) {
                ZLinkClientServerStatus s2 =
                        awaitStatus(
                                cli,
                                "mon-lh",
                                st ->
                                        st.isReady()
                                                && st.readyTargetCount() == 1
                                                && st.targets().size() == 1
                                                && !rid1.equals(st.targets().getFirst().nodeRid())
                                                && st.targets().getFirst().weight() == 50);
                assertFalse(rid1.equals(s2.targets().getFirst().nodeRid()));
                assertEquals(50, s2.targets().getFirst().weight());
            }
        } finally {
            if (srv1 != null) {
                srv1.close();
            }
        }
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options) {
        return ZLinkFrameworkRuntimeTestAccess.start(options, new ZLinkJavaBackendAdapterFactory());
    }

    private static Received recvRouter(Poller poller, RouterSocket router, Duration timeout) {
        PollEvents events = new PollEvents(4);
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            int n = poller.wait(events, Duration.ofMillis(20));
            if (n > 0) {
                Received r = new Received();
                try {
                    if (router.recv(r, RecvFlags.DONT_WAIT)) {
                        return r;
                    }
                    r.close();
                } catch (Exception ignored) {
                    r.close();
                }
            }
        }
        throw new AssertionError("timed out waiting for raw router recv");
    }

    private static ZLinkClientServerStatus awaitStatus(
            ZLinkFrameworkRuntime runtime,
            String channelName,
            Predicate<ZLinkClientServerStatus> predicate)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        ZLinkClientServerStatus latest = runtime.clientServerRuntime().snapshot(channelName);
        while (!predicate.test(latest) && System.nanoTime() < deadline) {
            Thread.sleep(20);
            latest = runtime.clientServerRuntime().snapshot(channelName);
        }
        assertTrue(
                predicate.test(latest),
                "ClientServer status did not reach expected state: " + latest);
        return latest;
    }

    private static void awaitCondition(
            java.util.function.BooleanSupplier condition, Duration timeout, String message)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(condition.getAsBoolean(), message);
    }
}
