package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.locations.ZLinkCandidateLeaseFixture;
import systems.zlink.framework.runtime.locations.ZLinkCandidateLeaseFixture.Lease;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkClientServerM6ARuntimeTest {
    private static ZLinkClientServerServiceWire.Control decodeControl(byte[] bytes) {
        try (var head = Message.from(bytes)) {
            return ZLinkClientServerServiceWire.decode(List.of(head));
        }
    }

    @Test
    void closeWaitsForTheReceiveOwnerAndTheOwnerClosesTheDealer() throws Exception {
        for (int round = 0; round < 50; round++) {
            ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
            WaitingDealer dealer = new WaitingDealer();
            var value =
                    descriptor(
                            "orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
            sockets.addClientServerConnection("manual", value, dealer);
            sockets.startClientServerControlReceive("manual");
            dealer.awaitWaits(1);

            sockets.removeClientServerConnection("manual");

            assertEquals(1, dealer.closes.get());
            assertEquals(0, dealer.closedWhileWaiting.get());
            assertNotEquals(Thread.currentThread(), dealer.closedBy);
        }
    }

    @Test
    void closeFromTheReceiveOwnerItselfClosesTheDealerAfterTheWaitReturns() throws Exception {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        WaitingDealer dealer = new WaitingDealer();
        var value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("manual", value, dealer);
        // A completion dispatched inside the poller wait closes its own connection.
        dealer.duringWait = () -> sockets.removeClientServerConnection("manual");
        sockets.startClientServerControlReceive("manual");

        assertTrue(dealer.closed.await(10, TimeUnit.SECONDS));
        assertEquals(1, dealer.closes.get());
        assertEquals(0, dealer.closedWhileWaiting.get());
    }

    @Test
    void receiveOwnerReportsAWaitFailureAndKeepsReceiving() throws Exception {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        WaitingDealer dealer = new WaitingDealer();
        var failure = new IllegalStateException("wait failed");
        dealer.waitFailure = failure;
        var reported = new java.util.concurrent.CopyOnWriteArrayList<Throwable>();
        sockets.reportClientServerReceiveFailuresTo(
                (channel, error) -> {
                    assertEquals("orders", channel);
                    reported.add(error);
                });
        var value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("manual", value, dealer);
        sockets.startClientServerControlReceive("manual");

        dealer.awaitWaits(2);
        sockets.removeClientServerConnection("manual");

        assertEquals(List.of(failure), reported);
        assertEquals(1, dealer.closes.get());
    }

    @Test
    void typedControlReceiveFailureIsReportedAndTheNextReceiveTakesUpdates() {
        for (var result :
                List.of(
                        systems.zlink.contracts.sockets.RecvResult.BUSY,
                        systems.zlink.contracts.sockets.RecvResult.INTERNAL_ERROR)) {
            ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
            ControlledDealer dealer = new ControlledDealer();
            var descriptor =
                    descriptor(
                            "orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
            sockets.addClientServerConnection("automatic", descriptor, dealer);
            var fence = sockets.clientServerTransportReady("automatic");
            assertTrue(sockets.admitClientServerConnection("automatic", descriptor, fence));
            var failure = new systems.zlink.contracts.errors.ZlinkRecvException(result);
            dealer.receiveFailure = failure;
            var failures = new ArrayList<Throwable>();
            sockets.reportClientServerReceiveFailuresTo(
                    (channel, error) -> {
                        assertEquals("orders", channel);
                        failures.add(error);
                    });
            sockets.receiveClientServerControls("automatic");
            assertEquals(List.of(failure), failures);
            assertSame(dealer, sockets.clientForOutbound("orders"));
            var updated =
                    descriptor("orders", descriptor.serverRid(), 7, 2, descriptor.endpoint(), 25);
            dealer.inbound.add(
                    received(
                            ZLinkClientServerServiceWire.encodeUpdate(updated, Integer.MAX_VALUE)));
            sockets.receiveClientServerControls("automatic");
            assertEquals(25, sockets.clientServerConnectionDescriptor("automatic").weight());
            assertEquals(1, failures.size());
        }
    }

    @Test
    void serviceHelloCarriesV2AndRejectsVersionOneAndAnExtraFrame() throws Exception {
        var encoded =
                ZLinkClientServerServiceWire.encodeHello(
                        new ZLinkClientServerServiceWire.Hello("orders", "default", 4096));
        var record =
                zlink.framework.service.v1.ServiceWireV1.ServiceRecord.parseFrom(
                        systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.decode(
                                        java.nio.ByteBuffer.wrap(encoded))
                                .head());
        assertEquals(2, record.getHello().getWireMajor());
        assertInstanceOf(ZLinkClientServerServiceWire.Hello.class, decodeControl(encoded));

        var oldMajor = record.toBuilder().setHello(record.getHello().toBuilder().setWireMajor(1));
        assertThrows(
                IllegalArgumentException.class,
                () -> decodeControl(oldMajor.build().toByteArray()));
        try (var head = Message.from(encoded);
                var extra = Message.from(new byte[0])) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ZLinkClientServerServiceWire.decode(List.of(head, extra)));
        }
    }

    @Test
    void serviceWirePreservesOpaqueNonUtf8RoutingIdBytes() {
        RoutingId rid = RoutingId.from(new byte[] {0x00, (byte) 0xff, (byte) 0x80, 0x41});
        ZLinkClientServerServerDescriptor descriptor =
                descriptor("orders", rid, 7, 11, "tcp://127.0.0.1:7001", 25);

        byte[] encoded = ZLinkClientServerServiceWire.encodeAdmit(descriptor, 1024 * 1024);
        ZLinkClientServerServiceWire.Admit decoded =
                (ZLinkClientServerServiceWire.Admit) decodeControl(encoded);

        assertArrayEquals(rid.toBytes(), decoded.admission().serverRid().toBytes());
        assertEquals(7, decoded.admission().lifecycleGeneration());
        assertEquals(11, decoded.admission().descriptorRevision());
    }

    @Test
    void serviceWireRoundTripsExactLivenessProbeAndAck() {
        ZLinkClientServerServiceWire.LivenessProbe probe =
                (ZLinkClientServerServiceWire.LivenessProbe)
                        decodeControl(ZLinkClientServerServiceWire.encodeLivenessProbe(91));
        ZLinkClientServerServiceWire.LivenessAck ack =
                (ZLinkClientServerServiceWire.LivenessAck)
                        decodeControl(ZLinkClientServerServiceWire.encodeLivenessAck(91));
        assertEquals(91, probe.probeId());
        assertEquals(91, ack.probeId());
    }

    @Test
    void reconnectAdmissionFenceRejectsPreviousPhysicalPipeReply() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ControlledDealer dealer = new ControlledDealer();
        ZLinkClientServerServerDescriptor value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("manual", value, dealer);
        ZLinkChannelSocketRegistry.AdmissionFence oldFence =
                sockets.clientServerTransportReady("manual");
        sockets.clientServerTransportTerminated("manual");
        ZLinkChannelSocketRegistry.AdmissionFence currentFence =
                sockets.clientServerTransportReady("manual");

        assertFalse(sockets.admitClientServerConnection("manual", value, oldFence));
        assertNull(sockets.clientForOutbound("orders"));
        assertTrue(sockets.admitClientServerConnection("manual", value, currentFence));
        assertSame(dealer, sockets.clientForOutbound("orders"));
    }

    @Test
    void stalePhysicalCleanupCannotRemoveReplacementWithSameConnectionId() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkClientServerServerDescriptor value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        ZLinkBackendDealerSocket oldDealer = dealer("old");
        ZLinkBackendDealerSocket newDealer = dealer("new");

        sockets.addClientServerConnection("same", value, oldDealer);
        ZLinkChannelSocketRegistry.AdmissionFence oldFence =
                sockets.clientServerTransportReady("same");
        sockets.admitClientServerConnection("same", value, oldFence);
        sockets.addClientServerConnection("same", value, newDealer);
        sockets.admitClientServerConnection("same", value);

        sockets.removeClientServerConnection("same", oldDealer);
        sockets.restartClientServerAdmission("same", oldFence);

        assertSame(newDealer, sockets.clientForOutbound("orders"));
    }

    @Test
    void admissionTimeoutRetryPreservesPhysicalGenerationAndFencesOldAttempt() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ControlledDealer dealer = new ControlledDealer();
        var value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("manual", value, dealer);
        var first = sockets.clientServerTransportReady("manual");
        List<Runnable> queued = new ArrayList<>();
        List<ZLinkChannelSocketRegistry.AdmissionFence> attempts = new ArrayList<>();
        assertTrue(
                sockets.retryTimedOutClientServerAdmission(
                        "manual",
                        first,
                        new ZlinkRequestException(RequestResult.TIMED_OUT),
                        queued::add,
                        attempts::add));
        queued.removeFirst().run();
        var second = attempts.getFirst();
        assertEquals(first.physicalGeneration(), second.physicalGeneration());
        assertNotEquals(first.admissionGeneration(), second.admissionGeneration());
        assertSame(dealer, second.dealer());
        assertFalse(sockets.admitClientServerConnection("manual", value, first));
        assertTrue(sockets.admitClientServerConnection("manual", value, second));
    }

    @Test
    void queuedAdmissionTimeoutCannotRestartAfterFenceInvalidation() {
        for (String invalidation : List.of("disconnect", "replacement", "remove", "admit")) {
            ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
            ControlledDealer dealer = new ControlledDealer();
            var value =
                    descriptor(
                            "orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
            sockets.addClientServerConnection("manual", value, dealer);
            var fence = sockets.clientServerTransportReady("manual");
            List<Runnable> queued = new ArrayList<>();
            List<ZLinkChannelSocketRegistry.AdmissionFence> attempts = new ArrayList<>();
            assertTrue(
                    sockets.retryTimedOutClientServerAdmission(
                            "manual",
                            fence,
                            new ZlinkRequestException(RequestResult.TIMED_OUT),
                            queued::add,
                            attempts::add));
            switch (invalidation) {
                case "disconnect" -> sockets.clientServerTransportTerminated("manual");
                case "replacement" -> sockets.clientServerTransportReady("manual");
                case "remove" -> sockets.removeClientServerConnection("manual");
                case "admit" ->
                        assertTrue(sockets.admitClientServerConnection("manual", value, fence));
            }
            queued.removeFirst().run();
            assertTrue(attempts.isEmpty(), invalidation);
        }
    }

    @Test
    void admissionRejectionAndShutdownDoNotRestartHello() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        for (RequestResult result : List.of(RequestResult.REJECTED, RequestResult.TERMINATED)) {
            assertFalse(
                    sockets.retryTimedOutClientServerAdmission(
                            "manual",
                            null,
                            new ZlinkRequestException(result),
                            command -> {
                                throw new AssertionError(
                                        "terminal completion must not schedule admission");
                            },
                            fence -> {
                                throw new AssertionError(
                                        "terminal completion must not restart hello");
                            }));
        }
    }

    @Test
    void clientReceivedProbeKeepsAdmissionAliveWithoutMatchingAck() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ControlledDealer dealer = new ControlledDealer();
        var value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("receipt", value, dealer);
        assertTrue(
                sockets.admitClientServerConnection(
                        "receipt", value, sockets.clientServerTransportReady("receipt")));
        long lastAdmission = System.nanoTime();
        dealer.inbound.add(received(ZLinkClientServerServiceWire.encodeLivenessProbe(91)));
        sockets.receiveClientServerControls("receipt");
        sockets.tickClientServerLiveness(lastAdmission + TimeUnit.SECONDS.toNanos(15));
        assertSame(dealer, sockets.clientForOutbound("orders"));
        sockets.tickClientServerLiveness(System.nanoTime() + TimeUnit.SECONDS.toNanos(15));
        assertNull(sockets.clientForOutbound("orders"));
        sockets.closeAll();
    }

    @Test
    void clientLivenessAndPushedUpdateAreConnectionFenced() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ControlledDealer dealer = new ControlledDealer();
        ZLinkClientServerServerDescriptor value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("automatic", value, dealer);
        ZLinkChannelSocketRegistry.AdmissionFence fence =
                sockets.clientServerTransportReady("automatic");
        assertTrue(sockets.admitClientServerConnection("automatic", value, fence));

        long base = System.nanoTime();
        sockets.receiveClientServerControls("automatic");
        sockets.tickClientServerLiveness(base + TimeUnit.SECONDS.toNanos(6));
        ZLinkClientServerServiceWire.LivenessProbe probe =
                (ZLinkClientServerServiceWire.LivenessProbe) decodeControl(dealer.sent.get(0));
        assertTrue(dealer.requests.isEmpty());
        dealer.inbound.add(
                received(ZLinkClientServerServiceWire.encodeLivenessAck(probe.probeId() + 1)));
        sockets.receiveClientServerControls("automatic");
        sockets.tickClientServerLiveness(base + TimeUnit.SECONDS.toNanos(16));
        assertNull(sockets.clientForOutbound("orders"));

        ZLinkChannelSocketRegistry.AdmissionFence nextFence =
                sockets.clientServerTransportReady("automatic");
        assertTrue(sockets.admitClientServerConnection("automatic", value, nextFence));
        long nextBase = System.nanoTime();
        sockets.receiveClientServerControls("automatic");
        sockets.tickClientServerLiveness(nextBase + TimeUnit.SECONDS.toNanos(6));
        ZLinkClientServerServiceWire.LivenessProbe nextProbe =
                (ZLinkClientServerServiceWire.LivenessProbe) decodeControl(dealer.sent.get(1));
        dealer.inbound.add(
                received(ZLinkClientServerServiceWire.encodeLivenessAck(nextProbe.probeId())));
        sockets.receiveClientServerControls("automatic");
        sockets.tickClientServerLiveness(System.nanoTime());
        assertSame(dealer, sockets.clientForOutbound("orders"));

        ZLinkClientServerServerDescriptor updated =
                descriptor("orders", value.serverRid(), 7, 2, value.endpoint(), 25);
        dealer.inbound.add(
                received(ZLinkClientServerServiceWire.encodeUpdate(updated, Integer.MAX_VALUE)));
        sockets.receiveClientServerControls("automatic");
        sockets.tickClientServerLiveness(System.nanoTime());
        assertEquals(25, sockets.clientServerConnectionDescriptor("automatic").weight());

        ZLinkClientServerServerDescriptor conflict =
                descriptor("orders", value.serverRid(), 7, 2, value.endpoint(), 50);
        dealer.inbound.add(
                received(ZLinkClientServerServiceWire.encodeUpdate(conflict, Integer.MAX_VALUE)));
        sockets.receiveClientServerControls("automatic");
        sockets.tickClientServerLiveness(System.nanoTime());
        assertNull(sockets.clientForOutbound("orders"));
    }

    @Test
    void peerDeadlineLeavesCoreConnectIntentIntact() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ControlledDealer dealer = new ControlledDealer();
        var value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("manual", value, dealer);
        var fence = sockets.clientServerTransportReady("manual");
        assertTrue(sockets.admitClientServerConnection("manual", value, fence));

        sockets.receiveClientServerControls("manual");
        sockets.tickClientServerLiveness(System.nanoTime() + TimeUnit.SECONDS.toNanos(16));

        assertNull(sockets.clientForOutbound("orders"));
        assertEquals(0, dealer.disconnects);
        assertEquals(0, dealer.connects);
    }

    @Test
    void peerFailureRestartsLogicalAdmissionOnExistingDealer() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ControlledDealer dealer = new ControlledDealer();
        List<ZLinkChannelSocketRegistry.AdmissionFence> restarts = new ArrayList<>();
        var value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("manual", value, dealer, restarts::add);
        var first = sockets.clientServerTransportReady("manual");
        assertTrue(sockets.admitClientServerConnection("manual", value, first));

        sockets.receiveClientServerControls("manual");
        sockets.tickClientServerLiveness(System.nanoTime() + TimeUnit.SECONDS.toNanos(16));
        assertEquals(1, restarts.size());
        var second = restarts.getFirst();
        assertEquals(first.physicalGeneration(), second.physicalGeneration());
        assertNotEquals(first.admissionGeneration(), second.admissionGeneration());
        assertFalse(sockets.admitClientServerConnection("manual", value, first));
        assertTrue(sockets.admitClientServerConnection("manual", value, second));

        dealer.inbound.add(received(new byte[] {1, 2, 3}));
        sockets.receiveClientServerControls("manual");
        sockets.tickClientServerLiveness(System.nanoTime());
        assertEquals(2, restarts.size());
        var third = restarts.getLast();
        assertFalse(sockets.admitClientServerConnection("manual", value, second));
        assertTrue(sockets.admitClientServerConnection("manual", value, third));
        assertEquals(0, dealer.disconnects);
        assertEquals(0, dealer.connects);
    }

    @Test
    void lifecycleConnectionIdUsesCanonicalRawRoutingIdBytes() {
        ZLinkClientServerServerDescriptor textRid =
                descriptor("orders", RoutingId.from("1234"), 9, 1, "tcp://127.0.0.1:7001", 50);
        ZLinkClientServerServerDescriptor integerRid =
                descriptor("orders", RoutingId.from(1234L), 9, 1, "tcp://127.0.0.1:7001", 50);

        assertEquals(textRid.serverRid().toString(), integerRid.serverRid().toString());
        assertNotEquals(
                ZLinkClientServerLocationRuntime.connectionId(textRid),
                ZLinkClientServerLocationRuntime.connectionId(integerRid));
    }

    @Test
    void weightedSelectionUsesOnlyAdmittedServingConnections() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkBackendDealerSocket first = dealer("first");
        ZLinkBackendDealerSocket second = dealer("second");
        ZLinkClientServerServerDescriptor firstDescriptor =
                descriptor("orders", RoutingId.from("first"), 1, 1, "tcp://127.0.0.1:7001", 100);
        ZLinkClientServerServerDescriptor secondDescriptor =
                descriptor("orders", RoutingId.from("second"), 1, 1, "tcp://127.0.0.1:7002", 300);
        sockets.addClientServerConnection("first", firstDescriptor, first);
        sockets.addClientServerConnection("second", secondDescriptor, second);

        assertNull(sockets.clientForOutbound("orders"));
        sockets.admitClientServerConnection("first", firstDescriptor);
        sockets.admitClientServerConnection("second", secondDescriptor);

        int firstSelections = 0;
        int secondSelections = 0;
        for (int index = 0; index < 400; index++) {
            ZLinkBackendDealerSocket selected = sockets.clientForOutbound("orders");
            if (selected == first) {
                firstSelections++;
            } else if (selected == second) {
                secondSelections++;
            }
        }
        assertEquals(100, firstSelections);
        assertEquals(300, secondSelections);
    }

    @Test
    void lateOldLifecycleRemovalCannotRemoveNewReadyConnection() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        RoutingId rid = RoutingId.from(new byte[] {0x01, (byte) 0xf0, 0x02});
        ZLinkBackendDealerSocket oldDealer = dealer("old");
        ZLinkBackendDealerSocket newDealer = dealer("new");
        ZLinkClientServerServerDescriptor oldDescriptor =
                descriptor("orders", rid, 10, 1, "tcp://127.0.0.1:7001", 100);
        ZLinkClientServerServerDescriptor newDescriptor =
                descriptor("orders", rid, 11, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("orders/old", oldDescriptor, oldDealer);
        sockets.admitClientServerConnection("orders/old", oldDescriptor);
        sockets.addClientServerConnection("orders/new", newDescriptor, newDealer);

        assertSame(oldDealer, sockets.clientForOutbound("orders"));
        sockets.admitClientServerConnection("orders/new", newDescriptor);
        sockets.removeClientServerConnection("orders/old");

        assertSame(newDealer, sockets.clientForOutbound("orders"));
    }

    @Test
    void manualAndAutomaticAliasOneTargetThenSourceRemovalKeepsOtherReady() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkBackendDealerSocket automatic = dealer("automatic");
        ZLinkBackendDealerSocket manual = dealer("manual");
        ZLinkClientServerServerDescriptor value =
                descriptor("orders", RoutingId.from("server"), 7, 1, "tcp://127.0.0.1:7001", 100);
        sockets.addClientServerConnection("z-automatic", value, automatic);
        sockets.addClientServerConnection("a-manual", value, manual);
        sockets.admitClientServerConnection("z-automatic", value);
        sockets.admitClientServerConnection("a-manual", value);

        assertEquals(1, sockets.clientServerPhysicalConnectionCount());
        assertSame(automatic, sockets.clientForOutbound("orders"));
        sockets.removeClientServerConnection("a-manual");
        assertSame(automatic, sockets.clientForOutbound("orders"));
        assertEquals(1, sockets.clientServerPhysicalConnectionCount());

        ZLinkChannelSocketRegistry reverse = new ZLinkChannelSocketRegistry();
        ZLinkBackendDealerSocket reverseManual = dealer("manual-first");
        ZLinkBackendDealerSocket reverseAutomatic = dealer("automatic-second");
        reverse.addClientServerConnection("a-manual", value, reverseManual);
        reverse.addClientServerConnection("z-automatic", value, reverseAutomatic);
        reverse.admitClientServerConnection("a-manual", value);
        reverse.admitClientServerConnection("z-automatic", value);

        assertEquals(1, reverse.clientServerPhysicalConnectionCount());
        assertSame(reverseManual, reverse.clientForOutbound("orders"));
        reverse.removeClientServerConnection("a-manual");
        assertSame(reverseManual, reverse.clientForOutbound("orders"));
        assertEquals(1, reverse.clientServerPhysicalConnectionCount());
    }

    @Test
    void reservedHelloIsConsumedBeforeApplicationDispatch() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkClientServerServerDescriptor descriptor =
                descriptor("orders", RoutingId.from("server"), 5, 2, "tcp://127.0.0.1:7001", 80);
        sockets.setClientServerServerDescriptor("orders", descriptor);
        byte[] hello =
                ZLinkClientServerServiceWire.encodeHello(
                        new ZLinkClientServerServiceWire.Hello("orders", "default", 4096));
        List<Message> reply = new ArrayList<>();
        Message request = Message.from(hello);
        ZLinkBackendReceived received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        Optional.of(1L),
                        List.of(request),
                        parts -> {
                            for (Message part : parts) {
                                reply.add(Message.from(part));
                            }
                        },
                        () -> {});

        assertTrue(dispatchControl(sockets, "orders", router(), received));
        assertEquals(1, reply.size());
        try (Message response = reply.get(0)) {
            ZLinkClientServerServiceWire.Admit admit =
                    (ZLinkClientServerServiceWire.Admit) decodeControl(response.toByteArray());
            assertEquals(descriptor.serverRid(), admit.admission().serverRid());
        }
    }

    @Test
    void reservedHelloUsesOpaqueDirectReplyPath() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkClientServerServerDescriptor descriptor =
                descriptor("orders", RoutingId.from("server"), 5, 2, "tcp://127.0.0.1:7001", 80);
        sockets.setClientServerServerDescriptor("orders", descriptor);
        byte[] hello =
                ZLinkClientServerServiceWire.encodeHello(
                        new ZLinkClientServerServiceWire.Hello("orders", "default", 4096));
        List<Message> reply = new ArrayList<>();
        ControlledRouter router = new ControlledRouter();
        ZLinkBackendReceived received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        Optional.empty(),
                        List.of(Message.from(hello)),
                        parts -> {
                            for (Message part : parts) {
                                reply.add(Message.from(part));
                            }
                        },
                        () -> {});

        assertTrue(dispatchControl(sockets, "orders", router, received));
        assertTrue(router.disconnected.isEmpty());
        assertEquals(1, reply.size());
        try (Message response = reply.get(0)) {
            ZLinkClientServerServiceWire.Admit admit =
                    (ZLinkClientServerServiceWire.Admit) decodeControl(response.toByteArray());
            assertEquals(descriptor.serverRid(), admit.admission().serverRid());
        }
    }

    @Test
    void requestLivenessProbeIsDroppedAndSendProbeGetsOneWayAck() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ControlledRouter router = new ControlledRouter();
        RoutingId source = RoutingId.from("client");
        byte[] probe = ZLinkClientServerServiceWire.encodeLivenessProbe(91);
        List<byte[]> replies = new ArrayList<>();
        ZLinkBackendReceived request =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(source),
                        Optional.empty(),
                        Optional.empty(),
                        List.of(Message.from(probe)),
                        parts -> replies.add(parts.getFirst().toByteArray()),
                        () -> {});

        assertTrue(dispatchControl(sockets, "orders", router, request));
        assertTrue(replies.isEmpty());
        assertTrue(router.sent.isEmpty());
        assertTrue(router.disconnected.isEmpty());

        ZLinkBackendReceived send =
                new ZLinkBackendReceived(
                        Optional.of(source),
                        Optional.empty(),
                        Optional.empty(),
                        List.of(Message.from(probe)));
        assertTrue(dispatchControl(sockets, "orders", router, send));
        assertEquals(1, router.sent.size());
        assertArrayEquals(
                ZLinkClientServerServiceWire.encodeLivenessAck(91), router.sent.getFirst());
        assertEquals(
                91,
                assertInstanceOf(
                                ZLinkClientServerServiceWire.LivenessAck.class,
                                decodeControl(router.sent.getFirst()))
                        .probeId());
    }

    @Test
    void sendHelloDoesNotAdmitPeer() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        sockets.setClientServerServerDescriptor(
                "orders",
                descriptor("orders", RoutingId.from("server"), 5, 2, "tcp://127.0.0.1:7001", 80));
        ControlledRouter router = new ControlledRouter();
        RoutingId source = RoutingId.from("client");
        byte[] hello =
                ZLinkClientServerServiceWire.encodeHello(
                        new ZLinkClientServerServiceWire.Hello("orders", "default", 4096));
        ZLinkBackendReceived received =
                new ZLinkBackendReceived(
                        Optional.of(source),
                        Optional.empty(),
                        Optional.empty(),
                        List.of(Message.from(hello)));

        assertTrue(dispatchControl(sockets, "orders", router, received));
        assertFalse(sockets.clientServerServerPeersForChannel("orders").containsKey(source));
        assertTrue(router.sent.isEmpty());
    }

    @Test
    void descriptorProjectionIgnoresPeerThatLostAdmission() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkClientServerServerDescriptor initial =
                descriptor("orders", RoutingId.from("server"), 5, 1, "tcp://127.0.0.1:7001", 80);
        sockets.setClientServerServerDescriptor("orders", initial);
        ControlledRouter router = new ControlledRouter();
        Message hello =
                Message.from(
                        ZLinkClientServerServiceWire.encodeHello(
                                new ZLinkClientServerServiceWire.Hello("orders", "default", 4096)));
        assertTrue(
                dispatchControl(
                        sockets,
                        "orders",
                        router,
                        new ZLinkBackendReceived(
                                Optional.of(RoutingId.from("client")),
                                Optional.empty(),
                                Optional.of(1L),
                                List.of(hello),
                                parts -> {},
                                () -> {})));

        router.sendFailure = new ZlinkSubmitException(SubmitResult.NOT_ADMITTED);
        ZLinkClientServerServerDescriptor draining =
                descriptor("orders", RoutingId.from("server"), 5, 2, "tcp://127.0.0.1:7001", 0);

        assertDoesNotThrow(() -> sockets.setClientServerServerDescriptor("orders", draining));
    }

    @Test
    void serverLivenessFencesAckByRoutingIdAndDisconnectsTimedOutPeer() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkClientServerServerDescriptor value =
                descriptor("orders", RoutingId.from("server"), 5, 1, "tcp://127.0.0.1:7001", 100);
        sockets.setClientServerServerDescriptor("orders", value);
        ControlledRouter router = new ControlledRouter();
        RoutingId client = RoutingId.from("client-a");
        Message hello =
                Message.from(
                        ZLinkClientServerServiceWire.encodeHello(
                                new ZLinkClientServerServiceWire.Hello("orders", "default", 4096)));
        ZLinkBackendReceived received =
                new ZLinkBackendReceived(
                        Optional.of(client),
                        Optional.empty(),
                        Optional.of(1L),
                        List.of(hello),
                        parts -> {});
        assertTrue(dispatchControl(sockets, "orders", router, received));

        long base = System.nanoTime();
        sockets.tickClientServerLiveness(base + TimeUnit.SECONDS.toNanos(6));
        ZLinkClientServerServiceWire.LivenessProbe probe =
                (ZLinkClientServerServiceWire.LivenessProbe) decodeControl(router.sent.get(0));
        router.acceptSend = false;
        sockets.tickClientServerLiveness(base + TimeUnit.SECONDS.toNanos(12));
        ZLinkClientServerServiceWire.LivenessProbe retry =
                (ZLinkClientServerServiceWire.LivenessProbe) decodeControl(router.sent.get(1));
        assertEquals(probe.probeId(), retry.probeId());
        Message wrongAck =
                Message.from(ZLinkClientServerServiceWire.encodeLivenessAck(probe.probeId()));
        dispatchControl(
                sockets,
                "orders",
                router,
                new ZLinkBackendReceived(
                        Optional.of(RoutingId.from("client-b")),
                        Optional.empty(),
                        Optional.empty(),
                        List.of(wrongAck)));
        sockets.tickClientServerLiveness(base + TimeUnit.SECONDS.toNanos(16));
        assertEquals(List.of(client), router.disconnected);
    }

    @Test
    void serverOrdinaryReceiveRefreshesOnlyItsPeerAndExpiresAfterLastRecord() {
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        sockets.setClientServerServerDescriptor(
                "orders",
                descriptor("orders", RoutingId.from("server"), 5, 1, "tcp://127.0.0.1:7001", 100));
        ControlledRouter router = new ControlledRouter();
        RoutingId active = RoutingId.from("active");
        RoutingId silent = RoutingId.from("silent");
        for (RoutingId source : List.of(active, silent)) {
            Message hello =
                    Message.from(
                            ZLinkClientServerServiceWire.encodeHello(
                                    new ZLinkClientServerServiceWire.Hello(
                                            "orders", "default", 4096)));
            assertTrue(
                    dispatchControl(
                            sockets,
                            "orders",
                            router,
                            new ZLinkBackendReceived(
                                    Optional.of(source),
                                    Optional.empty(),
                                    Optional.of(1L),
                                    List.of(hello),
                                    parts -> {})));
        }
        long beforeReceive = System.nanoTime();
        try (ZLinkBackendReceived received =
                new ZLinkBackendReceived(
                        Optional.of(active),
                        Optional.empty(),
                        Optional.empty(),
                        ZLinkChannelEnvelope.encodeRecord(
                                ZLinkChannelEnvelope.create(
                                        ZLinkChannelEnvelope.KIND_COMMAND,
                                        "orders",
                                        "Command",
                                        null,
                                        null,
                                        java.util.Map.of(),
                                        null),
                                Message.from("ordinary-message")))) {
            assertFalse(dispatchControl(sockets, "orders", router, received));
        }
        long afterReceive = System.nanoTime();
        sockets.tickClientServerLiveness(beforeReceive + TimeUnit.SECONDS.toNanos(15));
        assertEquals(List.of(silent), router.disconnected);
        sockets.tickClientServerLiveness(afterReceive + TimeUnit.SECONDS.toNanos(15));
        assertEquals(List.of(silent, active), router.disconnected);
        sockets.closeAll();
    }

    @Test
    void sameProcessServerUsesStoreDiscoveryAndExactDealerRouterAdmission() {
        assertStoreAdmission(false);
    }

    @Test
    void locationAdmissionTimeoutRestartsHelloOnTheSamePhysicalConnection() {
        assertStoreAdmission(true);
    }

    @ParameterizedTest
    @EnumSource(
            value = Lease.class,
            names = {"MISSING", "EXPIRED", "REPLACED", "WRONG_OWNER", "LIVE", "CORRUPT", "FAILED"})
    void discoveryConnectsOnlyLiveOwners(Lease lease) {
        assertStoreAdmission(false, lease);
    }

    private void assertStoreAdmission(boolean timeoutFirst) {
        assertStoreAdmission(timeoutFirst, Lease.LIVE);
    }

    private void assertStoreAdmission(boolean timeoutFirst, Lease lease) {
        ZLinkClientServerServerDescriptor descriptor =
                descriptor(
                        "orders",
                        RoutingId.from(new byte[] {0x05, (byte) 0xff, 0x22}),
                        8,
                        3,
                        "tcp://127.0.0.1:7010",
                        70);
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ChannelRegistration channel = new ChannelRegistration("orders", ChannelKind.CLIENT_SERVER);
        channel.enableClient();
        sockets.registerChannel(channel);
        sockets.setClientServerServerDescriptor("orders", descriptor);
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger creates = new AtomicInteger();
        AtomicInteger connects = new AtomicInteger();
        AtomicInteger disconnects = new AtomicInteger();
        ZLinkBackendDealerSocket admittedDealer = admittingDealer("automatic", descriptor);
        ZLinkBackendDealerSocket dealer =
                (ZLinkBackendDealerSocket)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {ZLinkBackendDealerSocket.class},
                                (proxy, method, arguments) -> {
                                    if (method.isDefault() && method.getName().equals("requestTo"))
                                        return java.lang.reflect.InvocationHandler.invokeDefault(
                                                proxy, method, arguments);
                                    switch (method.getName()) {
                                        case "request" -> {
                                            assertEquals(Duration.ofSeconds(1), arguments[1]);
                                            @SuppressWarnings("unchecked")
                                            List<Message> parts = (List<Message>) arguments[0];
                                            assertTrue(
                                                    decodeControl(parts.getFirst().toByteArray())
                                                            instanceof
                                                            ZLinkClientServerServiceWire.Hello);
                                            if (requests.incrementAndGet() == 1 && timeoutFirst) {
                                                return CompletableFuture.failedFuture(
                                                        new ZlinkRequestException(
                                                                RequestResult.TIMED_OUT));
                                            }
                                        }
                                        case "connect" -> connects.incrementAndGet();
                                        case "disconnect", "close" -> disconnects.incrementAndGet();
                                    }
                                    return method.invoke(admittedDealer, arguments);
                                });
        ZLinkChannelBackendAdapter adapter =
                (ZLinkChannelBackendAdapter)
                        Proxy.newProxyInstance(
                                ZLinkChannelBackendAdapter.class.getClassLoader(),
                                new Class<?>[] {ZLinkChannelBackendAdapter.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "createDealerSocket" -> {
                                                creates.incrementAndGet();
                                                yield dealer;
                                            }
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        ZLinkBackendAdapterProvider provider =
                (ZLinkBackendAdapterProvider)
                        Proxy.newProxyInstance(
                                ZLinkBackendAdapterProvider.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendAdapterProvider.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "createChannelAdapter" -> adapter;
                                            case "createMonitoringAdapter" ->
                                                    immediateReadyMonitoringAdapter();
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var store = new SingleDescriptorStore(descriptor, lease);
        var ticker = new java.util.concurrent.atomic.AtomicLong();
        ZLinkBackendContext context =
                (ZLinkBackendContext)
                        Proxy.newProxyInstance(
                                ZLinkBackendContext.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendContext.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "name" -> "context";
                                            case "close", "shutdown" -> null;
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var infrastructure = Executors.newVirtualThreadPerTaskExecutor();
        ZLinkClientServerLocationRuntime runtime =
                new ZLinkClientServerLocationRuntime(
                        store,
                        ZLinkCandidateLeaseFixture.liveRows(store, ticker::get),
                        () -> new ZLinkLocationOwnerToken("owner", 1),
                        provider,
                        context,
                        new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                        sockets,
                        scheduler,
                        infrastructure,
                        Duration.ofHours(1),
                        100);
        ZLinkChannelRuntime.AutoConnectSurface client =
                new ZLinkChannelRuntime.AutoConnectSurface(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .CLIENT_SERVER,
                        "orders",
                        ZLinkLocationRole.DEALER,
                        RoutingId.from("client"),
                        "",
                        100,
                        null,
                        List.of());
        ZLinkChannelRuntime.AutoConnectSurface server =
                new ZLinkChannelRuntime.AutoConnectSurface(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .CLIENT_SERVER,
                        "orders",
                        ZLinkLocationRole.ROUTER,
                        descriptor.serverRid(),
                        descriptor.endpoint(),
                        descriptor.weight(),
                        null,
                        List.of());

        try {
            var started = runtime.start(List.of(client, server)).toCompletableFuture();
            if (lease == Lease.CORRUPT || lease == Lease.FAILED) {
                assertThrows(java.util.concurrent.CompletionException.class, started::join);
                assertEquals(0, creates.get());
                assertEquals(0, connects.get());
                assertTrue(runtime.connections.isEmpty());
                return;
            }
            started.join();
            if (lease != Lease.LIVE) {
                assertEquals(0, creates.get(), "expired owner must not create a transport");
                assertEquals(0, connects.get());
                return;
            }

            assertSame(
                    dealer,
                    sockets.submitToChannel(
                                    "orders",
                                    null,
                                    Duration.ofSeconds(1),
                                    (target, remaining) ->
                                            CompletableFuture.completedFuture(target),
                                    (node, remaining) -> {
                                        throw new AssertionError("expected ClientServer");
                                    },
                                    failure -> {})
                            .toCompletableFuture()
                            .join());
            assertEquals(timeoutFirst ? 2 : 1, requests.get());
            assertEquals(1, creates.get());
            assertEquals(1, connects.get());
            assertEquals(0, disconnects.get());
            var connectionCount = runtime.connections.size();
            store.lease = Lease.EXPIRED;
            ticker.addAndGet(Duration.ofSeconds(31).toNanos());
            runtime.tick(List.of(client, server), 1L).toCompletableFuture().join();
            assertEquals(
                    connectionCount,
                    runtime.connections.size(),
                    "lease expiry must retain the bound connection");
            assertEquals(1, creates.get());
            assertEquals(0, disconnects.get());
            runtime.stop().toCompletableFuture().join();
        } finally {
            runtime.close();
            scheduler.shutdownNow();
            infrastructure.shutdownNow();
        }
    }

    @Test
    void stopWaitsForAdmittedPublicationBeforeRemovingDescriptor() throws Exception {
        BlockingUpdateStore store = new BlockingUpdateStore();
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        ZLinkChannelBackendAdapter adapter =
                (ZLinkChannelBackendAdapter)
                        Proxy.newProxyInstance(
                                ZLinkChannelBackendAdapter.class.getClassLoader(),
                                new Class<?>[] {ZLinkChannelBackendAdapter.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "name" -> "location-test";
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        ZLinkBackendAdapterProvider provider =
                (ZLinkBackendAdapterProvider)
                        Proxy.newProxyInstance(
                                ZLinkBackendAdapterProvider.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendAdapterProvider.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "createChannelAdapter" -> adapter;
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        ZLinkBackendContext context =
                (ZLinkBackendContext)
                        Proxy.newProxyInstance(
                                ZLinkBackendContext.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendContext.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "name" -> "context";
                                            case "close", "shutdown" -> null;
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var infrastructure = Executors.newVirtualThreadPerTaskExecutor();
        ZLinkClientServerLocationRuntime runtime =
                new ZLinkClientServerLocationRuntime(
                        store,
                        systems.zlink.framework.runtime.locations.ZLinkLiveLocationRows.create(
                                systems.zlink.framework.runtime.locations
                                        .ZLinkRegisteredLocationStores.fromUnified(store),
                                new systems.zlink.framework.locations.ZLinkLocationOptions()),
                        () -> new ZLinkLocationOwnerToken("owner", 1),
                        provider,
                        context,
                        new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                        sockets,
                        scheduler,
                        infrastructure,
                        Duration.ofHours(1),
                        100);
        ZLinkChannelRuntime.AutoConnectSurface server =
                new ZLinkChannelRuntime.AutoConnectSurface(
                        systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType
                                .CLIENT_SERVER,
                        "orders",
                        ZLinkLocationRole.ROUTER,
                        RoutingId.from("server"),
                        "tcp://127.0.0.1:7010",
                        100,
                        null,
                        List.of());

        try {
            CompletionStage<Void> started = runtime.start(List.of(server));
            store.updateAdmitted.get(1, TimeUnit.SECONDS);
            assertTrue(store.hasCapturedUpdate());

            CompletionStage<Void> stopped = runtime.stop();
            assertFalse(stopped.toCompletableFuture().isDone());
            assertEquals(List.of(), store.operations());

            store.releaseUpdate();
            started.toCompletableFuture().get(1, TimeUnit.SECONDS);
            stopped.toCompletableFuture().get(1, TimeUnit.SECONDS);

            assertEquals(List.of("update", "remove"), store.operations());
            assertNull(store.current());
        } finally {
            runtime.close();
            scheduler.shutdownNow();
            infrastructure.shutdownNow();
        }
    }

    private static ZLinkClientServerServerDescriptor descriptor(
            String channelName,
            RoutingId rid,
            long lifecycle,
            long revision,
            String endpoint,
            int weight) {
        return new ZLinkClientServerServerDescriptor(
                channelName,
                rid,
                lifecycle,
                revision,
                endpoint,
                weight,
                ZLinkFrameworkRuntimeState.SERVING,
                "default",
                "owner",
                1,
                Instant.EPOCH);
    }

    private static ZLinkBackendDealerSocket dealer(String name) {
        var receiveAdmission = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        return (ZLinkBackendDealerSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendDealerSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendDealerSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.isDefault() && method.getName().equals("requestTo"))
                                return java.lang.reflect.InvocationHandler.invokeDefault(
                                        proxy, method, arguments);
                            return switch (method.getName()) {
                                case "name" -> name;
                                case "receiveAdmission" -> receiveAdmission.get();
                                case "setReceiveAdmission" -> {
                                    receiveAdmission.set((Runnable) arguments[0]);
                                    yield null;
                                }
                                case "equals" -> proxy == arguments[0];
                                case "hashCode" -> System.identityHashCode(proxy);
                                case "close", "connect", "disconnect", "bind", "setChannelName" ->
                                        null;
                                case "send" -> CompletableFuture.completedFuture(null);
                                case "request" -> new CompletableFuture<ZLinkBackendReceived>();
                                case "recv" -> null;
                                default ->
                                        throw new UnsupportedOperationException(method.getName());
                            };
                        });
    }

    private static ZLinkBackendDealerSocket admittingDealer(
            String name, ZLinkClientServerServerDescriptor descriptor) {
        var receiveAdmission = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        return (ZLinkBackendDealerSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendDealerSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendDealerSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.isDefault() && method.getName().equals("requestTo"))
                                return java.lang.reflect.InvocationHandler.invokeDefault(
                                        proxy, method, arguments);
                            return switch (method.getName()) {
                                case "name" -> name;
                                case "receiveAdmission" -> receiveAdmission.get();
                                case "setReceiveAdmission" -> {
                                    receiveAdmission.set((Runnable) arguments[0]);
                                    yield null;
                                }
                                case "equals" -> proxy == arguments[0];
                                case "hashCode" -> System.identityHashCode(proxy);
                                case "close", "connect", "disconnect", "bind", "setChannelName" ->
                                        null;
                                case "request" -> {
                                    Message response =
                                            Message.from(
                                                    ZLinkClientServerServiceWire.encodeAdmit(
                                                            descriptor, Integer.MAX_VALUE));
                                    yield CompletableFuture.completedFuture(
                                            new ZLinkBackendReceived(
                                                    ZLinkBackendRequestResult.OK,
                                                    Optional.empty(),
                                                    Optional.empty(),
                                                    Optional.empty(),
                                                    List.of(response)));
                                }
                                case "send" -> CompletableFuture.completedFuture(null);
                                case "recv" -> null;
                                default ->
                                        throw new UnsupportedOperationException(method.getName());
                            };
                        });
    }

    private static final class SingleDescriptorStore extends ZLinkLocationStoreTestAdapter {
        private final ZLinkClientServerServerDescriptor descriptor;

        private Lease lease;

        private SingleDescriptorStore(ZLinkClientServerServerDescriptor descriptor, Lease lease) {
            this.descriptor = descriptor;
            this.lease = lease;
        }

        @Override
        public CompletionStage<
                        systems.zlink.framework.runtime.internal.locations
                                .ZLinkOwnerLeaseReadResult>
                readOwnerLease(String ownerId) {
            return ZLinkCandidateLeaseFixture.read(
                    "healthy-owner".equals(ownerId) ? Lease.LIVE : lease,
                    ownerId,
                    descriptor.leaseGeneration());
        }

        @Override
        public CompletionStage<ZLinkLocationWriteResult> updateClientServer(
                ZLinkClientServerServerDescriptor value, ZLinkLocationWriteIntent intent) {
            return CompletableFuture.completedFuture(
                    ZLinkLocationWriteResult.stored(value.leaseGeneration(), Instant.now()));
        }

        @Override
        public CompletionStage<ZLinkLocationWriteStatus> removeClientServer(
                ZLinkClientServerServerDescriptorKey key, ZLinkLocationOwnerToken owner) {
            return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
        }

        @Override
        public CompletionStage<ZLinkLocationPage<ZLinkClientServerServerDescriptor>>
                listClientServers(String channelName, ZLinkPageRequest page) {
            var healthy =
                    new ZLinkClientServerServerDescriptor(
                            descriptor.channelName(),
                            RoutingId.from("healthy-server"),
                            descriptor.lifecycleGeneration(),
                            descriptor.descriptorRevision(),
                            descriptor.endpoint(),
                            descriptor.weight(),
                            descriptor.state(),
                            descriptor.securityIdentity(),
                            "healthy-owner",
                            descriptor.leaseGeneration(),
                            descriptor.updatedAt());
            return CompletableFuture.completedFuture(
                    new ZLinkLocationPage<>(
                            lease == Lease.CORRUPT || lease == Lease.FAILED
                                    ? List.of(healthy, descriptor)
                                    : List.of(descriptor),
                            null));
        }
    }

    private static final class BlockingUpdateStore extends ZLinkLocationStoreTestAdapter {
        private final CompletableFuture<Void> updateAdmitted = new CompletableFuture<>();
        private final CompletableFuture<ZLinkLocationWriteResult> update =
                new CompletableFuture<>();
        private final List<String> operations = new ArrayList<>();
        private ZLinkClientServerServerDescriptor captured;
        private ZLinkClientServerServerDescriptor current;

        @Override
        public synchronized CompletionStage<ZLinkLocationWriteResult> updateClientServer(
                ZLinkClientServerServerDescriptor descriptor, ZLinkLocationWriteIntent intent) {
            captured = descriptor;
            updateAdmitted.complete(null);
            return update;
        }

        synchronized boolean hasCapturedUpdate() {
            return captured != null;
        }

        synchronized void releaseUpdate() {
            current = captured;
            operations.add("update");
            update.complete(
                    ZLinkLocationWriteResult.stored(captured.leaseGeneration(), Instant.now()));
        }

        @Override
        public synchronized CompletionStage<ZLinkLocationWriteStatus> removeClientServer(
                ZLinkClientServerServerDescriptorKey key, ZLinkLocationOwnerToken owner) {
            current = null;
            operations.add("remove");
            return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
        }

        @Override
        public CompletionStage<ZLinkLocationPage<ZLinkClientServerServerDescriptor>>
                listClientServers(String channelName, ZLinkPageRequest page) {
            return CompletableFuture.completedFuture(new ZLinkLocationPage<>(List.of(), null));
        }

        synchronized List<String> operations() {
            return List.copyOf(operations);
        }

        synchronized ZLinkClientServerServerDescriptor current() {
            return current;
        }
    }

    private static boolean dispatchControl(
            ZLinkChannelSocketRegistry sockets,
            String channelName,
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived source) {
        Received received = ZLinkTestReceived.fromBackend(source);
        ZLinkRecordCodec.Ranges ranges;
        try {
            ranges = ZLinkRecordCodec.decode(received.singlePartOrThrow().dataBuffer());
        } catch (IllegalArgumentException malformed) {
            received.close();
            return true;
        }
        var peers = sockets.clientServerServerPeersForChannel(channelName);
        if (ranges.kind() == ZLinkRecordCodec.CHANNEL) {
            sockets.recordClientServerApplication(peers, received);
            received.close();
            return false;
        }
        sockets.handleClientServerControl(channelName, router, received, peers, ranges);
        return true;
    }

    private static ZLinkBackendRouterSocket router() {
        return (ZLinkBackendRouterSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendRouterSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendRouterSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.isDefault() && method.getName().equals("requestTo"))
                                return java.lang.reflect.InvocationHandler.invokeDefault(
                                        proxy, method, arguments);
                            return switch (method.getName()) {
                                case "name" -> "router";
                                case "maxMessageSize" -> 4096L;
                                case "peerWeight" -> 100;
                                case "lastEndpoint" -> "tcp://127.0.0.1:7001";
                                case "close",
                                        "connect",
                                        "disconnect",
                                        "bind",
                                        "setChannelName",
                                        "setRoutingId",
                                        "setConnectRoutingId",
                                        "setProbe",
                                        "setMaxMessageSize",
                                        "setPeerWeight",
                                        "reply" ->
                                        null;
                                case "send", "request" -> false;
                                case "recv" -> null;
                                default ->
                                        throw new UnsupportedOperationException(method.getName());
                            };
                        });
    }

    private static ZLinkMonitoringBackendAdapter immediateReadyMonitoringAdapter() {
        java.util.concurrent.atomic.AtomicBoolean delivered =
                new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicBoolean closed =
                new java.util.concurrent.atomic.AtomicBoolean();
        return socket ->
                (ZLinkBackendSocketMonitor)
                        Proxy.newProxyInstance(
                                ZLinkBackendSocketMonitor.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendSocketMonitor.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "name" -> "monitor";
                                            case "waitForReadable" ->
                                                    !closed.get() && !delivered.get();
                                            case "recvDontWait" ->
                                                    delivered.compareAndSet(false, true)
                                                            ? new ZLinkBackendSocketMonitorEvent(
                                                                    "CONNECTION_READY",
                                                                    Optional.empty(),
                                                                    "",
                                                                    "")
                                                            : null;
                                            case "isClosed" -> closed.get();
                                            case "close" -> {
                                                closed.set(true);
                                                yield null;
                                            }
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
    }

    private static ZLinkBackendReceived received(byte[] frame) {
        return new ZLinkBackendReceived(
                Optional.empty(), Optional.empty(), Optional.empty(), List.of(Message.from(frame)));
    }

    private static final class ControlledDealer implements ZLinkBackendDealerSocket {
        private volatile Runnable receiveAdmission;

        @Override
        public Runnable receiveAdmission() {
            return receiveAdmission;
        }

        @Override
        public void setReceiveAdmission(Runnable admission) {
            receiveAdmission = admission;
        }

        private final Deque<ZLinkBackendReceived> inbound = new ArrayDeque<>();
        private systems.zlink.contracts.errors.ZlinkRecvException receiveFailure;
        private final List<byte[]> sent = new ArrayList<>();
        private final List<byte[]> requests = new ArrayList<>();
        private int connects;
        private int disconnects;

        @Override
        public String name() {
            return "controlled";
        }

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {
            connects++;
        }

        @Override
        public void disconnect(String endpoint) {
            disconnects++;
        }

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            sent.add(parts.get(0).toByteArray());
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts,
                Duration timeout,
                Runnable receiveAdmission,
                CompletableFuture<Void> requestAdmission) {
            requests.add(parts.get(0).toByteArray());
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    new CompletableFuture<
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkBackendReceived>()
                            .whenComplete(
                                    (received, failure) -> {
                                        if (failure == null && receiveAdmission != null)
                                            receiveAdmission.run();
                                    }),
                    requestAdmission);
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            if (receiveFailure != null) {
                var failure = receiveFailure;
                receiveFailure = null;
                throw failure;
            }
            return inbound.pollFirst();
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return receiveFailure != null || !inbound.isEmpty();
        }

        @Override
        public void close() {
            while (!inbound.isEmpty()) {
                inbound.removeFirst().close();
            }
        }
    }

    /** A DEALER whose poller wait blocks for its timeout and records a close during a wait. */
    private static final class WaitingDealer implements ZLinkBackendDealerSocket {
        private volatile Runnable receiveAdmission;

        @Override
        public Runnable receiveAdmission() {
            return receiveAdmission;
        }

        @Override
        public void setReceiveAdmission(Runnable admission) {
            receiveAdmission = admission;
        }

        private final AtomicInteger waits = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicInteger closedWhileWaiting = new AtomicInteger();
        private final java.util.concurrent.CountDownLatch closed =
                new java.util.concurrent.CountDownLatch(1);
        private volatile boolean waiting;
        private volatile Thread closedBy;
        private volatile RuntimeException waitFailure;
        private volatile Runnable duringWait;

        void awaitWaits(int count) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (waits.get() < count) {
                assertTrue(System.nanoTime() < deadline, "receive owner never waited");
                Thread.sleep(1);
            }
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            waiting = true;
            try {
                waits.incrementAndGet();
                RuntimeException failure = waitFailure;
                if (failure != null) {
                    waitFailure = null;
                    throw failure;
                }
                Runnable hook = duringWait;
                if (hook != null) {
                    duringWait = null;
                    hook.run();
                }
                Thread.sleep(timeout.toMillis());
                return false;
            } catch (InterruptedException interruption) {
                Thread.currentThread().interrupt();
                return false;
            } finally {
                waiting = false;
            }
        }

        @Override
        public void close() {
            if (waiting) {
                closedWhileWaiting.incrementAndGet();
            }
            closedBy = Thread.currentThread();
            closes.incrementAndGet();
            closed.countDown();
        }

        @Override
        public String name() {
            return "waiting";
        }

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts,
                Duration timeout,
                Runnable receiveAdmission,
                CompletableFuture<Void> requestAdmission) {
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    new CompletableFuture<
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkBackendReceived>()
                            .whenComplete(
                                    (received, failure) -> {
                                        if (failure == null && receiveAdmission != null)
                                            receiveAdmission.run();
                                    }),
                    requestAdmission);
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return null;
        }
    }

    private static final class ControlledRouter implements ZLinkBackendRouterSocket {
        private final List<byte[]> sent = new ArrayList<>();
        private final List<RoutingId> disconnected = new ArrayList<>();
        private boolean acceptSend = true;
        private RuntimeException sendFailure;

        @Override
        public void setReceiveFlowState(systems.zlink.contracts.sockets.ReceiveFlowState state) {}

        @Override
        public String name() {
            return "controlled-router";
        }

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setConnectRoutingId(RoutingId routingId) {}

        @Override
        public void setProbe(boolean enabled) {}

        @Override
        public long maxMessageSize() {
            return 4096;
        }

        @Override
        public void setMaxMessageSize(long value) {}

        @Override
        public int peerWeight() {
            return 100;
        }

        @Override
        public void setPeerWeight(int weight) {}

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            return false;
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            if (sendFailure != null) {
                return CompletableFuture.failedFuture(sendFailure);
            }
            sent.add(parts.get(0).toByteArray());
            return acceptSend
                    ? CompletableFuture.completedFuture(null)
                    : CompletableFuture.failedFuture(
                            new ZlinkSubmitException(SubmitResult.NOT_ADMITTED));
        }

        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            return ZLinkTestAdmissionFactory.acceptedRequest(
                    new CompletableFuture<>(), requestAdmission);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {}

        @Override
        public void disconnectPeer(RoutingId routingId) {
            disconnected.add(routingId);
        }

        @Override
        public void close() {}
    }
}
