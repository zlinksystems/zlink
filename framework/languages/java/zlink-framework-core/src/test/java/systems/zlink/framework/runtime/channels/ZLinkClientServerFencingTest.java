package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseRenewResult;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkTimerAdmissionTestRuntime;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.internal.ContractAccess;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class ZLinkClientServerFencingTest {

    public record Ping(String value) {}

    public record Pong(String value) {}

    public record Notice(String value) {}

    @Test
    void serverFencingSetsWeightZeroWhileStoreHangsRejectsRequestsDropsSendsAndRestoresWeight()
            throws Exception {
        AtomicLong now = new AtomicLong(1_000L);
        Clock fixedClock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
        ZLinkInMemoryLocationStore backing = new ZLinkInMemoryLocationStore(fixedClock);
        CompletableFuture<ZLinkOwnerLeaseRenewResult> hungRenew = new CompletableFuture<>();
        AtomicReference<CompletionStage<ZLinkOwnerLeaseRenewResult>> renewOverride =
                new AtomicReference<>(null);
        ZLinkLocationRepository store =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                            String owner, Duration ttl) {
                        return backing.claimOwnerLease(owner, ttl);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String owner) {
                        return backing.readOwnerLease(owner);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        CompletionStage<ZLinkOwnerLeaseRenewResult> override = renewOverride.get();
                        return override != null ? override : backing.renewOwnerLease(token, ttl);
                    }

                    @Override
                    public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken token) {
                        return backing.removeAllByOwner(token);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                            ZLinkLocationOwnerToken token) {
                        return backing.releaseOwnerLease(token);
                    }
                };

        ZLinkLocationRuntime locationRuntime =
                ZLinkTimerAdmissionTestRuntime.createWithManualHeartbeat(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(5),
                        now);

        AtomicInteger requestCount = new AtomicInteger();
        AtomicInteger sendCount = new AtomicInteger();

        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .setWeight(150)
                .addRequestHandler(PingHandler.class, Ping.class, Pong.class)
                .addSendHandler(NoticeHandler.class, Notice.class)
                .listen();

        var backendFactory = new ZLinkJavaBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(5));
        try (locationRuntime;
                ZLinkChannelRuntime channelRuntime =
                        new ZLinkChannelRuntime(
                                backendFactory.createChannelAdapter(adapterOptions),
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type -> {
                                    if (type == PingHandler.class) {
                                        return new PingHandler(requestCount);
                                    }
                                    if (type == NoticeHandler.class) {
                                        return new NoticeHandler(sendCount);
                                    }
                                    return null;
                                });
                Context rawCtx = Zlink.createContext();
                RouterSocket clientRouter = rawCtx.createRouterSocket();
                SocketMonitor monitor =
                        clientRouter.monitorOpen(
                                MonitorEventType.CONNECTION_READY,
                                MonitorEventType.PEER_WEIGHT_CHANGED);
                AutoCloseable routerPoller = startRouterPoller(clientRouter)) {
            locationRuntime.start(RoutingId.from("server-fence-node")).toCompletableFuture().join();
            channelRuntime.bindOwnerAdmission(locationRuntime);

            assertEquals(150, channelRuntime.serverSocket("orders").peerWeight());

            String endpoint =
                    channelRuntime.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "orders");
            clientRouter.options().linger(Duration.ZERO);
            clientRouter.setRoutingId(RoutingId.from(UUID.randomUUID()));
            clientRouter.options().probe(true);
            clientRouter.connect(endpoint);
            RoutingId serverRid = awaitReadyRoutingId(monitor);

            // Baseline request succeeds while unfenced.
            ZLinkChannelEnvelope.Header okReply =
                    sendRequestAndDecodeHeader(clientRouter, serverRid, "orders");
            assertNull(ZLinkFrameworkErrorReply.failure(okReply));
            assertEquals(1, requestCount.get());

            // Hang Store renewal and advance past fencing deadline.
            renewOverride.set(hungRenew);
            CompletionStage<Boolean> inFlightRenew = locationRuntime.renewOwnerLeaseOnce();
            assertFalse(inFlightRenew.toCompletableFuture().isDone());
            now.addAndGet(Duration.ofSeconds(25).toNanos());
            ZLinkTimerAdmissionTestRuntime.latch(locationRuntime);

            // Server peerWeight must drop to 0 immediately while Store call is still hung.
            awaitWeight(channelRuntime, "orders", 0);
            awaitPeerWeightChanged(monitor, serverRid, 0);
            assertFalse(hungRenew.isDone());

            // In-transit request arriving during fencing receives REJECTED without invoking
            // handler.
            long reportedBefore = channelRuntime.reportedDispatchErrorCount();
            ZLinkChannelEnvelope.Header fencedReply =
                    dispatchInTransitRequest(channelRuntime, "orders");
            ZLinkFrameworkException fencedError = ZLinkFrameworkErrorReply.failure(fencedReply);
            assertNotNull(fencedError);
            assertEquals(ZLinkFrameworkErrorKind.REJECTED, fencedError.kind());
            assertEquals(1, requestCount.get());
            ZLinkClientServerProtocolTest.awaitReportedErrors(channelRuntime, reportedBefore + 1);

            // In-transit one-way send during fencing is dropped and reported once without invoking
            // handler.
            dispatchInTransitSend(channelRuntime, "orders");
            ZLinkClientServerProtocolTest.awaitReportedErrors(channelRuntime, reportedBefore + 2);
            assertEquals(0, sendCount.get());

            // Changing weight while fenced preserves new weight but keeps Core peerWeight at 0.
            channelRuntime.clientServerChannel("orders").configureServerSocket().weight(250);
            assertEquals(0, channelRuntime.serverSocket("orders").peerWeight());

            // Recovering the lease restores Core peerWeight to 250 and resumes request handling.
            renewOverride.set(null);
            assertTrue(locationRuntime.renewOwnerLeaseOnce().toCompletableFuture().join());
            awaitWeight(channelRuntime, "orders", 250);
            awaitPeerWeightChanged(monitor, serverRid, 250);

            ZLinkChannelEnvelope.Header recoveredReply =
                    sendRequestAndDecodeHeader(clientRouter, serverRid, "orders");
            assertNull(ZLinkFrameworkErrorReply.failure(recoveredReply));
            assertEquals(2, requestCount.get());

            // Drain returns REJECTED, and after queue close (beginClose) returns SHUTTING_DOWN.
            channelRuntime.markClientServerDraining();
            assertEquals(0, channelRuntime.serverSocket("orders").peerWeight());
            ZLinkChannelEnvelope.Header drainingReply =
                    dispatchInTransitRequest(channelRuntime, "orders");
            ZLinkFrameworkException drainingError = ZLinkFrameworkErrorReply.failure(drainingReply);
            assertNotNull(drainingError);
            assertEquals(ZLinkFrameworkErrorKind.REJECTED, drainingError.kind());

            channelRuntime.beginClose();
            ZLinkChannelEnvelope.Header closingReply =
                    dispatchInTransitRequest(channelRuntime, "orders");
            ZLinkFrameworkException closingError = ZLinkFrameworkErrorReply.failure(closingReply);
            assertNotNull(closingError);
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, closingError.kind());
        }
    }

    /**
     * Client/server channel §8 closes the server at the fencing deadline, and Location runtime §5
     * closes it earlier only when the Store value is confirmed to differ from this host. One failed
     * renewal is neither.
     */
    @Test
    void oneFailedRenewalKeepsServerOpenUntilFencingDeadlineAndStaleRenewalClosesIt()
            throws Exception {
        AtomicLong now = new AtomicLong(1_000L);
        ZLinkInMemoryLocationStore backing =
                new ZLinkInMemoryLocationStore(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        AtomicBoolean failRenew = new AtomicBoolean();
        CompletableFuture<Void> claimEntered = new CompletableFuture<>();
        AtomicReference<CompletableFuture<Void>> claimGate =
                new AtomicReference<>(CompletableFuture.completedFuture(null));
        ZLinkLocationRepository store =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkOwnerLeaseClaimResult> claimOwnerLease(
                            String owner, Duration ttl) {
                        CompletableFuture<Void> gate = claimGate.get();
                        if (!gate.isDone()) claimEntered.complete(null);
                        return gate.thenCompose(ignored -> backing.claimOwnerLease(owner, ttl));
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String owner) {
                        return backing.readOwnerLease(owner);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseRenewResult> renewOwnerLease(
                            ZLinkLocationOwnerToken token, Duration ttl) {
                        return failRenew.get()
                                ? CompletableFuture.failedFuture(
                                        new TimeoutException("injected renewal timeout"))
                                : backing.renewOwnerLease(token, ttl);
                    }

                    @Override
                    public CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken token) {
                        return backing.removeAllByOwner(token);
                    }

                    @Override
                    public CompletionStage<ZLinkOwnerLeaseReleaseResult> releaseOwnerLease(
                            ZLinkLocationOwnerToken token) {
                        return backing.releaseOwnerLease(token);
                    }
                };
        ZLinkLocationRuntime locationRuntime =
                ZLinkTimerAdmissionTestRuntime.createWithManualHeartbeat(
                        ZLinkRegisteredLocationStores.fromUnified(store),
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(60),
                        Duration.ofSeconds(5),
                        now);
        AtomicInteger requestCount = new AtomicInteger();
        AtomicInteger sendCount = new AtomicInteger();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .setWeight(150)
                .addRequestHandler(PingHandler.class, Ping.class, Pong.class)
                .addSendHandler(NoticeHandler.class, Notice.class)
                .listen();
        try (locationRuntime;
                ZLinkChannelRuntime channelRuntime =
                        new ZLinkChannelRuntime(
                                new ZLinkJavaBackendAdapterFactory()
                                        .createChannelAdapter(
                                                new ZLinkBackendAdapterOptions(
                                                        Duration.ofSeconds(5))),
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type -> {
                                    if (type == PingHandler.class) {
                                        return new PingHandler(requestCount);
                                    }
                                    if (type == NoticeHandler.class) {
                                        return new NoticeHandler(sendCount);
                                    }
                                    return null;
                                })) {
            locationRuntime.start(RoutingId.from("lease-gate-node")).toCompletableFuture().join();
            channelRuntime.bindOwnerAdmission(locationRuntime);
            ServerAdmission open = new ServerAdmission(null, true, 150);
            ServerAdmission closed =
                    new ServerAdmission(ZLinkFrameworkErrorKind.REJECTED, false, 0);
            ServerAdmission started = observeAdmission(locationRuntime, channelRuntime, sendCount);

            // One renewal fails 20 seconds before the fencing deadline, then the next succeeds.
            now.addAndGet(Duration.ofSeconds(5).toNanos());
            failRenew.set(true);
            assertFalse(locationRuntime.renewOwnerLeaseOnce().toCompletableFuture().join());
            assertTrue(locationRuntime.isOwnerAdmissionOpen());
            ServerAdmission afterOneFailure =
                    observeAdmission(locationRuntime, channelRuntime, sendCount);
            failRenew.set(false);
            assertTrue(locationRuntime.renewOwnerLeaseOnce().toCompletableFuture().join());
            ServerAdmission afterSuccess =
                    observeAdmission(locationRuntime, channelRuntime, sendCount);

            // The Store no longer has this lease. The server closes before the deadline, and opens
            // again only after the new claim that this test holds.
            CompletableFuture<Void> heldClaim = new CompletableFuture<>();
            claimGate.set(heldClaim);
            backing.releaseOwnerLease(locationRuntime.currentOwnerToken())
                    .toCompletableFuture()
                    .join();
            CompletableFuture<Boolean> staleRenew =
                    locationRuntime.renewOwnerLeaseOnce().toCompletableFuture();
            claimEntered.join();
            ServerAdmission afterStale =
                    observeAdmission(locationRuntime, channelRuntime, sendCount);
            heldClaim.complete(null);
            assertTrue(staleRenew.join());
            ServerAdmission afterNewClaim =
                    observeAdmission(locationRuntime, channelRuntime, sendCount);

            // Renewal keeps failing until the fencing deadline, then succeeds.
            failRenew.set(true);
            assertFalse(locationRuntime.renewOwnerLeaseOnce().toCompletableFuture().join());
            now.addAndGet(Duration.ofSeconds(25).toNanos());
            ZLinkTimerAdmissionTestRuntime.latch(locationRuntime);
            ServerAdmission afterDeadline =
                    observeAdmission(locationRuntime, channelRuntime, sendCount);
            failRenew.set(false);
            assertTrue(locationRuntime.renewOwnerLeaseOnce().toCompletableFuture().join());
            ServerAdmission afterLateSuccess =
                    observeAdmission(locationRuntime, channelRuntime, sendCount);

            // The same confirmation that arrives after a failed renewal, still before the deadline.
            failRenew.set(true);
            assertFalse(locationRuntime.renewOwnerLeaseOnce().toCompletableFuture().join());
            failRenew.set(false);
            backing.releaseOwnerLease(locationRuntime.currentOwnerToken())
                    .toCompletableFuture()
                    .join();
            assertFalse(locationRuntime.renewOwnerLeaseOnce().toCompletableFuture().join());
            ServerAdmission afterFailureThenStale =
                    observeAdmission(locationRuntime, channelRuntime, sendCount);

            // Every phase is reported, so a wrong early phase does not hide the later ones.
            assertAll(
                    () -> assertEquals(open, started, "started"),
                    () -> assertEquals(open, afterOneFailure, "one failure before the deadline"),
                    () -> assertEquals(open, afterSuccess, "next renewal succeeded"),
                    () -> assertEquals(closed, afterStale, "stale before the deadline"),
                    () -> assertEquals(open, afterNewClaim, "new claim"),
                    () -> assertEquals(closed, afterDeadline, "deadline passed"),
                    () -> assertEquals(open, afterLateSuccess, "renewed after the deadline"),
                    () ->
                            assertEquals(
                                    closed,
                                    afterFailureThenStale,
                                    "failure, then stale before the deadline"));
        }
    }

    /** What one request, one send and Core selection see at the same moment. */
    private record ServerAdmission(
            ZLinkFrameworkErrorKind requestError, boolean sendHandled, int peerWeight) {}

    private static ServerAdmission observeAdmission(
            ZLinkLocationRuntime locationRuntime,
            ZLinkChannelRuntime channelRuntime,
            AtomicInteger sendCount)
            throws Exception {
        // Notifications are FIFO, so the initial one of a new listener follows every earlier one.
        CompletableFuture<Boolean> delivered = new CompletableFuture<>();
        try (AutoCloseable ignored =
                locationRuntime.addOwnerAdmissionListener(delivered::complete)) {
            delivered.join();
        }
        // This read runs on the lane that applies the notification.
        channelRuntime.clientServerServerState("orders").isFenced();
        long reportedBefore = channelRuntime.reportedDispatchErrorCount();
        ZLinkFrameworkException error =
                ZLinkFrameworkErrorReply.failure(
                        dispatchInTransitRequest(channelRuntime, "orders"));
        if (error != null) {
            ZLinkClientServerProtocolTest.awaitReportedErrors(channelRuntime, reportedBefore + 1);
        }
        int handledBefore = sendCount.get();
        long droppedBefore = channelRuntime.reportedDispatchErrorCount();
        dispatchInTransitSend(channelRuntime, "orders");
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (sendCount.get() == handledBefore
                && channelRuntime.reportedDispatchErrorCount() == droppedBefore) {
            assertTrue(System.nanoTime() < limit, "the send was neither handled nor dropped");
            Thread.onSpinWait();
        }
        return new ServerAdmission(
                error == null ? null : error.kind(),
                sendCount.get() == handledBefore + 1,
                channelRuntime.serverSocket("orders").peerWeight());
    }

    private static final AtomicLong IN_TRANSIT_CLIENT_SEQ = new AtomicLong();

    private static ZLinkChannelEnvelope.Header dispatchInTransitRequest(
            ZLinkChannelRuntime runtime, String channelName) throws Exception {
        ZLinkChannelEnvelope.Header header =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        channelName,
                        Ping.class.getSimpleName(),
                        "application/json",
                        UUID.randomUUID().toString(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        Message body = Message.from("{\"value\":\"hi\"}".getBytes(StandardCharsets.UTF_8));
        Message record =
                ZLinkRecordCodec.channelRecordMessage(ZLinkChannelEnvelope.encode(header, body));
        CompletableFuture<ZLinkChannelEnvelope.Header> replyFuture = new CompletableFuture<>();
        Received rec = new Received();
        // The reply token belongs to rec, not to the router, so only this thread can submit it. A
        // client id of its own keeps the reply from waiting behind the reply of another request.
        ContractAccess.receivedPopulateRoutedSinglePart(
                rec,
                RoutingId.from("in-transit-client-" + IN_TRANSIT_CLIENT_SEQ.incrementAndGet())
                        .toBytes(),
                record,
                1L,
                true,
                (parts, flags) -> {
                    try {
                        replyFuture.complete(
                                ZLinkChannelEnvelope.decodeRecord(parts, false).header());
                    } catch (Throwable failure) {
                        replyFuture.completeExceptionally(failure);
                    }
                },
                null);
        ContractAccess.receivedSetReplyTokenOwner(rec, rec);
        ZLinkApplicationJobQueue queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1));
        var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
        boolean transferred =
                runtime.messageDispatcher.dispatchClientServerRaw(channelName, rec, permit);
        if (!transferred) {
            permit.abandonReservation();
        }
        return replyFuture.get(5, TimeUnit.SECONDS);
    }

    private static void dispatchInTransitSend(ZLinkChannelRuntime runtime, String channelName)
            throws InterruptedException {
        ZLinkChannelEnvelope.Header header =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        channelName,
                        Notice.class.getSimpleName(),
                        "application/json",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        Message body = Message.from("{\"value\":\"n\"}".getBytes(StandardCharsets.UTF_8));
        Message record =
                ZLinkRecordCodec.channelRecordMessage(ZLinkChannelEnvelope.encode(header, body));
        Received rec = new Received();
        ContractAccess.receivedPopulateRoutedSinglePart(
                rec, RoutingId.from("in-transit-client").toBytes(), record, 0L, false, null, null);
        ZLinkApplicationJobQueue queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1));
        var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
        boolean transferred =
                runtime.messageDispatcher.dispatchClientServerRaw(channelName, rec, permit);
        if (!transferred) {
            permit.abandonReservation();
        }
    }

    private static void awaitWeight(ZLinkChannelRuntime runtime, String channel, int expected)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (runtime.serverSocket(channel).peerWeight() == expected) {
                return;
            }
            Thread.sleep(10);
        }
        assertEquals(expected, runtime.serverSocket(channel).peerWeight());
    }

    private static AutoCloseable startRouterPoller(RouterSocket router) {
        Poller poller = Zlink.createPoller();
        poller.add(
                router,
                1L,
                PollEventFlags.POLLIN,
                PollEventFlags.POLLOUT,
                PollEventFlags.POLLCOMPLETION);
        AtomicBoolean stop = new AtomicBoolean(false);
        Thread thread =
                new Thread(
                        () -> {
                            PollEvents events = new PollEvents(1);
                            while (!stop.get()) {
                                try {
                                    poller.wait(events, Duration.ofMillis(20));
                                } catch (RuntimeException ignored) {
                                    if (stop.get()) {
                                        break;
                                    }
                                }
                            }
                        },
                        "test-router-poller");
        thread.setDaemon(true);
        thread.start();
        return () -> {
            stop.set(true);
            thread.join(2000);
            poller.close();
        };
    }

    private static RoutingId awaitReadyRoutingId(SocketMonitor monitor)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            var ev = monitor.recv(RecvFlags.DONT_WAIT);
            if (ev != null
                    && ev.event() == MonitorEventType.CONNECTION_READY
                    && ev.routingId().isPresent()) {
                return ev.routingId().orElseThrow();
            }
            Thread.sleep(10);
        }
        throw new AssertionError("router did not reach CONNECTION_READY");
    }

    private static void awaitPeerWeightChanged(
            SocketMonitor monitor, RoutingId serverRid, int expectedWeight)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            var ev = monitor.recv(RecvFlags.DONT_WAIT);
            if (ev != null) {
                if (ev.event() == MonitorEventType.PEER_WEIGHT_CHANGED
                        && ev.routingId().filter(serverRid::equals).isPresent()
                        && ev.value() == expectedWeight) {
                    return;
                }
                continue;
            }
            Thread.sleep(10);
        }
        throw new AssertionError(
                "router did not observe PEER_WEIGHT_CHANGED(" + expectedWeight + ")");
    }

    private static ZLinkChannelEnvelope.Header sendRequestAndDecodeHeader(
            RouterSocket router, RoutingId serverRid, String channelName) throws Exception {
        ZLinkChannelEnvelope.Header header =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        channelName,
                        Ping.class.getSimpleName(),
                        "application/json",
                        UUID.randomUUID().toString(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        Message body = Message.from("{\"value\":\"hi\"}".getBytes(StandardCharsets.UTF_8));
        List<Message> record =
                ZLinkRecordCodec.channelMessage(ZLinkChannelEnvelope.encode(header, body));
        try {
            List<Message> replyParts =
                    router.request(serverRid)
                            .message(record.get(0))
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .reply()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            try {
                return ZLinkChannelEnvelope.decodeRecord(replyParts, false).header();
            } finally {
                replyParts.forEach(Message::close);
            }
        } finally {
            record.forEach(Message::close);
        }
    }

    private static void sendOneWay(RouterSocket router, RoutingId serverRid, String channelName) {
        ZLinkChannelEnvelope.Header header =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        channelName,
                        Notice.class.getSimpleName(),
                        "application/json",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        Message body = Message.from("{\"value\":\"n\"}".getBytes(StandardCharsets.UTF_8));
        List<Message> record =
                ZLinkRecordCodec.channelMessage(ZLinkChannelEnvelope.encode(header, body));
        try {
            router.send(serverRid)
                    .message(record.get(0))
                    .submit()
                    .admitted()
                    .toCompletableFuture()
                    .join();
        } finally {
            record.forEach(Message::close);
        }
    }

    public static final class PingHandler implements ZLinkRequestHandler<Ping, Pong> {
        private final AtomicInteger count;

        PingHandler(AtomicInteger count) {
            this.count = count;
        }

        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            count.incrementAndGet();
            return CompletableFuture.completedFuture(new Pong("ok:" + request.value()));
        }
    }

    public static final class NoticeHandler implements ZLinkSendHandler<Notice> {
        private final AtomicInteger count;

        NoticeHandler(AtomicInteger count) {
            this.count = count;
        }

        @Override
        public CompletionStage<Void> handle(Notice message, ZLinkMessageContext context) {
            count.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }
}
