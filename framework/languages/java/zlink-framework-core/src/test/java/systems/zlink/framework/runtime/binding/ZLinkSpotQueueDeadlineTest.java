package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.RequestTerminalResult;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * A request that waited for an earlier message checks its deadline again before entering the Spot
 * queue when the executor starts after the deadline (06-spot-address-messaging §5).
 */
final class ZLinkSpotQueueDeadlineTest {
    private static final Duration LONG = Duration.ofSeconds(30);
    private static final long PAST_LONG_NANOS = Duration.ofSeconds(31).toNanos();

    /** How far the end of an expired request on this host has got. */
    private enum Expiry {
        PAST_DEADLINE,
        REMOVED_FROM_REGISTRY,
        COMPLETED
    }

    @ParameterizedTest
    @EnumSource(Expiry.class)
    void sameHostUserSpotRequestThatExpiresAfterAcceptedDoesNotEnterHandler(Expiry expiry)
            throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(false)) {
            var spot = fixture.registerUserSpot("spot");
            var sourceSpot = (ZLinkJavaRawSpot) fixture.spots.createSpot("caller");
            var earlierRead =
                    new CompletableFuture<Optional<ZLinkJavaRawMeshNode.AcceptedAuthorities>>();
            var earlierPlace = fixture.node.spotIngressOrder.arrive("spot", false, earlierRead);
            earlierPlace
                    .accepted()
                    .whenCompleteAsync(
                            (ignored, refused) -> fixture.entered.add("A"),
                            fixture.node.spotIngressOrder.leaving(
                                    earlierPlace, fixture.node.applicationDispatch));

            var passed = new AtomicLong();
            try (var operations =
                    new ZLinkServiceOperationRegistry(
                            new IllegalStateException("closed"),
                            () -> new IllegalStateException("not expected"),
                            () -> System.nanoTime() + passed.get())) {
                var operation =
                        operations
                                .<ZLinkBackendReceived>register(LONG)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                var admission = new CompletableFuture<Void>();
                var request =
                        fixture.withPermit(
                                jobs,
                                () ->
                                        fixture.spots.requestToSpot(
                                                sourceSpot,
                                                fixture.targetRid,
                                                "spot",
                                                spot.lifecycleGeneration(),
                                                fixture.local.lifecycleGeneration(),
                                                MetadataFrame.getDefaultInstance(),
                                                envelope(ZLinkChannelEnvelope.KIND_REQUEST, "R"),
                                                operations,
                                                operation,
                                                Function.identity(),
                                                admission));
                var next =
                        fixture.withPermit(
                                jobs,
                                () ->
                                        fixture.spots.sendToSpot(
                                                sourceSpot,
                                                fixture.targetRid,
                                                "spot",
                                                spot.lifecycleGeneration(),
                                                fixture.local.lifecycleGeneration(),
                                                MetadataFrame.getDefaultInstance(),
                                                envelope(ZLinkChannelEnvelope.KIND_COMMAND, "D")));

                // The earlier message ends before the request expires, so accepted() succeeds while
                // the request task is still waiting on the application executor.
                earlierRead.complete(Optional.empty());
                fixture.runNext();
                assertEquals(List.of("A"), fixture.entered);
                assertEquals(1, fixture.tasks.size(), "R must wait on the executor");

                var deadline =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, "deadline");
                switch (expiry) {
                    case PAST_DEADLINE -> passed.set(PAST_LONG_NANOS);
                    case REMOVED_FROM_REGISTRY ->
                            assertTrue(operations.discard(operation.id()), "must be pending");
                    case COMPLETED -> operation.completion().completeExceptionally(deadline);
                }
                fixture.runNext();
                assertEquals(List.of("A"), fixture.entered);
                if (expiry == Expiry.REMOVED_FROM_REGISTRY)
                    operation.completion().completeExceptionally(deadline);

                var failed =
                        assertThrows(
                                ExecutionException.class,
                                () -> request.toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, failed.getCause()).kind());
                assertTrue(admission.isCompletedExceptionally());
                fixture.runNext();
                next.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(List.of("A", "D"), fixture.entered);
                assertEquals(0, jobs.snapshot().queuedApplicationJobs());
                assertTrue(fixture.node.spotIngressOrder.isEmpty());
            }
        }
    }

    @Test
    void remoteUserSpotRequestThatExpiresAfterAcceptedDoesNotEnterHandler() throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(false);
                var failures = new Failures("spot")) {
            fixture.registerUserSpot("spot");
            fixture.sendRemoteUserSpot("spot", false, 0, "A");
            fixture.holdSource = true;
            fixture.receiveAndDispatch(jobs);
            fixture.holdSource = false;
            var replyFuture = fixture.sendRemoteUserSpot("spot", true, 42, "R");
            fixture.receiveAndDispatch(jobs);
            fixture.sendRemoteUserSpot("spot", false, 0, "D");
            fixture.receiveAndDispatch(jobs);
            assertEquals(3, jobs.snapshot().queuedApplicationJobs());

            fixture.sourceReads.getFirst().complete(fixture.source());
            fixture.runNext();
            assertEquals(List.of("A"), fixture.entered);
            assertEquals(1, fixture.tasks.size(), "R must wait on the executor");

            fixture.clock.addAndGet(PAST_LONG_NANOS);
            fixture.runNext();

            var reply = fixture.awaitReply(replyFuture);
            assertTrue(reply.hasReply(), reply.toString());
            assertEquals(42L, reply.getReply().getCorrelation());
            assertEquals(
                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                    reply.getReply().getTerminalResult());
            assertEquals(
                    FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT,
                    reply.getReply().getFailureCode());
            assertTrue(failures.next().contains("kind=request"));
            assertEquals(List.of("A"), fixture.entered);

            fixture.runNext();
            assertEquals(List.of("A", "D"), fixture.entered);
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            assertTrue(fixture.node.spotIngressOrder.isEmpty());
            assertNull(failures.records.peek(), "one request leaves one record");
        }
    }

    @Test
    void remoteUserSpotFastPathAndSendAreUnchanged() throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(false)) {
            fixture.registerUserSpot("spot");
            fixture.clockReads.set(0);
            var fast = fixture.sendRemoteUserSpot("spot", true, 7, "F");
            fixture.receiveAndDispatch(jobs);
            assertEquals(0, fixture.clockReads.get(), "fast path must not read the clock");
            fixture.runNext();
            assertEquals(List.of("F"), fixture.entered);
            assertTrue(fixture.awaitReply(fast).hasReply());

            // A waiting one-way send is limited only during its Store read, not on the executor.
            fixture.sendRemoteUserSpot("spot", false, 0, "A");
            fixture.holdSource = true;
            fixture.receiveAndDispatch(jobs);
            fixture.holdSource = false;
            fixture.sendRemoteUserSpot("spot", false, 0, "S");
            fixture.receiveAndDispatch(jobs);
            fixture.sourceReads.getFirst().complete(fixture.source());
            fixture.runNext();
            assertEquals(List.of("F", "A"), fixture.entered);
            fixture.clock.addAndGet(PAST_LONG_NANOS);
            fixture.runNext();
            assertEquals(List.of("F", "A", "S"), fixture.entered);
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            assertTrue(fixture.node.spotIngressOrder.isEmpty());
        }
    }

    @Test
    void remoteInstanceSpotRequestThatExpiresAfterAcceptedDoesNotEnterHandler() throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(true);
                var failures = new Failures("spot")) {
            fixture.registerInstanceSpot("spot");
            fixture.sendRemoteInstanceSpot("spot", false, 1L);
            fixture.holdAuthority = true;
            fixture.receiveAndDispatch(jobs);
            fixture.holdAuthority = false;
            var replyFuture = fixture.sendRemoteInstanceSpot("spot", true, 2L);
            fixture.receiveAndDispatch(jobs);
            fixture.sendRemoteInstanceSpot("spot", false, 3L);
            fixture.receiveAndDispatch(jobs);
            assertEquals(3, jobs.snapshot().queuedApplicationJobs());

            fixture.authorityReads.getFirst().complete(null);
            fixture.runNext();
            assertEquals(List.of("1"), fixture.entered);
            assertEquals(1, fixture.tasks.size(), "R must wait on the executor");

            fixture.clock.addAndGet(PAST_LONG_NANOS);
            fixture.runNext();

            var reply = fixture.awaitReply(replyFuture);
            assertTrue(reply.hasReply(), reply.toString());
            assertEquals(2L, reply.getReply().getCorrelation());
            assertEquals(
                    RequestTerminalResult.REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                    reply.getReply().getTerminalResult());
            assertEquals(
                    FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT,
                    reply.getReply().getFailureCode());
            assertTrue(failures.next().contains("kind=request"));
            assertEquals(List.of("1"), fixture.entered);

            fixture.runNext();
            assertEquals(List.of("1", "3"), fixture.entered);
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            assertTrue(fixture.node.instanceSpotIngressOrder.isEmpty());
            assertNull(failures.records.peek(), "one request leaves one record");
        }
    }

    @Test
    void remoteInstanceSpotFastPathAndSendAreUnchanged() throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(true)) {
            fixture.registerInstanceSpot("spot");
            fixture.clockReads.set(0);
            var fast = fixture.sendRemoteInstanceSpot("spot", true, 1L);
            fixture.receiveAndDispatch(jobs);
            assertEquals(0, fixture.clockReads.get(), "fast path must not read the clock");
            fixture.runNext();
            assertEquals(List.of("1"), fixture.entered);
            assertTrue(fixture.awaitReply(fast).hasReply());

            fixture.sendRemoteInstanceSpot("spot", false, 2L);
            fixture.holdAuthority = true;
            fixture.receiveAndDispatch(jobs);
            fixture.holdAuthority = false;
            fixture.sendRemoteInstanceSpot("spot", false, 3L);
            fixture.receiveAndDispatch(jobs);
            fixture.authorityReads.getFirst().complete(null);
            fixture.runNext();
            assertEquals(List.of("1", "2"), fixture.entered);
            fixture.clock.addAndGet(PAST_LONG_NANOS);
            fixture.runNext();
            assertEquals(List.of("1", "2", "3"), fixture.entered);
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            assertTrue(fixture.node.instanceSpotIngressOrder.isEmpty());
        }
    }

    private static ZLinkApplicationJobQueue jobQueue() {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.empty(),
                new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
    }

    private static List<Message> envelope(int kind, String body) {
        var header =
                ZLinkChannelEnvelope.create(
                        kind,
                        "",
                        "msg",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null);
        return ZLinkChannelEnvelope.encode(
                header, Message.from(body.getBytes(StandardCharsets.UTF_8)));
    }

    private static final class Failures extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        private final Level previous;
        private final LinkedBlockingQueue<String> records = new LinkedBlockingQueue<>();
        private final String spotId;

        Failures(String spotId) {
            this.spotId = spotId;
            this.previous = logger.getLevel();
            logger.setLevel(Level.ALL);
            logger.addHandler(this);
        }

        String next() throws InterruptedException {
            var line = records.poll(5, TimeUnit.SECONDS);
            assertNotNull(line, "the failed request left no record");
            return line;
        }

        @Override
        public void publish(LogRecord record) {
            var line = record.getMessage();
            if (line.contains("zlink.dispatch_error") && line.contains(spotId)) records.add(line);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
            logger.setLevel(previous);
        }
    }

    private static final class Fixture implements AutoCloseable {
        final RoutingId targetRid = RoutingId.from("queue-deadline-target");
        final RoutingId sourceRid = RoutingId.from("queue-deadline-source");
        final ZLinkServiceNodeDescriptor local = descriptor(targetRid);
        final AtomicLong clock = new AtomicLong(1_000_000_000L);
        final AtomicInteger clockReads = new AtomicInteger();
        final LinkedBlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
        final List<CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>>
                sourceReads = new CopyOnWriteArrayList<>();
        final List<CompletableFuture<RuntimeException>> authorityReads =
                new CopyOnWriteArrayList<>();
        final List<String> entered = new CopyOnWriteArrayList<>();
        final Context context = Zlink.createContext();
        final ZLinkJavaRawServicePort port = new ZLinkJavaRawServicePort(context);
        final ZLinkJavaRawServicePort peerPort = new ZLinkJavaRawServicePort(context);
        final systems.zlink.contracts.sockets.RouterSocket router;
        final systems.zlink.contracts.sockets.RouterSocket peer;
        final ZLinkJavaRawMeshNode node;
        final ZLinkJavaRawSpotNode spots;
        boolean holdSource;
        boolean holdAuthority;

        Fixture(boolean instance) throws Exception {
            var topology = new ZLinkServiceTopologyRegistry(local);
            router = port.openRouter(targetRid, true);
            port.ensureReceivePollerRegistered(router);
            peer = peerPort.openRouter(sourceRid);
            peerPort.ensureReceivePollerRegistered(peer);
            peer.options().probe(true);
            var endpoint = "inproc://spot-queue-deadline-" + UUID.randomUUID();
            router.bind(endpoint);
            peer.connect(endpoint);
            node =
                    new ZLinkJavaRawMeshNode(
                            "queue-deadline",
                            System::currentTimeMillis,
                            () -> {
                                clockReads.incrementAndGet();
                                return clock.get();
                            },
                            ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                            ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT,
                            port,
                            this::execute,
                            router,
                            local,
                            topology,
                            Map.of());
            node.setRoutingId(targetRid);
            node.setDefaultRequestTimeout(LONG);
            admitPeer();
            var options = new ZLinkDispatchOptionsRegistration();
            options.messageFlow(ZLinkMessageFlowLogMode.ERRORS);
            node.setDispatchErrorReporter(
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run));
            node.setPeerAuthorityResolver(
                    (mesh, rid, generation) -> {
                        if (holdSource && rid.equals(sourceRid)) {
                            var pending =
                                    new CompletableFuture<
                                            Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>();
                            sourceReads.add(pending);
                            return pending;
                        }
                        return CompletableFuture.completedFuture(source());
                    });
            spots = (ZLinkJavaRawSpotNode) node.spotNode();
            spots.setSpotAdmissionResolver(
                    (spot, generation, intent, present, route) -> {
                        if (!holdAuthority) return CompletableFuture.completedFuture(null);
                        var pending = new CompletableFuture<RuntimeException>();
                        authorityReads.add(pending);
                        return pending;
                    });
            if (instance) spots.registerInstanceSpotType("room", new Room());
        }

        ZLinkJavaRawSpot registerUserSpot(String spotId) {
            var spot = (ZLinkJavaRawSpot) spots.createSpot(spotId, 1L);
            spots.rememberSpotAuthority(targetRid, spotId, 1L, 1L, 1L);
            spot.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            var text =
                                    new String(
                                            received.parts().getLast().toByteArray(),
                                            StandardCharsets.UTF_8);
                            entered.add(text);
                            if (received.isRequest())
                                received.reply(List.of(Message.from(new byte[] {1})));
                            received.close();
                            admission.complete(null);
                            return CompletableFuture.completedFuture(null);
                        }
                    });
            return spot;
        }

        void registerInstanceSpot(String spotId) {
            spots.registerInstanceSpotAuthority("room", instanceRoute(spotId));
        }

        CompletableFuture<List<byte[]>> sendRemoteUserSpot(
                String spotId, boolean request, long correlation, String body) throws Exception {
            var message =
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            request,
                            request ? correlation : null,
                            1L,
                            correlation == 0 ? 1L : correlation,
                            0,
                            "caller",
                            new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                    spotId, 1L, targetRid, local.lifecycleGeneration(), 1L, 1L));
            return sendRecord(ZLinkRouteMeshApplicationWire.spot(message), request, body);
        }

        CompletableFuture<List<byte[]>> sendRemoteInstanceSpot(
                String spotId, boolean request, long operation) throws Exception {
            var header =
                    new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                            instanceRoute(spotId),
                            true,
                            1L,
                            sourceRid,
                            null,
                            request,
                            7L,
                            operation,
                            request ? operation : null);
            return sendRecord(
                    ZLinkRouteMeshApplicationWire.instance(
                            header, MetadataFrame.getDefaultInstance()),
                    request,
                    Long.toString(operation));
        }

        private CompletableFuture<List<byte[]>> sendRecord(
                ServiceRecord record, boolean request, String body) throws Exception {
            var parts =
                    envelope(
                            request
                                    ? ZLinkChannelEnvelope.KIND_REQUEST
                                    : ZLinkChannelEnvelope.KIND_COMMAND,
                            body);
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts);
            Message wire;
            try {
                wire =
                        ZLinkServiceM6AWireCodec.encodeRecordMessage(
                                record, payload.payloadForCodec());
            } finally {
                Message.closeAll(parts);
            }
            byte[] frame;
            try (wire) {
                frame = wire.toByteArray();
            }
            if (request) {
                return peerPort.request(
                                peer, targetRid, List.of(frame), Duration.ofSeconds(10), null)
                        .toCompletableFuture();
            }
            peerPort.send(peer, targetRid, List.of(frame))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            return null;
        }

        private void admitPeer() throws Exception {
            var wire = new ZLinkServiceM6AWireCodec();
            var peerDescriptor = descriptor(sourceRid);
            for (int command :
                    new int[] {
                        ServiceRecord.HELLO_FIELD_NUMBER, ServiceRecord.ADMIT_FIELD_NUMBER
                    }) {
                if (command == ServiceRecord.ADMIT_FIELD_NUMBER)
                    ZLinkJavaRawMeshNodeTesting.submitHello(node, sourceRid);
                peerPort.send(
                                peer,
                                targetRid,
                                List.of(wire.encodeAdmission(command, peerDescriptor)))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                try (var inbound = receiveRecord()) {
                    node.dispatch(inbound);
                }
            }
            assertEquals(1, node.status().admittedPeerCount());
        }

        private ZLinkJavaRawServicePort.Inbound receiveRecord() {
            long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            int lastBits = -1;
            int probes = 0;
            while (System.nanoTime() < until) {
                var inbound = port.receiveNow(router);
                if (inbound != null) {
                    if (!inbound.frames().isEmpty() && inbound.frames().getFirst().length != 0)
                        return inbound;
                    probes++;
                    inbound.close();
                    continue;
                }
                long remaining = until - System.nanoTime();
                if (remaining <= 0) break;
                lastBits = port.waitForReady(router, Duration.ofNanos(remaining));
            }
            throw new AssertionError(
                    "service record was not received; lastBits="
                            + lastBits
                            + " probes="
                            + probes
                            + " admitted="
                            + node.status().admittedPeerCount());
        }

        void receiveAndDispatch(ZLinkApplicationJobQueue jobs) {
            var received = receiveRecord();
            withPermit(
                    jobs,
                    () -> {
                        node.dispatch(received);
                        return null;
                    });
        }

        ServiceRecord awaitReply(CompletableFuture<List<byte[]>> response) throws Exception {
            long until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (!response.isDone() && System.nanoTime() < until) {
                peerPort.waitForReady(peer, Duration.ZERO);
                try (var ignored = peerPort.receiveNow(peer)) {}
            }
            var frames = response.get(5, TimeUnit.SECONDS);
            return ZLinkJavaRawMeshNodeTesting.record(frames.getFirst());
        }

        <T> T withPermit(ZLinkApplicationJobQueue jobs, Supplier<T> work) {
            var permit = jobs.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                return work.get();
            } finally {
                permit.abandonReservation();
            }
        }

        void execute(Runnable task) {
            tasks.add(task);
        }

        void runNext() {
            var task = tasks.poll();
            assertNotNull(task, "expected a queued application task");
            task.run();
        }

        private Optional<ZLinkInternalMeshNode.PeerAuthorityFence> source() {
            return Optional.of(
                    new ZLinkInternalMeshNode.PeerAuthorityFence(sourceRid, 1L, "owner", 1L));
        }

        private ZLinkServiceM6BWireCodec.InstanceRouteFence instanceRoute(String spotId) {
            return new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                    targetRid, 1L, spotId, 1L, "owner", 1L, 1L, "version");
        }

        private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
            return new ZLinkServiceNodeDescriptor(
                    "queue-deadline",
                    rid,
                    1L,
                    1L,
                    "inproc://" + rid,
                    List.of(),
                    ZLinkServiceNodeDescriptor.State.SERVING,
                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                    1,
                    List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                    ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                    1,
                    1,
                    0,
                    0,
                    0);
        }

        @Override
        public void close() {
            node.close();
            Runnable task;
            while ((task = tasks.poll()) != null) task.run();
            peer.close();
            router.close();
            peerPort.close();
            port.close();
            context.close();
        }

        private final class Room implements ZLinkInternalMeshNode.InstanceSpotActivationHandler {
            @Override
            public CompletionStage<Void> activate(
                    String type,
                    ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                    ZLinkBackendSpot spot) {
                throw new AssertionError("unexpected cold activation");
            }

            @Override
            public CompletionStage<Void> admitExisting(
                    ZLinkServiceM6BWireCodec.InstanceRouteFence current,
                    ZLinkServiceM6BWireCodec.InstanceSpotMessage message,
                    ZLinkBackendReceived received,
                    Predicate<ZLinkServiceM6BWireCodec.InstanceRouteFence> stageIngress) {
                entered.add(
                        new String(
                                received.parts().getLast().toByteArray(), StandardCharsets.UTF_8));
                if (received.isRequest()) received.reply(List.of(Message.from(new byte[] {1})));
                received.close();
                return CompletableFuture.completedFuture(null);
            }
        }
    }
}
