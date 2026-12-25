/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.RequestTerminalResult;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Actor messages carry no deadline header, so their Store read uses the default request timeout of
 * the target MeshNode. A timed-out message ends alone and releases later messages of that Actor.
 */
final class ZLinkActorArrivalOrderTest {
    private static final Duration READ_TIMEOUT = Duration.ofMillis(200);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void blockedStoreReadEndsAtDefaultRequestTimeoutAndReleasesNextMessage(boolean request)
            throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture();
                var failures = new Failures("actor")) {
            fixture.holdSource = true;
            var firstReply = fixture.sendActor(request, 1L, "1");
            fixture.receiveAndDispatch(jobs);
            fixture.holdSource = false;
            fixture.sendActor(false, 2L, "2");
            fixture.receiveAndDispatch(jobs);
            assertEquals(1, fixture.sourceReads.size());
            fixture.drain();
            assertEquals(List.of(), fixture.delivered, "the later message must wait");

            assertTrue(
                    fixture.awaitTasks(1),
                    "the timed-out Actor message must enqueue its failure task");
            fixture.drain();
            String record = failures.next();
            assertTrue(record.contains(request ? "kind=request" : "kind=send"), record);
            if (request) {
                var reply = fixture.awaitReply(firstReply);
                assertTrue(reply.hasReply(), reply.toString());
                assertEquals(1L, reply.getReply().getCorrelation());
                assertEquals(
                        RequestTerminalResult.REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                        reply.getReply().getTerminalResult());
                assertEquals(
                        FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT,
                        reply.getReply().getFailureCode());
            }

            assertEquals(List.of("2"), fixture.delivered);
            assertTrue(fixture.node.actorIngressOrder.isEmpty());

            // A read that ends after the timeout does not revive the ended message.
            fixture.sourceReads.getFirst().complete(fixture.source());
            fixture.drain();
            assertEquals(List.of("2"), fixture.delivered);
            assertNull(failures.records.peek(), "one message leaves one failure record");

            fixture.sendActor(false, 3L, "3");
            fixture.receiveAndDispatch(jobs);
            fixture.drain();
            assertEquals(List.of("2", "3"), fixture.delivered);
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
        }
    }

    private static ZLinkApplicationJobQueue jobQueue() {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.empty(),
                new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
    }

    private static final class Failures extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        private final Level previous = logger.getLevel();
        private final LinkedBlockingQueue<String> records = new LinkedBlockingQueue<>();
        private final String actorId;

        Failures(String actorId) {
            this.actorId = actorId;
            logger.setLevel(Level.ALL);
            logger.addHandler(this);
        }

        String next() throws InterruptedException {
            var line = records.poll(3, TimeUnit.SECONDS);
            assertNotNull(line, "the failed Actor message left no diagnostic record");
            return line;
        }

        @Override
        public void publish(LogRecord record) {
            var line = record.getMessage();
            if (line.contains("zlink.dispatch_error") && line.contains(actorId)) records.add(line);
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
        final RoutingId targetRid = RoutingId.from("actor-arrival-target");
        final RoutingId sourceRid = RoutingId.from("actor-arrival-source");
        final ZLinkServiceNodeDescriptor local = descriptor(targetRid);
        final LinkedBlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
        final List<CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>>
                sourceReads = new CopyOnWriteArrayList<>();
        final List<String> delivered = new CopyOnWriteArrayList<>();
        final Context context = Zlink.createContext();
        final ZLinkJavaRawServicePort port = new ZLinkJavaRawServicePort(context);
        final ZLinkJavaRawServicePort peerPort = new ZLinkJavaRawServicePort(context);
        final RouterSocket router;
        final RouterSocket peer;
        final ZLinkJavaRawMeshNode node;
        final ZLinkJavaRawSpotNode spots;
        final ZLinkServiceM6BWireCodec.ActorRouteFence route;
        boolean holdSource;

        Fixture() throws Exception {
            var topology = new ZLinkServiceTopologyRegistry(local);
            router = port.openRouter(targetRid, true);
            port.ensureReceivePollerRegistered(router);
            peer = peerPort.openRouter(sourceRid);
            peerPort.ensureReceivePollerRegistered(peer);
            peer.options().probe(true);
            var endpoint = "inproc://actor-arrival-order-" + UUID.randomUUID();
            router.bind(endpoint);
            peer.connect(endpoint);
            node =
                    new ZLinkJavaRawMeshNode(
                            "actor-arrival",
                            System::currentTimeMillis,
                            System::nanoTime,
                            ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                            ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT,
                            port,
                            this::execute,
                            router,
                            local,
                            topology,
                            Map.of());
            node.setRoutingId(targetRid);
            node.setDefaultRequestTimeout(READ_TIMEOUT);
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
            ZLinkBackendActorRef actor;
            try (var create = Message.from("create")) {
                actor = spots.createActor("actor", create);
            }
            spots.rememberActorAuthority(actor, 1L, 1L, spots.localNodeGeneration());
            route = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, 1L, 1L, 1L);
            var entry = spots.entrySpot();
            spots.rememberSpotAuthority(
                    targetRid, entry.spotId(), entry.lifecycleGeneration(), 1L, 1L);
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            delivered.add(info.actorMessages().get(1).message().toUtf8String());
                            info.actorMessages().forEach(ZLinkBackendActorReceived::close);
                        }
                    });
        }

        CompletableFuture<List<byte[]>> sendActor(boolean request, long operation, String body)
                throws Exception {
            var header =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            request,
                            request ? operation : null,
                            1L,
                            operation,
                            0,
                            null,
                            route,
                            null);
            var record =
                    ZLinkRouteMeshApplicationWire.actor(header, MetadataFrame.getDefaultInstance());
            List<Message> frames;
            try (var packet = Message.from("MoveRequest");
                    var payload = Message.from(body)) {
                frames = ZLinkRouteMeshApplicationWire.messages(record, List.of(packet, payload));
            }
            byte[] frame;
            try {
                frame = frames.getFirst().toByteArray();
            } finally {
                Message.closeAll(frames);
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
            while (System.nanoTime() < until) {
                var inbound = port.receiveNow(router);
                if (inbound != null) {
                    if (!inbound.frames().isEmpty() && inbound.frames().getFirst().length != 0)
                        return inbound;
                    inbound.close();
                    continue;
                }
                long remaining = until - System.nanoTime();
                if (remaining <= 0) break;
                port.waitForReady(router, Duration.ofNanos(remaining));
            }
            throw new AssertionError("service record was not received");
        }

        void receiveAndDispatch(ZLinkApplicationJobQueue jobs) {
            var received = receiveRecord();
            var permit = jobs.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                node.dispatch(received);
            } finally {
                permit.abandonReservation();
            }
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

        void execute(Runnable task) {
            tasks.add(task);
        }

        boolean awaitTasks(int minimum) {
            long until = System.nanoTime() + Duration.ofSeconds(3).toNanos();
            while (tasks.size() < minimum && System.nanoTime() < until) {
                Thread.onSpinWait();
            }
            return tasks.size() >= minimum;
        }

        void drain() {
            for (Runnable task; (task = tasks.poll()) != null; ) {
                task.run();
            }
        }

        Optional<ZLinkInternalMeshNode.PeerAuthorityFence> source() {
            return Optional.of(
                    new ZLinkInternalMeshNode.PeerAuthorityFence(sourceRid, 1L, "owner", 1L));
        }

        private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
            return new ZLinkServiceNodeDescriptor(
                    "actor-arrival",
                    rid,
                    1L,
                    1L,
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

        @Override
        public void close() {
            sourceReads.forEach(read -> read.complete(source()));
            node.close();
            drain();
            peer.close();
            router.close();
            peerPort.close();
            port.close();
            context.close();
        }
    }
}
