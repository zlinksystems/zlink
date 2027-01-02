package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReceivedTesting;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.testing.ZLinkDescriptorLeaseTestFixture;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

final class BoundSessionRelayOrderTest {
    @ParameterizedTest
    @ValueSource(strings = {"fifo", "executor", "authority"})
    void relaysKeepArrivalOrderBeforeSequenceAcceptance(String schedule) throws Exception {
        try (var fixture = new Fixture(false, schedule.equals("authority"))) {
            fixture.send(1, 1);
            fixture.send(2, 1);
            if (schedule.equals("authority")) {
                assertEquals(2, fixture.resolutions.size());
                assertTrue(fixture.tasks.isEmpty());
                fixture.resolutions.get(1).complete(fixture.authority());
                fixture.resolutions.get(0).complete(fixture.authority());
            }
            fixture.drain(schedule.equals("executor"));
            assertEquals(List.of("1", "2"), fixture.delivered);
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
            assertTrue(fixture.tails.stream().allMatch(CompletableFuture::isDone));
        }
    }

    /**
     * A push carries no Session sequence, so its arrival order is the only order it has (spec
     * 00-foundation/04-interaction-model §4). The Store answers the read of the second push first.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void pushesKeepArrivalOrderWhileTheirSourceOwnerIsRead(boolean cachedBefore) throws Exception {
        assertArrivalOrder(cachedBefore, Fixture::push);
    }

    /** The same rule for the messages of one Spot: one origin, one destination. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void spotMessagesKeepArrivalOrderWhileTheirSourceOwnerIsRead(boolean cachedBefore)
            throws Exception {
        assertArrivalOrder(cachedBefore, Fixture::sendToSpot);
    }

    /**
     * Replacing the binding ends the relays of the previous one (spec
     * 04-session/02-session-actor-binding §6). A push belongs to no binding, so it still runs and
     * stays ahead of the push that arrives after the replacement.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waitingPushSurvivesTheBindingReplacementThatEndsTheRelayBehindIt(boolean pushAfter)
            throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.push(1);
            fixture.send(2, 1);
            fixture.bind(2);
            if (pushAfter) {
                fixture.push(3);
                fixture.resolutions.get(1).complete(fixture.authority());
                fixture.drain(false);
            }
            fixture.resolutions.get(0).complete(fixture.authority());
            fixture.drain(false);
            assertEquals(pushAfter ? List.of("1", "3") : List.of("1"), fixture.delivered);
        }
    }

    /** Whatever ends the read of the first message, the second one gets its turn. */
    @ParameterizedTest
    @CsvSource({
        "false, failed", "false, cancelled", "false, unknown",
        "true, failed", "true, cancelled", "true, unknown"
    })
    void messageThatLosesItsSourceOwnerReleasesTheNextMessage(boolean toSpot, String end)
            throws Exception {
        try (var fixture = new Fixture(true)) {
            BiConsumer<Fixture, Long> send = toSpot ? Fixture::sendToSpot : Fixture::push;
            send.accept(fixture, 1L);
            send.accept(fixture, 2L);
            fixture.resolutions.get(1).complete(fixture.authority());
            var first = fixture.resolutions.get(0);
            switch (end) {
                case "failed" -> first.completeExceptionally(new IllegalStateException("read"));
                case "cancelled" -> first.cancel(false);
                default -> first.complete(Optional.empty());
            }
            fixture.drain(false);
            assertEquals(List.of("2"), fixture.delivered);
            var order = toSpot ? fixture.node.spotIngressOrder : fixture.node.actorIngressOrder;
            assertTrue(order.isEmpty());
        }
    }

    @Test
    void waitingPushDoesNotHoldAnotherActor() throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.push(1);
            fixture.pushToOtherActor(2);
            fixture.resolutions.get(1).complete(fixture.authority());
            fixture.drain(false);
            assertEquals(List.of("2"), fixture.delivered);
            fixture.resolutions.get(0).complete(fixture.authority());
            fixture.drain(false);
            assertEquals(List.of("2", "1"), fixture.delivered);
        }
    }

    private static void assertArrivalOrder(boolean cachedBefore, BiConsumer<Fixture, Long> send)
            throws Exception {
        var confirmedStoreTime = new AtomicReference<>(ZLinkDescriptorLeaseTestFixture.STORE_NOW);
        var store = new SourceOwnerStore();
        try (var fixture = new Fixture(false)) {
            fixture.node.setPeerAuthorityResolver(
                    ZLinkLocationRuntimeTestAccess.peerAuthorityResolver(
                            store, expiresAt -> !confirmedStoreTime.get().isBefore(expiresAt)));
            if (cachedBefore) {
                send.accept(fixture, 3L);
                fixture.drain(false);
                assertEquals(List.of("3"), fixture.delivered);
                fixture.delivered.clear();
                confirmedStoreTime.set(ZLinkDescriptorLeaseTestFixture.STORE_NOW.plusSeconds(31));
                store.expiresAt = ZLinkDescriptorLeaseTestFixture.STORE_NOW.plusSeconds(60);
            }
            var firstRead = cachedBefore ? store.holdNextLeaseRead() : store.holdNextRead();
            send.accept(fixture, 1L);
            assertNull(
                    cachedBefore ? store.nextLeaseRead : store.nextRead,
                    "the first message must read its source owner");
            send.accept(fixture, 2L);
            fixture.drain(false);
            firstRead.complete(null);
            fixture.drain(false);
            assertEquals(List.of("1", "2"), fixture.delivered);
        }
    }

    @Test
    void duplicateAndLowerSequencesRemainStale() throws Exception {
        try (var fixture = new Fixture(false)) {
            fixture.send(1, 1);
            fixture.send(2, 1);
            fixture.send(2, 1);
            fixture.send(1, 1);
            fixture.drain(false);
            assertEquals(List.of("1", "2"), fixture.delivered);
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
        }
    }

    @Test
    void authorityFailureReleasesTheNextRelay() throws Exception {
        try (var fixture = new Fixture(false, true)) {
            fixture.send(1, 1);
            fixture.send(2, 1);
            fixture.resolutions.get(1).complete(fixture.authority());
            fixture.resolutions
                    .get(0)
                    .completeExceptionally(new IllegalStateException("authority failed"));
            fixture.drain(false);
            assertEquals(List.of("2"), fixture.delivered);
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
            assertTrue(fixture.tails.stream().allMatch(CompletableFuture::isDone));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "actor",
                "binding",
                "shutdown",
                "spot",
                "queuedActor",
                "queuedBinding",
                "queuedShutdown",
                "queuedSpot"
            })
    void retirementFinishesEveryPendingTailWithoutAuthorityCompletion(String retirement)
            throws Exception {
        try (var fixture = new Fixture(!retirement.startsWith("queued"))) {
            fixture.send(1, 1);
            fixture.send(2, 1);
            switch (retirement.replace("queued", "").toLowerCase(java.util.Locale.ROOT)) {
                case "actor" ->
                        fixture.spots
                                .destroyActor(fixture.actor, Duration.ofSeconds(1))
                                .toCompletableFuture()
                                .join();
                case "binding" -> fixture.bind(2);
                case "shutdown" -> fixture.node.close();
                case "spot" -> fixture.spots.close();
                default -> throw new AssertionError(retirement);
            }
            assertTrue(fixture.resolutions.stream().noneMatch(CompletableFuture::isDone));
            assertTrue(
                    fixture.tails.stream().allMatch(CompletableFuture::isCompletedExceptionally));
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
            fixture.drain(true);
            assertTrue(fixture.delivered.isEmpty());
            fixture.resolutions.forEach(resolution -> resolution.complete(fixture.authority()));
            fixture.drain(false);
            assertTrue(fixture.delivered.isEmpty());
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
        }
    }

    @Test
    void replacedBindingRejectsOldRelaysAndAcceptsNewBindingSequence() throws Exception {
        try (var fixture = new Fixture(false)) {
            fixture.send(1, 1);
            fixture.bind(2);
            fixture.send(2, 1);
            fixture.send(1, 2);
            fixture.drain(true);
            assertEquals(List.of("1"), fixture.delivered);
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
        }
    }

    @Test
    void actorCloseAlsoFinishesRelaysReceivedAfterBindingRetirement() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertTrue(
                    fixture.spots
                            .applyRemoteStreamBinding(
                                    fixture.source,
                                    1,
                                    "owner",
                                    1,
                                    new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                            1, fixture.route, fixture.session, false, 1),
                                    ignored -> {})
                            .toCompletableFuture()
                            .join());
            fixture.send(1, 1);
            assertFalse(fixture.tails.isEmpty());
            fixture.spots
                    .destroyActor(fixture.actor, Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .join();
            assertTrue(
                    fixture.tails.stream().allMatch(CompletableFuture::isCompletedExceptionally));
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
            fixture.drain(false);
            assertTrue(fixture.delivered.isEmpty());
        }
    }

    @Test
    void executorRejectionReleasesTheTailAndAllowsTheNextRelay() throws Exception {
        try (var fixture = new Fixture(false)) {
            fixture.rejectDispatch = true;
            fixture.send(1, 1);
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
            assertFalse(fixture.tails.isEmpty());
            assertTrue(fixture.tails.stream().allMatch(CompletableFuture::isDone));
            fixture.rejectDispatch = false;
            fixture.send(2, 1);
            fixture.drain(false);
            assertEquals(List.of("2"), fixture.delivered);
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
        }
    }

    @Test
    void refusedSpotMessageIsClosedAndAllowsTheNextOne() throws Exception {
        try (var fixture = new Fixture(false)) {
            fixture.rejectDispatch = true;
            fixture.sendToSpot(1);
            assertTrue(ReceivedTesting.isClosed(fixture.lastReceived));
            fixture.rejectDispatch = false;
            fixture.sendToSpot(2);
            fixture.drain(false);
            assertEquals(List.of("2"), fixture.delivered);
        }
    }

    @Test
    void deepTailRetirementSettlesEveryPendingRelay() throws Exception {
        try (var fixture = new Fixture(true)) {
            for (int sequence = 1; sequence <= 4096; sequence++) fixture.send(sequence, 1);
            fixture.spots
                    .destroyActor(fixture.actor, Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .join();
            assertEquals(4096, fixture.tails.size());
            assertTrue(
                    fixture.tails.stream().allMatch(CompletableFuture::isCompletedExceptionally));
            assertTrue(fixture.node.actorIngressOrder.isEmpty());
            fixture.drain(true);
            assertTrue(fixture.delivered.isEmpty());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final RoutingId source = RoutingId.from("relay-source");
        final RoutingId target = RoutingId.from("relay-target");
        final RoutingId session = RoutingId.from("relay-session");
        final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
        final List<CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>>
                resolutions = new ArrayList<>();
        final List<CompletableFuture<Void>> tails = new ArrayList<>();
        final List<String> delivered = new ArrayList<>();
        Received lastReceived;
        final systems.zlink.contracts.core.Context context = Zlink.createContext();
        final ZLinkJavaRawServicePort port = new ZLinkJavaRawServicePort(context);
        final systems.zlink.contracts.sockets.RouterSocket router = port.openRouter(target);
        boolean rejectDispatch;
        final ZLinkJavaRawMeshNode node;
        final ZLinkJavaRawSpotNode spots;
        final ZLinkBackendActorRef actor;
        final ZLinkServiceM6BWireCodec.ActorRouteFence route;
        final ZLinkServiceM6BWireCodec.ActorRouteFence otherRoute;

        Fixture(boolean deferAuthority) throws Exception {
            this(deferAuthority, false);
        }

        Fixture(boolean deferSourceAuthority, boolean deferTargetAuthority) throws Exception {
            var local = descriptor(target);
            var topology = new ZLinkServiceTopologyRegistry(local);
            assertEquals(
                    ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                    topology.admit(descriptor(source), "0", ServiceRecord.ADMIT_FIELD_NUMBER));
            node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "relay", port, router, local, topology, Map.of(), this::execute);
            node.setRoutingId(target);
            node.setPeerAuthorityResolver(
                    (mesh, rid, generation) -> {
                        if ((deferSourceAuthority && rid.equals(source))
                                || (deferTargetAuthority && rid.equals(target))) {
                            var pending =
                                    new CompletableFuture<
                                            Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>();
                            resolutions.add(pending);
                            return pending;
                        }
                        return CompletableFuture.completedFuture(
                                Optional.of(
                                        new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                rid, generation, "owner", 1)));
                    });
            spots = (ZLinkJavaRawSpotNode) node.spotNode();
            try (var create = Message.from("create")) {
                actor = spots.createActor("actor", create);
            }
            spots.rememberActorAuthority(actor, 1, 1, spots.localNodeGeneration());
            route = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, 1, 1, 1);
            ZLinkBackendActorRef other;
            try (var create = Message.from("create")) {
                other = spots.createActor("other", create);
            }
            spots.rememberActorAuthority(other, 1, 1, spots.localNodeGeneration());
            otherRoute = new ZLinkServiceM6BWireCodec.ActorRouteFence(other, 1, 1, 1);
            bind(1);
            var entry = spots.entrySpot();
            spots.rememberSpotAuthority(target, entry.spotId(), entry.lifecycleGeneration(), 1, 1);
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() == ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
                            try (var received = entry.recvRoute(ZLinkBackendRecvMode.DONT_WAIT)) {
                                delivered.add(received.parts().getLast().toUtf8String());
                            }
                        }
                        if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            delivered.add(info.actorMessages().get(1).message().toUtf8String());
                            info.actorMessages().forEach(ZLinkBackendActorReceived::close);
                        }
                    });
        }

        void bind(long generation) {
            assertTrue(
                    spots.applyRemoteStreamBinding(
                                    source,
                                    1,
                                    "owner",
                                    1,
                                    new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                            generation, route, session, true, generation),
                                    ignored -> {})
                            .toCompletableFuture()
                            .join());
        }

        void send(long sequence, long generation) {
            receive(
                    sequence,
                    route,
                    new ZLinkServiceM6BWireCodec.BoundSessionTail(session, generation, sequence));
        }

        void push(long operation) {
            receive(operation, route, null);
        }

        void pushToOtherActor(long operation) {
            receive(operation, otherRoute, null);
        }

        private void receive(
                long operation,
                ZLinkServiceM6BWireCodec.ActorRouteFence destination,
                ZLinkServiceM6BWireCodec.BoundSessionTail boundSession) {
            var header =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false, null, 1, operation, 0, null, destination, boundSession);
            receive(
                    ZLinkRouteMeshApplicationWire.actor(header, MetadataFrame.getDefaultInstance()),
                    operation);
        }

        void sendToSpot(long operation) {
            var entry = spots.entrySpot();
            var fence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            entry.spotId(), entry.lifecycleGeneration(), target, 1, 1, 1);
            var header =
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            false, null, 1, operation, 0, "source-spot", fence);
            receive(ZLinkRouteMeshApplicationWire.spot(header), operation);
        }

        private void receive(ServiceRecord record, long operation) {
            List<Message> frames;
            try (var packet = Message.from("MoveRequest");
                    var body = Message.from(Long.toString(operation))) {
                frames = ZLinkRouteMeshApplicationWire.messages(record, List.of(packet, body));
            }
            var received = new Received(source, frames.toArray(Message[]::new));
            lastReceived = received;
            node.dispatch(new ZLinkJavaRawServicePort.Inbound(source, null, received));
            tails.addAll(node.actorIngressOrder.tails());
        }

        Optional<ZLinkInternalMeshNode.PeerAuthorityFence> authority() {
            return Optional.of(new ZLinkInternalMeshNode.PeerAuthorityFence(source, 1, "owner", 1));
        }

        void execute(Runnable task) {
            if (rejectDispatch) {
                tails.addAll(node.actorIngressOrder.tails());
                throw new java.util.concurrent.RejectedExecutionException("controlled rejection");
            }
            tasks.addLast(task);
        }

        void drain(boolean reverse) {
            while (!tasks.isEmpty()) {
                if (reverse) tasks.removeLast().run();
                else tasks.removeFirst().run();
            }
        }

        @Override
        public void close() {
            node.close();
            drain(false);
            context.close();
        }
    }

    /** Knows both nodes; one descriptor read can be held while the later ones answer. */
    private static final class SourceOwnerStore extends ZLinkLocationStoreTestAdapter {
        static final Duration POLLING_INTERVAL = Duration.ofSeconds(1);
        private CompletableFuture<Void> nextRead;
        private CompletableFuture<Void> nextLeaseRead;
        private Instant expiresAt = ZLinkDescriptorLeaseTestFixture.STORE_NOW.plusSeconds(30);

        CompletableFuture<Void> holdNextRead() {
            return nextRead = new CompletableFuture<>();
        }

        CompletableFuture<Void> holdNextLeaseRead() {
            return nextLeaseRead = new CompletableFuture<>();
        }

        @Override
        public CompletionStage<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> listMeshNodes(
                String meshName, ZLinkPageRequest page) {
            var found =
                    new ZLinkLocationPage<>(
                            List.of(
                                    ZLinkDescriptorLeaseTestFixture.descriptor(
                                            "relay-source", "inproc://relay-source", "owner"),
                                    ZLinkDescriptorLeaseTestFixture.descriptor(
                                            "relay-target", "inproc://relay-target", "owner")),
                            null);
            var held = nextRead;
            nextRead = null;
            return held == null
                    ? CompletableFuture.completedFuture(found)
                    : held.thenApply(ignored -> found);
        }

        @Override
        public CompletionStage<ZLinkOwnerLeaseReadResult> readOwnerLease(String ownerId) {
            var found =
                    new ZLinkOwnerLeaseFound(
                            new ZLinkLocationOwnerToken(ownerId, 1),
                            expiresAt,
                            ZLinkDescriptorLeaseTestFixture.STORE_NOW);
            var held = nextLeaseRead;
            nextLeaseRead = null;
            return held == null
                    ? CompletableFuture.completedFuture(found)
                    : held.thenApply(ignored -> found);
        }
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
        return new ZLinkServiceNodeDescriptor(
                "relay",
                rid,
                1,
                1,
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
