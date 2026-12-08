package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkProviderAuthorityRepositoryTestAccess.encodeReplyRow;
import static systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.BINARY_CONTENT_TYPE;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.CoordinatorFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.Operation;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.RelocationId;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.ReplyRelay;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.ReplyRelayAck;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.RequestSourceFence;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec.ApplicationPayloadEnvelopeV1;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkJavaRequesterReplyRelayTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final long ROUTE = 33;
    private static final long LEASE = 7;
    private static final String OWNER = "owner";
    private static final ZLinkServiceRelocationWireCodec CODEC =
            new ZLinkServiceRelocationWireCodec();

    @Test
    void remoteRequesterReceivesFirstTerminalAndAcknowledgesDuplicates() throws Exception {
        try (var mesh = new Mesh()) {
            var request = mesh.register();
            var relay = mesh.relay(request.id(), ROUTE, mesh.coordinator());
            assertEquals(
                    ReplyRelayAck.TERMINAL_RECEIVED,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
            assertTrue(request.isDone(), "requester must complete before the target receives ACK");
            assertEquals(42, await(request));
            assertEquals(
                    ReplyRelayAck.ALREADY_TERMINAL,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
        }
    }

    @Test
    void failureTerminalReachesOriginalRequesterExactlyOnce() throws Exception {
        try (var mesh = new Mesh()) {
            var failureDeliveries = new AtomicInteger();
            var registry = mesh.requester.operationRegistry();
            var operation =
                    ZLinkServiceOperationRegistry.<Integer>prepareOperation(UUID.randomUUID());
            await(
                    registry.submitTerminal(
                            operation.id(),
                            WAIT,
                            terminal -> {
                                mesh.requester.registerActorRelocationReply(
                                        operation,
                                        ROUTE,
                                        ignored -> -1,
                                        failure -> {
                                            failureDeliveries.incrementAndGet();
                                            return failure;
                                        });
                                return new CompletableFuture<>();
                            },
                            ignored -> {},
                            operation));
            var success = mesh.relay(operation.id(), ROUTE, mesh.coordinator());
            var failure =
                    ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.INTERNAL_FAILURE);
            var relay =
                    new ReplyRelay(
                            success.operation(),
                            success.replyRouteId(),
                            success.relocation(),
                            success.targetAttemptGeneration(),
                            success.coordinator(),
                            success.participantId(),
                            success.sequence(),
                            failure[0],
                            failure[1]);
            assertEquals(
                    ReplyRelayAck.TERMINAL_RECEIVED,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
            var error = assertThrows(ExecutionException.class, () -> await(operation));
            assertEquals(
                    ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                    assertInstanceOf(ZLinkFrameworkException.class, error.getCause()).kind());
            assertEquals(
                    ReplyRelayAck.ALREADY_TERMINAL,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
            assertEquals(1, failureDeliveries.get());
            assertEquals(0, registry.pendingCount());
        }
    }

    enum AckMismatch {
        RELOCATION,
        COORDINATOR,
        OPERATION,
        REPLY_ROUTE,
        SOURCE_LEASE
    }

    @ParameterizedTest
    @EnumSource(AckMismatch.class)
    void mismatchedAckLeavesRelayPendingUntilExactAck(AckMismatch mismatch) throws Exception {
        try (var mesh = new Mesh()) {
            // The requester will send no automatic ACK for a waiting operation on another route.
            var request = mesh.register();
            var relay = mesh.relay(request.id(), ROUTE + 1, mesh.coordinator());
            var source = mesh.fence();
            var coordinator = relay.coordinator();
            var store = new ZLinkInMemoryLocationStore();
            var repository = new ZLinkProviderLocationRepository(store);
            var writer =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    await(repository.claimOwnerLease(coordinator.ownerId(), WAIT)))
                            .token();
            var row =
                    new ZLinkRelocationReplyRow(
                            new UUID(relay.relocation().high(), relay.relocation().low()),
                            ZLinkAuthorityKeyCodec.actor("actor"),
                            new ZLinkRelocationReplyRow.Source(
                                    source.ownerId(), source.leaseGeneration(),
                                    source.nodeRid().toHex(), source.nodeGeneration()),
                            request.id().toString().replace("-", ""),
                            Long.toUnsignedString(relay.replyRouteId()),
                            writer,
                            State.PENDING,
                            CODEC.encodeStoredReply(relay, replyPayload(relay)));
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    await(
                            store.write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(),
                                            List.of(
                                                    new ZLinkStorePut(
                                                            row.key(),
                                                            encodeReplyRow(row),
                                                            row.retention()))),
                                    () -> false)));
            var pending = mesh.send(relay, WAIT).toCompletableFuture();
            var settlement =
                    pending.thenCompose(
                            encoded ->
                                    repository.updateRelocationReply(
                                            row.withState(
                                                    CODEC.decodeReplyRelayAck(encoded).status()
                                                                    == ReplyRelayAck
                                                                            .TERMINAL_RECEIVED
                                                            ? State.TERMINAL_RECEIVED
                                                            : State.ALREADY_TERMINAL),
                                            () -> false));
            var invalid =
                    new ReplyRelayAck(
                            mismatch == AckMismatch.RELOCATION
                                    ? new RelocationId(4, 6)
                                    : relay.relocation(),
                            mismatch == AckMismatch.COORDINATOR
                                    ? new CoordinatorFence(
                                            coordinator.ownerId(),
                                            coordinator.leaseGeneration(),
                                            coordinator.nodeRid(),
                                            coordinator.nodeGeneration(),
                                            "different")
                                    : coordinator,
                            mismatch == AckMismatch.OPERATION
                                    ? new Operation(
                                            relay.operation().high(), relay.operation().low() ^ 1)
                                    : relay.operation(),
                            mismatch == AckMismatch.REPLY_ROUTE
                                    ? relay.replyRouteId() + 1
                                    : relay.replyRouteId(),
                            mismatch == AckMismatch.SOURCE_LEASE
                                    ? new RequestSourceFence(
                                            source.ownerId(),
                                            source.leaseGeneration() + 1,
                                            source.nodeRid(),
                                            source.nodeGeneration())
                                    : source,
                            ReplyRelayAck.TERMINAL_RECEIVED);
            await(mesh.sendAck(invalid));
            assertThrows(TimeoutException.class, () -> pending.get(200, TimeUnit.MILLISECONDS));
            assertEquals(
                    State.PENDING,
                    await(
                                    repository.readRelocationReply(
                                            row.relocationId(),
                                            row.source(),
                                            row.operationId(),
                                            () -> false))
                            .orElseThrow()
                            .state());

            var exact =
                    new ReplyRelayAck(
                            relay.relocation(),
                            coordinator,
                            relay.operation(),
                            relay.replyRouteId(),
                            source,
                            ReplyRelayAck.ALREADY_TERMINAL);
            await(mesh.sendAck(exact));
            assertEquals(exact, CODEC.decodeReplyRelayAck(await(pending)));
            assertEquals(State.ALREADY_TERMINAL, await(settlement).state());
            assertFalse(request.isDone());
        }
    }

    @Test
    void normallyCompletedRequestAcknowledgesAnAlreadyTerminalRelay() throws Exception {
        try (var mesh = new Mesh()) {
            var request = mesh.register();
            mesh.requester.operationRegistry().complete(request.id(), 17);
            assertEquals(17, await(request));
            var relay = mesh.relay(request.id(), ROUTE, mesh.coordinator());
            assertEquals(
                    ReplyRelayAck.ALREADY_TERMINAL,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
            assertEquals(17, await(request));
        }
    }

    @Test
    void registryContainsOnlyRequestsAwaitingDirectOrRelayedResults() throws Exception {
        try (var mesh = new Mesh()) {
            var registry = mesh.requester.operationRegistry();
            var direct = mesh.register();
            var relayed = mesh.register();
            var anotherDirect = mesh.register();
            assertEquals(3, registry.pendingCount());

            assertTrue(registry.complete(direct.id(), 17));
            assertEquals(17, await(direct));
            assertEquals(2, registry.pendingCount());

            var relay = mesh.relay(relayed.id(), ROUTE, mesh.coordinator());
            assertEquals(
                    ReplyRelayAck.TERMINAL_RECEIVED,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
            assertEquals(42, await(relayed));
            assertEquals(1, registry.pendingCount());

            assertTrue(registry.complete(anotherDirect.id(), 19));
            assertEquals(19, await(anotherDirect));
            assertEquals(0, registry.pendingCount());
            assertEquals(
                    ReplyRelayAck.ALREADY_TERMINAL,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
            assertEquals(0, registry.pendingCount());
        }
    }

    @Test
    void relayCompletesARequestInItsCallerRegistry() throws Exception {
        try (var mesh = new Mesh();
                var caller = new ZLinkServiceOperationRegistry()) {
            var request = mesh.register(caller);
            var relay = mesh.relay(request.id(), ROUTE, mesh.coordinator());
            assertEquals(1, caller.pendingCount());
            assertEquals(0, mesh.requester.operationRegistry().pendingCount());
            assertEquals(
                    ReplyRelayAck.TERMINAL_RECEIVED,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
            assertEquals(42, await(request));
            assertEquals(0, caller.pendingCount());
            assertEquals(
                    ReplyRelayAck.ALREADY_TERMINAL,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
        }
    }

    @Test
    void unknownOperationIsAcknowledgedWithCurrentRequesterFence() throws Exception {
        try (var mesh = new Mesh()) {
            var relay = mesh.relay(UUID.randomUUID(), ROUTE, mesh.coordinator());
            var ack = CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT)));
            assertEquals(ReplyRelayAck.ALREADY_TERMINAL, ack.status());
            assertEquals(mesh.fence(), ack.requestSource());
            assertEquals(0, mesh.requester.operationRegistry().pendingCount());
        }
    }

    @Test
    void wrongReplyRouteForPendingOperationGetsNoAck() throws Exception {
        try (var mesh = new Mesh()) {
            var request = mesh.register();
            assertNoAck(
                    mesh.send(
                            mesh.relay(request.id(), ROUTE + 1, mesh.coordinator()),
                            Duration.ofMillis(200)));
            assertFalse(request.isDone());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"rid", "generation", "owner", "lease"})
    void coordinatorMustMatchAdmittedPeerFence(String mismatch) throws Exception {
        try (var mesh = new Mesh()) {
            var request = mesh.register();
            var expected = mesh.coordinator();
            var invalid =
                    new CoordinatorFence(
                            mismatch.equals("owner") ? "another-owner" : expected.ownerId(),
                            mismatch.equals("lease")
                                    ? expected.leaseGeneration() + 1
                                    : expected.leaseGeneration(),
                            mismatch.equals("rid")
                                    ? mesh.relocationSource.routingId()
                                    : expected.nodeRid(),
                            mismatch.equals("generation")
                                    ? expected.nodeGeneration() ^ Long.MIN_VALUE
                                    : expected.nodeGeneration(),
                            expected.expectedAuthorityStoreVersion());
            assertNoAck(
                    mesh.send(mesh.relay(request.id(), ROUTE, invalid), Duration.ofMillis(200)));
            assertFalse(request.isDone());
            assertEquals(
                    1,
                    CODEC.decodeReplyRelayAck(
                                    await(
                                            mesh.send(
                                                    mesh.relay(request.id(), ROUTE, expected),
                                                    WAIT)))
                            .status());
            assertEquals(42, await(request));
        }
    }

    @Test
    void ackMustMatchExpectedRequesterLease() throws Exception {
        try (var mesh = new Mesh()) {
            var request = mesh.register();
            var relay = mesh.relay(request.id(), ROUTE, mesh.coordinator());
            var frames = frames(relay);
            var expected = mesh.fence();
            var stale =
                    new RequestSourceFence(
                            expected.ownerId(),
                            expected.leaseGeneration() + 1,
                            expected.nodeRid(),
                            expected.nodeGeneration());
            assertNoAck(
                    mesh.target.requestRelocationReplyRelay(
                            mesh.requester.routingId(),
                            stale,
                            frames.getFirst(),
                            frames.subList(1, frames.size()),
                            Duration.ofMillis(200)));
            assertEquals(42, await(request));
            assertEquals(
                    ReplyRelayAck.ALREADY_TERMINAL,
                    CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT))).status());
        }
    }

    @Test
    void targetRejectsAlreadyTerminalAckForEarlierRequesterLease() throws Exception {
        try (var mesh = new Mesh()) {
            var relay = mesh.relay(UUID.randomUUID(), ROUTE, mesh.coordinator());
            var frames = frames(relay);
            var current = mesh.fence();
            var previous =
                    new RequestSourceFence(
                            current.ownerId(),
                            current.leaseGeneration() - 1,
                            current.nodeRid(),
                            current.nodeGeneration());
            var ack = CODEC.decodeReplyRelayAck(await(mesh.send(relay, WAIT)));
            assertEquals(ReplyRelayAck.ALREADY_TERMINAL, ack.status());
            assertEquals(current, ack.requestSource());
            assertNoAck(
                    mesh.target.requestRelocationReplyRelay(
                            mesh.requester.routingId(),
                            previous,
                            frames.getFirst(),
                            frames.subList(1, frames.size()),
                            Duration.ofMillis(200)));
        }
    }

    @Test
    void targetRejectsADestinationDifferentFromItsExpectedAckSender() throws Exception {
        try (var mesh = new Mesh()) {
            var request = mesh.register();
            var frames = frames(mesh.relay(request.id(), ROUTE, mesh.coordinator()));
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    await(
                                            mesh.target.requestRelocationReplyRelay(
                                                    mesh.relocationSource.routingId(),
                                                    mesh.fence(),
                                                    frames.getFirst(),
                                                    frames.subList(1, frames.size()),
                                                    WAIT)));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            assertFalse(request.isDone());
        }
    }

    private static void assertNoAck(CompletionStage<byte[]> ack) {
        var error = assertThrows(ExecutionException.class, () -> await(ack));
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, error.getCause()).kind());
    }

    private static <T> T await(CompletionStage<T> value) throws Exception {
        return value.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static List<byte[]> frames(ReplyRelay relay) {
        return CODEC.encodeReplyRelayFrames(relay, replyPayload(relay));
    }

    private static ApplicationPayloadEnvelopeV1 replyPayload(ReplyRelay relay) {
        return relay.terminalResult() == 0
                ? new ApplicationPayloadEnvelopeV1("reply", BINARY_CONTENT_TYPE, new byte[] {42})
                : null;
    }

    private static final class Mesh implements AutoCloseable {
        private final systems.zlink.contracts.core.Context context = Zlink.createContext();
        private final ZLinkJavaRawMeshNode requester = node("requester");
        private final ZLinkJavaRawMeshNode relocationSource = node("relocation-source");
        private final ZLinkJavaRawMeshNode target = node("target");

        private Mesh() throws Exception {
            try {
                connect(target, requester);
                connect(relocationSource, requester);
                connect(target, relocationSource);
            } catch (Exception | Error failure) {
                close();
                throw failure;
            }
        }

        private ZLinkJavaRawMeshNode node(String name) {
            var node = new ZLinkJavaRawMeshNode(context, "mesh");
            node.setRoutingId(RoutingId.from(name));
            node.setBind("tcp://127.0.0.1:0");
            node.start();
            node.confirmLocalOwnerFence(
                    new PeerAuthorityFence(
                            node.routingId(), node.lifecycleGeneration(), OWNER, LEASE));
            return node;
        }

        private void connect(ZLinkJavaRawMeshNode first, ZLinkJavaRawMeshNode second)
                throws Exception {
            // The receiver authenticates command 33 from its admitted coordinator.
            // The sender authenticates command 46 from the pending row's requester fence.
            observe(second, first);
            first.connectPeer(second.status().localEndpoint(), second.routingId());
            // A node resends HELLO only at each liveness interval until ADMIT arrives
            // (spec 03-mesh-node.en.md:323-327), so a lost first HELLO costs one interval.
            // Wait up to the peer timeout, which spans more than one resend.
            long deadline =
                    System.nanoTime() + ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT.toNanos();
            while (!admitted(first, second) || !admitted(second, first)) {
                if (System.nanoTime() - deadline >= 0) {
                    throw new AssertionError(
                            "peer admission did not complete: "
                                    + first.routingId()
                                    + " peers="
                                    + first.peers()
                                    + ", "
                                    + second.routingId()
                                    + " peers="
                                    + second.peers());
                }
                Thread.sleep(1);
            }
        }

        private static boolean admitted(ZLinkJavaRawMeshNode node, ZLinkJavaRawMeshNode peer) {
            return node.peers().stream()
                    .anyMatch(
                            value ->
                                    value.routingId().equals(peer.routingId())
                                            && value.state() == MeshPeerState.ADMITTED);
        }

        private static void observe(ZLinkJavaRawMeshNode node, ZLinkJavaRawMeshNode peer)
                throws Exception {
            String endpoint = peer.status().localEndpoint();
            await(
                    node.observePeerAdmissionExpectation(
                            peer.routingId(),
                            endpoint,
                            peer.lifecycleGeneration(),
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.SERVER));
            await(
                    node.refreshSessionFences(
                            List.of(
                                    new ZLinkAutoConnectPeer(
                                            ZLinkAutoConnectType.ROUTE_MESH,
                                            "mesh",
                                            peer.routingId(),
                                            ZLinkLocationRole.ROUTER,
                                            endpoint,
                                            1,
                                            false,
                                            peer.lifecycleGeneration(),
                                            Map.of(),
                                            List.of(),
                                            OWNER,
                                            LEASE,
                                            Instant.now())),
                            null));
        }

        private ZLinkServiceOperationRegistry.Operation<Integer> register() throws Exception {
            return register(requester.operationRegistry());
        }

        private ZLinkServiceOperationRegistry.Operation<Integer> register(
                ZLinkServiceOperationRegistry registry) throws Exception {
            var operation =
                    ZLinkServiceOperationRegistry.<Integer>prepareOperation(UUID.randomUUID());
            await(
                    registry.submitTerminal(
                            operation.id(),
                            WAIT,
                            terminal -> {
                                requester.registerRelocationReply(
                                        registry,
                                        operation,
                                        ROUTE,
                                        reply -> Byte.toUnsignedInt(reply.payload().payload()[0]));
                                return new CompletableFuture<>();
                            },
                            ignored -> {},
                            operation));
            return operation;
        }

        private CoordinatorFence coordinator() {
            return new CoordinatorFence(
                    OWNER, LEASE, target.routingId(), target.lifecycleGeneration(), "initial");
        }

        private RequestSourceFence fence() {
            return new RequestSourceFence(
                    OWNER, LEASE, requester.routingId(), requester.lifecycleGeneration());
        }

        private ReplyRelay relay(UUID operation, long replyRoute, CoordinatorFence coordinator) {
            return new ReplyRelay(
                    new Operation(
                            operation.getMostSignificantBits(),
                            operation.getLeastSignificantBits()),
                    replyRoute,
                    new RelocationId(4, 5),
                    6,
                    coordinator,
                    1,
                    1,
                    0,
                    0);
        }

        private CompletionStage<byte[]> send(ReplyRelay relay, Duration timeout) {
            var frames = frames(relay);
            return target.requestRelocationReplyRelay(
                    requester.routingId(),
                    fence(),
                    frames.getFirst(),
                    frames.subList(1, frames.size()),
                    timeout);
        }

        private CompletionStage<Void> sendAck(ReplyRelayAck ack) {
            return requester.port.send(
                    requester.router, target.routingId(), List.of(CODEC.encodeReplyRelayAck(ack)));
        }

        @Override
        public void close() {
            try (var shared = context;
                    var requesting = requester;
                    var source = relocationSource;
                    var receiving = target) {
                // Resources close in reverse creation order.
            }
        }
    }
}
