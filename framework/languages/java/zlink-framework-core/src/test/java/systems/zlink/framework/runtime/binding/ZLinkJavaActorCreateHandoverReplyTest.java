package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration.LEGACY_JSON_CONTENT_TYPE;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.actors.ZLinkActorCreationCoordinator;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * An Actor create reply across a connection handover (Submit and completion §5, Spot Actor
 * membership §2). The reply belongs to the connection that carried its request. The same operation
 * asked again is answered on its own connection from the retained terminal record.
 */
final class ZLinkJavaActorCreateHandoverReplyTest {
    private static final String MESH = "mesh";
    private static final String ACTOR = "remote-actor";
    private static final String ACTOR_TYPE = "player";
    private static final Duration WAIT = Duration.ofSeconds(5);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void createAnswersItsRequestConnectionAndTheRepeatedOperationOnTheCurrentOne(
            boolean requestConnectionEnded) throws Exception {
        try (var fixture = new Fixture()) {
            var operation = fixture.reserve();
            var prior = fixture.connect();
            var reply = prior.request(operation, 58);
            prior.await(fixture.store.commitStarted::isDone);

            // Another connection takes the source RID while the create commits its terminal.
            var current = fixture.connect();
            if (requestConnectionEnded) fixture.end(prior);
            else assertFalse(reply.isDone());
            fixture.store.releaseCommit.complete(null);

            if (!requestConnectionEnded) {
                prior.await(reply::isDone);
                fixture.assertCreated(reply, operation, 58);
            }
            var repeated = current.request(operation, 59);
            current.await(repeated::isDone);
            fixture.assertCreated(repeated, operation, 59);
            assertEquals(1, fixture.creations.get(), "a repeated operation must not create again");
            if (requestConnectionEnded) {
                assertFalse(
                        reply.isDone() && !reply.isCompletedExceptionally(),
                        "an ended connection must not receive the reply");
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final String id = UUID.randomUUID().toString();
        private final RoutingId sourceRid = RoutingId.from("create-source-" + id);
        private final RoutingId targetRid = RoutingId.from("create-target-" + id);
        private final ZLinkServiceM6BWireCodec wire = new ZLinkServiceM6BWireCodec();
        private final AtomicInteger creations = new AtomicInteger();
        private final GatedCommitStore store = new GatedCommitStore();
        private final ZLinkProviderLocationRepository repository =
                new ZLinkProviderLocationRepository(store);
        private final List<SourceConnection> connections = new java.util.ArrayList<>();
        private final Context context = Zlink.createContext();
        private final ZLinkJavaRawMeshNode target = new ZLinkJavaRawMeshNode(context, MESH);
        private final ZLinkServiceOperationRegistry operations =
                new ZLinkServiceOperationRegistry();
        private final ZLinkStoreLocationResolvers discovery =
                new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        new ZLinkLocationOptions());
        private final ZLinkActorRuntime actors;
        private final systems.zlink.framework.runtime.locations.ZLinkLocationRuntime locationRuntime;
        private final systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle lifecycle;
        private final SocketMonitor disconnects;

        Fixture() throws Exception {
            var serializer = new ZLinkJsonMessageSerializer();
            actors =
                    new ZLinkActorRuntime(
                            spotNode(), Map.of(ACTOR_TYPE, PlayerFactory.class), WAIT, serializer);
            actors.setMeshName(MESH);
            locationRuntime =
                    new systems.zlink.framework.runtime.locations.ZLinkLocationRuntime(
                            ZLinkRegisteredLocationStores.fromUnified(repository),
                            Duration.ofHours(1),
                            Duration.ofMinutes(10));
            lifecycle =
                    new systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle(
                            locationRuntime);
            actors.setLocationLifecycle(lifecycle);
            target.setRoutingId(targetRid);
            target.setBind("tcp://127.0.0.1:0");
            target.setActorCreateOperationHandler(
                    new ZLinkActorCreationCoordinator(
                            MESH,
                            target,
                            operations,
                            repository,
                            discovery,
                            actors,
                            serializer,
                            new ZLinkActivationAdmission(1),
                            stableType -> true));
            target.start();
            disconnects =
                    target.port.inStateLane(
                            () -> target.router.monitorOpen(MonitorEventType.DISCONNECTED));
        }

        /** Publishes the target owner lease and descriptor so the target can reserve on arrival. */
        ZLinkServiceM6BWireCodec.ActorCreate reserve() throws Exception {
            locationRuntime.start(targetRid).toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
            var owner = locationRuntime.currentOwnerToken();
            var descriptor = descriptor(owner);
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    join(repository.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM))
                            .status());
            byte[] creating =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                    ACTOR_TYPE,
                                    ACTOR,
                                    descriptor.entrySpotId().orElseThrow(),
                                    descriptor.lifecycleGeneration(),
                                    1,
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    MESH,
                                    targetRid,
                                    descriptor.lifecycleGeneration());
            byte[] createRequest =
                    new ZLinkServiceM6AWireCodec()
                            .encodeApplicationPayload(
                                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                                            LEGACY_JSON_CONTENT_TYPE,
                                            "\"create\"".getBytes(StandardCharsets.UTF_8)));
            var createPayload =
                    new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                            .ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            LEGACY_JSON_CONTENT_TYPE,
                            "\"create\"".getBytes(StandardCharsets.UTF_8));
            return new ZLinkServiceM6BWireCodec.ActorCreate(
                    1,
                    3,
                    5,
                    sourceRid,
                    1,
                    ACTOR,
                    ACTOR_TYPE,
                    targetRid,
                    descriptor.lifecycleGeneration(),
                    createPayload,
                    System.currentTimeMillis() + Duration.ofSeconds(30).toMillis());
        }

        /**
         * Connects a source with the same RID and waits until the target admits this connection.
         */
        SourceConnection connect() throws Exception {
            long replaced = target.observePeerRoute(sourceRid).selectedGeneration();
            var source = new SourceConnection(this);
            connections.add(source);
            source.router.connect(target.advertisedEndpoint());
            source.await(
                    () -> {
                        long selected = target.observePeerRoute(sourceRid).selectedGeneration();
                        return selected != 0
                                && selected != replaced
                                && !source.port.routesSnapshot(source.router).isEmpty();
                    },
                    true);
            source.sendAdmission(ServiceRecord.HELLO_FIELD_NUMBER);
            source.await(() -> target.observePeerRoute(sourceRid).ready(), true);
            return source;
        }

        /** Closes the connection and waits until the target's ROUTER reports its end. */
        void end(SourceConnection source) throws Exception {
            connections.remove(source);
            source.close();
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (disconnects.recv(RecvFlags.DONT_WAIT) == null) {
                assertTrue(System.nanoTime() < deadline, "the connection end was not observed");
                Thread.sleep(1);
            }
        }

        void assertCreated(
                CompletableFuture<List<byte[]>> reply,
                ZLinkServiceM6BWireCodec.ActorCreate operation,
                long correlation)
                throws Exception {
            var decoded = wire.decodeActorCreateReply(join(reply), MESH, targetRid);
            assertEquals(correlation, decoded.correlation());
            assertEquals(RequestResult.OK.value(), decoded.terminal().terminalResult());
            var created = decoded.terminal().creation();
            assertEquals(ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED, created.result());
            assertEquals(ACTOR, created.actor().actorId());
            assertTrue(created.actor().objectGeneration() > 0);
            assertEquals(targetRid, created.actor().nodeRid());
        }

        private ZLinkInternalSpotNode spotNode() {
            var entrySpot =
                    (systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot)
                            Proxy.newProxyInstance(
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkBackendSpot.class.getClassLoader(),
                                    new Class<?>[] {
                                        systems.zlink.framework.runtime.internal.backend
                                                .ZLinkBackendSpot.class
                                    },
                                    (p, m, a) ->
                                            switch (m.getName()) {
                                                case "spotId" ->
                                                        "entry-00000000-0000-4000-8000-000000000001";
                                                default -> null;
                                            });
            return (ZLinkInternalSpotNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalSpotNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalSpotNode.class},
                            (proxy, method, args) ->
                                    switch (method.getName()) {
                                        case "routingId" -> targetRid;
                                        case "entrySpot" -> entrySpot;
                                        case "actorLookup" -> null;
                                        case "createActor" -> {
                                            creations.incrementAndGet();
                                            ((Message) args[2]).close();
                                            yield new ZLinkBackendActorRef(
                                                    targetRid, (String) args[0], (long) args[1]);
                                        }
                                        case "destroyActor" ->
                                                CompletableFuture.completedFuture(null);
                                        default -> {
                                            if (method.isDefault())
                                                yield InvocationHandler.invokeDefault(
                                                        proxy, method, args);
                                            throw new AssertionError(
                                                    "Unexpected Spot call: " + method);
                                        }
                                    });
        }

        private ZLinkMeshNodeDescriptor descriptor(ZLinkLocationOwnerToken owner) {
            return new ZLinkMeshNodeDescriptor(
                    MESH,
                    targetRid,
                    target.lifecycleGeneration(),
                    1,
                    target.advertisedEndpoint(),
                    Map.of(),
                    1,
                    List.of(
                            new ZLinkObjectCapability(
                                    ZLinkPlacementObjectKind.ACTOR,
                                    ACTOR_TYPE,
                                    ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                    true,
                                    0,
                                    true)),
                    ZLinkMeshNodeObjectRole.SERVER,
                    Optional.of("entry-00000000-0000-4000-8000-000000000001"),
                    100,
                    new ZLinkPlacementCapacity(
                            new ZLinkCapacityUsage(0, 0, 8),
                            new ZLinkCapacityUsage(0, 0, 0),
                            List.of()),
                    new ZLinkActivationConcurrency(0, 8),
                    Optional.empty(),
                    ZLinkFrameworkRuntimeState.SERVING,
                    "security",
                    owner.ownerId(),
                    owner.leaseGeneration(),
                    Instant.now());
        }

        private ZLinkServiceNodeDescriptor sourceDescriptor() {
            return new ZLinkServiceNodeDescriptor(
                    MESH,
                    sourceRid,
                    1,
                    1,
                    "inproc://" + sourceRid,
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
        public void close() throws Exception {
            store.releaseCommit.complete(null);
            try (context;
                    target;
                    operations;
                    discovery;
                    disconnects) {
                connections.forEach(SourceConnection::close);
                join(actors.closeAsync());
                lifecycle.close();
                locationRuntime.close();
            }
        }
    }

    /** One raw connection of the source; the test thread is its receive owner. */
    private static final class SourceConnection implements AutoCloseable {
        private final RoutingId targetRid;
        private final ZLinkServiceM6BWireCodec wire;
        private final ZLinkServiceM6AWireCodec admissionWire = new ZLinkServiceM6AWireCodec();
        private final ZLinkServiceNodeDescriptor descriptor;
        private final ZLinkJavaRawServicePort port;
        private final RouterSocket router;

        SourceConnection(Fixture fixture) {
            targetRid = fixture.targetRid;
            wire = fixture.wire;
            descriptor = fixture.sourceDescriptor();
            port = new ZLinkJavaRawServicePort(fixture.context);
            router = port.openRouter(fixture.sourceRid);
        }

        void sendAdmission(int command) throws Exception {
            port.send(
                            router,
                            targetRid,
                            List.of(admissionWire.encodeAdmission(command, descriptor)))
                    .toCompletableFuture()
                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
        }

        CompletableFuture<List<byte[]>> request(
                ZLinkServiceM6BWireCodec.ActorCreate operation, long correlation) {
            var command =
                    new ZLinkServiceM6BWireCodec.ActorCreate(
                            correlation,
                            operation.operationHigh(),
                            operation.operationLow(),
                            operation.sourceNodeRid(),
                            operation.sourceNodeGeneration(),
                            operation.actorId(),
                            operation.stableType(),
                            operation.targetNodeRid(),
                            operation.targetNodeGeneration(),
                            operation.payload(),
                            operation.deadlineUnixMs());
            return port.request(
                            router,
                            targetRid,
                            List.of(wire.encodeActorCreateHeader(command)),
                            Duration.ofSeconds(10),
                            null)
                    .toCompletableFuture();
        }

        /** Receives for this connection until the condition holds. */
        void await(BooleanSupplier condition) throws Exception {
            await(condition, false);
        }

        /**
         * Receives for this connection until the condition holds, optionally answering the target's
         * HELLO with ADMIT so the target accepts this route's admission (MeshNode §7.1).
         */
        void await(BooleanSupplier condition, boolean answerHello) throws Exception {
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (!condition.getAsBoolean()) {
                assertTrue(System.nanoTime() < deadline, "condition did not converge");
                if (port.waitForReadable(router, Duration.ofMillis(5))) {
                    try (var inbound = port.receiveNow(router)) {
                        if (answerHello
                                && inbound.size() == 1
                                && inbound.getFirst().length > 0
                                && ZLinkJavaRawMeshNodeTesting.observedCommand(inbound.getFirst())
                                        == ServiceRecord.HELLO_FIELD_NUMBER) {
                            sendAdmission(ServiceRecord.ADMIT_FIELD_NUMBER);
                        }
                    }
                }
            }
        }

        @Override
        public void close() {
            port.close();
        }
    }

    /** Holds the write that publishes the creation terminal. */
    private static final class GatedCommitStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate = new ZLinkInMemoryProviderLocationStore();
        final CompletableFuture<Void> commitStarted = new CompletableFuture<>();
        final CompletableFuture<Void> releaseCommit = new CompletableFuture<>();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (request.mutations().stream()
                    .noneMatch(
                            mutation -> mutation.key().value().startsWith("creation-terminal\0"))) {
                return delegate.write(request, cancellation);
            }
            commitStarted.complete(null);
            return releaseCommit.thenCompose(ignored -> delegate.write(request, cancellation));
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    private record Player(ZLinkActorContext context) implements ZLinkActor {}

    private static <T> T join(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }
}
