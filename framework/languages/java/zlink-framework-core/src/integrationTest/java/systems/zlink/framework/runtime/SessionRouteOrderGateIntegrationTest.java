/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamActor;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;
import systems.zlink.stream.connector.ZLinkStreamErrorCode;
import systems.zlink.stream.connector.ZLinkStreamException;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

@Timeout(60)
final class SessionRouteOrderGateIntegrationTest {
    private static final String MESH = "route-order-gate";
    private static final String STREAM = "clients";
    private static final String ACTOR_ID = "gate-actor";
    private static final String ACTOR_TYPE = "player";
    private static final String SPOT_TYPE = "room";
    private static final String RETURN_SPOT_TYPE = "return-room";
    private static final String ACTOR_KEY =
            ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(ACTOR_ID)).value();
    private static final RoutingId HOST_A_RID = RoutingId.from("gate-host-a");
    private static final RoutingId HOST_B_RID = RoutingId.from("gate-host-b");
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private static volatile GateStore store;
    private static volatile List<String> events;
    private static volatile CompletableFuture<Void> sealInstalled;
    private static volatile CompletableFuture<Void> route44Entered;
    private static volatile CompletableFuture<Void> route44Gate;
    private static volatile CompletableFuture<Void> route44Applied;
    private static volatile CompletableFuture<Void> joinedEntered;
    private static volatile CompletableFuture<Void> joinedGate;
    private static volatile CompletableFuture<Void> joinCompEntered;
    private static volatile CompletableFuture<ZLinkActorJoinCompletion> joinFailed;
    private static volatile CompletableFuture<Void> joinCompGate;
    private static volatile CompletableFuture<Void> entryJoined;
    private static volatile CompletableFuture<Void> sourceLeaveEntered;
    private static volatile CompletableFuture<Void> onActorJoinGate;
    private static volatile CompletableFuture<Void> onActorJoinEntered;
    private static volatile CompletableFuture<Void> heldRelayed;
    private static volatile Supplier<CompletionStage<Void>> hostBRouteSendOverride;
    private static final AtomicReference<ZLinkActorJoinCompletion> LAST_JOIN_COMPLETION =
            new AtomicReference<>();
    private static final AtomicReference<CompletionStage<Void>> HELD_RELAY_STAGE =
            new AtomicReference<>();
    private static final ConcurrentHashMap<String, CompletableFuture<Void>> TARGET_ADMITTED =
            new ConcurrentHashMap<>();
    private static final List<String> TRACKED_TAGS =
            List.of("M_HELD", "M_NEW_1", "M_NEW_2", "M_AFTER_44", "R_AFTER_44");
    private static volatile boolean pushInCallbacks;
    private static volatile boolean failOnJoinedActor;
    private static volatile Supplier<CompletionStage<Void>> extraJoinedWork;
    private static final AtomicReference<ZLinkServiceM6BWireCodec.SessionRelocationSeal> LAST_SEAL =
            new AtomicReference<>();
    private static final AtomicReference<ZLinkServiceM6BWireCodec.SessionRelocationRoute>
            LAST_ROUTE = new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> ALL_MSGS =
            new AtomicReference<>();
    private static final AtomicInteger EXPECTED_MSGS = new AtomicInteger();
    private static final AtomicInteger RECEIVED_MSGS = new AtomicInteger();
    private static final AtomicReference<Player> CURRENT_PLAYER = new AtomicReference<>();

    private void resetState() {
        store = new GateStore();
        events = new CopyOnWriteArrayList<>();
        sealInstalled = new CompletableFuture<>();
        route44Entered = new CompletableFuture<>();
        route44Gate = CompletableFuture.completedFuture(null);
        route44Applied = new CompletableFuture<>();
        joinedEntered = new CompletableFuture<>();
        joinedGate = CompletableFuture.completedFuture(null);
        joinCompEntered = new CompletableFuture<>();
        joinFailed = new CompletableFuture<>();
        joinCompGate = CompletableFuture.completedFuture(null);
        entryJoined = new CompletableFuture<>();
        sourceLeaveEntered = new CompletableFuture<>();
        onActorJoinEntered = new CompletableFuture<>();
        onActorJoinGate = CompletableFuture.completedFuture(null);
        heldRelayed = new CompletableFuture<>();
        hostBRouteSendOverride = null;
        LAST_JOIN_COMPLETION.set(null);
        HELD_RELAY_STAGE.set(null);
        TARGET_ADMITTED.clear();
        pushInCallbacks = false;
        failOnJoinedActor = false;
        extraJoinedWork = null;
        LAST_SEAL.set(null);
        LAST_ROUTE.set(null);
        ALL_MSGS.set(new CompletableFuture<>());
        EXPECTED_MSGS.set(0);
        RECEIVED_MSGS.set(0);
        CURRENT_PLAYER.set(null);
        GatewaySession.connected.clear();
    }

    private static CompletableFuture<Void> targetAdmitted(String tag) {
        return TARGET_ADMITTED.computeIfAbsent(tag, ignored -> new CompletableFuture<>());
    }

    @Test
    void command44ArrivesBeforeOnJoinedActorAndMessagesWaitInOrder() throws Exception {
        resetState();
        onActorJoinGate = new CompletableFuture<>();
        route44Gate = new CompletableFuture<>();
        joinedGate = new CompletableFuture<>();
        joinCompGate = new CompletableFuture<>();
        EXPECTED_MSGS.set(3);

        try (var hostA = startHostA(store);
                var bound = bindActor(hostA);
                var hostB = startHostB(store, meshEndpoint(hostA))) {
            connectRoutes(hostA, hostB);
            String roomId = "order-room";
            await(hostB.spotManager().getOrCreate(roomId, SPOT_TYPE).submit());

            // Pause target admission before Restore and hold command 44 at the Session owner so
            // M_HELD is guaranteed to enter the Session's sealed buffer before route 44 applies.
            var scheduled =
                    await(
                            hostA.actorClient()
                                    .requestToActor(ACTOR_ID, new JoinRoom(roomId))
                                    .timeout(TIMEOUT)
                                    .submit(String.class));
            assertEquals("scheduled", scheduled);
            await(onActorJoinEntered);
            onActorJoinGate.complete(null);
            await(sealInstalled);

            try {
                // Send held message while binding is sealed and command 44 is still gated.
                await(bound.actor().send(new ClientMsg("M_HELD")).submit());
                await(heldRelayed);
                CompletionStage<Void> heldStage = HELD_RELAY_STAGE.get();
                assertNotNull(heldStage);
                assertFalse(
                        heldStage.toCompletableFuture().isDone(),
                        "M_HELD relay must remain held behind the relocation seal before 44");
                assertFalse(
                        route44Applied.isDone(),
                        "command 44 must not have been applied while M_HELD was buffered");
                assertFalse(
                        targetAdmitted("M_HELD").isDone(),
                        "M_HELD must stay buffered at Session owner before command 44 applies");

                // Command 44 must be submitted by target before OnJoinedActor finishes.
                await(route44Entered);
                var routeCommand = LAST_ROUTE.get();
                assertNotNull(routeCommand);
                assertEquals(
                        ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                        routeCommand.action());
                assertEquals(HOST_B_RID, routeCommand.targetNodeRid());

                route44Gate.complete(null);
                await(route44Applied);
                await(heldStage);
                await(joinedEntered);

                // Send new messages after command 44 has been applied while OnJoinedActor is held.
                await(bound.actor().send(new ClientMsg("M_NEW_1")).submit());
                await(bound.actor().send(new ClientMsg("M_NEW_2")).submit());
                await(targetAdmitted("M_HELD"));
                await(targetAdmitted("M_NEW_1"));
                await(targetAdmitted("M_NEW_2"));

                // Neither held nor new messages may run before OnJoinedActor exits.
                assertFalse(
                        events.stream().anyMatch(e -> e.startsWith("msg:")),
                        "messages executed before OnJoinedActor finished: " + events);

                joinedGate.complete(null);
                await(joinCompEntered);

                // Messages must also wait behind onJoinCompleted.
                assertFalse(
                        events.stream().anyMatch(e -> e.startsWith("msg:")),
                        "messages executed before onJoinCompleted finished: " + events);

                joinCompGate.complete(null);
                await(ALL_MSGS.get());
            } finally {
                route44Gate.complete(null);
                joinedGate.complete(null);
                joinCompGate.complete(null);
            }

            assertEquals(
                    List.of(
                            "onJoinedActor:enter",
                            "onJoinedActor:exit",
                            "onJoinCompleted:enter",
                            "onJoinCompleted:exit",
                            "msg:M_HELD",
                            "msg:M_NEW_1",
                            "msg:M_NEW_2"),
                    List.copyOf(events));
            assertFalse(bound.client().closed().isDone(), "Session must remain connected");
        }
    }

    @Test
    void pushesInsideOnJoinedActorAndJoinCompletedArriveInOrderWithoutLoss() throws Exception {
        resetState();
        pushInCallbacks = true;

        try (var hostA = startHostA(store);
                var bound = bindActor(hostA);
                var hostB = startHostB(store, meshEndpoint(hostA))) {
            connectRoutes(hostA, hostB);
            String roomId = "push-room";
            await(hostB.spotManager().getOrCreate(roomId, SPOT_TYPE).submit());

            await(
                    hostA.actorClient()
                            .requestToActor(ACTOR_ID, new JoinRoom(roomId))
                            .timeout(TIMEOUT)
                            .submit(String.class));
            await(joinCompEntered);
            await(route44Applied);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (bound.client().pushes().size() < 4 && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertEquals(
                    List.of("push-joined-1", "push-joined-2", "push-comp-1", "push-comp-2"),
                    List.copyOf(bound.client().pushes()));
            assertFalse(bound.client().closed().isDone());
        }
    }

    @Test
    void onJoinedActorLongerThanDefaultThreeSecondsKeepsSessionConnected() throws Exception {
        resetState();
        joinedGate = new CompletableFuture<>();
        var flowMessages = new CopyOnWriteArrayList<String>();
        Logger flowLogger =
                Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        Handler flowHandler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String message = record.getMessage();
                        Throwable thrown = record.getThrown();
                        flowMessages.add(
                                thrown == null
                                        ? String.valueOf(message)
                                        : message + " | " + thrown);
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        ZLinkTelemetryTestFence.awaitIdle();
        flowLogger.addHandler(flowHandler);
        try (var hostA = startHostA(store);
                var bound = bindActor(hostA);
                var hostB = startHostB(store, meshEndpoint(hostA))) {
            connectRoutes(hostA, hostB);
            String roomId = "slow-room";
            await(hostB.spotManager().getOrCreate(roomId, SPOT_TYPE).submit());

            await(
                    hostA.actorClient()
                            .requestToActor(ACTOR_ID, new JoinRoom(roomId))
                            .timeout(TIMEOUT)
                            .submit(String.class));
            awaitJoinedEntered(flowMessages);

            // Hold OnJoinedActor for 3.5 seconds — longer than the default 3,000 ms seal timeout.
            CompletableFuture.delayedExecutor(3500, TimeUnit.MILLISECONDS)
                    .execute(() -> joinedGate.complete(null));
            await(joinCompEntered);

            assertFalse(
                    bound.client().closed().isDone(),
                    "Session closed while OnJoinedActor exceeded default seal timeout");
            assertTrue(route44Applied.isDone(), "command 44 must arrive before seal timeout");

            String pong =
                    await(bound.actor().request(new PingReq("after-slow")).submit(String.class));
            assertEquals("room:after-slow", pong);
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            flowLogger.removeHandler(flowHandler);
        }
    }

    @Test
    void unavailableAfterRouteSwitchKeepsSessionAndDropsQueuedOneWayOnce() throws Exception {
        resetState();
        joinCompGate = new CompletableFuture<>();
        var flowMessages = new CopyOnWriteArrayList<String>();
        Logger flowLogger =
                Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        Handler flowHandler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        flowMessages.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        ZLinkTelemetryTestFence.awaitIdle();
        flowLogger.addHandler(flowHandler);
        try (var hostA = startHostA(store);
                var bound = bindActor(hostA);
                var hostB = startHostB(store, meshEndpoint(hostA))) {
            connectRoutes(hostA, hostB);
            String roomId = "unavail-room";
            await(hostB.spotManager().getOrCreate(roomId, SPOT_TYPE).submit());

            await(
                    hostA.actorClient()
                            .requestToActor(ACTOR_ID, new JoinRoom(roomId))
                            .timeout(TIMEOUT)
                            .submit(String.class));
            await(joinCompEntered);
            await(route44Applied);

            // Queue a one-way message and a request after command 44 while onJoinCompleted is held,
            // and wait until hostB actually admits both onto the Actor ingress queue.
            await(bound.actor().send(new ClientMsg("M_AFTER_44")).submit());
            var queuedRequest =
                    bound.actor()
                            .request(new PingReq("R_AFTER_44"))
                            .submit(String.class)
                            .toCompletableFuture();
            await(targetAdmitted("M_AFTER_44"));
            await(targetAdmitted("R_AFTER_44"));

            // Fail onJoinCompleted so the Actor becomes unavailable after command 44 was applied.
            joinCompGate.completeExceptionally(
                    new IllegalStateException("simulated completion failure"));

            var firstError =
                    assertThrows(
                            ExecutionException.class,
                            () -> queuedRequest.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            var firstStreamError =
                    assertInstanceOf(ZLinkStreamException.class, firstError.getCause());
            assertEquals(ZLinkStreamErrorCode.REMOTE_ERROR, firstStreamError.errorCode());

            // A subsequent request must also fail without closing the Session.
            var secondError =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    bound.actor()
                                            .request(new PingReq("R_LATER"))
                                            .submit(String.class)
                                            .toCompletableFuture()
                                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            var secondStreamError =
                    assertInstanceOf(ZLinkStreamException.class, secondError.getCause());
            assertEquals(ZLinkStreamErrorCode.REMOTE_ERROR, secondStreamError.errorCode());

            // Verify the Framework error kind directly via actorClient as UNAVAILABLE.
            var directError =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    hostA.actorClient()
                                            .requestToActor(ACTOR_ID, new PingReq("R_DIRECT"))
                                            .timeout(TIMEOUT)
                                            .submit(String.class)
                                            .toCompletableFuture()
                                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            var directFrameworkError =
                    assertInstanceOf(ZLinkFrameworkException.class, directError.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, directFrameworkError.kind());

            assertFalse(
                    events.contains("msg:M_AFTER_44"),
                    "one-way message must not execute after Actor became unavailable: " + events);
            assertFalse(bound.client().closed().isDone(), "Session must remain connected");

            ZLinkTelemetryTestFence.awaitIdle();
            long droppedOneWayLogs =
                    flowMessages.stream()
                            .filter(
                                    message ->
                                            message.contains("packet=ClientMsg")
                                                    && message.contains("action=drop")
                                                    && message.contains("reason=stale_target")
                                                    && message.contains(
                                                            "error_type=ZLinkActorJoinCompletionSealedException"))
                            .count();
            assertEquals(
                    1,
                    droppedOneWayLogs,
                    "dropped one-way must be recorded once in flow: " + flowMessages);
            long unavailableRequestLogs =
                    flowMessages.stream()
                            .filter(
                                    message ->
                                            message.contains("packet=PingReq")
                                                    && message.contains("action=reply_error")
                                                    && message.contains("reason=stale_target")
                                                    && message.contains(
                                                            "error_type=ZLinkActorJoinCompletionSealedException"))
                            .count();
            assertEquals(
                    3,
                    unavailableRequestLogs,
                    "queued and subsequent requests must fail with UNAVAILABLE sealed error: "
                            + flowMessages);

            // Authority must remain on target (move is not rolled back).
            var repository = new ZLinkProviderLocationRepository(store);
            var snapshot =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            await(
                                    repository.read(
                                            ZLinkAuthorityKeyCodec.actor(ACTOR_ID), () -> false)));
            assertEquals(
                    HOST_B_RID,
                    snapshot.allocation().descriptor().rid(),
                    "authority must stay on target host");
        } finally {
            joinCompGate.complete(null);
            ZLinkTelemetryTestFence.awaitIdle();
            flowLogger.removeHandler(flowHandler);
        }
    }

    @Test
    void backToBackMovesAndSecondSealBeforeFirst44() throws Exception {
        // Sub-case A: second command 42 arrives while first command 44 is held at Session owner.
        resetState();
        route44Gate = new CompletableFuture<>();
        try (var hostA = startHostA(store);
                var bound = bindActor(hostA);
                var hostB = startHostB(store, meshEndpoint(hostA))) {
            connectRoutes(hostA, hostB);
            SpotRef room =
                    await(hostB.spotManager().getOrCreate("b2b-room", SPOT_TYPE).submit()).spot();
            await(
                    hostA.actorClient()
                            .requestToActor(ACTOR_ID, new JoinRoom("b2b-room"))
                            .timeout(TIMEOUT)
                            .submit(String.class));
            route44Entered.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            var firstSeal = LAST_SEAL.get();
            assertNotNull(firstSeal);
            var secondSeal =
                    new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                            new ZLinkServiceM6BWireCodec.RelocationIdentity(
                                    firstSeal.relocation().high() + 1,
                                    firstSeal.relocation().low() + 1),
                            firstSeal.coordinator(),
                            ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                            firstSeal.actor(),
                            firstSeal.session(),
                            HOST_A_RID,
                            ZLinkFrameworkRuntimeTestAccess.meshNode(hostA, MESH)
                                    .lifecycleGeneration());
            var sessionOwner = hostA.sessionActors(STREAM, firstSeal.session().sessionRid());
            var secondSealResult =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    sessionOwner
                                            .applyRelocationSealCommand(secondSeal)
                                            .toCompletableFuture()
                                            .get(2, TimeUnit.SECONDS));
            var secondSealError =
                    assertInstanceOf(
                            ZLinkConfigurationException.class, secondSealResult.getCause());
            assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, secondSealError.kind());

            // Release first command 44; first move completes cleanly and Session stays alive.
            route44Gate.complete(null);
            await(route44Applied);
            await(joinCompEntered);
            assertFalse(bound.client().closed().isDone());
            assertEquals(
                    "room:after-m1",
                    await(bound.actor().request(new PingReq("after-m1")).submit(String.class)));

            // Sub-case B: second cross-node move host-b -> host-a after first command 44 completed.
            route44Entered = new CompletableFuture<>();
            route44Applied = new CompletableFuture<>();
            joinedEntered = new CompletableFuture<>();
            joinCompEntered = new CompletableFuture<>();
            SpotRef returnRoom =
                    await(hostA.spotManager().getOrCreate("b2b-return", RETURN_SPOT_TYPE).submit())
                            .spot();
            await(
                    hostB.actorClient()
                            .requestToActor(ACTOR_ID, new JoinRoom("b2b-return"))
                            .timeout(TIMEOUT)
                            .submit(String.class));
            await(route44Applied);
            await(joinCompEntered);
            assertFalse(bound.client().closed().isDone());
            assertEquals(
                    "room:after-m2",
                    await(bound.actor().request(new PingReq("after-m2")).submit(String.class)));
            var repository = new ZLinkProviderLocationRepository(store);
            var afterSecondMove =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            await(
                                    repository.read(
                                            ZLinkAuthorityKeyCodec.actor(ACTOR_ID), () -> false)));
            assertEquals(HOST_A_RID, afterSecondMove.allocation().descriptor().rid());
            await(hostA.spotManager().close(returnRoom));
            await(hostB.spotManager().close(room));
        } finally {
            route44Gate.complete(null);
        }
    }

    @Test
    void sessionRouteSendFailurePreservesCommittedJoinAndOpensDispatch() throws Exception {
        resetState();
        var routeAttempts = new AtomicInteger();
        hostBRouteSendOverride =
                () -> {
                    routeAttempts.incrementAndGet();
                    return CompletableFuture.failedFuture(
                            ZLinkFrameworkErrorOrigin.framework(
                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                    "simulated session route send failure"));
                };
        try (var hostA = startHostA(store);
                var bound = bindActor(hostA);
                var hostB = startHostB(store, meshEndpoint(hostA))) {
            connectRoutes(hostA, hostB);
            SpotRef room =
                    await(hostB.spotManager().getOrCreate("route-fail-room", SPOT_TYPE).submit())
                            .spot();

            assertEquals(
                    "scheduled",
                    await(
                            hostA.actorClient()
                                    .requestToActor(ACTOR_ID, new JoinRoom("route-fail-room"))
                                    .timeout(TIMEOUT)
                                    .submit(String.class)));

            await(joinedEntered);
            await(joinCompEntered);
            await(sourceLeaveEntered);
            assertEquals(1, routeAttempts.get(), "command 44 must be attempted once");
            assertInstanceOf(
                    ZLinkActorJoinCompletion.Accepted.class,
                    LAST_JOIN_COMPLETION.get(),
                    "committed Join must report Accepted even when command 44 delivery fails");

            assertEquals(
                    "room:after-route-fail",
                    await(
                            hostB.actorClient()
                                    .requestToActor(ACTOR_ID, new PingReq("after-route-fail"))
                                    .timeout(Duration.ofSeconds(4))
                                    .submit(String.class)),
                    "target dispatch must open even when command 44 delivery fails");

            var repository = new ZLinkProviderLocationRepository(store);
            var snapshot =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            await(
                                    repository.read(
                                            ZLinkAuthorityKeyCodec.actor(ACTOR_ID), () -> false)));
            assertEquals(HOST_B_RID, snapshot.allocation().descriptor().rid());
            await(hostB.spotManager().close(room));
        } finally {
            hostBRouteSendOverride = null;
        }
    }

    private record Bound(Client client, ZLinkStreamActor actor) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            client.close();
        }
    }

    private static Bound bindActor(ZLinkFrameworkRuntime hostA) throws Exception {
        GatewaySession.actorManager = hostA.actorManager();
        var client = connect(hostA);
        var session = GatewaySession.connected.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertNotNull(session);
        assertEquals(
                ACTOR_ID,
                await(client.connector().request(new Enter(ACTOR_ID)).submit(String.class)));
        assertInstanceOf(ZLinkActorCreateResult.Created.class, await(session.entered));
        return new Bound(client, await(client.bound()));
    }

    private static void connectRoutes(ZLinkFrameworkRuntime hostA, ZLinkFrameworkRuntime hostB)
            throws Exception {
        var nodeA = ZLinkFrameworkRuntimeTestAccess.meshNode(hostA, MESH);
        var nodeB = ZLinkFrameworkRuntimeTestAccess.meshNode(hostB, MESH);
        await(nodeA.secureSessionOwnerRoute(nodeB.routingId(), nodeB.lifecycleGeneration()));
        await(nodeB.secureSessionOwnerRoute(nodeA.routingId(), nodeA.lifecycleGeneration()));
    }

    private static String meshEndpoint(ZLinkFrameworkRuntime host) {
        return host.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
    }

    private static ZLinkFrameworkRuntime startHostA(ZLinkLocationStore locations) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(HOST_A_RID);
        mesh.objects()
                .server()
                .addEntrySpot(Entry.class)
                .addSpotFactory(
                        RETURN_SPOT_TYPE, Room.class, factory -> factory.disableRelocation())
                .addActorFactory(
                        ACTOR_TYPE,
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.preserveStateWith(EmptyState.class));
        options.addStreamNode(STREAM)
                .bind("tcp://127.0.0.1:0")
                .enableActorDispatch()
                .heartbeat(Duration.ofSeconds(5), Duration.ofSeconds(60))
                .registerSession(GatewaySession.class);
        return RuntimeTestSupport.startFixedRidFramework(
                options,
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        SessionRouteOrderGateIntegrationTest::decorateHostA));
    }

    private static ZLinkFrameworkRuntime startHostB(
            ZLinkLocationStore locations, String hostAEndpoint) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(HOST_B_RID);
        mesh.peerConnections().connect(hostAEndpoint);
        mesh.objects()
                .server()
                .addEntrySpot(Entry.class)
                .addSpotFactory(SPOT_TYPE, Room.class, factory -> factory.disableRelocation())
                .addActorFactory(
                        ACTOR_TYPE,
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.preserveStateWith(EmptyState.class));
        return RuntimeTestSupport.startFixedRidFramework(
                options,
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        SessionRouteOrderGateIntegrationTest::decorateHostB));
    }

    private static ZLinkInternalMeshNode decorateHostB(ZLinkInternalMeshNode node) {
        ZLinkInternalSpotNode decoratedSpotNode = decorateHostBSpotNode(node.spotNode());
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("spotNode")) {
                                return decoratedSpotNode;
                            }
                            if (method.getName().equals("sendSessionRelocationRoute")) {
                                var override = hostBRouteSendOverride;
                                if (override != null) {
                                    return override.get();
                                }
                            }
                            try {
                                return method.invoke(node, args);
                            } catch (InvocationTargetException ex) {
                                throw ex.getCause();
                            }
                        });
    }

    private static ZLinkInternalSpotNode decorateHostBSpotNode(ZLinkInternalSpotNode spotNode) {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkInternalSpotNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, args) -> {
                            try {
                                Object result = method.invoke(spotNode, args);
                                if (result instanceof ZLinkBackendSpot backendSpot
                                        && (method.getName().equals("createSpot")
                                                || method.getName().equals("entrySpot"))) {
                                    return decorateHostBSpot(backendSpot);
                                }
                                return result;
                            } catch (InvocationTargetException ex) {
                                throw ex.getCause();
                            }
                        });
    }

    private static ZLinkBackendSpot decorateHostBSpot(ZLinkBackendSpot spot) {
        return (ZLinkBackendSpot)
                Proxy.newProxyInstance(
                        ZLinkBackendSpot.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendSpot.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("onDispatchEvent")
                                    && args.length == 1
                                    && args[0]
                                            instanceof
                                            ZLinkInternalAsyncSpotDispatchHandler handler) {
                                spot.onDispatchEvent(
                                        new ZLinkInternalAsyncSpotDispatchHandler() {
                                            @Override
                                            public CompletionStage<Void> handleAsync(
                                                    ZLinkBackendSpotDispatchInfo info) {
                                                return handler.handleAsync(info);
                                            }

                                            @Override
                                            public CompletionStage<Void> handleRoute(
                                                    ZLinkBackendReceived received,
                                                    CompletableFuture<Void> admission) {
                                                return handler.handleRoute(received, admission);
                                            }

                                            @Override
                                            public Boolean handleTopic(
                                                    ZLinkBackendTopicMessage message) {
                                                return handler.handleTopic(message);
                                            }

                                            @Override
                                            public CompletionStage<Void> handleActor(
                                                    List<ZLinkBackendActorReceived> messages,
                                                    CompletableFuture<Void> requestAdmission) {
                                                List<String> matchedTags = new ArrayList<>();
                                                boolean forTargetActor =
                                                        messages != null
                                                                && messages.stream()
                                                                        .anyMatch(
                                                                                m ->
                                                                                        m.actor()
                                                                                                        != null
                                                                                                && ACTOR_ID
                                                                                                        .equals(
                                                                                                                m.actor()
                                                                                                                        .actorId()));
                                                if (forTargetActor) {
                                                    StringBuilder payloadText = new StringBuilder();
                                                    for (ZLinkBackendActorReceived part :
                                                            messages) {
                                                        if (part.message() != null) {
                                                            payloadText.append(
                                                                    new String(
                                                                            part.message()
                                                                                    .toByteArray(),
                                                                            StandardCharsets
                                                                                    .UTF_8));
                                                        }
                                                    }
                                                    String combined = payloadText.toString();
                                                    for (String tag : TRACKED_TAGS) {
                                                        if (combined.contains(tag)) {
                                                            matchedTags.add(tag);
                                                        }
                                                    }
                                                }
                                                CompletableFuture<Void> probeAdmission =
                                                        requestAdmission != null
                                                                ? requestAdmission
                                                                : new CompletableFuture<>();
                                                if (!matchedTags.isEmpty()) {
                                                    probeAdmission.whenComplete(
                                                            (ignored, err) -> {
                                                                for (String tag : matchedTags) {
                                                                    CompletableFuture<Void> signal =
                                                                            targetAdmitted(tag);
                                                                    if (err == null) {
                                                                        signal.complete(null);
                                                                    } else {
                                                                        signal
                                                                                .completeExceptionally(
                                                                                        err);
                                                                    }
                                                                }
                                                            });
                                                }
                                                return handler.handleActor(
                                                        messages, probeAdmission);
                                            }
                                        });
                                return null;
                            }
                            try {
                                return method.invoke(spot, args);
                            } catch (InvocationTargetException ex) {
                                throw ex.getCause();
                            }
                        });
    }

    private static ZLinkInternalMeshNode decorateHostA(ZLinkInternalMeshNode node) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("sealSessionRelocation")) {
                                var seal = (ZLinkServiceM6BWireCodec.SessionRelocationSeal) args[1];
                                LAST_SEAL.set(seal);
                                @SuppressWarnings("unchecked")
                                var res =
                                        (CompletionStage<
                                                        ZLinkServiceM6BWireCodec
                                                                .SessionRelocationSealed>)
                                                method.invoke(node, args);
                                return res.whenComplete(
                                        (reply, err) -> {
                                            if (err == null && reply != null && reply.sealed()) {
                                                sealInstalled.complete(null);
                                            }
                                        });
                            } else if (method.getName()
                                    .equals("setSessionRelocationRouteHandler")) {
                                var handler =
                                        (ZLinkInternalMeshNode.SessionRelocationRouteHandler)
                                                args[0];
                                node.setSessionRelocationRouteHandler(
                                        (source, command) -> {
                                            LAST_ROUTE.set(command);
                                            route44Entered.complete(null);
                                            return route44Gate.thenCompose(
                                                    ignored ->
                                                            handler.handle(source, command)
                                                                    .whenComplete(
                                                                            (v, err) -> {
                                                                                if (err == null)
                                                                                    route44Applied
                                                                                            .complete(
                                                                                                    null);
                                                                                else
                                                                                    route44Applied
                                                                                            .completeExceptionally(
                                                                                                    err);
                                                                            }));
                                        });
                                return null;
                            }
                            try {
                                return method.invoke(node, args);
                            } catch (InvocationTargetException ex) {
                                throw ex.getCause();
                            }
                        });
    }

    private static final class GateStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationRepository();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    private record Client(
            ZLinkStreamConnector connector,
            CompletableFuture<ZLinkStreamActor> bound,
            CompletableFuture<Void> closed,
            List<String> pushes)
            implements AutoCloseable {
        @Override
        public void close() throws Exception {
            await(connector.close().submit());
        }
    }

    private static Client connect(ZLinkFrameworkRuntime host) throws Exception {
        var connector =
                ZLinkStreamConnectorFactory.create(
                        new ZLinkStreamConnectorOptions(
                                URI.create(
                                        host.listenerStatus(ZLinkListenerKind.STREAM, STREAM)
                                                .endpoint()),
                                ZLinkStreamDispatchMode.IMMEDIATE,
                                TIMEOUT,
                                3,
                                TIMEOUT,
                                false,
                                Duration.ofSeconds(1),
                                TIMEOUT,
                                false,
                                Duration.ofMillis(250),
                                TIMEOUT,
                                2.0));
        var client =
                new Client(
                        connector,
                        new CompletableFuture<>(),
                        new CompletableFuture<>(),
                        new CopyOnWriteArrayList<>());
        connector.onActorBound(
                actor -> {
                    client.bound().complete(actor);
                    return CompletableFuture.completedFuture(null);
                });
        connector.onDisconnected(
                event -> {
                    client.closed().complete(null);
                    return CompletableFuture.completedFuture(null);
                });
        connector.on(
                "String",
                String.class,
                msg -> {
                    client.pushes().add(msg.payload());
                    return CompletableFuture.completedFuture(null);
                });
        await(connector.connect().submit());
        return client;
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void awaitJoinedEntered(List<String> flowMessages) throws Exception {
        try {
            CompletableFuture.anyOf(joinedEntered, joinFailed)
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            ZLinkTelemetryTestFence.awaitIdle();
            throw new AssertionError(
                    "Timed out waiting for OnJoinedActor: " + joinProgressSummary(flowMessages),
                    timeout);
        }
        if (!joinedEntered.isDone() && joinFailed.isDone()) {
            ZLinkTelemetryTestFence.awaitIdle();
            throw new AssertionError(
                    "Join ended without entering OnJoinedActor: "
                            + joinProgressSummary(flowMessages));
        }
        await(joinedEntered);
    }

    private static String joinProgressSummary(List<String> flowMessages) {
        return "lastJoinCompletion="
                + LAST_JOIN_COMPLETION.get()
                + ", events="
                + List.copyOf(events)
                + ", onActorJoinEntered="
                + onActorJoinEntered.isDone()
                + ", sealInstalled="
                + sealInstalled.isDone()
                + ", route44Entered="
                + route44Entered.isDone()
                + ", route44Applied="
                + route44Applied.isDone()
                + ", joinCompEntered="
                + joinCompEntered.isDone()
                + ", flowMessages="
                + List.copyOf(flowMessages);
    }

    public record Enter(String actorId) {}

    public record JoinRoom(String roomId) {}

    public record LeaveRoom(String actorId) {}

    public record ClientMsg(String id) {}

    public record PingReq(String tag) {}

    public static final class GatewaySession implements ZLinkSession {
        static final java.util.concurrent.BlockingQueue<GatewaySession> connected =
                new java.util.concurrent.LinkedBlockingQueue<>();
        static volatile systems.zlink.framework.actors.ZLinkActorManager actorManager;
        final ZLinkSessionContext context;
        final CompletableFuture<ZLinkActorCreateResult> entered = new CompletableFuture<>();

        public GatewaySession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            connected.add(this);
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

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            if (dispatch.actor() != null) {
                boolean isHeldProbe =
                        "ClientMsg".equals(dispatch.packetName())
                                && "M_HELD".equals(message.decode(ClientMsg.class).id());
                CompletionStage<Void> relayed = dispatch.actor().relay(dispatch, message);
                if (isHeldProbe) {
                    HELD_RELAY_STAGE.set(relayed);
                    heldRelayed.complete(null);
                }
                return relayed;
            }
            return actorManager
                    .getOrCreate(message.decode(Enter.class).actorId(), ACTOR_TYPE)
                    .submit()
                    .thenCompose(
                            result -> {
                                ActorRef ref =
                                        switch (result) {
                                            case ZLinkActorCreateResult.Created c -> c.actor();
                                            case ZLinkActorCreateResult.Existing e -> e.actor();
                                            case ZLinkActorCreateResult.Rejected r ->
                                                    throw new IllegalStateException("rejected");
                                        };
                                return context.actors()
                                        .bindOrGet(ref)
                                        .thenCompose(
                                                bound -> {
                                                    entered.complete(result);
                                                    return context.client()
                                                            .reply(bound.actorId())
                                                            .submit();
                                                });
                            });
        }
    }

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion result) {
            LAST_JOIN_COMPLETION.set(result);
            events.add("onJoinCompleted:enter");
            if (!(result instanceof ZLinkActorJoinCompletion.Accepted)) {
                joinFailed.complete(result);
            }
            joinCompEntered.complete(null);
            CompletionStage<Void> push =
                    pushInCallbacks
                            ? context.boundSession()
                                    .send("push-comp-1")
                                    .submit()
                                    .thenCompose(
                                            ignored ->
                                                    context.boundSession()
                                                            .send("push-comp-2")
                                                            .submit())
                            : CompletableFuture.completedFuture(null);
            return push.thenCompose(ignored -> joinCompGate)
                    .whenComplete((ignored, err) -> events.add("onJoinCompleted:exit"));
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class EmptyState implements ZLinkActorRelocationAdapter<Player> {
        @Override
        public CompletionStage<byte[]> capture(
                Player actor, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                Player actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinRoomHandler.class);
            context.handlers().addHandler(EntryClientMsgHandler.class);
            context.handlers().addHandler(EntryPingHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            CURRENT_PLAYER.set(actor);
            entryJoined.complete(null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            sourceLeaveEntered.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class JoinRoomHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, JoinRoom, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, JoinRoom request) {
            actor.context().joinSpot(request.roomId(), request).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class EntryClientMsgHandler
            implements ZLinkEntrySpotActorSendHandler<Entry, Player, ClientMsg> {
        @Override
        public CompletionStage<Void> handle(
                Entry spot, Player actor, ZLinkMessageContext context, ClientMsg message) {
            events.add("entry-msg:" + message.id());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EntryPingHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, PingReq, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, PingReq request) {
            return CompletableFuture.completedFuture("entry:" + request.tag());
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;
        private volatile Player member;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RoomClientMsgHandler.class);
            context.handlers().addHandler(RoomPingHandler.class);
            context.handlers().addHandler(RoomJoinRoomHandler.class);
            context.handlers().addHandler(LeaveRoomHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            onActorJoinEntered.complete(null);
            return onActorJoinGate.thenApply(ignored -> ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            member = actor;
            CURRENT_PLAYER.set(actor);
            events.add("onJoinedActor:enter");
            joinedEntered.complete(null);
            if (failOnJoinedActor) {
                events.add("onJoinedActor:exit");
                return CompletableFuture.failedFuture(
                        new IllegalStateException("simulated OnJoinedActor failure"));
            }
            CompletionStage<Void> push =
                    pushInCallbacks
                            ? actor.context()
                                    .boundSession()
                                    .send("push-joined-1")
                                    .submit()
                                    .thenCompose(
                                            ignored ->
                                                    actor.context()
                                                            .boundSession()
                                                            .send("push-joined-2")
                                                            .submit())
                            : CompletableFuture.completedFuture(null);
            var extra = extraJoinedWork;
            CompletionStage<Void> work =
                    extra == null ? push : push.thenCompose(ignored -> extra.get());
            return work.thenCompose(ignored -> joinedGate)
                    .whenComplete((ignored, err) -> events.add("onJoinedActor:exit"));
        }

        CompletionStage<String> leave() {
            return context.leaveActor(member).thenApply(ignored -> "left");
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            sourceLeaveEntered.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomClientMsgHandler
            implements ZLinkSpotActorSendHandler<Room, Player, ClientMsg> {
        @Override
        public CompletionStage<Void> handle(
                Room spot, Player actor, ZLinkMessageContext context, ClientMsg message) {
            events.add("msg:" + message.id());
            if (RECEIVED_MSGS.incrementAndGet() == EXPECTED_MSGS.get()) {
                ALL_MSGS.get().complete(null);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomPingHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, PingReq, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext context, PingReq request) {
            return CompletableFuture.completedFuture("room:" + request.tag());
        }
    }

    public static final class RoomJoinRoomHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, JoinRoom, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext context, JoinRoom request) {
            actor.context().joinSpot(request.roomId(), request).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class LeaveRoomHandler
            implements ZLinkSpotRequestHandler<Room, LeaveRoom, String> {
        @Override
        public CompletionStage<String> handle(Room spot, LeaveRoom request) {
            return spot.leave();
        }
    }
}
