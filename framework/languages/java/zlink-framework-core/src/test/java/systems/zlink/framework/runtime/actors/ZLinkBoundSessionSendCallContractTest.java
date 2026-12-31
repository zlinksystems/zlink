package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkBoundSession;
import systems.zlink.framework.actors.ZLinkBoundSessionSendCall;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue.RelocationBoundary;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdmissionKey;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendObject;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

final class ZLinkBoundSessionSendCallContractTest {
    @Test
    void destroyCompletesWhenBindingRetiresBeforeTheQueuedClose() throws Exception {
        var available = new AtomicBoolean(true);
        var closeRequests = new AtomicInteger();
        var node =
                spotNode(
                        new AtomicInteger(),
                        new AtomicInteger(),
                        CompletableFuture.completedFuture(null),
                        available,
                        closeRequests,
                        new CompletableFuture<>(),
                        CompletableFuture.completedFuture(null));
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        var actor =
                actors.getOrCreateLocalActor("destroy-queued-close", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = actors.currentRef(actor);
        var route = node.boundSessionRoute(ref).orElseThrow();
        actors.bindNativeSession(actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                .toCompletableFuture()
                .join();
        var destroyAccepted = new CompletableFuture<Void>();
        var releaseTurn = new CompletableFuture<Void>();
        var turn =
                actors.submitActorDispatch(
                        ref.actorId(),
                        () ->
                                actors.destroyFromEntrySpot(ref.nodeRid(), actor)
                                        .thenCompose(
                                                ignored -> {
                                                    destroyAccepted.complete(null);
                                                    return releaseTurn;
                                                }));
        try {
            destroyAccepted.get(5, TimeUnit.SECONDS);
            var destroyed = destroyToItsEnd(actors, ref).toCompletableFuture();
            assertFalse(destroyed.isDone());
            assertEquals(0, closeRequests.get(), "close must wait for the Actor turn to finish");

            // Retire the owner's record while the Actor context still holds its session facade.
            assertTrue(
                    actors.applyRemoteSessionBinding(
                                    node,
                                    ref,
                                    transition -> {
                                        available.set(false);
                                        return true;
                                    })
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertTrue(actors.hasBoundSession(actor));
            releaseTurn.complete(null);
            turn.toCompletableFuture().get(5, TimeUnit.SECONDS);
            destroyed.get(5, TimeUnit.SECONDS);

            assertEquals(0, closeRequests.get(), "no physical close exists after retirement");
            assertTrue(actors.localActor(ref.actorId()).isEmpty());
        } finally {
            releaseTurn.complete(null);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "false,,false",
        "false,UNAVAILABLE,false",
        "true,,false",
        "true,UNAVAILABLE,false",
        "true,UNAVAILABLE,true",
        "true,DEADLINE_EXCEEDED,false",
        "true,SHUTTING_DOWN,false"
    })
    void destroyWaitsOnlyForACurrentBindingAndPreservesCloseFailure(
            boolean hasCurrentBinding,
            ZLinkFrameworkErrorKind failureKind,
            boolean retiresDuringClose)
            throws Exception {
        // This fixture has no local Session owner. A missing remote route ends the
        // destroy notification even while the Actor still holds the binding (§5).
        var available = new AtomicBoolean(true);
        var closeRequests = new AtomicInteger();
        var closeStarted = new CompletableFuture<Void>();
        var closeTerminal = new CompletableFuture<Void>();
        var destroyStarted = new CompletableFuture<Void>();
        var node =
                spotNode(
                        new AtomicInteger(),
                        new AtomicInteger(),
                        CompletableFuture.completedFuture(null),
                        available,
                        closeRequests,
                        closeStarted,
                        closeTerminal,
                        destroyStarted);
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        var actor =
                actors.getOrCreateLocalActor("destroy-binding", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = actors.currentRef(actor);
        var route = node.boundSessionRoute(ref).orElseThrow();
        actors.bindNativeSession(actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                .toCompletableFuture()
                .join();

        // Retire the owner's record while the context still holds the session facade.
        available.set(hasCurrentBinding);
        var destroyed = destroyToItsEnd(actors, ref).toCompletableFuture();
        if (hasCurrentBinding) {
            closeStarted.get(5, TimeUnit.SECONDS);
            assertEquals(1, closeRequests.get());
        } else {
            assertEquals(0, closeRequests.get());
        }
        // §5: destroy enqueues one-way BoundSessionUnbound (command 57) without waiting
        // for prior blocked pushes or unbound delivery completion.
        destroyed.get(5, TimeUnit.SECONDS);
        assertTrue(destroyStarted.isDone());
        assertTrue(actors.localActor(ref.actorId()).isEmpty());
        if (retiresDuringClose) {
            actors.applyRemoteSessionBinding(
                            node,
                            ref,
                            transition -> {
                                available.set(false);
                                transition.retire(route);
                                return true;
                            })
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }
        var failure =
                failureKind == null
                        ? null
                        : ZLinkRequestFailureMapping.receivedFailure(
                                failureKind,
                                "session owner rejected close",
                                ZLinkRequestFailureMapping.outgoing(failureKind)[1],
                                Map.of());
        if (failure != null) closeTerminal.completeExceptionally(failure);
        else closeTerminal.complete(null);
    }

    @Test
    void acceptedRetirementClearsTheContextAfterTheOwnerRemovesItsRecord() {
        var available = new AtomicBoolean(true);
        var node = spotNode(new AtomicInteger(), available);
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        var actor =
                actors.getOrCreateLocalActor("retired-binding", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = actors.currentRef(actor);
        var route = node.boundSessionRoute(ref).orElseThrow();
        actors.bindNativeSession(actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                .toCompletableFuture()
                .join();
        assertTrue(actors.hasBoundSession(actor));
        actors.applyRemoteSessionBinding(
                        node,
                        ref,
                        transition -> {
                            available.set(false);
                            transition.retire(route);
                            return true;
                        })
                .toCompletableFuture()
                .join();
        assertFalse(actors.hasBoundSession(actor));
    }

    @Test
    void lateRetirementForPreviousRemoteSessionPreservesReplacementBinding() {
        var available = new AtomicBoolean(true);
        var node = spotNode(new AtomicInteger(), available);
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        var actor =
                actors.getOrCreateLocalActor("late-retirement-binding", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = actors.currentRef(actor);
        var previousRoute = node.boundSessionRoute(ref).orElseThrow();
        RoutingId replacementSessionRid = RoutingId.from("replacement-native-session");

        actors.bindNativeSession(
                        actor,
                        node,
                        ref,
                        previousRoute.sessionOwnerNodeRid(),
                        previousRoute.sessionRid())
                .toCompletableFuture()
                .join();
        actors.bindNativeSession(
                        actor,
                        node,
                        ref,
                        previousRoute.sessionOwnerNodeRid(),
                        replacementSessionRid)
                .toCompletableFuture()
                .join();

        assertTrue(actors.hasBoundSession(actor));
        assertTrue(
                actors.applyRemoteSessionBinding(
                                node,
                                ref,
                                transition -> {
                                    transition.retire(previousRoute);
                                    return true;
                                })
                        .toCompletableFuture()
                        .join());
        assertTrue(actors.hasBoundSession(actor));
    }

    @Test
    void acceptedHandlerSendSurvivesRelocationSeal() throws Exception {
        acceptedHandlerSendSurvivesSeal(false);
    }

    @Test
    void acceptedHandlerSendSurvivesShutdownSeal() throws Exception {
        acceptedHandlerSendSurvivesSeal(true);
    }

    private void acceptedHandlerSendSurvivesSeal(boolean shutdown) throws Exception {
        var sends = new AtomicInteger();
        var backend = spotNode(sends);
        var actors =
                new ZLinkActorRuntime(
                        backend,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        var actor =
                actors.getOrCreateLocalActor("accepted-handler", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        actors.bindNativeSession(
                        actor,
                        backend,
                        new ZLinkBackendActorRef(RoutingId.from("node-a"), "accepted-handler", 7),
                        null,
                        null)
                .toCompletableFuture()
                .join();
        var drain = new ZLinkMeshDrainCoordinator(java.util.List.of("mesh"));
        var claim = drain.tryClaim("mesh");
        var started = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var handler =
                CompletableFuture.runAsync(
                        () -> {
                            try (claim) {
                                started.complete(null);
                                release.join();
                                actor.context()
                                        .boundSession()
                                        .send("accepted-push")
                                        .submit()
                                        .toCompletableFuture()
                                        .join();
                            }
                        });
        try {
            started.get(5, java.util.concurrent.TimeUnit.SECONDS);
            if (shutdown) drain.sealAll();
            else drain.seal("mesh");
            assertTrue(drain.isSealed("mesh"));
            assertNull(drain.tryClaim("mesh"));
            assertFalse(drain.awaitAllZero().toCompletableFuture().isDone());
            release.complete(null);
            handler.get(5, java.util.concurrent.TimeUnit.SECONDS);
            drain.awaitAllZero()
                    .toCompletableFuture()
                    .get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, sends.get());
        } finally {
            release.complete(null);
            handler.get(5, java.util.concurrent.TimeUnit.SECONDS);
            actors.close();
        }
    }

    @Test
    void localNativeBoundSessionUsesOneBindingAdmissionTerminal() {
        AtomicInteger synchronousSends = new AtomicInteger();
        AtomicInteger asynchronousSends = new AtomicInteger();
        CompletableFuture<Void> bindingTerminal = new CompletableFuture<>();
        ZLinkInternalSpotNode spotNode =
                spotNode(
                        synchronousSends,
                        asynchronousSends,
                        bindingTerminal,
                        new AtomicBoolean(true));
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        spotNode,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());

        ZLinkActor actor =
                actors.getOrCreateLocalActor("actor-1", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        actors.bindNativeSession(
                        actor,
                        spotNode,
                        new ZLinkBackendActorRef(RoutingId.from("node-a"), "actor-1", 7),
                        null,
                        null)
                .toCompletableFuture()
                .join();

        ZLinkBoundSession boundSession = actor.context().boundSession();
        ZLinkBoundSessionSendCall base = boundSession.send("payload");
        ZLinkBoundSessionSendCall transformed = base.metadata("trace", "one");

        CompletionStage<Void> submitted = base.submit();
        long evidenceDeadline = System.nanoTime() + Duration.ofSeconds(1).toNanos();
        while (asynchronousSends.get() == 0 && System.nanoTime() < evidenceDeadline) {
            Thread.onSpinWait();
        }
        assertAll(
                () -> assertEquals(1, asynchronousSends.get()),
                () -> assertEquals(0, synchronousSends.get()),
                () -> assertFalse(submitted.toCompletableFuture().isDone()));

        bindingTerminal.complete(null);
        submitted.toCompletableFuture().join();
        CompletionException duplicate =
                assertThrows(
                        CompletionException.class,
                        () -> transformed.submit().toCompletableFuture().join());

        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ((ZLinkFrameworkException) duplicate.getCause()).kind());
        assertEquals(1, asynchronousSends.get());
        assertEquals(0, synchronousSends.get());
    }

    @Test
    void remoteUnreliablePushCarriesTheChannelBesideTheUnchangedStreamFrame() {
        var relayed = new java.util.ArrayList<byte[]>();
        var channels = new java.util.ArrayList<Integer>();
        var delegate = spotNode(new AtomicInteger(), true);
        Class<ZLinkInternalSpotNode> type = ZLinkInternalSpotNode.class;
        var remote =
                type.cast(
                        Proxy.newProxyInstance(
                                type.getClassLoader(),
                                new Class<?>[] {type},
                                (proxy, method, arguments) -> {
                                    switch (method.getName()) {
                                        case "hasRemoteActorBoundSessionRoute" -> {
                                            return true;
                                        }
                                        case "sendRemoteActorBoundSession" -> {
                                            var parts = (java.util.List<?>) arguments[1];
                                            channels.add((Integer) arguments[2]);
                                            relayed.add(((Message) parts.getFirst()).toByteArray());
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        case "sendLocalActorBoundSessionAsync" ->
                                                throw new AssertionError(
                                                        "A remote route cannot submit locally");
                                        default -> {
                                            try {
                                                return method.invoke(delegate, arguments);
                                            } catch (
                                                    java.lang.reflect.InvocationTargetException
                                                            failure) {
                                                throw failure.getCause();
                                            }
                                        }
                                    }
                                }));
        var actors =
                new ZLinkActorRuntime(
                        remote,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        var actor =
                actors.getOrCreateLocalActor("remote-push", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        actors.bindNativeSession(
                        actor,
                        remote,
                        actors.currentRef(actor),
                        RoutingId.from("session-node"),
                        RoutingId.from("session-1"))
                .toCompletableFuture()
                .join();

        actor.context().boundSession().send("payload").submit().toCompletableFuture().join();
        actor.context()
                .boundSession()
                .send("payload")
                .unreliable(255)
                .submit()
                .toCompletableFuture()
                .join();

        assertEquals(2, relayed.size());
        assertEquals(java.util.List.of(-1, 255), channels);
        org.junit.jupiter.api.Assertions.assertArrayEquals(relayed.get(0), relayed.get(1));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 7})
    void boundPushAfterDestroyReportsMissingAuthority(int channel) throws Exception {
        var sends = new AtomicInteger();
        var node = spotNode(sends, true);
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        try {
            var actor =
                    actors.getOrCreateLocalActor("destroy-push", ZLinkActor.class)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var ref = actors.currentRef(actor);
            var unbound = actor.context().boundSession();
            assertPushFailure(ZLinkFrameworkErrorKind.INVALID_OPERATION, unbound, channel);

            var route = node.boundSessionRoute(ref).orElseThrow();
            actors.bindNativeSession(
                            actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                    .toCompletableFuture()
                    .join();
            var bound = actor.context().boundSession();
            var stream =
                    (ZLinkBackendStreamSocket)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendStreamSocket.class},
                                    (proxy, method, arguments) -> {
                                        sends.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    });
            var local =
                    new ZLinkBoundSessionRuntime(
                            stream,
                            node,
                            route.sessionRid(),
                            ref.actorId(),
                            new ZLinkJsonMessageSerializer(),
                            actors,
                            actor,
                            new ZLinkSessionActorsRuntime.ActorSlot(0, 0),
                            ZLinkStreamCodec.RAW,
                            ZLinkRelayMetadataPolicy.EMPTY);

            destroyToItsEnd(actors, ref).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(actors.localActor(ref.actorId()).isEmpty());

            assertAll(
                    () -> assertPushFailure(ZLinkFrameworkErrorKind.NOT_FOUND, bound, channel),
                    () -> assertPushFailure(ZLinkFrameworkErrorKind.NOT_FOUND, local, channel),
                    () -> assertPushFailure(ZLinkFrameworkErrorKind.NOT_FOUND, unbound, channel),
                    () ->
                            assertPushFailure(
                                    ZLinkFrameworkErrorKind.NOT_FOUND,
                                    actor.context().boundSession(),
                                    channel),
                    () -> assertEquals(0, sends.get()));
        } finally {
            actors.close();
        }
    }

    @Test
    void boundDisconnectAfterDestroyReportsMissingAuthority() throws Exception {
        var sends = new AtomicInteger();
        var node = spotNode(sends, true);
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        try {
            var actor =
                    actors.getOrCreateLocalActor("destroy-disconnect", ZLinkActor.class)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var ref = actors.currentRef(actor);
            var unbound = actor.context().boundSession();
            var route = node.boundSessionRoute(ref).orElseThrow();
            actors.bindNativeSession(
                            actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                    .toCompletableFuture()
                    .join();
            var nativeSession = actor.context().boundSession();
            var localSession =
                    new ZLinkBoundSessionRuntime(
                            null,
                            node,
                            route.sessionRid(),
                            ref.actorId(),
                            new ZLinkJsonMessageSerializer(),
                            actors,
                            actor,
                            new ZLinkSessionActorsRuntime.ActorSlot(0, 0),
                            ZLinkStreamCodec.RAW,
                            ZLinkRelayMetadataPolicy.EMPTY);

            destroyToItsEnd(actors, ref).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertAll(
                    () -> assertDisconnectNotFound(nativeSession),
                    () -> assertDisconnectNotFound(localSession),
                    () -> assertDisconnectNotFound(unbound),
                    () -> assertDisconnectNotFound(actor.context().boundSession()));
        } finally {
            actors.close();
        }
    }

    @Test
    void recreatedActorDoesNotRestoreAnEarlierBoundSessionHandle() throws Exception {
        // The fixture has no local Session runtime, so it exercises the unchanged remote-owner
        // close fallback described by Session–Actor binding §5 (actor-destroy-unbound).
        var sends = new AtomicInteger();
        var closeRequests = new AtomicInteger();
        var node =
                spotNode(
                        sends,
                        sends,
                        CompletableFuture.completedFuture(null),
                        new AtomicBoolean(true),
                        closeRequests,
                        new CompletableFuture<>(),
                        CompletableFuture.completedFuture(null));
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        String actorId = "recreated-bound-actor";
        try {
            var original = createAndBindActor(actors, node, actorId);
            var originalRef = actors.currentRef(original);
            var oldHandle = original.context().boundSession();
            destroyToItsEnd(actors, originalRef).toCompletableFuture().get(5, TimeUnit.SECONDS);

            var replacement = createAndBindActor(actors, node, actorId);
            var replacementRef = actors.currentRef(replacement);
            var newHandle = replacement.context().boundSession();
            assertEquals(originalRef.actorId(), replacementRef.actorId());
            assertNotEquals(originalRef.generation(), replacementRef.generation());
            assertEquals(1, closeRequests.get(), "destroy closes the original binding");

            assertAll(
                    () -> assertPushFailure(ZLinkFrameworkErrorKind.NOT_FOUND, oldHandle, -1),
                    () -> assertPushFailure(ZLinkFrameworkErrorKind.NOT_FOUND, oldHandle, 7),
                    () -> assertDisconnectNotFound(oldHandle),
                    () -> assertEquals(0, sends.get(), "old handle must not submit a push"),
                    () ->
                            assertEquals(
                                    1, closeRequests.get(), "old handle must not submit a close"));

            newHandle.send("reliable").submit().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(1, sends.get());
            newHandle
                    .send("unreliable")
                    .unreliable(7)
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(2, sends.get());
            newHandle.disconnect().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(2, closeRequests.get());
        } finally {
            actors.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    /** Destroys the Actor and waits for the steps after the Closing CAS too. */
    private static CompletionStage<Void> destroyToItsEnd(
            ZLinkActorRuntime actors, ZLinkBackendActorRef ref) {
        return actors.destroy(ZLinkActorRuntime.toPublicActorRef(ref, actors.meshName()))
                .thenCompose(
                        accepted ->
                                ZLinkActorRuntimeTestAccess.awaitTeardown(actors, ref.actorId()));
    }

    private static ZLinkActor createAndBindActor(
            ZLinkActorRuntime actors, ZLinkInternalSpotNode node, String actorId) {
        var actor =
                actors.getOrCreateLocalActor(actorId, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = actors.currentRef(actor);
        var route = node.boundSessionRoute(ref).orElseThrow();
        actors.bindNativeSession(actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                .toCompletableFuture()
                .join();
        return actor;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void teardownReportsAuthorityEndWhileBindingCloseIsPending(boolean destroy) throws Exception {
        var sends = new AtomicInteger();
        var routePresent = new AtomicBoolean(true);
        var closeStarted = new CompletableFuture<Void>();
        var closeTerminal = new CompletableFuture<Void>();
        var destroyStarted = new CompletableFuture<Void>();
        var destroyTerminal = new CompletableFuture<Void>();
        var node =
                spotNode(
                        sends,
                        sends,
                        CompletableFuture.completedFuture(null),
                        routePresent,
                        new AtomicInteger(),
                        closeStarted,
                        closeTerminal,
                        destroyStarted,
                        destroyTerminal);
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        try {
            String actorId = "pending-binding-close";
            var actor =
                    actors.getOrCreateLocalActor(actorId, ZLinkActor.class)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var ref = actors.currentRef(actor);
            var route = node.boundSessionRoute(ref).orElseThrow();
            actors.bindNativeSession(
                            actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                    .toCompletableFuture()
                    .join();
            var session = actor.context().boundSession();
            var teardown =
                    destroy
                            ? destroyToItsEnd(actors, ref)
                            : actors.deactivateActorOnOwnershipLoss(actorId);
            try {
                closeStarted.get(5, TimeUnit.SECONDS);
                destroyStarted.get(5, TimeUnit.SECONDS);
                assertFalse(teardown.toCompletableFuture().isDone());
                routePresent.set(false);
                var expected =
                        destroy
                                ? ZLinkFrameworkErrorKind.NOT_FOUND
                                : ZLinkFrameworkErrorKind.UNAVAILABLE;
                assertAll(
                        () -> assertPushFailure(expected, session, -1),
                        () -> assertPushFailure(expected, session, 7),
                        () -> assertDisconnectFailure(expected, session));
                destroyTerminal.complete(null);
                teardown.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertFalse(closeTerminal.isDone());
                assertAll(
                        () -> assertPushFailure(expected, session, -1),
                        () -> assertPushFailure(expected, session, 7),
                        () -> assertDisconnectFailure(expected, session));
            } finally {
                destroyTerminal.complete(null);
                closeTerminal.complete(null);
                teardown.toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
            assertTrue(actors.localActor(actorId).isEmpty());
            assertEquals(0, sends.get());
        } finally {
            actors.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void boundPushAfterShutdownReportsShuttingDown() throws Exception {
        verifyRetiredPushes(
                "shutdown",
                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                (actors, capture) ->
                        actors.getOrCreateLocalActor("shutdown", ZLinkActor.class)
                                .thenCompose(result -> capture.apply(result.orElseThrow()))
                                .thenCompose(ignored -> actors.closeAsync()));
    }

    private static void assertDisconnectNotFound(ZLinkBoundSession session) {
        assertDisconnectFailure(ZLinkFrameworkErrorKind.NOT_FOUND, session);
    }

    private static void assertDisconnectFailure(
            ZLinkFrameworkErrorKind expected, ZLinkBoundSession session) {
        var failure =
                assertThrows(
                        CompletionException.class,
                        session.disconnect().toCompletableFuture()::join);
        assertEquals(expected, ((ZLinkFrameworkException) failure.getCause()).kind());
    }

    @Test
    void boundPushAfterCreationRejectReportsMissingAuthority() throws Exception {
        verifyRetiredPushes(
                "creation-reject",
                ZLinkFrameworkErrorKind.NOT_FOUND,
                (actors, capture) -> {
                    actors.setCreatedNotifier(
                            (node, actor, request, context, deadline) ->
                                    capture.apply(actor)
                                            .thenApply(
                                                    ignored ->
                                                            systems.zlink.framework.spots
                                                                    .ZLinkActorCreateResponse
                                                                    .reject()));
                    return actors.createReservedActor(
                                    "creation-reject",
                                    "probe",
                                    systems.zlink.framework.messaging.ZLinkMessage.of("create"),
                                    7,
                                    1,
                                    Long.MAX_VALUE,
                                    null)
                            .thenAccept(
                                    result ->
                                            org.junit.jupiter.api.Assertions.assertInstanceOf(
                                                    systems.zlink.framework.actors
                                                            .ZLinkActorCreateResult.Rejected.class,
                                                    result));
                });
    }

    @Test
    void boundPushAfterTransferRollbackReportsMissingAuthority() throws Exception {
        verifyRetiredPushes(
                "transfer-rollback",
                ZLinkFrameworkErrorKind.NOT_FOUND,
                (actors, capture) ->
                        actors.getOrCreateLocalActor("transfer-rollback", ZLinkActor.class)
                                .thenCompose(
                                        result ->
                                                capture.apply(result.orElseThrow())
                                                        .thenCompose(
                                                                ignored ->
                                                                        actors
                                                                                .rollbackTransferredActor(
                                                                                        result
                                                                                                .orElseThrow()))));
    }

    @Test
    void boundPushAfterOwnershipLossReportsUnavailable() throws Exception {
        verifyRetiredPushes(
                "ownership-loss",
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                (actors, capture) ->
                        actors.getOrCreateLocalActor("ownership-loss", ZLinkActor.class)
                                .thenCompose(
                                        result ->
                                                capture.apply(result.orElseThrow())
                                                        .thenCompose(
                                                                ignored ->
                                                                        actors
                                                                                .deactivateActorOnOwnershipLoss(
                                                                                        "ownership-loss"))));
    }

    @Test
    void boundPushAfterRelocationSourceDisposalReportsUnavailable() throws Exception {
        verifyRetiredPushes(
                "relocation-source",
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                (actors, capture) ->
                        actors.getOrCreateLocalActor("relocation-source", ZLinkActor.class)
                                .thenCompose(
                                        result ->
                                                capture.apply(result.orElseThrow())
                                                        .thenCompose(
                                                                ignored ->
                                                                        actors
                                                                                .completeRelocationSource(
                                                                                        "relocation-source"))));
    }

    @Test
    void relocationAbortPreservesBoundPushAndCommittedRetirementRejectsSubmissions()
            throws Exception {
        verifyRelocationAbortAndRetirement(false);
    }

    @Test
    void relocationWaitsForActorCreationTurnToFinish() throws Exception {
        verifyRelocationAbortAndRetirement(true);
    }

    private static void verifyRelocationAbortAndRetirement(boolean holdCreationTurn)
            throws Exception {
        var firstDrain = new CompletableFuture<Runnable>();
        var creationPublished = new CompletableFuture<Void>();
        var releaseCreationTurn = new CompletableFuture<Void>();
        Executor executor =
                task -> {
                    if (!firstDrain.complete(task)) {
                        task.run();
                    }
                };
        var sends = new AtomicInteger();
        var closeRequests = new AtomicInteger();
        var node =
                spotNode(
                        sends,
                        sends,
                        CompletableFuture.completedFuture(null),
                        new AtomicBoolean(true),
                        closeRequests,
                        new CompletableFuture<>(),
                        CompletableFuture.completedFuture(null));
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkLocationOptions(),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission(),
                        holdCreationTurn ? executor : null);
        String actorId = "committed-relocation-source";
        var drain = CompletableFuture.<Void>completedFuture(null);
        try {
            var created =
                    actors.getOrCreateLocalActor(actorId, ZLinkActor.class).toCompletableFuture();
            if (holdCreationTurn) {
                // Keep the creation completion on the drain stack until the test releases it.
                created.thenAccept(
                        result -> {
                            creationPublished.complete(null);
                            releaseCreationTurn.join();
                        });
                drain =
                        CompletableFuture.runAsync(
                                firstDrain.get(5, TimeUnit.SECONDS), Thread::startVirtualThread);
                creationPublished.get(5, TimeUnit.SECONDS);
            }

            var actor = created.get(5, TimeUnit.SECONDS).orElseThrow();
            var ref = actors.currentRef(actor);
            var route = node.boundSessionRoute(ref).orElseThrow();
            actors.bindNativeSession(
                            actor, node, ref, route.sessionOwnerNodeRid(), route.sessionRid())
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var session = actor.context().boundSession();
            var lane =
                    actors.actorRelocationLaneAsync(actorId)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);

            var abortedSeal =
                    sealAtTurnBoundary(
                            lane,
                            boundary -> {
                                if (holdCreationTurn) {
                                    assertFalse(
                                            boundary.reached().toCompletableFuture().isDone(),
                                            "relocation reached the boundary during actor creation");
                                    releaseCreationTurn.complete(null);
                                }
                            });
            assertTrue(
                    actors.abortActorRelocationAsync(actorId, abortedSeal)
                            .toCompletableFuture()
                            .join());
            session.send("after-abort").submit().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(1, sends.get());

            var committedSeal = sealAtTurnBoundary(lane, ignored -> {});
            var commit =
                    actors.retainActorRelocationCommitAsync(actorId, committedSeal)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            commit.capture().toCompletableFuture().join();
            commit.complete().toCompletableFuture().join();
            actors.retireCommittedRelocationSource(actorId)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertTrue(actors.localActor(actorId).isEmpty());

            assertAll(
                    () -> assertPushFailure(ZLinkFrameworkErrorKind.UNAVAILABLE, session, -1),
                    () -> assertPushFailure(ZLinkFrameworkErrorKind.UNAVAILABLE, session, 7),
                    () -> assertDisconnectFailure(ZLinkFrameworkErrorKind.UNAVAILABLE, session),
                    () -> assertEquals(1, sends.get()),
                    () -> assertEquals(0, closeRequests.get()));
        } finally {
            releaseCreationTurn.complete(null);
            try {
                drain.get(5, TimeUnit.SECONDS);
            } finally {
                actors.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static ZLinkQueuedWireRecord.Seal sealAtTurnBoundary(
            ZLinkSerialExecutionQueue lane, Consumer<RelocationBoundary> onReserved)
            throws Exception {
        var boundary = lane.reserveRelocationTurnBoundary().orElseThrow();
        Optional<ZLinkQueuedWireRecord.Seal> sealed;
        try {
            onReserved.accept(boundary);
            boundary.reached().toCompletableFuture().get(5, TimeUnit.SECONDS);
            sealed =
                    ZLinkSpotCloseCallAccess.trySealRelocation(lane, boundary)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
        } finally {
            boundary.release();
            boundary.finished().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        return sealed.orElseThrow();
    }

    private static void verifyRetiredPushes(
            String actorId,
            ZLinkFrameworkErrorKind expected,
            java.util.function.BiFunction<
                            ZLinkActorRuntime,
                            java.util.function.Function<ZLinkActor, CompletionStage<Void>>,
                            CompletionStage<Void>>
                    retire)
            throws Exception {
        var sends = new AtomicInteger();
        var node = spotNode(sends, true);
        var actors =
                new ZLinkActorRuntime(
                        node,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        var sessions = new java.util.ArrayList<ZLinkBoundSession>();
        try {
            var retired =
                    retire.apply(
                            actors,
                            actor -> {
                                var ref = actors.currentRef(actor);
                                var route = node.boundSessionRoute(ref).orElseThrow();
                                sessions.add(actor.context().boundSession());
                                var stream =
                                        (ZLinkBackendStreamSocket)
                                                Proxy.newProxyInstance(
                                                        ZLinkBoundSessionSendCallContractTest.class
                                                                .getClassLoader(),
                                                        new Class<?>[] {
                                                            ZLinkBackendStreamSocket.class
                                                        },
                                                        (proxy, method, arguments) -> {
                                                            sends.incrementAndGet();
                                                            return CompletableFuture
                                                                    .completedFuture(null);
                                                        });
                                sessions.add(
                                        new ZLinkBoundSessionRuntime(
                                                stream,
                                                node,
                                                route.sessionRid(),
                                                ref.actorId(),
                                                new ZLinkJsonMessageSerializer(),
                                                actors,
                                                actor,
                                                new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                                                ZLinkStreamCodec.RAW,
                                                ZLinkRelayMetadataPolicy.EMPTY));
                                return actors.bindNativeSession(
                                                actor,
                                                node,
                                                ref,
                                                route.sessionOwnerNodeRid(),
                                                route.sessionRid())
                                        .thenRun(
                                                () -> sessions.add(actor.context().boundSession()));
                            });
            retired.toCompletableFuture().get(5, TimeUnit.SECONDS);
            actors.awaitReservedActorRetirement(actorId, 7)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertTrue(actors.localActor(actorId).isEmpty());
            assertEquals(3, sessions.size());
            assertAll(
                    sessions.stream()
                            .flatMap(
                                    session ->
                                            java.util.stream.IntStream.of(-1, 7)
                                                    .mapToObj(
                                                            channel ->
                                                                    (org.junit.jupiter.api.function
                                                                                    .Executable)
                                                                            () ->
                                                                                    assertPushFailure(
                                                                                            expected,
                                                                                            session,
                                                                                            channel))));
            assertEquals(0, sends.get());
        } finally {
            actors.close();
        }
    }

    private static void assertPushFailure(
            ZLinkFrameworkErrorKind expected, ZLinkBoundSession session, int channel) {
        var call = session.send("payload");
        var submission =
                (channel < 0 ? call : call.unreliable(channel)).submit().toCompletableFuture();
        var failure = assertThrows(CompletionException.class, submission::join);
        assertEquals(expected, ((ZLinkFrameworkException) failure.getCause()).kind());
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 7})
    void missingBoundSessionRouteFailsWithoutTransportRetry(int channel) {
        AtomicInteger sends = new AtomicInteger();
        ZLinkInternalSpotNode spotNode = spotNode(sends, false);
        var actor = nativeBoundActor(spotNode);
        var call = actor.context().boundSession().send("payload");
        if (channel >= 0) {
            call = call.unreliable(channel);
        }
        var submission = call.submit().toCompletableFuture();
        assertTrue(submission.isCompletedExceptionally());
        var failure = assertThrows(CompletionException.class, submission::join);
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ((ZLinkFrameworkException) failure.getCause()).kind());
        assertEquals(0, sends.get());
    }

    @Test
    void unreliableRouteLossWhileAdmissionIsPendingCompletesUnavailable() {
        var attemptedSends = new AtomicInteger();
        var routeAvailable = new AtomicBoolean(true);
        var bindingTerminal = new CompletableFuture<Void>();
        var spotNode =
                spotNode(new AtomicInteger(), attemptedSends, bindingTerminal, routeAvailable);
        var actor = nativeBoundActor(spotNode);
        var submission =
                actor.context()
                        .boundSession()
                        .send("payload")
                        .unreliable(7)
                        .submit()
                        .toCompletableFuture();
        assertFalse(submission.isDone());
        assertEquals(1, attemptedSends.get());

        routeAvailable.set(false);
        var coreFailure = new ZlinkSubmitException(SubmitResult.NOT_FOUND);
        bindingTerminal.completeExceptionally(coreFailure);
        var failure =
                (ZLinkFrameworkException)
                        assertThrows(CompletionException.class, submission::join).getCause();
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failure.kind());
        assertSame(coreFailure, failure.getCause());
        assertEquals(1, attemptedSends.get());
    }

    private static ZLinkActor nativeBoundActor(ZLinkInternalSpotNode spotNode) {
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        spotNode,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        ZLinkActor actor =
                actors.getOrCreateLocalActor("actor-1", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        actors.bindNativeSession(
                        actor,
                        spotNode,
                        new ZLinkBackendActorRef(RoutingId.from("node-a"), "actor-1", 7),
                        null,
                        null)
                .toCompletableFuture()
                .join();
        return actor;
    }

    @Test
    void missingBoundSessionRouteForLocalOwnerIsUnavailableWithoutSending() {
        AtomicInteger sends = new AtomicInteger();
        AtomicInteger admissions = new AtomicInteger();
        ZLinkInternalSpotNode spotNode =
                spotNode(
                        sends,
                        admissions,
                        CompletableFuture.failedFuture(
                                new ZlinkSubmitException(SubmitResult.NOT_CONNECTED)),
                        new AtomicBoolean(false));
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        spotNode,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        ZLinkActor actor =
                actors.getOrCreateLocalActor("actor-1", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        actors.bindNativeSession(
                        actor,
                        spotNode,
                        new ZLinkBackendActorRef(RoutingId.from("node-a"), "actor-1", 7),
                        spotNode.routingId(),
                        RoutingId.from("retired-session"))
                .toCompletableFuture()
                .join();

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                actor.context()
                                        .boundSession()
                                        .send("payload")
                                        .submit()
                                        .toCompletableFuture()
                                        .join());

        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ((ZLinkFrameworkException) failure.getCause()).kind());
        assertEquals(1, admissions.get());
        assertEquals(0, sends.get());
    }

    @Test
    void bindingGenerationAloneDoesNotInventARelocationPendingFence() {
        AtomicInteger sends = new AtomicInteger();
        AtomicBoolean routeAvailable = new AtomicBoolean();
        ZLinkInternalSpotNode spotNode = spotNode(sends, routeAvailable);
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        spotNode,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        ZLinkActor actor =
                actors.getOrCreateLocalActor("actor-1", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        actors.bindNativeSession(
                        actor,
                        spotNode,
                        new ZLinkBackendActorRef(RoutingId.from("node-a"), "actor-1", 7),
                        RoutingId.from("session-node"),
                        RoutingId.from("session-1"))
                .toCompletableFuture()
                .join();

        routeAvailable.set(true);
        actor.context().boundSession().send("payload").submit().toCompletableFuture().join();

        assertEquals(1, sends.get());
    }

    @Test
    void sessionBindingTransitionsRunInTheOwnerTurnWithoutWaitingForIt() throws Exception {
        ZLinkInternalSpotNode spotNode = spotNode(new AtomicInteger(), true);
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        spotNode,
                        Map.of("probe", ProbeFactory.class),
                        Map.of(),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                        ZLinkStreamCodec.RAW,
                        unusedAdmission());
        ZLinkActor actor =
                actors.getOrCreateLocalActor("actor-1", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef =
                new ZLinkBackendActorRef(RoutingId.from("node-a"), "actor-1", 7);
        // Hold the owner turn with a binding transition that waits for the release.
        CompletableFuture<Void> started = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        actors.applyRemoteSessionBinding(
                spotNode,
                actorRef,
                transition -> {
                    started.complete(null);
                    release.join();
                    return true;
                });
        CompletableFuture<Long> bound;
        try {
            started.get(5, TimeUnit.SECONDS);
            // A caller outside the owner turn submits the bind and returns while the turn is busy.
            bound =
                    assertTimeoutPreemptively(
                            Duration.ofSeconds(2),
                            () ->
                                    actors.bindNativeSession(
                                                    actor,
                                                    spotNode,
                                                    actorRef,
                                                    RoutingId.from("session-node"),
                                                    RoutingId.from("session-1"))
                                            .toCompletableFuture());
            assertFalse(bound.isDone());
            assertFalse(actors.hasBoundSession(actor));
        } finally {
            release.complete(null);
        }
        long bindingToken = bound.get(5, TimeUnit.SECONDS);
        assertTrue(actors.hasBoundSession(actor));

        // A completion continuation inside the owner turn clears the binding in that same turn.
        assertTrue(
                actors.applyRemoteSessionBinding(
                                spotNode,
                                actorRef,
                                transition ->
                                        actors.clearSessionBinding(actor, bindingToken)
                                                .toCompletableFuture()
                                                .join())
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertFalse(actors.hasBoundSession(actor));
    }

    private static java.util.function.BiFunction<
                    ZLinkBackendObject,
                    ZLinkBackendAdmissionKey,
                    java.util.function.BiFunction<
                            Supplier<Boolean>, Runnable, CompletionStage<Void>>>
            unusedAdmission() {
        return (backend, key) ->
                (submission, cleanup) ->
                        CompletableFuture.failedFuture(
                                new AssertionError("Framework admission must not be invoked"));
    }

    private static ZLinkInternalSpotNode spotNode(AtomicInteger sends) {
        return spotNode(sends, true);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute relocationCommand() {
        return new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                new ZLinkServiceM6BWireCodec.RelocationIdentity(1, 2),
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "source-owner", 3, RoutingId.from("source-node"), 4, "store-v5"),
                ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                new ZLinkServiceM6BWireCodec.ActorIdentity("actor-1", 7),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        RoutingId.from("session-node"),
                        5,
                        "session-owner",
                        6,
                        RoutingId.from("session-1"),
                        11),
                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                7,
                8,
                RoutingId.from("node-a"),
                9,
                10);
    }

    private static ZLinkInternalSpotNode spotNode(
            AtomicInteger sends, boolean hasBoundSessionRoute) {
        return spotNode(sends, new AtomicBoolean(hasBoundSessionRoute));
    }

    private static ZLinkInternalSpotNode spotNode(
            AtomicInteger sends, AtomicBoolean hasBoundSessionRoute) {
        return spotNode(
                sends, sends, CompletableFuture.completedFuture(null), hasBoundSessionRoute);
    }

    private static ZLinkInternalSpotNode spotNode(
            AtomicInteger synchronousSends,
            AtomicInteger asynchronousSends,
            CompletionStage<Void> bindingTerminal,
            AtomicBoolean hasBoundSessionRoute) {
        return spotNode(
                synchronousSends,
                asynchronousSends,
                bindingTerminal,
                hasBoundSessionRoute,
                new AtomicInteger(),
                new CompletableFuture<>(),
                CompletableFuture.completedFuture(null));
    }

    private static ZLinkInternalSpotNode spotNode(
            AtomicInteger synchronousSends,
            AtomicInteger asynchronousSends,
            CompletionStage<Void> bindingTerminal,
            AtomicBoolean hasBoundSessionRoute,
            AtomicInteger closeRequests,
            CompletableFuture<Void> closeStarted,
            CompletionStage<Void> closeTerminal) {
        return spotNode(
                synchronousSends,
                asynchronousSends,
                bindingTerminal,
                hasBoundSessionRoute,
                closeRequests,
                closeStarted,
                closeTerminal,
                new CompletableFuture<>());
    }

    private static ZLinkInternalSpotNode spotNode(
            AtomicInteger synchronousSends,
            AtomicInteger asynchronousSends,
            CompletionStage<Void> bindingTerminal,
            AtomicBoolean hasBoundSessionRoute,
            AtomicInteger closeRequests,
            CompletableFuture<Void> closeStarted,
            CompletionStage<Void> closeTerminal,
            CompletableFuture<Void> destroyStarted) {
        return spotNode(
                synchronousSends,
                asynchronousSends,
                bindingTerminal,
                hasBoundSessionRoute,
                closeRequests,
                closeStarted,
                closeTerminal,
                destroyStarted,
                CompletableFuture.completedFuture(null));
    }

    private static ZLinkInternalSpotNode spotNode(
            AtomicInteger synchronousSends,
            AtomicInteger asynchronousSends,
            CompletionStage<Void> bindingTerminal,
            AtomicBoolean hasBoundSessionRoute,
            AtomicInteger closeRequests,
            CompletableFuture<Void> closeStarted,
            CompletionStage<Void> closeTerminal,
            CompletableFuture<Void> destroyStarted,
            CompletionStage<Void> destroyTerminal) {
        var nextGeneration = new AtomicLong(7);
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkInternalSpotNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "routingId" -> RoutingId.from("node-a");
                                    case "createActor" -> {
                                        if (arguments[arguments.length - 1]
                                                instanceof Message request) {
                                            request.close();
                                        }
                                        yield new ZLinkBackendActorRef(
                                                RoutingId.from("node-a"),
                                                (String) arguments[0],
                                                nextGeneration.getAndIncrement());
                                    }
                                    case "sendActorBoundSession" -> {
                                        synchronousSends.incrementAndGet();
                                        yield true;
                                    }
                                    case "hasRemoteActorBoundSessionRoute" -> false;
                                    case "hasLocalActorBoundSessionRoute" ->
                                            hasBoundSessionRoute.get();
                                    case "sendLocalActorBoundSession" -> {
                                        synchronousSends.incrementAndGet();
                                        yield true;
                                    }
                                    case "sendLocalActorBoundSessionAsync" -> {
                                        asynchronousSends.incrementAndGet();
                                        yield bindingTerminal;
                                    }
                                    case "sendRemoteActorBoundSession" -> {
                                        asynchronousSends.incrementAndGet();
                                        yield CompletableFuture.completedFuture(null);
                                    }
                                    case "boundSessionRoute" ->
                                            hasBoundSessionRoute.get()
                                                    ? Optional.of(
                                                            new ZLinkInternalSpotNode
                                                                    .BoundSessionRoute(
                                                                    RoutingId.from("session-node"),
                                                                    1,
                                                                    "session-owner",
                                                                    1,
                                                                    RoutingId.from("session-1"),
                                                                    1))
                                                    : Optional.empty();
                                    case "retireDepartedActor" ->
                                            CompletableFuture.completedFuture(null);
                                    case "destroyActor" -> {
                                        destroyStarted.complete(null);
                                        yield destroyTerminal;
                                    }
                                    case "sendActorBoundSessionUnboundAsync" -> {
                                        if (!hasBoundSessionRoute.get()) {
                                            yield CompletableFuture.completedFuture(null);
                                        }
                                        closeRequests.incrementAndGet();
                                        closeStarted.complete(null);
                                        yield closeTerminal;
                                    }
                                    case "closeActorBoundSessionAsync" -> {
                                        if (!hasBoundSessionRoute.get()) {
                                            if (arguments.length == 3) {
                                                @SuppressWarnings("unchecked")
                                                var whenUnbound =
                                                        (Supplier<CompletionStage<Void>>)
                                                                arguments[2];
                                                yield whenUnbound.get();
                                            }
                                            yield CompletableFuture.failedFuture(
                                                    new ZLinkFrameworkException(
                                                            ZLinkFrameworkErrorKind
                                                                    .INVALID_OPERATION,
                                                            "No current session binding exists for Actor "
                                                                    + ((ZLinkBackendActorRef)
                                                                                    arguments[0])
                                                                            .actorId()));
                                        }
                                        closeRequests.incrementAndGet();
                                        closeStarted.complete(null);
                                        yield closeTerminal;
                                    }
                                    case "close" -> null;
                                    default -> defaultValue(method.getReturnType());
                                });
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == float.class) {
            return 0F;
        }
        if (type == double.class) {
            return 0D;
        }
        if (type == char.class) {
            return '\0';
        }
        return null;
    }

    public static final class ProbeFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new ProbeActor(context));
        }
    }

    private record ProbeActor(ZLinkActorContext context) implements ZLinkActor {}
}
