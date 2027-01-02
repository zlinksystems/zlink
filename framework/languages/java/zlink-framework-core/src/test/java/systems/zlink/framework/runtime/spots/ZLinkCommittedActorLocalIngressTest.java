package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkActorClientRuntime;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess.CommitInterceptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.spots.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class ZLinkCommittedActorLocalIngressTest {
    private static final String ACTOR = "committed-player";
    private static final String ROOM = "committed-room";
    private static final String MESH = "committed-ingress";
    private static final RoutingId TARGET = RoutingId.from("committed-target");
    private static final long WAIT_SECONDS = 10;
    private static CompletableFuture<ZLinkActorJoinCompletion> joined;
    private static final AtomicInteger sourceCompletions = new AtomicInteger();
    private static CompletableFuture<Void> handled;
    private static CompletableFuture<Void> firstHandlerRelease;
    private static CompletableFuture<Void> secondHandled;
    private static final String SECOND = "second-player";
    private static final String SECOND_ROOM = "second-room";
    private static ZLinkActorClient pairClient;
    private static Function<ZLinkActorContext, CompletionStage<ZLinkActor>> targetFactory;
    private static final Map<String, CompletableFuture<ZLinkActorJoinCompletion>> PAIR_COMPLETIONS =
            new ConcurrentHashMap<>();
    private static final List<Integer> RECEIVED = new CopyOnWriteArrayList<>();
    private static CompletableFuture<Long> sentIncarnation;

    @Test
    void cachedIdRequestReachesRecreatedActorOnTheSameOwner() throws Exception {
        sentIncarnation = new CompletableFuture<>();
        var locations = new ZLinkInMemoryLocationRepository();
        try (var runtime = start(options("recreated-source", locations, null))) {
            var manager = runtime.actorManager();
            var raw = node(runtime);
            try (var routes =
                    new ZLinkStoreLocationResolvers(
                            ZLinkRegisteredLocationStores.fromUnified(
                                    new ZLinkProviderLocationRepository(locations)),
                            new ZLinkLocationOptions())) {
                ZLinkActorClient client =
                        new ZLinkActorClientRuntime(
                                () -> raw,
                                routes,
                                new ZLinkJsonMessageSerializer(),
                                Duration.ofSeconds(WAIT_SECONDS));
                manager.create(ACTOR, "player")
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                var previous =
                        manager.find(ACTOR)
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS)
                                .orElseThrow();
                assertEquals(
                        Long.toString(previous.objectGeneration()),
                        client.requestToActor(ACTOR, new IncarnationProbe())
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS));
                var cached = routes.resolveActor(ACTOR).toCompletableFuture().join();
                assertTrue(
                        manager.destroy(previous)
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS));
                var current =
                        assertInstanceOf(
                                        ZLinkActorCreateResult.Created.class,
                                        manager.getOrCreate(ACTOR, "player")
                                                .submit()
                                                .toCompletableFuture()
                                                .get(WAIT_SECONDS, TimeUnit.SECONDS))
                                .actor();
                assertNotEquals(previous.objectGeneration(), current.objectGeneration());
                assertEquals(previous.nodeRid(), current.nodeRid());
                assertSame(cached, routes.resolveActor(ACTOR).toCompletableFuture().join());
                client.sendToActor(ACTOR, new IncarnationNotice())
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(
                        current.objectGeneration(),
                        sentIncarnation.get(WAIT_SECONDS, TimeUnit.SECONDS));
                assertEquals(
                        Long.toString(current.objectGeneration()),
                        client.requestToActor(ACTOR, new IncarnationProbe())
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void readyPublicationAlreadyHasRawActorAndAcceptsLocalSend() throws Exception {
        pairClient = null;
        targetFactory = null;
        joined = new CompletableFuture<>();
        handled = new CompletableFuture<>();
        firstHandlerRelease = new CompletableFuture<>();
        secondHandled = new CompletableFuture<>();
        RECEIVED.clear();
        var locations = new ZLinkInMemoryLocationRepository();
        var publicationRelease = new CompletableFuture<Void>();
        var committed = new CompletableFuture<Void>();
        try (var source = start(options("committed-source", locations, null));
                var target =
                        start(
                                options(
                                        "committed-target",
                                        locations,
                                        source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                                .endpoint()))) {
            target.spotManager()
                    .getOrCreate(ROOM, "room")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            source.actorManager()
                    .create(ACTOR, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            var targetNode = node(target);
            holdCommittedPublication(targetNode, committed, publicationRelease);
            holdCommittedPublication(node(source), committed, publicationRelease);
            try {
                source.actorClient()
                        .requestToActor(ACTOR, new Join(ROOM))
                        .timeout(Duration.ofSeconds(WAIT_SECONDS))
                        .submit(String.class)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                committed.get(WAIT_SECONDS, TimeUnit.SECONDS);
                var resolvers = ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(target);
                var route =
                        resolvers
                                .resolveActor(ACTOR)
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertNotNull(route, "the real Store must expose a Ready Actor route");
                assertEquals(TARGET, route.nodeRid(), "Store commit must select the target owner");
                var preparedRaw = targetNode.actorLookup(ACTOR);
                assertFalse(publicationRelease.isDone());
                assertFalse(joined.isDone(), "Join completion must still await publication");
                assertFalse(handled.isDone());
                var selectedActor =
                        new ZLinkBackendActorRef(
                                route.nodeRid(), ACTOR, route.actorRef().objectGeneration());
                assertRejectedStagingRoute(
                        targetNode,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(
                                        route.nodeRid(), ACTOR, selectedActor.generation() + 1),
                                route.targetNodeGeneration(),
                                route.authorityOwnerGeneration(),
                                route.ownerLeaseGeneration()));
                assertRejectedStagingRoute(
                        targetNode,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                selectedActor,
                                route.targetNodeGeneration() == 1 ? 2 : 1,
                                route.authorityOwnerGeneration(),
                                route.ownerLeaseGeneration()));
                var missing =
                        assertThrows(
                                java.util.concurrent.CompletionException.class,
                                () ->
                                        target.actorClient()
                                                .sendToActor(
                                                        "missing-committed-player", new Probe(0))
                                                .submit()
                                                .toCompletableFuture()
                                                .join());
                assertEquals(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        assertInstanceOf(ZLinkFrameworkException.class, missing.getCause()).kind());
                var admission =
                        target.actorClient()
                                .sendToActor(ACTOR, new Probe(1))
                                .submit()
                                .toCompletableFuture();
                admission.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertNotNull(preparedRaw, "Ready publication requires the raw Actor");
                assertFalse(handled.isDone(), "accepted payload must await Join completion");
                assertEquals(List.of(), RECEIVED);
                publicationRelease.complete(null);
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class,
                        joined.get(WAIT_SECONDS, TimeUnit.SECONDS));
                handled.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertNotNull(targetNode.actorLookup(ACTOR));
                target.actorClient()
                        .sendToActor(ACTOR, new Probe(2))
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertFalse(
                        firstHandlerRelease.isDone(),
                        "second send admission must not wait for the first handler terminal");
                assertFalse(secondHandled.isDone());
                assertEquals(List.of(1), RECEIVED);
                firstHandlerRelease.complete(null);
                secondHandled.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(List.of(1, 2), RECEIVED);
            } finally {
                publicationRelease.complete(null);
                firstHandlerRelease.complete(null);
                if (committed.isDone() && !committed.isCompletedExceptionally()) {
                    joined.get(WAIT_SECONDS, TimeUnit.SECONDS);
                }
            }
        }
    }

    @Test
    void twoReadyActorsAcceptSendsFromFirstJoinCallbackBeforeSecondContinuation() throws Exception {
        targetFactory = null;
        joined = new CompletableFuture<>();
        handled = new CompletableFuture<>();
        firstHandlerRelease = CompletableFuture.completedFuture(null);
        secondHandled = new CompletableFuture<>();
        RECEIVED.clear();
        PAIR_COMPLETIONS.clear();
        for (String id : List.of(ACTOR, SECOND))
            PAIR_COMPLETIONS.put(id, new CompletableFuture<>());
        var locations = new ZLinkInMemoryLocationRepository();
        var commits = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
        var releases = List.of(new CompletableFuture<Void>(), new CompletableFuture<Void>());
        var order = new java.util.concurrent.ConcurrentHashMap<Object, Integer>();
        var count = new AtomicInteger();
        Function<Object, CompletableFuture<Void>> continuation =
                key -> {
                    int index = order.computeIfAbsent(key, ignored -> count.getAndIncrement());
                    commits.get(index).complete(null);
                    return releases.get(index);
                };
        try (var source = start(options("committed-source", locations, null));
                var target =
                        start(
                                options(
                                        "committed-target",
                                        locations,
                                        source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                                .endpoint()))) {
            pairClient = target.actorClient();
            for (String room : List.of(ROOM, SECOND_ROOM))
                target.spotManager()
                        .getOrCreate(room, "room")
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
            for (String id : List.of(ACTOR, SECOND))
                source.actorManager()
                        .create(id, "player")
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
            holdCommitContinuation(node(source), continuation);
            holdCommitContinuation(node(target), continuation);
            try {
                for (int index = 0; index < 2; index++) {
                    String id = List.of(ACTOR, SECOND).get(index);
                    source.actorClient()
                            .requestToActor(id, new Join(index == 0 ? ROOM : SECOND_ROOM))
                            .submit(String.class)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
                    commits.get(index).get(WAIT_SECONDS, TimeUnit.SECONDS);
                }
                // Separate Spot lifecycle queues let both targets prepare independently.
                // Both Store records are Ready; only the first CAS continuation may progress.
                releases.get(0).complete(null);
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class,
                        PAIR_COMPLETIONS.get(ACTOR).get(WAIT_SECONDS, TimeUnit.SECONDS));
                var actors =
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                                target);
                var first = actors.localActor(ACTOR).orElseThrow();
                actors.awaitMoveCompletion(first)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                handled.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertFalse(releases.get(1).isDone());
                assertFalse(secondHandled.isDone());
                assertNotNull(node(target).actorLookup(SECOND));
                releases.get(1).complete(null);
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class,
                        PAIR_COMPLETIONS.get(SECOND).get(WAIT_SECONDS, TimeUnit.SECONDS));
                secondHandled.get(WAIT_SECONDS, TimeUnit.SECONDS);
                var second = actors.localActor(SECOND).orElseThrow();
                actors.awaitMoveCompletion(second)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(List.of(1, 2), RECEIVED);
            } finally {
                releases.forEach(release -> release.complete(null));
                pairClient = null;
            }
        }
    }

    @Test
    void factoryFailureDiscardsThePreparedRawActor() throws Exception {
        assertPreparationDiscarded(false);
    }

    @Test
    void casConflictDiscardsThePreparedRawActor() throws Exception {
        assertPreparationDiscarded(true);
    }

    private static final AtomicReference<List<String>> sourceOrder = new AtomicReference<>();
    private static volatile CompletableFuture<Void> holdSourceCompletion;
    private static volatile CompletableFuture<Void> sourceCompletionEntered;

    private static void assertPreparationDiscarded(boolean conflict) throws Exception {
        sourceCompletions.set(0);
        sourceOrder.set(new java.util.concurrent.CopyOnWriteArrayList<>());
        holdSourceCompletion = conflict ? new CompletableFuture<>() : null;
        sourceCompletionEntered = conflict ? new CompletableFuture<>() : null;
        pairClient = null;
        targetFactory = null;
        PAIR_COMPLETIONS.clear();
        joined = new CompletableFuture<>();
        var observedRaw = new CompletableFuture<ZLinkBackendActorRef>();
        var locations = new ZLinkInMemoryLocationRepository();
        try (var source = start(options("committed-source", locations, null));
                var target =
                        start(
                                options(
                                        "committed-target",
                                        locations,
                                        source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                                .endpoint()))) {
            target.spotManager()
                    .getOrCreate(ROOM, "room")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            source.actorManager()
                    .create(ACTOR, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            var targetNode = node(target);
            var targetCleanup = new CompletableFuture<CompletionStage<Void>>();
            var targetMachines =
                    ZLinkSpotRuntimeTestAccess.relocationStateMachines(
                            ZLinkFrameworkRuntimeTestAccess.spotRetire(target));
            Runnable observeTargetCleanup =
                    () ->
                            targetCleanup.complete(
                                    CompletableFuture.allOf(
                                            targetMachines.stream()
                                                    .map(
                                                            ZLinkCanonicalRelocationStateMachine
                                                                    ::awaitAcceptedTargetRelocations)
                                                    .map(CompletionStage::toCompletableFuture)
                                                    .toArray(CompletableFuture[]::new)));
            if (conflict) {
                CommitInterceptor abortCommit =
                        (repository, key, expected, move, cancellation) -> {
                            observedRaw.complete(targetNode.actorLookup(ACTOR));
                            return repository
                                    .read(key, cancellation)
                                    .thenCompose(
                                            read -> {
                                                var snapshot =
                                                        assertInstanceOf(
                                                                ZLinkAuthoritySnapshot.class, read);
                                                assertEquals(
                                                        move.prepared().relocationId(),
                                                        snapshot.relocation().relocationId());
                                                return repository.compareExchange(
                                                        key,
                                                        expected,
                                                        ZLinkAuthorityPut.relocation(
                                                                snapshot.payload(),
                                                                snapshot.relocation()
                                                                        .phase("aborted")),
                                                        cancellation);
                                            })
                                    .thenCompose(
                                            preserved -> {
                                                assertInstanceOf(
                                                        ZLinkAuthorityStored.class, preserved);
                                                return repository.compareExchange(
                                                        key, expected, move, cancellation);
                                            });
                        };
                interceptCommit(node(source), abortCommit);
                interceptCommit(
                        targetNode,
                        (repository, key, expected, move, cancellation) -> {
                            observeTargetCleanup.run();
                            return abortCommit.apply(repository, key, expected, move, cancellation);
                        });
            } else {
                targetFactory =
                        context -> {
                            observeTargetCleanup.run();
                            observedRaw.complete(targetNode.actorLookup(ACTOR));
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("injected target factory failure"));
                        };
            }
            try {
                source.actorClient()
                        .requestToActor(ACTOR, new Join(ROOM))
                        .submit(String.class)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertNotNull(
                        observedRaw.get(WAIT_SECONDS, TimeUnit.SECONDS),
                        "preparation must own the raw Actor");
                var sourceActors =
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                                source);
                var probe = new AtomicReference<CompletableFuture<String>>();
                if (conflict) {
                    sourceCompletionEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    probe.set(
                            source.actorClient()
                                    .requestToActor(ACTOR, new SourceProbe())
                                    .submit(String.class)
                                    .toCompletableFuture());
                    assertFalse(
                            probe.get().isDone(),
                            "buffered work must wait until onJoinCompleted finishes");
                    holdSourceCompletion.complete(null);
                }
                sourceActors
                        .awaitMoveCompletion(sourceActors.localActor(ACTOR).orElseThrow())
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                sourceActors
                        .awaitDrainBarrier()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                // The next source handler verifies the deferred Join terminal. A relay-ready
                // conflict that preserves the source reports Failed(DeadlineExceeded) once on
                // the source Actor and executes buffered work only after onJoinCompleted finishes
                // (membership §4 & §11); a factory failure before readiness also reports Failed
                // once.
                var probeFuture =
                        probe.get() != null
                                ? probe.get()
                                : source.actorClient()
                                        .requestToActor(ACTOR, new SourceProbe())
                                        .submit(String.class)
                                        .toCompletableFuture();
                assertEquals("source", probeFuture.get(WAIT_SECONDS, TimeUnit.SECONDS));
                var failed =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Failed.class,
                                joined.get(WAIT_SECONDS, TimeUnit.SECONDS));
                if (conflict) {
                    assertEquals(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                    .DEADLINE_EXCEEDED,
                            failed.kind());
                    assertEquals(
                            List.of("completion-start", "completion-end", "source-probe"),
                            sourceOrder.get());
                }
                assertEquals(1, sourceCompletions.get());
                // Relocation §4.4 lets source Preserve resume independently of target cleanup.
                targetCleanup
                        .get(WAIT_SECONDS, TimeUnit.SECONDS)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertNull(
                        targetNode.actorLookup(ACTOR), "failed target must release the raw Actor");
                var actors =
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                                target);
                assertTrue(actors.localActor(ACTOR).isEmpty());
                assertNotNull(
                        node(source).actorLookup(ACTOR), "source authority must be preserved");
            } finally {
                targetFactory = null;
            }
        }
    }

    private static void assertRejectedStagingRoute(
            ZLinkInternalSpotNode node, ZLinkServiceM6BWireCodec.ActorRouteFence route)
            throws Exception {
        var serializer = new ZLinkJsonMessageSerializer();
        try (var header =
                        Message.from(
                                ZLinkStreamHeaderCodec.encode(
                                        new ZLinkStreamHeader(
                                                "Probe",
                                                java.util.Map.of(),
                                                java.util.Optional.empty())));
                var payload = Message.from(serializer.serialize(new Probe(0)).bytes())) {
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () ->
                                    node.sendToActorAsync(route, List.of(header, payload))
                                            .toCompletableFuture()
                                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            // Raw admission rejects a different node incarnation; a different Actor
            // incarnation passes raw AOG matching (routing §2.6) and the unpublished
            // staging Actor is rejected by Framework admission instead.
            if (failure.getCause() instanceof ZlinkSubmitException submit) {
                assertEquals(SubmitResult.NOT_FOUND, submit.getResult());
            } else {
                assertEquals(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            }
        }
        assertFalse(handled.isDone());
        assertEquals(List.of(), RECEIVED);
    }

    private static void holdCommittedPublication(
            ZLinkInternalSpotNode node,
            CompletableFuture<Void> committed,
            CompletableFuture<Void> release)
            throws Exception {
        holdCommitContinuation(
                node,
                ignored -> {
                    committed.complete(null);
                    return release;
                });
    }

    private static void holdCommitContinuation(
            ZLinkInternalSpotNode node, Function<Object, CompletableFuture<Void>> continuation)
            throws Exception {
        interceptCommit(
                node,
                (repository, key, expected, move, cancellation) ->
                        repository
                                .compareExchange(key, expected, move, cancellation)
                                .thenCompose(
                                        value -> {
                                            assertInstanceOf(ZLinkAuthorityStored.class, value);
                                            return continuation
                                                    .apply(key)
                                                    .thenApply(ignored -> value);
                                        }));
    }

    private static void interceptCommit(ZLinkInternalSpotNode node, CommitInterceptor commit)
            throws Exception {
        Object endpoint =
                systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess
                        .relocationStagingIngressHandler(node);
        Object coordinator = ZLinkSpotRuntimeTestAccess.aggregateCoordinator(endpoint);
        systems.zlink.framework.runtime.internal.locations
                .ZLinkAggregateRelocationCoordinatorTestAccess.interceptStandaloneCommit(
                (systems.zlink.framework.runtime.internal.locations
                                .ZLinkAggregateRelocationCoordinator)
                        coordinator,
                commit);
    }

    private static ZLinkInternalSpotNode node(ZLinkFrameworkRuntime host) throws Exception {
        return (systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(host))
                .primaryNode();
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options)
            throws Exception {
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .aggregateRelocationAuthorityStoreDecorator(
                                        systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkAggregateRelocationCoordinatorTestAccess
                                                ::interceptingStore));
        try {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            return runtime;
        } catch (Exception | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    private static DefaultZLinkFrameworkOptions options(
            String rid, ZLinkInMemoryLocationRepository locations, String peerEndpoint) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(locations);
        var node = options.addRouteMesh(MESH);
        node.listen("tcp://127.0.0.1:0").setRoutingId(RoutingId.from(rid));
        if (peerEndpoint != null) node.peerConnections().connect(peerEndpoint);
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "player",
                Player.class,
                RoutingId.from(rid).equals(TARGET)
                        ? TargetPlayerFactory.class
                        : PlayerFactory.class,
                factory -> factory.preserveStateWith(State.class));
        if (RoutingId.from(rid).equals(TARGET)) {
            objects.addSpotFactory("room", Room.class, factory -> factory.recreateOnRelocation());
        }
        return options;
    }

    public record Join(String room) {}

    public record Probe(int value) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;
        private final boolean target;

        public Player(ZLinkActorContext context) {
            this(context, false);
        }

        private Player(ZLinkActorContext context, boolean target) {
            this.context = context;
            this.target = target;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion result) {
            if (!target) {
                sourceCompletions.incrementAndGet();
                var order = sourceOrder.get();
                if (order != null) order.add("completion-start");
                var entered = sourceCompletionEntered;
                var hold = holdSourceCompletion;
                if (entered != null && hold != null) {
                    entered.complete(null);
                    return hold.thenRun(
                            () -> {
                                if (order != null) order.add("completion-end");
                                joined.complete(result);
                                var pair = PAIR_COMPLETIONS.get(context.actorId());
                                if (pair != null) pair.complete(result);
                            });
                }
                if (order != null) order.add("completion-end");
            }
            joined.complete(result);
            var pair = PAIR_COMPLETIONS.get(context.actorId());
            if (pair != null) pair.complete(result);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class TargetPlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            var factory = targetFactory;
            return factory == null
                    ? CompletableFuture.completedFuture(new Player(context, true))
                    : factory.apply(context);
        }
    }

    public static final class State implements ZLinkActorRelocationAdapter<Player> {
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

    public static final class Lobby implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Lobby(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
            context.handlers().addHandler(SourceProbeHandler.class);
            context.handlers().addHandler(IncarnationProbeHandler.class);
            context.handlers().addHandler(IncarnationNoticeHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(ProbeHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            if (pairClient != null && actor.context().actorId().equals(ACTOR)) {
                return pairClient
                        .sendToActor(ACTOR, new Probe(1))
                        .submit()
                        .thenCompose(
                                ignored -> pairClient.sendToActor(SECOND, new Probe(2)).submit());
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }

    public record SourceProbe() {}

    public record IncarnationProbe() {}

    public record IncarnationNotice() {}

    public static final class IncarnationNoticeHandler
            implements ZLinkEntrySpotActorSendHandler<Lobby, Player, IncarnationNotice> {
        @Override
        public CompletionStage<Void> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, IncarnationNotice message) {
            sentIncarnation.complete(actor.context().objectGeneration());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class IncarnationProbeHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, IncarnationProbe, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, IncarnationProbe request) {
            return CompletableFuture.completedFuture(
                    Long.toString(actor.context().objectGeneration()));
        }
    }

    public static final class SourceProbeHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, SourceProbe, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, SourceProbe request) {
            var order = sourceOrder.get();
            if (order != null) order.add("source-probe");
            return CompletableFuture.completedFuture("source");
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(request.room()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class ProbeHandler
            implements ZLinkSpotActorSendHandler<Room, Player, Probe> {
        @Override
        public CompletionStage<Void> handle(
                Room spot, Player actor, ZLinkMessageContext context, Probe probe) {
            RECEIVED.add(probe.value());
            if (probe.value() == 1) {
                handled.complete(null);
                return firstHandlerRelease;
            }
            secondHandled.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }
}
