/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Location runtime §5.1: losing the execution right during Actor creation callback does not block
 * recreating the same Actor ID, and the late callback cannot touch the new incarnation.
 */
final class ZLinkActorCreatedCallbackOutageTest {
    private static final AtomicReference<HeldCallback> HELD = new AtomicReference<>();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void losingRightDuringCreatedCallbackLetsSameIdBeCreatedAgain(boolean oldCallbackRejects)
            throws Exception {
        var held = new HeldCallback();
        HELD.set(held);
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        try (var runtime = startRuntime(store)) {
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(runtime);
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var locations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(runtime);
            actors.setCreatedNotifier(
                    (nodeRid, actor, createRequest, createContext, deadlineUnixMs) -> {
                        var currentHeld = HELD.get();
                        if (currentHeld != null) {
                            currentHeld.entered().complete(null);
                            return currentHeld
                                    .release()
                                    .whenComplete(
                                            (ignored, failure) ->
                                                    currentHeld.finished().complete(null));
                        }
                        return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
                    });

            var firstCreate =
                    runtime.actorManager()
                            .create("player-1", "player")
                            .submit()
                            .toCompletableFuture();
            held.entered().get(10, TimeUnit.SECONDS);

            var oldActor =
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .orElseThrow();
            var oldContext = (ZLinkActorRuntime.DefaultActorContext) oldActor.context();
            var oldRef = spots.primaryNode().actorLookup("player-1");
            long oldGeneration = oldRef.generation();

            // End the owner lease and rejoin without releasing the first creation callback.
            repository
                    .releaseOwnerLease(locations.descriptorPublicationOwnerToken())
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS));

            var firstFailure =
                    assertThrows(
                            ExecutionException.class, () -> firstCreate.get(10, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, firstFailure.getCause())
                            .kind());

            // The old generation must be detached and must not have committed Ready.
            assertTrue(
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .isEmpty());
            awaitRetired(oldContext);
            assertNull(spots.primaryNode().actorLookup("player-1"));
            assertNull(oldContext.actorRef());
            assertNull(oldContext.actor());
            var authorityAfterLoss =
                    repository
                            .read(ZLinkAuthorityKeyCodec.actor("player-1"), () -> false)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            if (authorityAfterLoss instanceof ZLinkAuthoritySnapshot snapshot) {
                var decoded =
                        new ZLinkActorAuthorityPayloadCodec()
                                .decode(snapshot.payload())
                                .orElseThrow();
                assertNotEquals(ZLinkActorAuthorityPayloadCodec.State.READY, decoded.state());
            } else {
                assertInstanceOf(ZLinkAuthorityMissing.class, authorityAfterLoss);
            }

            // Recreate the same Actor ID while the old callback is still blocked.
            HELD.set(null);
            var secondCreate =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            runtime.actorManager()
                                    .create("player-1", "player")
                                    .submit()
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS));
            var secondRef = secondCreate.actor();
            var secondActor =
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .orElseThrow();
            var secondContext = secondActor.context();
            assertTrue(secondRef.objectGeneration() > oldGeneration);

            // Release the old callback now; it must not affect the new Actor or Ready record.
            held.release()
                    .complete(
                            oldCallbackRejects
                                    ? ZLinkActorCreateResponse.reject()
                                    : ZLinkActorCreateResponse.accept());
            held.finished().get(10, TimeUnit.SECONDS);

            var currentActor =
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .orElseThrow();
            assertEquals(secondRef.objectGeneration(), currentActor.context().objectGeneration());
            assertEquals(
                    secondRef.objectGeneration(),
                    spots.primaryNode().actorLookup("player-1").generation());
            var ready =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(ZLinkAuthorityKeyCodec.actor("player-1"), () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS));
            assertEquals(secondRef.objectGeneration(), ready.objectGeneration());
            assertEquals(
                    ZLinkActorAuthorityPayloadCodec.State.READY,
                    new ZLinkActorAuthorityPayloadCodec()
                            .decode(ready.payload())
                            .orElseThrow()
                            .state());
        } finally {
            HELD.set(null);
            held.release().complete(ZLinkActorCreateResponse.accept());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lateOldRetirementAndCallbackPreserveReplacement(boolean oldCallbackRejects)
            throws Exception {
        var held = new HeldCallback();
        var destroyEntered = new CompletableFuture<Void>();
        var releaseDestroy = new CompletableFuture<Void>();
        HELD.set(held);
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        try (var runtime = startRuntime(store, holdDestroy(destroyEntered, releaseDestroy))) {
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(runtime);
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var locations = ZLinkFrameworkRuntimeTestAccess.locationRuntime(runtime);
            actors.setCreatedNotifier(
                    (nodeRid, actor, createRequest, createContext, deadlineUnixMs) -> {
                        var currentHeld = HELD.get();
                        if (currentHeld != null) {
                            currentHeld.entered().complete(null);
                            return currentHeld
                                    .release()
                                    .whenComplete(
                                            (ignored, failure) ->
                                                    currentHeld.finished().complete(null));
                        }
                        return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
                    });

            var firstCreate =
                    runtime.actorManager()
                            .create("player-1", "player")
                            .submit()
                            .toCompletableFuture();
            held.entered().get(10, TimeUnit.SECONDS);
            var oldActor =
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .orElseThrow();
            var oldContext = (ZLinkActorRuntime.DefaultActorContext) oldActor.context();
            long oldGeneration = spots.primaryNode().actorLookup("player-1").generation();

            repository
                    .releaseOwnerLease(locations.descriptorPublicationOwnerToken())
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS));
            var firstFailure =
                    assertThrows(
                            ExecutionException.class, () -> firstCreate.get(10, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, firstFailure.getCause())
                            .kind());
            destroyEntered.get(10, TimeUnit.SECONDS);
            assertTrue(
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .isEmpty());
            assertTrue(oldContext.actorRef() != null && oldContext.actor() != null);
            assertTrue(!held.finished().isDone());

            // The old native destroy is gated after local registry removal, so the ID is reusable.
            HELD.set(null);
            var secondCreateFuture =
                    runtime.actorManager()
                            .create("player-1", "player")
                            .submit()
                            .toCompletableFuture();
            var reservationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            long reservedGeneration;
            while (true) {
                var snapshot =
                        repository
                                .read(ZLinkAuthorityKeyCodec.actor("player-1"), () -> false)
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS);
                if (snapshot instanceof ZLinkAuthoritySnapshot authority
                        && authority.objectGeneration() > oldGeneration) {
                    reservedGeneration = authority.objectGeneration();
                    break;
                }
                if (System.nanoTime() >= reservationDeadline) {
                    throw new AssertionError("replacement actor reservation did not advance");
                }
                Thread.yield();
            }
            assertTrue(!secondCreateFuture.isDone());

            releaseDestroy.complete(null);
            var secondCreate =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            secondCreateFuture.get(10, TimeUnit.SECONDS));
            var secondRef = secondCreate.actor();
            assertEquals(reservedGeneration, secondRef.objectGeneration());
            awaitRetired(oldContext);
            var secondActor =
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .orElseThrow();
            var secondContext = secondActor.context();
            assertTrue(secondRef.objectGeneration() > oldGeneration);
            assertEquals(
                    secondRef.objectGeneration(),
                    spots.primaryNode().actorLookup("player-1").generation());
            assertEquals(secondRef.objectGeneration(), secondContext.objectGeneration());

            held.release()
                    .complete(
                            oldCallbackRejects
                                    ? ZLinkActorCreateResponse.reject()
                                    : ZLinkActorCreateResponse.accept());
            held.finished().get(10, TimeUnit.SECONDS);
            awaitRetired(oldContext);
            var currentActor =
                    actors.localActorAsync("player-1")
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS)
                            .orElseThrow();
            assertSame(secondActor, currentActor);
            assertSame(secondContext, currentActor.context());
            assertNull(oldContext.actorRef());
            assertNull(oldContext.actor());
            assertEquals(secondRef.objectGeneration(), currentActor.context().objectGeneration());
            assertEquals(
                    secondRef.objectGeneration(),
                    spots.primaryNode().actorLookup("player-1").generation());
            var ready =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository
                                    .read(ZLinkAuthorityKeyCodec.actor("player-1"), () -> false)
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS));
            assertEquals(secondRef.objectGeneration(), ready.objectGeneration());
            assertEquals(
                    ZLinkActorAuthorityPayloadCodec.State.READY,
                    new ZLinkActorAuthorityPayloadCodec()
                            .decode(ready.payload())
                            .orElseThrow()
                            .state());
        } finally {
            HELD.set(null);
            releaseDestroy.complete(null);
            held.release().complete(ZLinkActorCreateResponse.accept());
        }
    }

    private static ZLinkFrameworkRuntime startRuntime(ZLinkInMemoryProviderLocationStore store)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var mesh = options.addRouteMesh("callback-outage");
        mesh.listen("inproc://callback-outage-" + System.nanoTime())
                .setRoutingId(RoutingId.from("callback-outage"));
        var objects = mesh.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        return ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(
                ZLinkFrameworkRuntimeTestAccess.start(options));
    }

    private static ZLinkFrameworkRuntime startRuntime(
            ZLinkInMemoryProviderLocationStore store, ZLinkBackendAdapterProvider backend)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var mesh = options.addRouteMesh("callback-outage");
        mesh.listen("inproc://callback-outage-" + System.nanoTime())
                .setRoutingId(RoutingId.from("callback-outage"));
        var objects = mesh.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        return ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(
                ZLinkFrameworkRuntimeTestAccess.start(options, backend));
    }

    private static ZLinkBackendAdapterProvider holdDestroy(
            CompletableFuture<Void> destroyEntered, CompletableFuture<Void> releaseDestroy) {
        var delegate = new ZLinkJavaBackendAdapterFactory();
        return new ZLinkBackendAdapterProvider() {
            @Override
            public ZLinkChannelBackendAdapter createChannelAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createChannelAdapter(options);
            }

            @Override
            public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
                return delegate.createSpotAdapter(options);
            }

            @Override
            public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
                var adapter = delegate.createMeshAdapter(options);
                return (context, meshName) -> {
                    var node = adapter.createMeshNode(context, meshName);
                    var spotNode = holdDestroy(node.spotNode(), destroyEntered, releaseDestroy);
                    return (ZLinkInternalMeshNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalMeshNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalMeshNode.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getDeclaringClass() == Object.class) {
                                            return switch (method.getName()) {
                                                case "equals" -> proxy == arguments[0];
                                                case "hashCode" -> System.identityHashCode(proxy);
                                                case "toString" ->
                                                        proxy.getClass().getName()
                                                                + "@"
                                                                + Integer.toHexString(
                                                                        System.identityHashCode(
                                                                                proxy));
                                                default -> throw new AssertionError(method);
                                            };
                                        }
                                        return method.getName().equals("spotNode")
                                                ? spotNode
                                                : invoke(node, method, arguments);
                                    });
                };
            }

            @Override
            public ZLinkStreamBackendAdapter createStreamAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createStreamAdapter(options);
            }

            @Override
            public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createMonitoringAdapter(options);
            }
        };
    }

    private static ZLinkInternalSpotNode holdDestroy(
            ZLinkInternalSpotNode node,
            CompletableFuture<Void> destroyEntered,
            CompletableFuture<Void> releaseDestroy) {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkInternalSpotNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getDeclaringClass() == Object.class) {
                                return switch (method.getName()) {
                                    case "equals" -> proxy == arguments[0];
                                    case "hashCode" -> System.identityHashCode(proxy);
                                    case "toString" ->
                                            proxy.getClass().getName()
                                                    + "@"
                                                    + Integer.toHexString(
                                                            System.identityHashCode(proxy));
                                    default -> throw new AssertionError(method);
                                };
                            }
                            if (method.getName().equals("destroyActor")) {
                                destroyEntered.complete(null);
                                return releaseDestroy.thenCompose(
                                        ignored -> invokeDestroy(node, method, arguments));
                            }
                            return invoke(node, method, arguments);
                        });
    }

    private static Object invoke(Object node, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(node, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static CompletionStage<Void> invokeDestroy(
            ZLinkInternalSpotNode node, Method method, Object[] arguments) {
        try {
            @SuppressWarnings("unchecked")
            var result = (CompletionStage<Void>) method.invoke(node, arguments);
            return result;
        } catch (InvocationTargetException failure) {
            return CompletableFuture.failedFuture(failure.getCause());
        } catch (IllegalAccessException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static void awaitRetired(ZLinkActorRuntime.DefaultActorContext context)
            throws Exception {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (context.actorRef() != null || context.actor() != null) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("failed activation retirement did not finish");
            }
            Thread.yield();
        }
    }

    private record HeldCallback(
            CompletableFuture<Void> entered,
            CompletableFuture<ZLinkActorCreateResponse> release,
            CompletableFuture<Void> finished) {
        HeldCallback() {
            this(new CompletableFuture<>(), new CompletableFuture<>(), new CompletableFuture<>());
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
    }

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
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
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Player actor, ZLinkMessage request) {
            var held = HELD.get();
            if (held != null) {
                held.entered().complete(null);
                return held.release()
                        .whenComplete((ignored, failure) -> held.finished().complete(null));
            }
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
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
}
