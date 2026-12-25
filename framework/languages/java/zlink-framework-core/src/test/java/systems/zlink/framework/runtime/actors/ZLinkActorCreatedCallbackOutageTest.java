/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;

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
