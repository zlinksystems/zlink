/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Verifies local Ready Instance Spot admission (§5) checks confirmed fence and Closing state. */
final class ZLinkInstanceSpotLocalAdmissionTest {
    private static final String MESH = "instance-local-admission";
    private static final String TYPE = "local-admission-instance";
    private static final Duration WAIT = Duration.ofSeconds(5);

    @Test
    void readyInstanceSpotWithConfirmedFenceSkipsStoreReadButClosingAndUnconfirmedReadStore()
            throws Exception {
        String spotId = "local-adm-" + UUID.randomUUID();
        var backing = new ZLinkInMemoryProviderLocationStore();
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(backing);
        options.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from("node-" + spotId))
                .objects()
                .server()
                .addEntrySpot(ZLinkInstanceSpotCloseConformanceTest.Entry.class)
                .addInstanceSpotFactory(
                        TYPE, Instance.class, factory -> factory.disableRelocation());

        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertEquals(
                    "ready",
                    runtime.route()
                            .requestToSpot(spotId, new Ping("ready"))
                            .instanceSpot(TYPE)
                            .inMesh(MESH)
                            .timeout(WAIT)
                            .submit(String.class)
                            .toCompletableFuture()
                            .get(WAIT.toMillis(), TimeUnit.MILLISECONDS));

            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var activation = spots.instanceSpotActivations.get(spotId);
            assertNotNull(activation);
            var route = activation.authorityRouteFence();
            var reads = new AtomicInteger();
            var repo = new ZLinkProviderLocationRepository(backing);
            ZLinkLocationRepository counting =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) -> {
                                        if ("read".equals(method.getName())) {
                                            reads.incrementAndGet();
                                        }
                                        return method.invoke(repo, args);
                                    });

            // Confirmed Ready fence skips Store read.
            assertNull(
                    spots.targetSpotAdmission(
                                    counting,
                                    activation.context.nodeRid(),
                                    spotId,
                                    route.authorityOwnerGeneration(),
                                    false,
                                    false,
                                    route)
                            .toCompletableFuture()
                            .get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            assertEquals(0, reads.get());

            // An activation without a confirmed authorityFence must NOT pass Ready fence matching,
            // while the 3-arg overload keeps its existing null-fence semantics.
            var unconfirmed =
                    new ZLinkInstanceSpotActivation(
                            spots,
                            null,
                            (ZLinkInstanceSpot) activation.spot(),
                            activation.backendSpot,
                            activation.context);
            assertTrue(
                    unconfirmed.authorityFenceMatches(
                            route.ownerId(),
                            route.leaseGeneration(),
                            route.authorityOwnerGeneration()));
            assertFalse(unconfirmed.authorityFenceMatches(route));
            spots.instanceSpotActivations.put(spotId, unconfirmed);
            try {
                reads.set(0);
                spots.targetSpotAdmission(
                                counting,
                                activation.context.nodeRid(),
                                spotId,
                                route.authorityOwnerGeneration(),
                                false,
                                false,
                                route)
                        .toCompletableFuture()
                        .get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                assertTrue(
                        reads.get() > 0,
                        "unconfirmed Instance Spot activation must not skip Store read");
            } finally {
                spots.instanceSpotActivations.put(spotId, activation);
            }

            // Once closing is committed, admission must read Store / follow Closing rules
            // (matching main behavior for request and one-way without intent).
            var instance = (Instance) activation.spot();
            instance.releaseClosing = new CompletableFuture<>();
            var closing = instance.context().close().toCompletableFuture();
            instance.closingEntered.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            try {
                reads.set(0);
                RuntimeException rejection =
                        spots.targetSpotAdmission(
                                        counting,
                                        activation.context.nodeRid(),
                                        spotId,
                                        route.authorityOwnerGeneration(),
                                        false,
                                        false,
                                        route)
                                .toCompletableFuture()
                                .get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                assertTrue(reads.get() > 0, "Closing admission must not bypass Closing check");
                assertNotNull(rejection);
                assertEquals(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        ((ZLinkFrameworkException) rejection).kind());

                // With Instance intent while Closing, admission reads Store and registers intent.
                reads.set(0);
                assertNull(
                        spots.targetSpotAdmission(
                                        counting,
                                        activation.context.nodeRid(),
                                        spotId,
                                        route.authorityOwnerGeneration(),
                                        true,
                                        false,
                                        route)
                                .toCompletableFuture()
                                .get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
                assertTrue(reads.get() > 0, "Closing intent must follow Closing admission path");

                // Public request and one-way without intent during Closing match main.
                var reqErr =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        runtime.route()
                                                .requestToSpot(spotId, new Ping("late"))
                                                .inMesh(MESH)
                                                .timeout(WAIT)
                                                .submit(String.class)
                                                .toCompletableFuture()
                                                .get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        ((ZLinkFrameworkException) reqErr.getCause()).kind());

                var sendErr =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        runtime.route()
                                                .sendToSpot(spotId, new Tell("late"))
                                                .inMesh(MESH)
                                                .submit()
                                                .toCompletableFuture()
                                                .get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        ((ZLinkFrameworkException) sendErr.getCause()).kind());
            } finally {
                instance.releaseClosing.complete(null);
            }
            assertTrue(closing.get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            assertNotNull(ZLinkAuthorityKeyCodec.spot(spotId));
        }
    }

    public record Ping(String value) {}

    public record Tell(String value) {}

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;
        final CompletableFuture<Void> closingEntered = new CompletableFuture<>();
        volatile CompletableFuture<Void> releaseClosing = CompletableFuture.completedFuture(null);

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addPacket(PingHandler.class);
            context.handlers().addPacket(TellHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            closingEntered.complete(null);
            return releaseClosing;
        }
    }

    public static final class PingHandler
            implements ZLinkSpotRequestHandler<Instance, Ping, String> {
        @Override
        public CompletionStage<String> handle(Instance spot, Ping request) {
            return CompletableFuture.completedFuture(request.value());
        }
    }

    public static final class TellHandler implements ZLinkSpotPacketHandler<Instance, Tell> {
        @Override
        public CompletionStage<Void> handle(Instance spot, Tell message) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
