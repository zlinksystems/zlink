package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkControlWireTestDecoder;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkSessionRelocationPeerClientTest {
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");
    private static final RoutingId SESSION_OWNER = RoutingId.from("session-owner");
    private static final RoutingId SESSION = RoutingId.from("session");

    @Test
    void command44IsSubmittedOnceAsOneWayControl() {
        var command = command();
        AtomicInteger sends = new AtomicInteger();
        ZLinkInternalMeshNode node =
                proxy(
                        (method, arguments) -> {
                            assertEquals("sendSessionRelocationRoute", method);
                            assertEquals(SESSION_OWNER, arguments[0]);
                            assertEquals(command, arguments[1]);
                            sends.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });

        new ZLinkSessionRelocationPeerClient(node).sendRoute(command).toCompletableFuture().join();

        assertEquals(1, sends.get());
    }

    @Test
    void command44SubmitFailureIsReturnedWithoutAckRetry() {
        AtomicInteger sends = new AtomicInteger();
        ZLinkInternalMeshNode node =
                proxy(
                        (method, arguments) -> {
                            sends.incrementAndGet();
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("disconnected"));
                        });

        assertThrows(
                CompletionException.class,
                () ->
                        new ZLinkSessionRelocationPeerClient(node)
                                .sendRoute(command())
                                .toCompletableFuture()
                                .join());
        assertEquals(1, sends.get());
    }

    @Test
    void command42SubmitFailureIsReturnedWithoutRetry() {
        AtomicInteger submissions = new AtomicInteger();
        var rejection = new IllegalStateException("disconnected");
        ZLinkInternalMeshNode node =
                proxy(
                        (method, arguments) -> {
                            assertEquals("sealSessionRelocation", method);
                            submissions.incrementAndGet();
                            return CompletableFuture.failedFuture(rejection);
                        });

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                new ZLinkSessionRelocationPeerClient(node)
                                        .sealRouteUntilAck(seal(), Duration.ofSeconds(2))
                                        .toCompletableFuture()
                                        .join());

        assertSame(rejection, failure.getCause());
        assertEquals(1, submissions.get());
    }

    @Test
    void lastTurnBarrierWaitsForTheSecond43AndAcceptsAnAbsentBinding() {
        var command = seal();
        var installed =
                ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                        command, ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED);
        var submissions = new ZLinkBindingSubmissions();
        var binding = new ZLinkBindingSubmissions.Binding(SESSION_OWNER, SESSION, 1);
        var previousTurn = submissions.reserve(binding);
        var sent = new AtomicInteger();
        var confirmation =
                new CompletableFuture<ZLinkServiceM6BWireCodec.SessionRelocationSealed>();
        var count = new AtomicInteger();
        var peer =
                new ZLinkSessionRelocationPeerClient(
                        proxy(
                                (method, arguments) -> {
                                    assertEquals("sealSessionRelocation", method);
                                    assertSame(command, arguments[1]);
                                    if (count.incrementAndGet() == 1) {
                                        return CompletableFuture.completedFuture(installed);
                                    }
                                    submissions.submit(
                                            binding,
                                            () -> {
                                                sent.incrementAndGet();
                                                return CompletableFuture.completedFuture(null);
                                            });
                                    return confirmation;
                                }));
        var deadline = Duration.ofHours(1);
        long started = System.nanoTime();
        var installedRoute = peer.sealRouteUntilAck(command, deadline).toCompletableFuture().join();
        assertSame(installed, installedRoute);
        var barrier = peer.confirmSubmission(command, deadline, started).toCompletableFuture();
        assertEquals(2, count.get());
        assertEquals(0, sent.get());
        assertFalse(barrier.isDone());
        previousTurn.discard();
        assertEquals(1, sent.get());
        assertFalse(barrier.isDone());
        confirmation.complete(
                ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                        command,
                        ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT));
        barrier.join();
        assertEquals(2, count.get());
    }

    @Test
    void disconnectedSecondSealCannotBeConfirmedByLate43AfterSameRidReconnect() throws Exception {
        systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeReconnectionTest
                .verifySealDisconnectRejectsLateReply();
    }

    @Test
    void barrierDeadlineCannotBeRestartedByARepeatedSeal() {
        var calls = new AtomicInteger();
        var client =
                new ZLinkSessionRelocationPeerClient(
                        proxy(
                                (method, arguments) -> {
                                    calls.incrementAndGet();
                                    throw new AssertionError("expired seal must not be sent");
                                }));
        var failed = client.confirmSubmission(seal(), Duration.ofNanos(1), System.nanoTime() - 2);
        assertThrows(CompletionException.class, () -> failed.toCompletableFuture().join());
        assertEquals(0, calls.get());
    }

    @Test
    void command43MustEchoCommand42Exactly() {
        var seal = seal();
        ZLinkInternalMeshNode node =
                proxy(
                        (method, arguments) -> {
                            assertEquals("sealSessionRelocation", method);
                            assertEquals(seal, arguments[1]);
                            var echoed =
                                    new ZLinkServiceM6BWireCodec.SessionRelocationSealed(
                                            seal.relocation(),
                                            seal.coordinator(),
                                            seal.actor(),
                                            seal.session(),
                                            ServiceWireV1.SessionSealResult
                                                    .SESSION_SEAL_RESULT_SEALED);
                            return CompletableFuture.completedFuture(echoed);
                        });

        var sealed =
                new ZLinkSessionRelocationPeerClient(node)
                        .sealRouteUntilAck(seal, Duration.ofSeconds(1))
                        .toCompletableFuture()
                        .join();

        assertEquals(seal.relocation(), sealed.relocation());
        assertEquals(seal.coordinator(), sealed.coordinator());
        assertEquals(seal.actor(), sealed.actor());
        assertEquals(seal.session(), sealed.session());
    }

    @Test
    void bindingAbsentCommand43CompletesTheSealWithoutRetransmission() throws Exception {
        var codec = new ZLinkServiceM6BWireCodec();
        var seal = seal();
        var generated =
                ZLinkControlWireTestDecoder.decodeSessionRelocationSeal(
                        codec, codec.encodeSessionRelocationSeal(seal));
        byte[] absent =
                codec.encodeSessionRelocationSealed(
                        new ZLinkServiceM6BWireCodec.SessionRelocationSealed(
                                generated.relocation(),
                                generated.coordinator(),
                                generated.actor(),
                                generated.session(),
                                ServiceWireV1.SessionSealResult
                                        .SESSION_SEAL_RESULT_BINDING_ABSENT));
        AtomicInteger requests = new AtomicInteger();
        ZLinkInternalMeshNode node =
                proxy(
                        (method, arguments) -> {
                            requests.incrementAndGet();
                            return CompletableFuture.completedFuture(
                                    ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(
                                            codec, absent));
                        });

        var reply =
                new ZLinkSessionRelocationPeerClient(node)
                        .sealRouteUntilAck(seal, Duration.ofMillis(200))
                        .toCompletableFuture()
                        .join();

        assertArrayEquals(absent, codec.encodeSessionRelocationSealed(reply));
        assertEquals(1, requests.get(), "the first command 43 of the participant is used");
    }

    private static ZLinkInternalMeshNode proxy(Invocation invocation) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkSessionRelocationPeerClientTest.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("toString")) return "peer";
                            return invocation.invoke(method.getName(), arguments);
                        });
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationSeal seal() {
        return new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                new ZLinkServiceM6BWireCodec.RelocationIdentity(1, 2),
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "coordinator", 3, SOURCE, 4, "store-v5"),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef(
                                SOURCE, "actor", 6),
                        4,
                        10,
                        11),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        SESSION_OWNER, 7, "session-owner", 8, SESSION, 9),
                RoutingId.from("relocation-target"),
                7);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute command() {
        return new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                new ZLinkServiceM6BWireCodec.RelocationIdentity(1, 2),
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "coordinator", 3, SOURCE, 4, "store-v5"),
                ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                new ZLinkServiceM6BWireCodec.ActorIdentity("actor", 6),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        SESSION_OWNER, 7, "session-owner", 8, SESSION, 9),
                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                10,
                11,
                TARGET,
                12,
                13);
    }

    @FunctionalInterface
    private interface Invocation {
        Object invoke(String method, Object[] arguments);
    }
}
