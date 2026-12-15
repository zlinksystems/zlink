package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

final class ZLinkRemoteBoundSessionCommandTest {
    @Test
    void command36DeliversMultipartPushAndFencesToTheSessionOwner() throws Exception {
        try (var route = new ZLinkNativeSessionRouteFixture()) {
            var ready = route.routeReady();
            route.connect();
            ready.get(5, TimeUnit.SECONDS);

            var push = route.firstPush();
            assertEquals(RoutingId.from("target-node"), push.source());
            var fence = push.header().actor();
            assertEquals(new ZLinkBackendActorRef(push.source(), "actor", 1), fence.actor());
            assertEquals(push.sourceGeneration(), fence.targetNodeGeneration());
            assertEquals(17, fence.authorityOwnerGeneration());
            assertEquals(11, fence.ownerLeaseGeneration());
            assertEquals(23, push.header().expectedBindingGeneration());
            var parts = ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(push.payload());
            try {
                assertEquals(1, parts.size());
                var frame =
                        ZLinkStreamFrameCodec.tryDecode(parts.getFirst().toByteArray())
                                .orElseThrow();
                assertEquals("first-push", new String(frame.body(), StandardCharsets.UTF_8));
            } finally {
                parts.forEach(Message::close);
            }
        }
    }

    @Test
    void command36KeepsTheReceivedPayloadAliveUntilTheHandlerStageSettles() throws Exception {
        try (var route = new ZLinkNativeSessionRouteFixture()) {
            var ready = route.routeReady();
            route.connect();
            ready.get(5, TimeUnit.SECONDS);

            var settlement = new CompletableFuture<Boolean>();
            var push = route.deferredPush("deferred-push", settlement);
            // The receive callback has returned; the consumer still owns its pending stage.
            Thread.sleep(500);
            var parts = ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(push.payload());
            try {
                assertEquals(1, parts.size());
                var frame =
                        ZLinkStreamFrameCodec.tryDecode(parts.getFirst().toByteArray())
                                .orElseThrow();
                assertEquals("deferred-push", new String(frame.body(), StandardCharsets.UTF_8));
            } finally {
                parts.forEach(Message::close);
                settlement.complete(true);
            }
        }
    }

    @Test
    void unreliableRelayWithNoReadySessionOwnerRouteIsUnavailableLikeReliable() {
        try (var route = new ZLinkNativeSessionRouteFixture()) {
            var reliable = assertThrows(ExecutionException.class, () -> route.firstPush(-1));
            assertEquals(
                    SubmitResult.NOT_CONNECTED,
                    assertInstanceOf(ZlinkSubmitException.class, reliable.getCause()).getResult());
            var unreliable = assertThrows(ExecutionException.class, () -> route.firstPush(255));
            var submit = assertInstanceOf(ZlinkSubmitException.class, unreliable.getCause());
            assertEquals(SubmitResult.NOT_CONNECTED, submit.getResult());

            var publicFailure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    ZLinkOneWayCalls.adaptBoundSession(
                                                    CompletableFuture.failedFuture(submit), 255)
                                            .toCompletableFuture()
                                            .get());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, publicFailure.getCause())
                            .kind());
        }
    }

    @Test
    void command36CarriesTheUnreliableChannelBetweenJavaMeshNodes() throws Exception {
        try (var route = new ZLinkNativeSessionRouteFixture()) {
            var ready = route.routeReady();
            route.connect();
            ready.get(5, TimeUnit.SECONDS);

            var push = route.firstPush(255);
            assertEquals(255, push.header().channel());
            assertEquals(23, push.header().expectedBindingGeneration());
            try (var parts = ZLinkServiceM6AWireCodec.viewFrameworkMultipart(push.payload())) {
                assertEquals(1, parts.size());
                var frame =
                        ZLinkStreamFrameCodec.tryDecode(parts.getFirst().toByteArray())
                                .orElseThrow();
                assertEquals("first-push", new String(frame.body(), StandardCharsets.UTF_8));
            }
        }
    }
}
