package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetricProbe;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkBoundActorRouteContractTest {
    @Test
    void relocationRouteSwitchRejectsAnotherObjectGeneration() {
        ZLinkBoundActor actor = actor(true);

        assertThrows(
                ZLinkConfigurationException.class,
                () ->
                        actor.rebindNativeActor(
                                new ZLinkBackendActorRef(
                                        RoutingId.from("actor-node-b"), "actor-1", 8)));
    }

    @Test
    void staleBindingDisconnectIsIdempotentAndDoesNotTouchTheReplacement() {
        ZLinkBoundActor actor = actor(false);

        var first = actor.notifyDisconnected();
        var second = actor.notifyDisconnected();

        assertSame(first, second);
        assertDoesNotThrow(() -> first.toCompletableFuture().join());
    }

    @Test
    void localReplyUsesItsDeclaredCodecInsteadOfEchoingTheRequestCodec() throws Exception {
        AtomicReference<ZLinkStreamHeader> sentHeader = new AtomicReference<>();
        AtomicReference<String> sentPayload = new AtomicReference<>();
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("replyAsync")
                                            && arguments[1] instanceof ZLinkStreamHeader header) {
                                        sentHeader.set(header);
                                        @SuppressWarnings("unchecked")
                                        var parts = (java.util.List<Message>) arguments[2];
                                        sentPayload.set(parts.getFirst().toUtf8String());
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        ZLinkSessionRelayHeaders relayHeaders = new ZLinkSessionRelayHeaders();
        ZLinkActor managed = () -> null;
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.of(managed),
                        null,
                        new RawSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        (ignoredActor,
                                sourceNode,
                                sourceSession,
                                generation,
                                sequence,
                                ignoredHeader,
                                ignoredPayload,
                                submitReply) -> {
                            assertEquals(RoutingId.from("actor-node-a"), sourceNode);
                            assertEquals(RoutingId.from("session"), sourceSession);
                            assertEquals(1L, generation);
                            assertEquals(1L, sequence);
                            submitReply.accept(
                                    new ZLinkSessionActorsRuntime.LocalActorReply(
                                            Message.from(
                                                    "custom-reply"
                                                            .getBytes(StandardCharsets.UTF_8)),
                                            ZLinkStreamCodec.PROTOBUF));
                            return CompletableFuture.completedFuture(null);
                        },
                        true,
                        ZLinkStreamCodec.JSON,
                        relayHeaders,
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);
        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install()) {
            relayHeaders.enter(
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.REQUEST,
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.of(41L),
                            "Request",
                            Map.of()));
            try {
                actor.relay(ZLinkMessage.of("request")).toCompletableFuture().join();
            } finally {
                relayHeaders.exit();
            }
            assertEquals(0L, metrics.inflight("game", "actor"));
            assertEquals(1L, metrics.durationCount("game", "actor", "completed"));
        }

        assertEquals(ZLinkStreamCodec.PROTOBUF, sentHeader.get().codec());
        assertEquals("custom-reply", sentPayload.get());
    }

    @Test
    void remoteOneWayRelayKeepsTheStrictHeaderAndPayloadActorPacket() {
        AtomicReference<ZLinkStreamCodec> sentCodec = new AtomicReference<>();
        AtomicReference<Integer> sentPayloadPartCount = new AtomicReference<>();
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("relayBoundActorAsync")
                                            && arguments.length == 5
                                            && arguments[3] instanceof ZLinkStreamHeader header) {
                                        @SuppressWarnings("unchecked")
                                        var payloadParts = (List<Message>) arguments[4];
                                        sentCodec.set(header.codec());
                                        sentPayloadPartCount.set(payloadParts.size());
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    throw new UnsupportedOperationException(method.getName());
                                });
        ZLinkCodecRegistration codecs = new ZLinkCodecRegistration();
        codecs.addSerializer("application/x-protobuf", new RawSerializer());
        codecs.addStreamCodec("application/x-protobuf", ZLinkStreamCodec.PROTOBUF);
        codecs.freeze();
        ZLinkMessageSerializer serializer = codecs.serializerWithFallback(new RawSerializer());
        ZLinkSessionRelayHeaders relayHeaders = new ZLinkSessionRelayHeaders();
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.empty(),
                        null,
                        serializer,
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        null,
                        true,
                        ZLinkStreamCodec.PROTOBUF,
                        relayHeaders,
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);
        relayHeaders.enter(
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.PROTOBUF,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        "MatchBingoReq",
                        Map.of()));
        try {
            actor.relay(
                            ZLinkMessage.fromEncoded(
                                    ZLinkEncodedPayload.from(
                                            "protobuf".getBytes(StandardCharsets.UTF_8)),
                                    serializer))
                    .toCompletableFuture()
                    .join();
        } finally {
            relayHeaders.exit();
        }

        assertEquals(ZLinkStreamCodec.PROTOBUF, sentCodec.get());
        assertEquals(1, sentPayloadPartCount.get());
    }

    @Test
    void remoteRelayPreservesOneWayAndRequestReplyFrameKinds() {
        AtomicInteger relays = new AtomicInteger();
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger replies = new AtomicInteger();
        AtomicReference<ZLinkStreamHeader> clientReply = new AtomicReference<>();
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "relayBoundActorAsync" -> {
                                                ZLinkStreamHeader header =
                                                        (ZLinkStreamHeader) arguments[3];
                                                assertEquals(
                                                        ZLinkStreamMessageKind.SEND, header.kind());
                                                relays.incrementAndGet();
                                                yield CompletableFuture.completedFuture(null);
                                            }
                                            case "requestBoundActor" -> {
                                                ZLinkStreamHeader header =
                                                        (ZLinkStreamHeader) arguments[3];
                                                assertEquals(
                                                        ZLinkStreamMessageKind.REQUEST,
                                                        header.kind());
                                                assertEquals(1L, arguments[2]);
                                                requests.incrementAndGet();
                                                ZLinkStreamHeader response =
                                                        ZLinkStreamHeader.createResponse(
                                                                header,
                                                                ZLinkStreamCodec.JSON,
                                                                EnumSet.noneOf(
                                                                        ZLinkStreamHeaderFlag
                                                                                .class),
                                                                header.packetName(),
                                                                Map.of());
                                                yield CompletableFuture.completedFuture(
                                                        List.of(
                                                                Message.from(
                                                                        ZLinkStreamFrameCodec
                                                                                .encode(
                                                                                        response,
                                                                                        "reply"
                                                                                                .getBytes(
                                                                                                        StandardCharsets
                                                                                                                .UTF_8)))));
                                            }
                                            case "replyAsync" -> {
                                                ZLinkStreamHeader header =
                                                        (ZLinkStreamHeader) arguments[1];
                                                clientReply.set(header);
                                                replies.incrementAndGet();
                                                yield CompletableFuture.completedFuture(null);
                                            }
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        ZLinkSessionRelayHeaders relayHeaders = new ZLinkSessionRelayHeaders();
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.empty(),
                        null,
                        new RawSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        null,
                        true,
                        ZLinkStreamCodec.JSON,
                        relayHeaders,
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);

        relayHeaders.enter(
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        "Push",
                        Map.of()));
        try {
            actor.relay(ZLinkMessage.of("push")).toCompletableFuture().join();
        } finally {
            relayHeaders.exit();
        }

        relayHeaders.enter(
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(41L),
                        "Request",
                        Map.of()));
        try {
            actor.relay(ZLinkMessage.of("request")).toCompletableFuture().join();
        } finally {
            relayHeaders.exit();
        }

        assertEquals(1, relays.get());
        assertEquals(1, requests.get());
        assertEquals(1, replies.get());
        assertEquals(ZLinkStreamMessageKind.RESPONSE, clientReply.get().kind());
        assertEquals(Optional.of(41L), clientReply.get().requestSequence());
    }

    @Test
    void remoteOneWayRelayOfACompressedPacketDoesNotClaimCompression() {
        assertCompressedRelay(false, Optional.empty());
    }

    @Test
    void remoteRequestRelayOfACompressedPacketDoesNotClaimCompression() {
        assertCompressedRelay(false, Optional.of(41L));
    }

    @Test
    void localRelayOfACompressedPacketDoesNotClaimCompression() {
        assertCompressedRelay(true, Optional.empty());
        assertCompressedRelay(true, Optional.of(41L));
    }

    /** The Session handler relays the decompressed payload of a compressed STREAM packet. */
    private static void assertCompressedRelay(boolean local, Optional<Long> requestSequence) {
        AtomicReference<ZLinkStreamHeader> relayed = new AtomicReference<>();
        AtomicReference<String> relayedPayload = new AtomicReference<>();
        AtomicReference<ZLinkStreamHeader> clientReply = new AtomicReference<>();
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("replyAsync")) {
                                        clientReply.set((ZLinkStreamHeader) arguments[1]);
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    if (!method.getName().equals("relayBoundActorAsync")
                                            && !method.getName().equals("requestBoundActor")) {
                                        throw new UnsupportedOperationException(method.getName());
                                    }
                                    var header = (ZLinkStreamHeader) arguments[3];
                                    relayed.set(header);
                                    relayedPayload.set(
                                            ((Message) ((List<?>) arguments[4]).getFirst())
                                                    .toUtf8String());
                                    if (method.getName().equals("relayBoundActorAsync")) {
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    return CompletableFuture.completedFuture(
                                            List.of(
                                                    Message.from(
                                                            ZLinkStreamFrameCodec.encode(
                                                                    ZLinkStreamHeader
                                                                            .createResponse(
                                                                                    header,
                                                                                    ZLinkStreamCodec
                                                                                            .JSON,
                                                                                    EnumSet.noneOf(
                                                                                            ZLinkStreamHeaderFlag
                                                                                                    .class),
                                                                                    "",
                                                                                    Map.of()),
                                                                    new byte[0]))));
                                });
        ZLinkActor managed = () -> null;
        ZLinkSessionRelayHeaders relayHeaders = new ZLinkSessionRelayHeaders();
        AtomicReference<ZLinkStreamHeader> settled = new AtomicReference<>();
        relayHeaders.observeReplyAcceptance(settled::set);
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        local ? Optional.of(managed) : Optional.empty(),
                        null,
                        new RawSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        (ignoredActor,
                                sourceNode,
                                sourceSession,
                                generation,
                                sequence,
                                header,
                                payload,
                                submitReply) -> {
                            relayed.set(header);
                            relayedPayload.set(payload.toUtf8String());
                            payload.close();
                            submitReply.accept(
                                    new ZLinkSessionActorsRuntime.LocalActorReply(
                                            Message.from(new byte[0]), ZLinkStreamCodec.JSON));
                            return CompletableFuture.completedFuture(null);
                        },
                        true,
                        ZLinkStreamCodec.JSON,
                        relayHeaders,
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);
        ZLinkStreamHeader dispatched =
                new ZLinkStreamHeader(
                        requestSequence.isPresent()
                                ? ZLinkStreamMessageKind.REQUEST
                                : ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                        requestSequence,
                        "Packet",
                        Map.of(),
                        Optional.of("corr-1"));
        relayHeaders.enter(dispatched);
        try {
            actor.relay(ZLinkMessage.of("decompressed")).toCompletableFuture().join();
        } finally {
            relayHeaders.exit();
        }

        assertEquals("decompressed", relayedPayload.get());
        assertFalse(relayed.get().flags().contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED));
        assertEquals(dispatched.kind(), relayed.get().kind());
        assertEquals(requestSequence, relayed.get().requestSequence());
        assertEquals("Packet", relayed.get().packetName());
        assertEquals(Optional.of("corr-1"), relayed.get().correlationId());
        // The reply settles the header of the dispatch itself, which stays as it arrived.
        assertTrue(dispatched.flags().contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED));
        if (requestSequence.isPresent()) {
            assertSame(dispatched, settled.get());
            assertEquals(requestSequence, clientReply.get().requestSequence());
        }
    }

    @Test
    void remoteBoundActorRequestRecordsItsActualTerminalWithoutCountingSendControls()
            throws Exception {
        CompletableFuture<List<Message>> pending = new CompletableFuture<>();
        AtomicReference<ZLinkStreamHeader> requestHeader = new AtomicReference<>();
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "relayBoundActorAsync", "replyAsync" ->
                                                    CompletableFuture.completedFuture(null);
                                            case "requestBoundActor" -> {
                                                ZLinkStreamHeader header = null;
                                                for (Object argument : arguments) {
                                                    if (argument
                                                            instanceof
                                                            ZLinkStreamHeader candidate) {
                                                        header = candidate;
                                                        break;
                                                    }
                                                }
                                                if (header == null) {
                                                    throw new AssertionError(
                                                            "bound Actor request has no STREAM"
                                                                    + " header");
                                                }
                                                if (header.kind() == ZLinkStreamMessageKind.SEND) {
                                                    yield CompletableFuture.completedFuture(
                                                            List.of());
                                                }
                                                requestHeader.set(header);
                                                yield pending;
                                            }
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        ZLinkSessionRelayHeaders relayHeaders = new ZLinkSessionRelayHeaders();
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.empty(),
                        null,
                        new RawSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        null,
                        true,
                        ZLinkStreamCodec.JSON,
                        relayHeaders,
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);

        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install()) {
            relayHeaders.enter(
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.SEND,
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.empty(),
                            "Push",
                            Map.of()));
            try {
                actor.relay(ZLinkMessage.of("push")).toCompletableFuture().join();
            } finally {
                relayHeaders.exit();
            }
            assertEquals(0L, metrics.inflight("game", "actor"));
            assertEquals(0L, metrics.durationCount("game", "actor", "completed"));

            relayHeaders.enter(
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.REQUEST,
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.of(41L),
                            "Request",
                            Map.of()));
            CompletableFuture<Void> relay;
            try {
                relay = actor.relay(ZLinkMessage.of("request")).toCompletableFuture();
            } finally {
                relayHeaders.exit();
            }
            assertEquals(1L, metrics.inflight("game", "actor"));
            assertTrue(relay.cancel(false));
            assertEquals(1L, metrics.inflight("game", "actor"));

            ZLinkStreamHeader response =
                    ZLinkStreamHeader.createResponse(
                            requestHeader.get(),
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            requestHeader.get().packetName(),
                            Map.of());
            try (Message responsePart =
                    Message.from(
                            ZLinkStreamFrameCodec.encode(
                                    response, "reply".getBytes(StandardCharsets.UTF_8)))) {
                pending.complete(List.of(responsePart));
            }

            assertEquals(0L, metrics.inflight("game", "actor"));
            assertEquals(1L, metrics.durationCount("game", "actor", "completed"));
        }
    }

    @Test
    void remoteBoundActorRequestTimeoutRecordsActorTimeout() throws Exception {
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "requestBoundActor" ->
                                                    CompletableFuture.failedFuture(
                                                            new TimeoutException(
                                                                    "bound actor request timed"
                                                                            + " out"));
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        ZLinkSessionRelayHeaders relayHeaders = new ZLinkSessionRelayHeaders();
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.empty(),
                        null,
                        new RawSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        null,
                        true,
                        ZLinkStreamCodec.JSON,
                        relayHeaders,
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);

        try (ZLinkRequestMetricProbe metrics = ZLinkRequestMetricProbe.install()) {
            relayHeaders.enter(
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.REQUEST,
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.of(41L),
                            "Request",
                            Map.of()));
            try {
                assertThrows(
                        CompletionException.class,
                        () -> actor.relay(ZLinkMessage.of("request")).toCompletableFuture().join());
            } finally {
                relayHeaders.exit();
            }

            assertEquals(0L, metrics.inflight("game", "actor"));
            assertEquals(1L, metrics.durationCount("game", "actor", "timed_out"));
            assertEquals(1L, metrics.timeoutCount("game", "actor"));
        }
    }

    @Test
    void relocationRoutePreservesBindingDeadlineTerminalWithoutReadinessPolling() {
        var bindingFailure =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        "binding deadline exhausted",
                        new TimeoutException("binding deadline exhausted"));
        AtomicInteger attempts = new AtomicInteger();
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) -> {
                                    assertEquals("relocateBoundActor", method.getName());
                                    assertEquals(Duration.ZERO, arguments[4]);
                                    attempts.incrementAndGet();
                                    return CompletableFuture.failedFuture(bindingFailure);
                                });
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.empty(),
                        null,
                        new UnsupportedSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        null,
                        true,
                        ZLinkStreamCodec.JSON,
                        new ZLinkSessionRelayHeaders(),
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);

        CompletionException observed =
                assertThrows(
                        CompletionException.class,
                        () ->
                                actor.prepareNativeActorRoute(
                                                "game",
                                                new ZLinkBackendActorRef(
                                                        RoutingId.from("actor-node-b"),
                                                        "actor-1",
                                                        7),
                                                0L,
                                                12,
                                                13,
                                                Duration.ZERO)
                                        .toCompletableFuture()
                                        .join());

        ZLinkFrameworkException framework =
                assertInstanceOf(ZLinkFrameworkException.class, observed.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, framework.kind());
        assertInstanceOf(TimeoutException.class, framework.getCause());
        org.junit.jupiter.api.Assertions.assertSame(bindingFailure, framework);
        assertEquals(1, attempts.get());
    }

    @Test
    void relocationRouteDoesNotWaitForAnActorMailboxAcknowledgement() {
        AtomicInteger relocations = new AtomicInteger();
        AtomicInteger actorRequests = new AtomicInteger();
        ZLinkBackendStreamSocket stream =
                (ZLinkBackendStreamSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendStreamSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendStreamSocket.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "relocateBoundActor" -> {
                                                relocations.incrementAndGet();
                                                yield CompletableFuture.completedFuture(null);
                                            }
                                            case "requestBoundActor" -> {
                                                actorRequests.incrementAndGet();
                                                yield new CompletableFuture<List<Message>>();
                                            }
                                            default ->
                                                    throw new UnsupportedOperationException(
                                                            method.getName());
                                        });
        ZLinkBoundActor actor =
                new ZLinkBoundActor(
                        stream,
                        RoutingId.from("session"),
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                        "game",
                        Optional.empty(),
                        null,
                        new UnsupportedSerializer(),
                        0,
                        new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                        new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                        null,
                        true,
                        ZLinkStreamCodec.JSON,
                        new ZLinkSessionRelayHeaders(),
                        null,
                        () -> true,
                        operation -> operation.apply(1),
                        ZLinkRelayMetadataPolicy.EMPTY);

        CompletionStage<Void> preparation =
                actor.prepareNativeActorRoute(
                        "game",
                        new ZLinkBackendActorRef(RoutingId.from("actor-node-b"), "actor-1", 7),
                        0L,
                        12,
                        13,
                        Duration.ofSeconds(1));

        assertTrue(
                preparation.toCompletableFuture().isDone(),
                "command 44 must not wait behind the target Actor mailbox");
        assertEquals(1, relocations.get());
        assertEquals(0, actorRequests.get());
    }

    private static ZLinkBoundActor actor(boolean currentBinding) {
        return new ZLinkBoundActor(
                null,
                RoutingId.from("session"),
                new ZLinkBackendActorRef(RoutingId.from("actor-node-a"), "actor-1", 7),
                "game",
                Optional.empty(),
                null,
                new UnsupportedSerializer(),
                0,
                new ZLinkSessionDisconnected(RoutingId.from("session-owner-node"), 1L, 1),
                new ZLinkSessionActorsRuntime.ActorSlot(1, 1),
                null,
                true,
                ZLinkStreamCodec.JSON,
                new ZLinkSessionRelayHeaders(),
                null,
                () -> currentBinding,
                operation -> operation.apply(1),
                ZLinkRelayMetadataPolicy.EMPTY);
    }

    private static final class UnsupportedSerializer implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class RawSerializer implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            return ZLinkEncodedPayload.from(value.toString().getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            throw new UnsupportedOperationException();
        }
    }
}
