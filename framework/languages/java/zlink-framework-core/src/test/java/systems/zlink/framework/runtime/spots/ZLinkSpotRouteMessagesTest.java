package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class ZLinkSpotRouteMessagesTest {
    private final ZLinkSpotRouteMessages messages =
            new ZLinkSpotRouteMessages(new ZLinkStringMessageSerializer());

    @Test
    void encodesSharedEnvelopeWithoutCopyingPayload() {
        try (Message payload = message("payload")) {
            List<Message> parts =
                    messages.encodeSend(
                            "route-channel",
                            Optional.of("packet"),
                            ZLinkFrameworkMultipartView.owned(payload),
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            Map.of(),
                            null);
            try {
                assertEquals(2, parts.size());
                assertSame(payload, parts.get(1));
                ZLinkChannelEnvelope.Header header =
                        ZLinkChannelEnvelope.decodeHeader(parts.get(0), true);
                assertEquals(ZLinkChannelEnvelope.KIND_COMMAND, header.kind());
                assertEquals("route-channel", header.channelName());
                assertEquals("packet", header.messageName());
                assertEquals(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE, header.contentType());
                assertNull(header.correlationId());
                assertNull(header.flowId());
            } finally {
                parts.get(0).close();
            }
        }
    }

    /** 06-spot-address-messaging §5: the target ends the message at the deadline of its request. */
    @Test
    void requestEnvelopeCarriesItsDeadline() {
        try (Message payload = message("payload")) {
            var before = Instant.now();
            List<Message> parts =
                    messages.encodeRequest(
                            "",
                            Optional.of("packet"),
                            payload,
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            Map.of(),
                            null,
                            Duration.ofMinutes(5));
            try {
                var deadline =
                        Instant.parse(
                                ZLinkChannelEnvelope.decodeHeader(parts.get(0), false).deadline());
                assertFalse(deadline.isBefore(before.plusSeconds(299)), deadline.toString());
                assertFalse(deadline.isAfter(Instant.now().plusSeconds(300)), deadline.toString());
                var remaining = ZLinkChannelEnvelope.remainingTime(parts).orElseThrow();
                assertTrue(remaining.compareTo(Duration.ofMinutes(5)) <= 0, remaining.toString());
                assertTrue(remaining.compareTo(Duration.ofMinutes(4)) > 0, remaining.toString());
            } finally {
                parts.get(0).close();
            }
        }
    }

    @Test
    void deadlineIsReadWithAnyOffsetAndFraction() {
        var end = Instant.now().plusSeconds(300);
        for (var offset : List.of(ZoneOffset.UTC, ZoneOffset.ofHours(9)))
            for (var pattern :
                    List.of("yyyy-MM-dd'T'HH:mm:ssxxx", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSxxx"))
                assertTrue(
                        remainingTime(
                                        DateTimeFormatter.ofPattern(pattern)
                                                .format(end.atOffset(offset)))
                                .isPresent());
        assertTrue(remainingTime(end.toString()).isPresent());
        // 03-client-server-channel §5.4: these count as no deadline.
        for (var deadline : Arrays.asList(null, "soon", Instant.now().minusSeconds(1).toString()))
            assertTrue(remainingTime(deadline).isEmpty(), deadline);
    }

    private static Optional<Duration> remainingTime(String deadline) {
        var header =
                new ZLinkChannelEnvelope.Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "",
                        "packet",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        "1",
                        deadline,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        try (Message head = ZLinkChannelEnvelope.encodeHeader(header)) {
            return ZLinkChannelEnvelope.remainingTime(List.of(head));
        }
    }

    @Test
    void requestEnvelopeCarriesGeneratedCorrelationId() {
        try (Message payload = message("payload")) {
            List<Message> parts =
                    messages.encodeRequest(
                            "route-channel",
                            Optional.of("packet"),
                            payload,
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            Map.of(),
                            null,
                            Duration.ofSeconds(5));
            try {
                ZLinkChannelEnvelope.Header header =
                        ZLinkChannelEnvelope.decodeHeader(parts.get(0), true);
                assertEquals(ZLinkChannelEnvelope.KIND_REQUEST, header.kind());
                assertFalse(header.correlationId() == null || header.correlationId().isBlank());
            } finally {
                parts.get(0).close();
            }
        }
    }

    @Test
    void emptyPacketNameStaysBareSinglePartPayload() {
        try (Message payload = message("payload")) {
            List<Message> parts =
                    messages.encodeSend(
                            "route-channel",
                            Optional.empty(),
                            ZLinkFrameworkMultipartView.owned(payload),
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            Map.of(),
                            null);
            assertEquals(1, parts.size());
            assertSame(payload, parts.get(0));
        }
    }

    @Test
    void decodesReplyAndFrameworkError() {
        List<Message> reply = List.of(message("reply"));
        try {
            assertEquals("reply", messages.decodeReply(reply, String.class, Optional.empty()));
        } finally {
            Message.closeAll(reply);
        }

        List<Message> unavailable =
                ZLinkFrameworkErrorReply.create(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, "route is converging");
        try {
            ZLinkFrameworkException failure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    messages.decodeReply(
                                            unavailable, String.class, Optional.empty()));
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failure.kind());
            assertEquals("route is converging", failure.getMessage());
        } finally {
            Message.closeAll(unavailable);
        }
    }

    @Test
    void decodesEnvelopeResponseBody() {
        try (Message payload = message("request")) {
            List<Message> request =
                    messages.encodeRequest(
                            "route-channel",
                            Optional.of("packet"),
                            payload,
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            Map.of(),
                            null,
                            Duration.ofSeconds(5));
            ZLinkChannelEnvelope.Header requestHeader =
                    ZLinkChannelEnvelope.decodeHeader(request.get(0), false);
            List<Message> reply =
                    List.of(
                            ZLinkChannelEnvelope.encodeHeader(
                                    ZLinkChannelEnvelope.reply(requestHeader)),
                            message("reply"));
            try {
                assertEquals("reply", messages.decodeReply(reply, String.class, Optional.empty()));
            } finally {
                Message.closeAll(reply);
                Message.closeAll(List.of(request.get(0)));
            }
        }
    }

    @Test
    void decodedReplyCarriesFrameworkOriginMarkerMetadata() {
        List<Message> stale =
                ZLinkFrameworkErrorReply.create(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        "route is stale",
                        ZLinkFrameworkErrorOrigin.frameworkMetadata());
        try {
            ZLinkFrameworkException failure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () -> messages.decodeReply(stale, String.class, Optional.empty()));
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, failure.kind());
            assertTrue(ZLinkFrameworkErrorOrigin.isFramework(failure));
        } finally {
            Message.closeAll(stale);
        }

        //  An application handler's preserved NotFound kind must not carry the
        //  framework-origin marker (D5: stale-route control needs both).
        List<Message> application =
                ZLinkFrameworkErrorReply.create(
                        ZLinkFrameworkErrorKind.NOT_FOUND, "application entity not found");
        try {
            ZLinkFrameworkException failure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    messages.decodeReply(
                                            application, String.class, Optional.empty()));
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, failure.kind());
            assertFalse(ZLinkFrameworkErrorOrigin.isFramework(failure));
        } finally {
            Message.closeAll(application);
        }
    }

    @Test
    void encodesExplicitFlowStateOnlyWhenPresent() {
        ZLinkFlowContext.State state = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
        try (Message payload = message("payload")) {
            List<Message> withFlow =
                    messages.encodeSend(
                            "route-channel",
                            Optional.of("packet"),
                            ZLinkFrameworkMultipartView.owned(payload),
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            Map.of(),
                            state);
            try {
                assertEquals(2, withFlow.size());
                ZLinkFlowContext.State decoded = flow(withFlow);
                assertEquals(state.flowId(), decoded.flowId());
                assertEquals(ZLinkFlowOrigin.APPLICATION, decoded.origin());
            } finally {
                withFlow.get(0).close();
            }

            try (Message withoutFlowPayload = message("payload")) {
                List<Message> withoutFlow =
                        messages.encodeSend(
                                "route-channel",
                                Optional.of("packet"),
                                ZLinkFrameworkMultipartView.owned(withoutFlowPayload),
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                Map.of(),
                                null);
                try {
                    assertEquals(2, withoutFlow.size());
                    assertNull(flow(withoutFlow));
                } finally {
                    withoutFlow.get(0).close();
                }
            }
        }
    }

    @Test
    void encodesExplicitContentTypeAndMetadataInHeader() {
        try (Message payload = message("payload")) {
            List<Message> parts =
                    messages.encodeSend(
                            "route-channel",
                            Optional.of("packet"),
                            ZLinkFrameworkMultipartView.owned(payload),
                            "application/example",
                            Map.of("tenant", "a"),
                            null);
            try {
                ZLinkChannelEnvelope.Header header =
                        ZLinkChannelEnvelope.decodeHeader(parts.get(0), false);
                assertEquals("application/example", header.contentType());
                assertEquals(Map.of("tenant", "a"), header.metadata());
            } finally {
                parts.get(0).close();
            }
        }
    }

    private static Message message(String value) {
        return Message.from(value.getBytes(StandardCharsets.UTF_8));
    }

    private static ZLinkFlowContext.State flow(List<Message> parts) {
        return ZLinkSpotFlowFrame.fromEnvelopeHeader(
                ZLinkChannelEnvelope.decodeDispatchHeader(parts, true));
    }
}
