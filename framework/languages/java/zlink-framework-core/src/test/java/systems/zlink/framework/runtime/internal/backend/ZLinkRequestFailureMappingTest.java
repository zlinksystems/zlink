package systems.zlink.framework.runtime.internal.backend;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.service.ZLinkServiceReplyValidationFixture.validTerminalFailure;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;

final class ZLinkRequestFailureMappingTest {
    private static JsonNode fixture() throws Exception {
        return new ObjectMapper()
                .readTree(ZLinkWireFiles.conformance("framework-error-mapping-v1.json").toFile());
    }

    private static ZLinkFrameworkErrorKind kind(JsonNode row) {
        String value = row.get("kind").asText().replaceAll("([a-z])([A-Z])", "$1_$2");
        return ZLinkFrameworkErrorKind.valueOf(value.toUpperCase(java.util.Locale.ROOT));
    }

    private static int receivedCode(JsonNode row) {
        String name = row.get("code").asText().replaceAll("([a-z])([A-Z])", "$1_$2");
        return FrameworkErrorCode.valueOf(
                        "FRAMEWORK_ERROR_CODE_" + name.toUpperCase(java.util.Locale.ROOT))
                .getNumber();
    }

    private static int sendCode(JsonNode row) {
        return switch (kind(row)) {
            case NOT_FOUND -> FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE;
            case ALREADY_EXISTS -> FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE;
            case TYPE_MISMATCH -> FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH_VALUE;
            case NOT_CONFIGURED, INTERNAL_FAILURE -> FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE;
            case REJECTED -> FRAMEWORK_ERROR_CODE_REQUEST_REJECTED_VALUE;
            case UNAVAILABLE -> FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
            case DEADLINE_EXCEEDED -> FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE;
            case SHUTTING_DOWN, INVALID_OPERATION -> FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;
            case PROTOCOL_ERROR -> FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE;
            case DATA_LOST -> FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE;
        };
    }

    private static int codeOnly(JsonNode row) {
        return switch (kind(row)) {
            case SHUTTING_DOWN -> FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
            case INVALID_OPERATION -> FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE;
            default -> sendCode(row);
        };
    }

    @Test
    void allFailureCodesUseTheSpecifiedKind() throws Exception {
        JsonNode receive = fixture().get("receive");
        assertEquals(25, receive.size());
        for (JsonNode row : receive) {
            int code = receivedCode(row);
            assertEquals(
                    kind(row), ZLinkRequestFailureMapping.incoming(code), row.get("code").asText());
            assertEquals(
                    kind(row),
                    ZLinkBackendRequestResult.fromWireTerminal(row.get("terminalResult").asInt())
                            .toFrameworkErrorKind(code));
        }
    }

    @Test
    void everyKindUsesItsSpecifiedRepresentative() throws Exception {
        JsonNode send = fixture().get("send");
        assertEquals(12, send.size());
        for (JsonNode row : send) {

            assertArrayEquals(
                    new int[] {row.get("terminalResult").asInt(), sendCode(row)},
                    ZLinkRequestFailureMapping.outgoing(kind(row)),
                    row.get("kind").asText());
            assertEquals(
                    codeOnly(row),
                    ZLinkRequestFailureMapping.outgoingCode(
                            kind(row), FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE),
                    row.get("kind").asText());
        }
    }

    @Test
    void matchingCauseCodesArePreservedAndOtherKindsUseTheirRepresentative() throws Exception {
        JsonNode fixture = fixture();
        for (JsonNode row : fixture.get("receive")) {
            int code = receivedCode(row);
            assertArrayEquals(
                    new int[] {row.get("terminalResult").asInt(), code},
                    ZLinkRequestFailureMapping.outgoing(kind(row), code));
            assertEquals(code, ZLinkRequestFailureMapping.outgoingCode(kind(row), code));
            for (JsonNode send : fixture.get("send")) {
                if (kind(send) == kind(row)) continue;
                assertArrayEquals(
                        new int[] {send.get("terminalResult").asInt(), sendCode(send)},
                        ZLinkRequestFailureMapping.outgoing(kind(send), code));
                assertEquals(
                        codeOnly(send), ZLinkRequestFailureMapping.outgoingCode(kind(send), code));
            }
            assertTrue(validTerminalFailure(row.get("terminalResult").asInt(), code));
            assertFalse(validTerminalFailure(0, code));
        }
        assertNull(ZLinkRequestFailureMapping.incoming(FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE));
        assertNull(ZLinkRequestFailureMapping.incoming(999));
    }

    @Test
    void receivedFailureRetainsItsWireCauseWhenRelayed() throws Exception {
        for (JsonNode row : fixture().get("receive")) {
            int code = receivedCode(row);
            var failure =
                    ZLinkRequestFailureMapping.receivedFailure(
                            kind(row), "remote", code, java.util.Map.of());
            assertEquals(code, ZLinkRequestFailureMapping.causeCode(failure));
            assertArrayEquals(
                    new int[] {row.get("terminalResult").asInt(), code},
                    ZLinkRequestFailureMapping.outgoing(
                            new java.util.concurrent.CompletionException(failure)));
            assertArrayEquals(
                    new int[] {row.get("terminalResult").asInt(), code},
                    ZLinkRequestFailureMapping.outgoing(
                            failure.kind(), ZLinkRequestFailureMapping.causeCode(failure)));
        }
    }

    @Test
    void wrappedCancellationUsesTerminatedWithoutFailureCode() {
        int[] expected = {
            systems.zlink.contracts.sockets.RequestResult.TERMINATED.value(),
            FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE
        };
        var cancelled = new java.util.concurrent.CancellationException("cancelled");
        assertArrayEquals(expected, ZLinkRequestFailureMapping.outgoing(cancelled));
        assertArrayEquals(
                expected,
                ZLinkRequestFailureMapping.outgoing(
                        new java.util.concurrent.CompletionException(
                                new java.util.concurrent.ExecutionException(cancelled))));
        assertArrayEquals(
                ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.INTERNAL_FAILURE),
                ZLinkRequestFailureMapping.outgoing(
                        new IllegalArgumentException("provider failed")));
        assertArrayEquals(
                ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.INTERNAL_FAILURE),
                ZLinkRequestFailureMapping.outgoing(
                        new java.util.concurrent.CompletionException(
                                new IllegalStateException("preparation failed"))));
    }
}
