package systems.zlink.framework.runtime.binding;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;
import static systems.zlink.framework.runtime.internal.service.ZLinkServiceReplyValidationFixture.validTerminalFailure;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;

/**
 * Pins the relocation-forward relay failure classification (spec 32-framework-error-model:83-92 +
 * the schema terminal-failure-integrity rule): the received (terminal, failureCode) pair relays
 * unchanged, and every synthesized pair is schema-valid.
 */
final class ZLinkJavaRawMeshNodeRelayFailurePairTest {
    @Test
    void everyCppIncomingAliasRetainsItsGeneralMeaning() {
        int[] codes = {
            FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH_VALUE,
            FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND_VALUE,
            FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND_VALUE,
            FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE,
            FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE,
            FRAMEWORK_ERROR_CODE_WORKER_FAILED_VALUE,
            FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
            FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
            FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE
        };
        ZLinkFrameworkErrorKind[] kinds = {
            ZLinkFrameworkErrorKind.TYPE_MISMATCH,
            ZLinkFrameworkErrorKind.INVALID_OPERATION,
            ZLinkFrameworkErrorKind.NOT_FOUND,
            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
            ZLinkFrameworkErrorKind.UNAVAILABLE,
            ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
            ZLinkFrameworkErrorKind.UNAVAILABLE,
            ZLinkFrameworkErrorKind.INVALID_OPERATION,
            ZLinkFrameworkErrorKind.UNAVAILABLE
        };
        for (int i = 0; i < codes.length; i++) {
            assertEquals(
                    kinds[i],
                    ZLinkBackendRequestResult.INTERNAL_ERROR.toFrameworkErrorKind(codes[i]),
                    "cpp alias " + codes[i]);
        }
    }

    @Test
    void everyCppRepresentativeRoundTripsIncludingCoarseNoneTerminals() {
        ZLinkFrameworkErrorKind[] kinds = {
            ZLinkFrameworkErrorKind.NOT_FOUND, ZLinkFrameworkErrorKind.ALREADY_EXISTS,
            ZLinkFrameworkErrorKind.TYPE_MISMATCH, ZLinkFrameworkErrorKind.REJECTED,
            ZLinkFrameworkErrorKind.UNAVAILABLE, ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
            ZLinkFrameworkErrorKind.SHUTTING_DOWN, ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
            ZLinkFrameworkErrorKind.INVALID_OPERATION, ZLinkFrameworkErrorKind.DATA_LOST,
            ZLinkFrameworkErrorKind.INTERNAL_FAILURE
        };
        int[][] cppPairs = {
            {102, FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE},
            {107, FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE},
            {107, FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH_VALUE},
            {106, FRAMEWORK_ERROR_CODE_REQUEST_REJECTED_VALUE},
            {105, FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE},
            {105, FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE},
            {103, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE},
            {104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE},
            {111, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE},
            {105, FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE},
            {105, FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE}
        };
        for (int i = 0; i < kinds.length; i++) {
            int[] actual =
                    ZLinkJavaRawMeshNode.relayedFailurePair(
                            new ZLinkFrameworkException(kinds[i], "cpp representative"));
            assertArrayEquals(cppPairs[i], actual, kinds[i].name());
            assertTrue(validTerminalFailure(actual[0], actual[1]));
            assertEquals(
                    kinds[i],
                    ZLinkBackendRequestResult.fromWireTerminal(actual[0])
                            .toFrameworkErrorKind(actual[1]),
                    kinds[i].name());
        }
        assertEquals(ZLinkFrameworkErrorKind.values().length - 1, kinds.length);
        assertArrayEquals(
                new int[] {105, FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.NOT_CONFIGURED, "fallback")));
    }

    @Test
    void unavailableActorJoinPreservesPublicErrorKind() {
        int[] pair =
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE, "unavailable"));
        assertArrayEquals(
                new int[] {105, FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE},
                pair);
        assertTrue(validTerminalFailure(pair[0], pair[1]));
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.INTERNAL_ERROR.toFrameworkErrorKind(pair[1]));
    }

    @Test
    void relayedReplyTerminalPairIsPreservedUnchanged() {
        assertArrayEquals(
                new int[] {106, FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkJavaRawMeshNode.ZLinkRelayedReplyTerminalException(
                                106, FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE)));
        assertArrayEquals(
                new int[] {107, FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkJavaRawMeshNode.ZLinkRelayedReplyTerminalException(
                                107, FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE)));
    }

    @Test
    void transportAndMalformedFailuresRelaySchemaValidPairs() {
        //  A boundary transport terminal relays its value with none.
        assertArrayEquals(
                new int[] {101, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZlinkRequestException(RequestResult.TIMED_OUT)));
        //  A typed transport terminal cannot carry none, so it falls back to
        //  the generic internalError+requestFailed pair.
        assertArrayEquals(
                new int[] {105, FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZlinkRequestException(RequestResult.NOT_FOUND)));
        //  A malformed forwarded reply relays
        //  protocolError+requestProtocolError (a bare 104+0 would itself
        //  violate the schema integrity rule).
        assertArrayEquals(
                new int[] {104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new IllegalArgumentException("malformed forwarded reply")));
        //  Anything else is an unexpressible Framework failure
        //  (spec 32:119-120).
        assertArrayEquals(
                new int[] {105, FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new IllegalStateException("unexpected relay failure")));
    }

    @Test
    void actorDispatchUnavailableAndRejectionKeepTheirFrameworkKinds() {
        assertArrayEquals(
                new int[] {105, FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "actor placement unavailable")));
        assertArrayEquals(
                new int[] {106, FRAMEWORK_ERROR_CODE_REQUEST_REJECTED_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.REJECTED,
                                "actor dispatch admission is closed")));
    }

    @Test
    void canonicalActorJoinKeepsStoreFailureTerminalKinds() {
        assertArrayEquals(
                new int[] {102, FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(ZLinkFrameworkErrorKind.NOT_FOUND, "missing")));
        assertArrayEquals(
                new int[] {104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "fence")));
        assertArrayEquals(
                new int[] {107, FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.TYPE_MISMATCH, "type")));
        assertArrayEquals(
                new int[] {106, FRAMEWORK_ERROR_CODE_REQUEST_REJECTED_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(
                        new ZLinkFrameworkException(ZLinkFrameworkErrorKind.REJECTED, "rejected")));
    }

    @Test
    void receivedFailureKeepsSameKindCause() {
        var mapping =
                systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                        .receivedFailure(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "stale",
                                FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                                java.util.Map.of());
        assertArrayEquals(
                new int[] {107, FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(mapping));
        var origin =
                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        "binding",
                        FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND_VALUE);
        assertArrayEquals(
                new int[] {102, FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(origin));
    }

    @Test
    void wrappedFrameworkFailureKeepsOnlySameKindReceivedCause() {
        var received =
                systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                        .receivedFailure(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "stale",
                                FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                                java.util.Map.of());
        var sameKind =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "wrapped",
                        new java.util.concurrent.CompletionException(received));
        assertArrayEquals(
                new int[] {107, FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(sameKind));
        var otherKind =
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.NOT_FOUND, "wrapped", received);
        assertArrayEquals(
                new int[] {102, FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(otherKind));
    }

    @Test
    void receivedFailureWithoutCodeRetainsInnerFineCause() {
        var inner =
                systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                        .receivedFailure(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "stale",
                                FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                                java.util.Map.of());
        var outer =
                systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                        .receivedFailure(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "wrapped",
                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                java.util.Map.of(),
                                inner);
        assertArrayEquals(
                new int[] {107, FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(outer));
        var otherKind =
                systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                        .receivedFailure(
                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                "wrapped",
                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                java.util.Map.of(),
                                inner);
        assertArrayEquals(
                new int[] {102, FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE},
                ZLinkJavaRawMeshNode.relayedFailurePair(otherKind));
    }
}
