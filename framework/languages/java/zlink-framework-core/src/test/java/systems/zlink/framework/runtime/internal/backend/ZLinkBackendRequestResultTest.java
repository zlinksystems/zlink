package systems.zlink.framework.runtime.internal.backend;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;

class ZLinkBackendRequestResultTest {

    @Test
    void coarseTerminalUsesRemoteOwnershipClassification() {
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                ZLinkBackendRequestResult.TIMED_OUT.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                ZLinkBackendRequestResult.NOT_FOUND.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                ZLinkBackendRequestResult.TERMINATED.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                ZLinkBackendRequestResult.PROTOCOL_ERROR.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.REJECTED,
                ZLinkBackendRequestResult.REJECTED.toFrameworkErrorKind());
        //  A remote reply's conflict/busy is the target's owner/queue state:
        //  Unavailable, not a source-owned queue-capacity error (spec 32:99-103).
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.BUSY.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.NOT_CONNECTED.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ZLinkBackendRequestResult.INVALID_ARGUMENT.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ZLinkBackendRequestResult.INVALID_STATE.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                ZLinkBackendRequestResult.NOT_SUPPORTED.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                ZLinkBackendRequestResult.INTERNAL_ERROR.toFrameworkErrorKind());
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.BACKPRESSURED.toFrameworkErrorKind());
        assertEquals(
                ZLinkBackendRequestResult.BACKPRESSURED,
                ZLinkBackendRequestResult.fromWireTerminal(113));
    }

    @Test
    void fineFailureCodeCoversTypeAndExistenceAndSession() {
        assertEquals(
                ZLinkFrameworkErrorKind.ALREADY_EXISTS,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE)); // actorAlreadyExists
        assertEquals(
                ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH_VALUE)); // actorTypeMismatch
        assertEquals(
                ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH_VALUE)); // spotTypeMismatch
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND_VALUE)); // actorSessionNotBound
    }

    @Test
    void fineFailureCodeRefinesCoarseTerminal() {
        //  A generic Conflict terminal (107) carrying a fine framework failure
        //  code is classified precisely instead of collapsing to the coarse kind.
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE)); // spotMoving
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE)); // actorLocationStale
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE)); // spotGenerationStale
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                ZLinkBackendRequestResult.INTERNAL_ERROR.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE)); // relocationDataLost
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                ZLinkBackendRequestResult.REJECTED.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE)); // workerTimedOut
        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                ZLinkBackendRequestResult.REJECTED.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_WORKER_FAILED_VALUE)); // workerFailed
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.REJECTED.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE)); // workerQueueFull (remote)
        assertEquals(
                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                ZLinkBackendRequestResult.INTERNAL_ERROR.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE)); // payloadDecodeFailed
        //  failureCode 0 (absent) falls back to the coarse terminal.
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.CONFLICT.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE));
        assertEquals(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                ZLinkBackendRequestResult.NOT_FOUND.toFrameworkErrorKind(
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE));
    }

    @Test
    void remoteUserSpotCreateFailureClassesMatchProducerWireEncoding() {
        //  The remote User Spot create/close producer emits these
        //  (terminalResult, failureCode) classes; completeUserSpotCreate /
        //  completeUserSpotClose now classify them through
        //  fromWireTerminal(terminal).toFrameworkErrorKind(failureCode) instead
        //  of collapsing to a generic rejection (spec 32:81-118, 99-108).
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ZLinkBackendRequestResult.fromWireTerminal(107)
                        .toFrameworkErrorKind(
                                FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE)); // conflict +
        // spotGenerationStale
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ZLinkBackendRequestResult.fromWireTerminal(110)
                        .toFrameworkErrorKind(
                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE)); // invalidArgument
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                ZLinkBackendRequestResult.fromWireTerminal(101)
                        .toFrameworkErrorKind(FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE)); // timedOut
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.fromWireTerminal(108)
                        .toFrameworkErrorKind(
                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE)); // busy: remote queue ->
                                                                          // Unavailable
        //  A generic conflict terminal carrying a remote-queue fine code stays
        //  Unavailable rather than collapsing.
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.fromWireTerminal(107)
                        .toFrameworkErrorKind(
                                FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE)); // conflict +
                                                                                // workerQueueFull
    }
}
