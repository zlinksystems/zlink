package systems.zlink.framework.runtime.internal.backend;

import static systems.zlink.framework.errors.ZLinkFrameworkErrorKind.*;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;

import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;

import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/** Maps Framework wire failure codes using error model section 2.1. */
public final class ZLinkRequestFailureMapping {
    private record Row(
            ZLinkFrameworkErrorKind kind, int terminal, int code, int codeOnly, boolean receive) {}

    private static Row row(ZLinkFrameworkErrorKind kind, RequestResult terminal, int code) {
        return new Row(kind, terminal.value(), code, code, true);
    }

    // Each kind's representative precedes its other codes.
    private static final Row[] ROWS = {
        row(
                NOT_FOUND,
                RequestResult.NOT_FOUND,
                FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE),
        row(NOT_FOUND, RequestResult.NOT_FOUND, FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE),
        row(NOT_FOUND, RequestResult.NOT_FOUND, FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND_VALUE),
        row(NOT_FOUND, RequestResult.NOT_FOUND, FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND_VALUE),
        row(NOT_FOUND, RequestResult.NOT_FOUND, FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND_VALUE),
        row(
                NOT_FOUND,
                RequestResult.NOT_FOUND,
                FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND_VALUE),
        row(
                ALREADY_EXISTS,
                RequestResult.CONFLICT,
                FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE),
        row(TYPE_MISMATCH, RequestResult.CONFLICT, FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH_VALUE),
        row(TYPE_MISMATCH, RequestResult.CONFLICT, FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH_VALUE),
        row(REJECTED, RequestResult.REJECTED, FRAMEWORK_ERROR_CODE_REQUEST_REJECTED_VALUE),
        row(REJECTED, RequestResult.REJECTED, FRAMEWORK_ERROR_CODE_ACTOR_CREATE_REJECTED_VALUE),
        row(
                UNAVAILABLE,
                RequestResult.INTERNAL_ERROR,
                FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE),
        row(UNAVAILABLE, RequestResult.REJECTED, FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE),
        row(UNAVAILABLE, RequestResult.CONFLICT, FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE),
        row(UNAVAILABLE, RequestResult.CONFLICT, FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE),
        row(
                DEADLINE_EXCEEDED,
                RequestResult.INTERNAL_ERROR,
                FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE),
        new Row(
                SHUTTING_DOWN,
                RequestResult.TERMINATED.value(),
                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                true),
        row(
                PROTOCOL_ERROR,
                RequestResult.PROTOCOL_ERROR,
                FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE),
        row(
                PROTOCOL_ERROR,
                RequestResult.PROTOCOL_ERROR,
                FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE),
        new Row(
                INVALID_OPERATION,
                RequestResult.INVALID_STATE.value(),
                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                true),
        row(
                INVALID_OPERATION,
                RequestResult.NOT_FOUND,
                FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND_VALUE),
        row(
                INVALID_OPERATION,
                RequestResult.CONFLICT,
                FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE),
        row(
                DATA_LOST,
                RequestResult.INTERNAL_ERROR,
                FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE),
        row(
                INTERNAL_FAILURE,
                RequestResult.INTERNAL_ERROR,
                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE),
        row(
                INTERNAL_FAILURE,
                RequestResult.INTERNAL_ERROR,
                FRAMEWORK_ERROR_CODE_WORKER_FAILED_VALUE),
        row(
                INTERNAL_FAILURE,
                RequestResult.INTERNAL_ERROR,
                FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE),
        row(
                INTERNAL_FAILURE,
                RequestResult.INTERNAL_ERROR,
                FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE),
        new Row(
                NOT_CONFIGURED,
                RequestResult.INTERNAL_ERROR.value(),
                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                false),
    };

    private ZLinkRequestFailureMapping() {}

    /** Formats the generated failure name for exception messages. */
    public static String failureName(int code) {
        FrameworkErrorCode failure = FrameworkErrorCode.forNumber(code);
        return (failure == null ? FrameworkErrorCode.UNRECOGNIZED : failure).name();
    }

    /** Classifies a User Spot terminal the same way for a remote reply and a local owner. */
    public static ZLinkFrameworkException userSpotFailure(
            int terminalResult, int failureCode, Throwable cause) {
        ZLinkBackendRequestResult result =
                ZLinkBackendRequestResult.fromWireTerminal(terminalResult);
        return receivedFailure(
                result.toFrameworkErrorKind(failureCode),
                "User Spot operation failed: terminal="
                        + result
                        + " failureCode="
                        + failureName(failureCode),
                failureCode,
                Map.of(),
                cause);
    }

    private static final class ReceivedFailure extends ZLinkFrameworkException {
        private final int failureCode;

        ReceivedFailure(
                ZLinkFrameworkErrorKind kind,
                String message,
                int failureCode,
                Map<String, String> metadata,
                Throwable cause) {
            super(kind, message, cause, metadata);
            this.failureCode = failureCode;
        }
    }

    public static ZLinkFrameworkException receivedFailure(
            ZLinkFrameworkErrorKind kind, String message, int code, Map<String, String> metadata) {
        return receivedFailure(kind, message, code, metadata, null);
    }

    public static ZLinkFrameworkException receivedFailure(
            ZLinkFrameworkErrorKind kind,
            String message,
            int code,
            Map<String, String> metadata,
            Throwable cause) {
        return new ReceivedFailure(kind, message, code, metadata, cause);
    }

    public static int causeCode(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof ReceivedFailure received
                    && received.failureCode != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
                return received.failureCode;
            }
            if (current.getCause() == current) break;
        }
        return FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;
    }

    public static int[] outgoing(ZLinkFrameworkErrorKind kind) {
        return outgoing(kind, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
    }

    private static Throwable unwrap(Throwable failure) {
        while ((failure instanceof CompletionException || failure instanceof ExecutionException)
                && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure;
    }

    /** Preserves typed execution failures; unexpected provider errors are internal failures. */
    public static int[] outgoing(Throwable failure) {
        Row row = outgoingRow(failure);
        return new int[] {row.terminal(), row.code()};
    }

    /** Maps a failure to its code-only wire representation (error model §2.1). */
    public static int outgoingCode(Throwable failure) {
        return outgoingRow(failure).codeOnly();
    }

    private static Row outgoingRow(Throwable failure) {
        failure = unwrap(failure);
        if (failure instanceof ZlinkSubmitException submit
                && submit.getResult() == SubmitResult.TERMINATED) {
            return outgoingRow(SHUTTING_DOWN, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
        }
        return failure instanceof ZLinkFrameworkException framework
                ? outgoingRow(framework.kind(), causeCode(framework))
                : outgoingRow(
                        failure instanceof CancellationException ? SHUTTING_DOWN : INTERNAL_FAILURE,
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
    }

    public static int[] outgoing(ZLinkFrameworkErrorKind kind, int causeCode) {
        Row row = outgoingRow(kind, causeCode);
        return new int[] {row.terminal(), row.code()};
    }

    public static int outgoingCode(ZLinkFrameworkErrorKind kind, int causeCode) {
        return outgoingRow(kind, causeCode).codeOnly();
    }

    private static Row outgoingRow(ZLinkFrameworkErrorKind kind, int causeCode) {
        Row representative = null;
        for (Row row : ROWS) {
            if (row.kind() == kind) {
                if (causeCode == FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) return row;
                if (representative == null) representative = row;
                if (row.code() == causeCode) return row;
            }
        }
        return representative != null
                ? representative
                : outgoingRow(INTERNAL_FAILURE, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
    }

    /** Code absence is resolved by the caller's terminal result. */
    public static ZLinkFrameworkErrorKind incoming(int code) {
        if (code == FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) return null;
        for (Row row : ROWS) {
            if (row.receive() && row.code() == code) return row.kind();
        }
        return null;
    }
}
