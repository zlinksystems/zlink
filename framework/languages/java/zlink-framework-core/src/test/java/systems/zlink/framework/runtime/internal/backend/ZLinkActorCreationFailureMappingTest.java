package systems.zlink.framework.runtime.internal.backend;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

final class ZLinkActorCreationFailureMappingTest {
    @ParameterizedTest
    @CsvSource({
        "UNAVAILABLE, 105, FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED",
        "SHUTTING_DOWN, 103, FRAMEWORK_ERROR_CODE_UNSPECIFIED",
        "DEADLINE_EXCEEDED, 105, FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT",
        "REJECTED, 106, FRAMEWORK_ERROR_CODE_REQUEST_REJECTED",
        "PROTOCOL_ERROR, 104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR",
        "INTERNAL_FAILURE, 105, FRAMEWORK_ERROR_CODE_REQUEST_FAILED"
    })
    void preservesTypedCause(ZLinkFrameworkErrorKind kind, int result, FrameworkErrorCode code) {
        var cause = new ZLinkFrameworkException(kind, "creation failed");
        int[] terminal =
                ZLinkRequestFailureMapping.outgoing(
                        new CompletionException(new ExecutionException(cause)));
        assertEquals(result, terminal[0]);
        assertEquals(code.getNumber(), terminal[1]);
        assertEquals(
                kind,
                ZLinkBackendRequestResult.fromWireTerminal(terminal[0])
                        .toFrameworkErrorKind(terminal[1]));
    }
}
