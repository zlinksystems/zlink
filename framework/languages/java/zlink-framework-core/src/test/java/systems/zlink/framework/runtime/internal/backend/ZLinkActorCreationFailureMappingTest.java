package systems.zlink.framework.runtime.internal.backend;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static org.junit.jupiter.api.Assertions.assertEquals;

import zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

final class ZLinkActorCreationFailureMappingTest {
    @ParameterizedTest
    @CsvSource({
        "UNAVAILABLE, 107, FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE",
        "SHUTTING_DOWN, 103, FRAMEWORK_ERROR_CODE_UNSPECIFIED",
        "DEADLINE_EXCEEDED, 105, FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT",
        "REJECTED, 106, FRAMEWORK_ERROR_CODE_REQUEST_REJECTED",
        "PROTOCOL_ERROR, 104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR",
        "INTERNAL_FAILURE, 105, FRAMEWORK_ERROR_CODE_REQUEST_FAILED"
    })
    void preservesTypedCause(ZLinkFrameworkErrorKind kind, int result, FrameworkErrorCode code) {
        var cause = new ZLinkFrameworkException(kind, "creation failed");
        int[] terminal =
                ZLinkRequestFailureMapping.actorCreation(
                        new CompletionException(new ExecutionException(cause)));
        assertEquals(result, terminal[0]);
        assertEquals(code.getNumber(), terminal[1]);
        assertEquals(
                kind,
                ZLinkBackendRequestResult.fromWireTerminal(terminal[0])
                        .toFrameworkErrorKind(terminal[1]));
    }

    @Test
    void preservesExplicitRouteNotConnected() {
        var unavailable =
                ZLinkRequestFailureMapping.receivedFailure(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "no compatible Entry Spot",
                        FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                        Map.of());

        int[] terminal = ZLinkRequestFailureMapping.actorCreation(unavailable);
        assertEquals(FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE, terminal[1]);
    }

    @Test
    void untypedCallbackFailureUsesActorCreateFailed() {
        var cause = new IllegalStateException("callback failed");
        int[] terminal = ZLinkRequestFailureMapping.actorCreation(new CompletionException(cause));
        assertEquals(FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE, terminal[1]);
        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                ZLinkBackendRequestResult.fromWireTerminal(terminal[0])
                        .toFrameworkErrorKind(terminal[1]));
    }
}
