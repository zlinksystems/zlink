package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

class ZLinkClientServerMonitorAndErrorMappingTest {

    @Test
    void oneWayAndRequestFailureMapEMsgSizeToRejectedAndPreserveInvalidArgument() {
        ZlinkSubmitException oversized = captureNativeOversizedSubmitFailure();
        assertTrue(oversized.isMessageTooLarge());

        CompletionException oneWayFailure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                ZLinkOneWayCalls.adaptOneWay(
                                                CompletableFuture.failedFuture(oversized))
                                        .toCompletableFuture()
                                        .join());
        ZLinkFrameworkException oneWayFramework =
                assertInstanceOf(ZLinkFrameworkException.class, oneWayFailure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.REJECTED, oneWayFramework.kind());

        ZLinkFrameworkException requestFramework =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        ZLinkJavaRawMeshNode.requestFailure(oversized));
        assertEquals(ZLinkFrameworkErrorKind.REJECTED, requestFramework.kind());

        ZlinkSubmitException invalidArg =
                new ZlinkSubmitException(SubmitResult.INVALID_ARGUMENT, 0);
        CompletionException nonOversizedOneWay =
                assertThrows(
                        CompletionException.class,
                        () ->
                                ZLinkOneWayCalls.adaptOneWay(
                                                CompletableFuture.failedFuture(invalidArg))
                                        .toCompletableFuture()
                                        .join());
        ZLinkFrameworkException nonOversizedFramework =
                assertInstanceOf(ZLinkFrameworkException.class, nonOversizedOneWay.getCause());
        assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, nonOversizedFramework.kind());

        ZLinkFrameworkException nonOversizedRequest =
                assertInstanceOf(
                        ZLinkFrameworkException.class,
                        ZLinkJavaRawMeshNode.requestFailure(invalidArg));
        assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, nonOversizedRequest.kind());
    }

    @Test
    void socketMonitorEventPreservesConnectionIdFromCoreMonitor() {
        try (Context ctx = Zlink.createContext();
                RouterSocket router = ctx.createRouterSocket();
                DealerSocket dealer = ctx.createDealerSocket();
                ZLinkJavaSocketMonitor monitor =
                        new ZLinkJavaSocketMonitor(
                                dealer.monitorOpen(MonitorEventType.CONNECTION_READY))) {
            router.options().linger(Duration.ZERO);
            dealer.options().linger(Duration.ZERO);
            router.bind("tcp://127.0.0.1:0");
            dealer.connect(router.options().lastEndpoint());

            ZLinkBackendSocketMonitorEvent ready = awaitEvent(monitor, "CONNECTION_READY");
            assertNotNull(ready);
            assertNotEquals(0L, ready.connectionId());
        }
    }

    private static ZlinkSubmitException captureNativeOversizedSubmitFailure() {
        try (Context ctx = Zlink.createContext();
                RouterSocket router = ctx.createRouterSocket();
                DealerSocket dealer = ctx.createDealerSocket();
                ZLinkJavaSocketMonitor monitor =
                        new ZLinkJavaSocketMonitor(
                                dealer.monitorOpen(MonitorEventType.CONNECTION_READY))) {
            router.options().linger(Duration.ZERO);
            dealer.options().linger(Duration.ZERO);
            router.options().maxMessageSize(64);
            router.bind("tcp://127.0.0.1:0");
            dealer.connect(router.options().lastEndpoint());
            assertNotNull(awaitEvent(monitor, "CONNECTION_READY"));

            try (Message big = Message.from(new byte[256])) {
                return assertThrows(
                        ZlinkSubmitException.class, () -> dealer.send().message(big).submit());
            }
        }
    }

    private static ZLinkBackendSocketMonitorEvent awaitEvent(
            ZLinkJavaSocketMonitor monitor, String eventName) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            ZLinkBackendSocketMonitorEvent event = monitor.recvDontWait();
            if (event != null) {
                if (eventName.equals(event.event())) {
                    return event;
                }
                continue;
            }
            monitor.waitForReadable(Duration.ofMillis(50));
        }
        return null;
    }
}
