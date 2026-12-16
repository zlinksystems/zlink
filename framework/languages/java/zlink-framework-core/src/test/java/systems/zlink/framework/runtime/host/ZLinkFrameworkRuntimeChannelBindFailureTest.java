package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.errors.BindResult;
import systems.zlink.contracts.errors.ZlinkBindException;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkFrameworkRuntimeChannelBindFailureTest {
    @ParameterizedTest
    @ValueSource(strings = {"ClientServer", "Fanout"})
    void occupiedChannelEndpointFailsStartupAndLogsNativeCause(String channelKind)
            throws Exception {
        var logs = new ConcurrentLinkedQueue<LogRecord>();
        Logger logger = Logger.getLogger("systems.zlink.framework.runtime");
        Handler capture =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        logs.add(record);
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(capture);
        try (var occupied = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            String endpoint = "tcp://127.0.0.1:" + occupied.getLocalPort();
            var options = new DefaultZLinkFrameworkOptions();
            if (channelKind.equals("ClientServer")) {
                options.addClientServerChannel("occupied")
                        .server()
                        .listen(occupied.getLocalPort())
                        .addRequestHandler(
                                ZLinkFrameworkRuntimeListenerStatusTest.EchoHandler.class,
                                String.class,
                                String.class);
            } else {
                options.addFanoutChannel("occupied").enablePublisher(endpoint);
            }

            ZlinkBindException failure =
                    assertTimeoutPreemptively(
                            Duration.ofSeconds(5),
                            () ->
                                    assertThrows(
                                            ZlinkBindException.class,
                                            () ->
                                                    ZLinkFrameworkRuntime.startHost(
                                                            options,
                                                            new ZLinkJavaBackendAdapterFactory(),
                                                            ZLinkHandlerActivator.reflection(),
                                                            null)));
            assertEquals(BindResult.ADDR_IN_USE, failure.getResult());
            assertTrue(failure.getNativeErrno() > 0);
            assertTrue(
                    logs.stream()
                            .anyMatch(
                                    record ->
                                            record.getLevel() == Level.SEVERE
                                                    && record.getThrown() == failure
                                                    && record.getMessage().contains(endpoint)
                                                    && record.getMessage()
                                                            .contains(
                                                                    "errno="
                                                                            + failure
                                                                                    .getNativeErrno())),
                    "startup must log the failed endpoint and native errno at SEVERE");
        } finally {
            logger.removeHandler(capture);
        }
    }
}
