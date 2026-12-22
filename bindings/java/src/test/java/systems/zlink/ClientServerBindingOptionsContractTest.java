package systems.zlink;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.internal.NativeErrorCodes;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ClientServerBindingOptionsContractTest {
    @Test
    public void tcpKeepaliveAndMaxRtOptionsRoundTripOnDealerAndRouter() {
        TestSupport.assumeNative();
        try (Context ctx = Zlink.createContext();
             DealerSocket dealer = ctx.createDealerSocket();
             RouterSocket router = ctx.createRouterSocket()) {
            dealer.options().tcpKeepalive(1);
            dealer.options().tcpKeepaliveIdle(5);
            dealer.options().tcpKeepaliveInterval(5);
            dealer.options().tcpKeepaliveCount(2);
            dealer.options().tcpMaxRt(15000);

            assertEquals(1, dealer.options().tcpKeepalive());
            assertEquals(5, dealer.options().tcpKeepaliveIdle());
            assertEquals(5, dealer.options().tcpKeepaliveInterval());
            assertEquals(2, dealer.options().tcpKeepaliveCount());
            assertEquals(15000, dealer.options().tcpMaxRt());

            router.options().tcpKeepalive(1);
            router.options().tcpKeepaliveIdle(5);
            router.options().tcpKeepaliveInterval(5);
            router.options().tcpKeepaliveCount(2);
            router.options().tcpMaxRt(15000);

            assertEquals(1, router.options().tcpKeepalive());
            assertEquals(5, router.options().tcpKeepaliveIdle());
            assertEquals(5, router.options().tcpKeepaliveInterval());
            assertEquals(2, router.options().tcpKeepaliveCount());
            assertEquals(15000, router.options().tcpMaxRt());
        }
    }

    @Test
    public void peerWeightAcceptsZeroToTenThousandAndRejectsOutOfRange() {
        TestSupport.assumeNative();
        try (Context ctx = Zlink.createContext();
             RouterSocket router = ctx.createRouterSocket();
             DealerSocket dealer = ctx.createDealerSocket()) {
            router.options().peerWeight(0);
            assertEquals(0, router.options().peerWeight());
            router.options().peerWeight(100);
            assertEquals(100, router.options().peerWeight());
            router.options().peerWeight(10000);
            assertEquals(10000, router.options().peerWeight());

            assertThrows(ZlinkConfigException.class, () -> router.options().peerWeight(-1));
            assertThrows(ZlinkConfigException.class, () -> router.options().peerWeight(10001));

            dealer.options().peerWeight(0);
            dealer.options().peerWeight(10000);
            assertThrows(ZlinkConfigException.class, () -> dealer.options().peerWeight(-1));
            assertThrows(ZlinkConfigException.class, () -> dealer.options().peerWeight(10001));
        }
    }

    @Test
    public void submitExceptionIdentifiesEMsgSize() {
        ZlinkSubmitException oversized =
            new ZlinkSubmitException(SubmitResult.INVALID_ARGUMENT, NativeErrorCodes.EMSGSIZE);
        assertTrue(oversized.isMessageTooLarge());

        ZlinkSubmitException einval =
            new ZlinkSubmitException(SubmitResult.INVALID_ARGUMENT, NativeErrorCodes.EINVAL);
        assertFalse(einval.isMessageTooLarge());

        ZlinkSubmitException backpressured =
            new ZlinkSubmitException(SubmitResult.BACKPRESSURED, NativeErrorCodes.EAGAIN);
        assertFalse(backpressured.isMessageTooLarge());

        TestSupport.assumeNative();
        try (Context ctx = Zlink.createContext();
             RouterSocket router = ctx.createRouterSocket();
             DealerSocket dealer = ctx.createDealerSocket();
             SocketMonitor monitor = dealer.monitorOpen(MonitorEventType.CONNECTION_READY)) {
            router.options().linger(Duration.ZERO);
            dealer.options().linger(Duration.ZERO);
            router.options().maxMessageSize(64);
            router.bind("tcp://127.0.0.1:0");
            dealer.connect(TestSupport.boundEndpoint(router));
            TestSupport.awaitMonitorEvent(monitor, MonitorEventType.CONNECTION_READY);

            try (Message big = Message.from(new byte[256])) {
                ZlinkSubmitException thrown = assertThrows(
                    ZlinkSubmitException.class,
                    () -> dealer.send().message(big).submit());
                assertEquals(SubmitResult.INVALID_ARGUMENT, thrown.getResult());
                assertTrue(thrown.isMessageTooLarge());
            }
        }
    }
}
