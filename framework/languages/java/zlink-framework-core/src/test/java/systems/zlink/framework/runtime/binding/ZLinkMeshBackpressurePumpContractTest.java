package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.eventing.ZlinkTimer;
import systems.zlink.contracts.sockets.Socket;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Contract test for RouteMesh poller POLLIN suppression while waiting for a host permit. */
final class ZLinkMeshBackpressurePumpContractTest {
    @Test
    void signalBetweenWaitingCheckAndManagementWaitWakesImmediately() {
        try (var context = Zlink.createContext();
                var router = context.createRouterSocket();
                var receivePoller = ZLinkJavaSocketReceivePoller.wakeable(router)) {
            receivePoller.ensureRegistered();
            // Simulate pumpTurn observing waitingForPermit == true and suppressing POLLIN.
            receivePoller.setReadableEnabled(false);
            // Simulate resumeReceiveOwner calling signal() BEFORE waitForManagementReady runs
            // prepareManagementWait() and enters poller.wait(INFINITE_WAIT).
            receivePoller.signal();
            long now = System.nanoTime();
            receivePoller.prepareManagementWait(now + TimeUnit.SECONDS.toNanos(30), now);
            int ready = receivePoller.waitForOwnerReady(Duration.ofMillis(-1));
            assertTrue(
                    (ready & ZLinkJavaSocketReceivePoller.OWNER_WAKE) != 0,
                    "signal arriving before prepareManagementWait must not be cleared or lost");
            receivePoller.consumeOwnerWake();
        }
    }

    @Test
    void pollerSuppressesPollinWhileWaitingAndRestoresOnWake() {
        AtomicInteger modifyCalls = new AtomicInteger();
        AtomicReference<PollEventFlags[]> lastFlags = new AtomicReference<>();
        Poller fakePoller =
                new Poller() {
                    @Override
                    public void add(Socket socket, long slot, PollEventFlags... events) {
                        lastFlags.set(events);
                    }

                    @Override
                    public void add(SocketMonitor monitor, long slot, PollEventFlags... events) {}

                    @Override
                    public void addFd(int fd, long slot, PollEventFlags... events) {}

                    @Override
                    public void add(ZlinkTimer timer, long slot) {}

                    @Override
                    public void modify(Socket socket, PollEventFlags... events) {
                        modifyCalls.incrementAndGet();
                        lastFlags.set(events);
                    }

                    @Override
                    public void modify(SocketMonitor monitor, PollEventFlags... events) {}

                    @Override
                    public void modifyFd(int fd, PollEventFlags... events) {}

                    @Override
                    public boolean remove(Socket socket) {
                        return false;
                    }

                    @Override
                    public boolean remove(SocketMonitor monitor) {
                        return false;
                    }

                    @Override
                    public boolean remove(int fd) {
                        return false;
                    }

                    @Override
                    public boolean remove(ZlinkTimer timer) {
                        return false;
                    }

                    @Override
                    public void clear() {}

                    @Override
                    public int size() {
                        return 1;
                    }

                    @Override
                    public int wait(PollEvents events, Duration timeout) {
                        return 0;
                    }

                    @Override
                    public void close() {}
                };

        try (var context = Zlink.createContext();
                var router = context.createRouterSocket()) {
            try (var receivePoller =
                    new ZLinkJavaSocketReceivePoller(
                            router, true, true, () -> fakePoller, () -> null)) {
                receivePoller.ensureRegistered();
                assertTrue(Arrays.asList(lastFlags.get()).contains(PollEventFlags.POLLIN));
                assertEquals(0, modifyCalls.get());

                // Suppress POLLIN while waiting for permit; keep completions/routes/connections.
                receivePoller.setReadableEnabled(false);
                assertEquals(1, modifyCalls.get());
                var suppressed = Arrays.asList(lastFlags.get());
                assertFalse(suppressed.contains(PollEventFlags.POLLIN));
                assertTrue(suppressed.contains(PollEventFlags.POLLCOMPLETION));
                assertTrue(suppressed.contains(PollEventFlags.POLLOUT));
                assertTrue(suppressed.contains(PollEventFlags.POLLROUTE));
                assertTrue(suppressed.contains(PollEventFlags.POLLCONNECT));

                // Redundant call does not invoke poller.modify again.
                receivePoller.setReadableEnabled(false);
                assertEquals(1, modifyCalls.get());

                // Restoring re-enables POLLIN.
                receivePoller.setReadableEnabled(true);
                assertEquals(2, modifyCalls.get());
                assertTrue(Arrays.asList(lastFlags.get()).contains(PollEventFlags.POLLIN));
            }
        }
    }
}
