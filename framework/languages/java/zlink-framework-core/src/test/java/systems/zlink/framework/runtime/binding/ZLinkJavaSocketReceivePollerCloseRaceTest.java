package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkJavaSocketReceivePollerCloseRaceTest {
    @Test
    void signalCannotStartWakeTimerDuringOrAfterClose() throws Exception {
        try (var context = Zlink.createContext();
                var socket = context.createRouterSocket()) {
            var timer = new GuardedTimer();
            var signalDuringPollerClose = new AtomicReference<Runnable>();
            var poller = new HookPoller(signalDuringPollerClose);
            var receivePoller =
                    new ZLinkJavaSocketReceivePoller(
                            socket, false, false, () -> poller, () -> timer);

            ExecutorService worker = Executors.newSingleThreadExecutor();
            try {
                AtomicInteger startsDuringPollerClose = new AtomicInteger();
                signalDuringPollerClose.set(
                        () -> {
                            int before = timer.starts.get();
                            Future<?> signalTask = worker.submit(receivePoller::signal);
                            try {
                                signalTask.get(5, TimeUnit.SECONDS);
                            } catch (Exception ex) {
                                throw new AssertionError("signal failed during close", ex);
                            }
                            startsDuringPollerClose.set(timer.starts.get() - before);
                        });

                receivePoller.close();
                assertEquals(
                        0,
                        startsDuringPollerClose.get(),
                        "wakeTimer.start() must not run after close() enters poller.close()");
                assertEquals(1, timer.closeCount.get());
                assertEquals(0, timer.violations.get());

                int startsBeforeLateSignal = timer.starts.get();
                receivePoller.signal();
                assertEquals(
                        startsBeforeLateSignal,
                        timer.starts.get(),
                        "wakeTimer.start() must not run after close()");
                assertEquals(0, timer.violations.get());
            } finally {
                worker.shutdownNow();
            }
        }
    }

    @Test
    void concurrentDoubleCloseClosesTimerAndPollerOnce() throws Exception {
        try (var context = Zlink.createContext();
                var socket = context.createRouterSocket()) {
            var timer = new GuardedTimer();
            var poller = new HookPoller(new AtomicReference<>());
            var receivePoller =
                    new ZLinkJavaSocketReceivePoller(
                            socket, false, false, () -> poller, () -> timer);

            ExecutorService workers = Executors.newFixedThreadPool(2);
            try {
                CountDownLatch startGate = new CountDownLatch(1);
                Future<?> first =
                        workers.submit(
                                () -> {
                                    await(startGate);
                                    receivePoller.close();
                                });
                Future<?> second =
                        workers.submit(
                                () -> {
                                    await(startGate);
                                    receivePoller.close();
                                });

                startGate.countDown();
                first.get(5, TimeUnit.SECONDS);
                second.get(5, TimeUnit.SECONDS);

                assertEquals(1, poller.closeCount.get());
                assertEquals(1, timer.closeCount.get());
                assertEquals(0, timer.violations.get());
            } finally {
                workers.shutdownNow();
            }
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for gate", ex);
        }
    }

    private static final class GuardedTimer implements ZlinkTimer {
        final AtomicBoolean closed = new AtomicBoolean();
        final AtomicBoolean activeStart = new AtomicBoolean();
        final AtomicInteger starts = new AtomicInteger();
        final AtomicInteger closeCount = new AtomicInteger();
        final AtomicInteger violations = new AtomicInteger();

        @Override
        public void start(Duration interval, long repeatCount) {
            starts.incrementAndGet();
            if (closed.get()) {
                violations.incrementAndGet();
                return;
            }
            activeStart.set(true);
            try {
                if (closed.get()) {
                    violations.incrementAndGet();
                }
            } finally {
                activeStart.set(false);
            }
        }

        @Override
        public void stop() {
            if (closed.get()) {
                violations.incrementAndGet();
            }
        }

        @Override
        public long recv() {
            if (closed.get()) {
                violations.incrementAndGet();
            }
            return 1;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
            if (activeStart.get()) {
                violations.incrementAndGet();
            }
            closed.set(true);
        }
    }

    private static final class HookPoller implements Poller {
        final AtomicReference<Runnable> onClose;
        final AtomicInteger closeCount = new AtomicInteger();

        HookPoller(AtomicReference<Runnable> onClose) {
            this.onClose = onClose;
        }

        @Override
        public void close() {
            if (closeCount.incrementAndGet() == 1) {
                Runnable hook = onClose.get();
                if (hook != null) {
                    hook.run();
                }
            }
        }

        @Override
        public void add(Socket socket, long slot, PollEventFlags... events) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void add(SocketMonitor monitor, long slot, PollEventFlags... events) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void add(ZlinkTimer timer, long slot) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addFd(int fd, long slot, PollEventFlags... events) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void modify(Socket socket, PollEventFlags... events) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void modify(SocketMonitor monitor, PollEventFlags... events) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void modifyFd(int fd, PollEventFlags... events) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean remove(Socket socket) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean remove(SocketMonitor monitor) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean remove(int fd) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean remove(ZlinkTimer timer) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void clear() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int size() {
            return 0;
        }

        @Override
        public int wait(PollEvents events, Duration timeout) {
            return 0;
        }
    }
}
