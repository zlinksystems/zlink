/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.runtime.nativeapi.NativeErrno;

final class PollerWaitBusyContractTest {
    private static final int MS = TestSupport.DEFAULT_TIMEOUT_MS;

    @Test
    void concurrentAddsReachCoreAndPreserveBothRegistrations() throws Exception {
        TestSupport.assumeNative();
        CompletionNativeFixture.runProbe(AddProbe.class);
    }

    public static final class AddProbe {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture(Set.of("zlink_poller_add"));
            core.afterFirstAdd = new CompletionBarrier();
            try (var ctx = Zlink.createContext(); var a = ctx.createDealerSocket();
                 var b = ctx.createDealerSocket(); Poller poller = Zlink.createPoller()) {
                var first = CompletableFuture.runAsync(() -> poller.add(a, 1, PollEventFlags.POLLCOMPLETION));
                try {
                    core.afterFirstAdd.awaitEntry();
                    poller.add(b, 2, PollEventFlags.POLLCOMPLETION);
                    assertEquals(2, poller.size());
                } finally {
                    core.afterFirstAdd.release();
                    first.get(MS, TimeUnit.MILLISECONDS);
                }
                assertEquals(2, core.pollerAddCalls.get());
                assertTrue(poller.remove(a));
                assertTrue(poller.remove(b));
                assertEquals(0, poller.size());
                try (Poller next = Zlink.createPoller()) {
                    next.add(a, 1, PollEventFlags.POLLCOMPLETION);
                    next.add(b, 2, PollEventFlags.POLLCOMPLETION);
                }
            }
        }
    }

    @Test
    void clearDuringAddKeepsLatePublicationOnOldHandle() throws Exception {
        TestSupport.assumeNative();
        CompletionNativeFixture.runProbe(ClearProbe.class);
    }

    public static final class ClearProbe {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture(Set.of("zlink_poller_add", "zlink_poller_destroy"));
            core.afterFirstAdd = new CompletionBarrier();
            try (var ctx = Zlink.createContext(); var a = ctx.createDealerSocket();
                 var b = ctx.createDealerSocket(); Poller poller = Zlink.createPoller()) {
                var add = CompletableFuture.runAsync(() -> poller.add(a, 1, PollEventFlags.POLLCOMPLETION));
                try {
                    core.afterFirstAdd.awaitEntry();
                    poller.clear();
                    assertEquals(1, core.pollerDestroyCalls.get());
                    poller.add(b, 2, PollEventFlags.POLLCOMPLETION);
                } finally {
                    core.afterFirstAdd.release();
                    add.get(MS, TimeUnit.MILLISECONDS);
                }
                assertEquals(1, poller.size());
                poller.add(a, 3, PollEventFlags.POLLCOMPLETION);
                assertEquals(2, poller.size());
            }
        }
    }

    @Test
    void coreRejectsSecondCompletionOwner() {
        TestSupport.assumeNative();
        try (var ctx = Zlink.createContext(); var socket = ctx.createDealerSocket();
             Poller first = Zlink.createPoller(); Poller second = Zlink.createPoller()) {
            first.add(socket, 1, PollEventFlags.POLLCOMPLETION);
            var failure = assertThrows(ZlinkConfigException.class,
                () -> second.add(socket, 2, PollEventFlags.POLLCOMPLETION));
            assertEquals(ConfigResult.INVALID_STATE, failure.getResult());
            assertEquals(NativeErrno.EBUSY, failure.getNativeErrno());
            assertTrue(first.remove(socket));
            second.add(socket, 2, PollEventFlags.POLLCOMPLETION);
        }
    }

    @Test
    void coreReportsDuplicateAndMissingSocket() {
        TestSupport.assumeNative();
        try (var ctx = Zlink.createContext(); var socket = ctx.createDealerSocket();
             Poller poller = Zlink.createPoller()) {
            poller.add(socket, 1, PollEventFlags.POLLIN);
            assertEquals(ConfigResult.CONFLICT, assertThrows(ZlinkConfigException.class,
                () -> poller.add(socket, 2, PollEventFlags.POLLIN)).getResult());
            assertTrue(poller.remove(socket));
            assertFalse(poller.remove(socket));
            assertEquals(ConfigResult.NOT_FOUND, assertThrows(ZlinkConfigException.class,
                () -> poller.modify(socket, PollEventFlags.POLLIN)).getResult());
        }
    }

    @Test
    void coreOwnsConcurrentWaitAndClearBusyResults() throws Exception {
        TestSupport.assumeNative();
        CompletionNativeFixture.runProbe(BusyProbe.class);
    }

    public static final class BusyProbe {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture(Set.of("zlink_poller_wait", "zlink_poller_add",
                "zlink_poller_destroy"));
            try (var ctx = Zlink.createContext(); var sender = ctx.createPairSocket();
                 var receiver = ctx.createPairSocket(); Poller poller = Zlink.createPoller()) {
                String address = TestSupport.inprocEndpoint("poller-busy");
                sender.bind(address);
                receiver.connect(address);
                poller.add(receiver, 1, PollEventFlags.POLLIN);
                var active = CompletableFuture.supplyAsync(
                    () -> poller.wait(new PollEvents(1), Duration.ofMillis(MS)));
                try {
                    TestSupport.awaitCondition(() -> {
                        try {
                            poller.size();
                            return false;
                        } catch (ZlinkConfigException error) {
                            assertEquals(ConfigResult.BUSY, error.getResult());
                            assertEquals(NativeErrno.EBUSY, error.getNativeErrno());
                            return true;
                        }
                    });
                    busy(() -> poller.wait(new PollEvents(1), Duration.ZERO));
                    assertEquals(2, core.pollerWaitCalls.get());
                    assertNotEquals(core.firstWaitErrorOut.get(), core.overlappingWaitErrorOut.get());
                    closeBusy(poller::clear);
                    assertEquals(1, core.pollerDestroyCalls.get());
                    closeBusy(poller::close);
                    assertEquals(2, core.pollerDestroyCalls.get());
                    busy(() -> poller.add(sender, 2, PollEventFlags.POLLIN));
                    assertEquals(2, core.pollerAddCalls.get());
                    busy(() -> poller.modify(receiver));
                    busy(() -> poller.remove(receiver));
                } finally {
                    try (var message = Message.from("wake")) {
                        sender.send().message(message).submit().admitted().toCompletableFuture().join();
                    }
                    assertEquals(1, active.get(MS, TimeUnit.MILLISECONDS));
                }
                assertEquals(1, poller.size());
                assertTrue(poller.remove(receiver));
            }
            assertEquals(3, core.pollerDestroyCalls.get());
        }

        private static void busy(Executable call) {
            var error = assertThrows(ZlinkConfigException.class, call);
            assertEquals(ConfigResult.BUSY, error.getResult());
            assertEquals(NativeErrno.EBUSY, error.getNativeErrno());
        }

        private static void closeBusy(Executable call) {
            var error = assertThrows(ZlinkCloseException.class, call);
            assertEquals(CloseResult.BUSY, error.getResult());
            assertEquals(NativeErrno.EBUSY, error.getNativeErrno());
        }
    }
}
