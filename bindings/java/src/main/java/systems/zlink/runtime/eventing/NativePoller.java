/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.eventing;

import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.eventing.ZlinkTimer;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.internal.ContractAccess;

import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.errors.ZlinkException;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.Native;
import systems.zlink.runtime.nativeapi.RuntimeResources;
import systems.zlink.internal.DurationConversions;

public final class NativePoller implements Poller {
    // HOT PATH: wait() maps every ready native event into caller-owned
    // PollEvents. Keep the internal bridge monomorphic after class loading.
    private static final ContractAccess.PollEventsAccess POLL_EVENTS_ACCESS =
        ContractAccess.pollEventsAccessForRuntime();
    private volatile State current = new State();

    public static Poller create() {
        return new NativePoller();
    }

    NativePoller() {}

    public void add(Socket socket, long slot, PollEventFlags... events) {
        try (State state = acquire()) {
            var handle = InternalAccess.socketHandle(Objects.requireNonNull(socket, "socket"));
            int mask = combine(events);
            check(Native.pollerAdd(state.handle, handle, userData(slot), mask));
            state.publish(handle.address(), Source.socket(socket, mask));
        }
    }

    public void add(SocketMonitor monitor, long slot, PollEventFlags... events) {
        try (State state = acquire()) {
            var handle = InternalAccess.monitorHandle(Objects.requireNonNull(monitor, "monitor"));
            check(Native.pollerAdd(state.handle, handle, userData(slot), combine(events)));
            state.publish(handle.address(), new Source(null, monitor, false));
        }
    }

    public void addFd(int fd, long slot, PollEventFlags... events) {
        try (State state = acquire()) {
            check(Native.pollerAddFd(state.handle, fd, userData(slot), combine(events)));
            state.registrations.updateAndGet(r -> r.withOther(1));
        }
    }

    public void add(ZlinkTimer timer, long slot) {
        try (State state = acquire()) {
            var handle = InternalAccess.timerHandle(Objects.requireNonNull(timer, "timer"));
            check(Native.pollerAddZlinkTimer(state.handle, handle, userData(slot)));
            state.registrations.updateAndGet(r -> r.withOther(1));
        }
    }

    public void modify(Socket socket, PollEventFlags... events) {
        try (State state = acquire()) {
            var handle = InternalAccess.socketHandle(Objects.requireNonNull(socket, "socket"));
            int mask = combine(events);
            check(Native.pollerModify(state.handle, handle, mask));
            state.publish(handle.address(), Source.socket(socket, mask));
        }
    }

    public void modify(SocketMonitor monitor, PollEventFlags... events) {
        try (State state = acquire()) {
            var handle = InternalAccess.monitorHandle(Objects.requireNonNull(monitor, "monitor"));
            check(Native.pollerModify(state.handle, handle, combine(events)));
        }
    }

    public void modifyFd(int fd, PollEventFlags... events) {
        try (State state = acquire()) {
            check(Native.pollerModifyFd(state.handle, fd, combine(events)));
        }
    }

    public boolean remove(Socket socket) {
        try (State state = acquire()) {
            return state.removeSocket(InternalAccess.socketHandle(Objects.requireNonNull(socket, "socket")));
        }
    }

    public boolean remove(SocketMonitor monitor) {
        try (State state = acquire()) {
            return state.removeSocket(InternalAccess.monitorHandle(Objects.requireNonNull(monitor, "monitor")));
        }
    }

    public boolean remove(int fd) {
        try (State state = acquire()) {
            return state.removeOther(Native.pollerRemoveFd(state.handle, fd));
        }
    }

    public boolean remove(ZlinkTimer timer) {
        try (State state = acquire()) {
            var handle = InternalAccess.timerHandle(Objects.requireNonNull(timer, "timer"));
            return state.removeOther(Native.pollerRemoveZlinkTimer(state.handle, handle));
        }
    }

    public int size() {
        try (State state = acquire(); Arena arena = Arena.ofConfined()) {
            MemorySegment errorOut = arena.allocate(ValueLayout.JAVA_INT);
            int size = Native.pollerSize(state.handle, errorOut);
            check(errorOut.get(ValueLayout.JAVA_INT, 0));
            return size;
        }
    }

    public int wait(PollEvents events, Duration timeout) {
        Objects.requireNonNull(events, "events");
        try (State state = acquire()) {
            Registrations snapshot = state.registrations.get();
            int capacity = events.capacity();
            int millis = DurationConversions.toIntMillis(timeout, "timeout");
            // Only the sole reader may borrow the reusable output. Core decides
            // the result of overlapping calls, each with independent storage.
            if (state.readers.get() == 1) {
                if (!NativePollEvents.hasCapacity(state.events, capacity))
                    state.events = NativePollEvents.create(capacity);
                return wait(state.handle, snapshot, events, millis, state.events, state.errorOut);
            }
            try (Arena arena = Arena.ofConfined()) {
                return wait(state.handle, snapshot, events, millis,
                    NativePollEvents.create(arena, Math.max(1, capacity)), arena.allocate(ValueLayout.JAVA_INT));
            }
        }
    }

    private static int wait(MemorySegment handle, Registrations snapshot, PollEvents events,
                            int millis, MemorySegment nativeEvents, MemorySegment errorOut) {
        int readyCount = Native.pollerWait(handle, nativeEvents, events.capacity(), millis, errorOut);
        for (int i = 0; i < readyCount; i++) {
            int revents = NativePollEvents.revents(nativeEvents, i);
            if ((revents & (PollEventFlags.POLLCOMPLETION.mask() | PollEventFlags.POLLOUT.mask())) == 0)
                continue;
            Source source = snapshot.sockets.get(NativePollEvents.socket(nativeEvents, i));
            if (source != null && source.completion && InternalAccess.completionDrain(source.socket) == 0)
                NativePollEvents.revents(nativeEvents, i, revents & ~PollEventFlags.POLLCOMPLETION.mask());
        }
        for (int i = 0; i < readyCount; i++) {
            long slot = NativePollEvents.slot(nativeEvents, i);
            int revents = NativePollEvents.revents(nativeEvents, i);
            if (snapshot.others == 0)
                POLL_EVENTS_ACCESS.markSocketEvent(events, i, slot, revents);
            else
                POLL_EVENTS_ACCESS.markEvent(events, i, NativePollEvents.sourceKindValue(nativeEvents, i),
                    slot, revents, NativePollEvents.fd(nativeEvents, i));
        }
        POLL_EVENTS_ACCESS.markReadyCount(events, readyCount);
        return readyCount;
    }

    public void clear() {
        destroy(true);
    }

    @Override
    public void close() {
        destroy(false);
    }

    private State acquire() {
        for (;;) {
            State state = current;
            if (state == null)
                throw new IllegalStateException("poller is closed");
            int readers = state.readers.get();
            if (readers >= 0 && state.readers.compareAndSet(readers, readers + 1))
                return state;
        }
    }

    private void destroy(boolean recreate) {
        // Concurrent destroy calls share only the native outcome. No reader
        // needs to finish converting events for this outcome to be available.
        var result = new CompletableFuture<Void>();
        State state;
        for (;;) {
            state = current;
            if (state == null) {
                if (recreate)
                    throw new IllegalStateException("poller is closed");
                return;
            }
            var pending = state.destroy.compareAndExchange(null, result);
            if (pending == null)
                break;
            RuntimeResources.awaitClose(pending);
            // A close that followed a clear must also close its replacement.
            if (recreate)
                return;
        }
        try {
            int rc = Native.pollerDestroy(state.handle);
            if (rc != 0) {
                int errno = Native.errno();
                throw new ZlinkCloseException(CloseResult.fromValue(rc), errno);
            }
            State replacement = null;
            try {
                if (recreate)
                    replacement = new State();
            } finally {
                current = replacement;
                state.retire();
            }
            result.complete(null);
        } catch (RuntimeException | Error failure) {
            if (current == state)
                state.destroy.set(null);
            result.completeExceptionally(failure);
            throw failure;
        }
    }

    // A clear installs a fresh handle with its own snapshot and scratch.
    // The sign bit requests cleanup, the lower bits count outstanding calls.
    private static final class State implements AutoCloseable {
        private static final int RETIRED = Integer.MIN_VALUE;
        final MemorySegment handle;
        final AtomicInteger readers = new AtomicInteger();
        final AtomicReference<CompletableFuture<Void>> destroy = new AtomicReference<>();
        final AtomicReference<Registrations> registrations = new AtomicReference<>(Registrations.EMPTY);
        MemorySegment events = NativePollEvents.create(1);
        MemorySegment errorOut = Arena.ofAuto().allocate(ValueLayout.JAVA_INT);

        State() {
            handle = Native.pollerNew();
            if (handle == null || handle.address() == 0)
                throw ZlinkException.fromLastError(systems.zlink.contracts.errors.ErrorCategory.CONFIG);
        }

        void publish(long address, Source source) {
            if (source != null && source.completion)
                InternalAccess.completionTransferToPublic(source.socket);
            Registrations previous = registrations.getAndUpdate(r -> r.withSocket(address, source));
            Source removed = previous.sockets.get(address);
            if (removed != null)
                removed.release();
        }

        boolean removeSocket(MemorySegment socket) {
            if (!removed(Native.pollerRemove(handle, socket)))
                return false;
            publish(socket.address(), null);
            return true;
        }

        boolean removeOther(int result) {
            if (!removed(result))
                return false;
            registrations.updateAndGet(r -> r.withOther(-1));
            return true;
        }

        void retire() {
            if (readers.getAndAdd(RETIRED) == 0)
                cleanup();
        }

        @Override
        public void close() {
            if (readers.decrementAndGet() == RETIRED)
                cleanup();
        }

        private void cleanup() {
            events = MemorySegment.NULL;
            errorOut = MemorySegment.NULL;
            registrations.getAndSet(Registrations.EMPTY).sockets.values().forEach(Source::release);
        }
    }

    // Keep borrowed sources reachable. Only socket completions need a
    // Java-side lookup. Core supplies slots, masks and FD/timer identities.
    private record Source(Socket socket, SocketMonitor monitor, boolean completion) {
        static Source socket(Socket socket, int mask) {
            return new Source(socket, null, (mask & PollEventFlags.POLLCOMPLETION.mask()) != 0);
        }

        void release() {
            if (completion)
                InternalAccess.completionReleasePublic(socket);
        }
    }

    private record Registrations(Map<Long, Source> sockets, int others) {
        static final Registrations EMPTY = new Registrations(Map.of(), 0);

        Registrations withSocket(long address, Source source) {
            var updated = new HashMap<>(sockets);
            if (source == null)
                updated.remove(address);
            else
                updated.put(address, source);
            return new Registrations(Map.copyOf(updated), others);
        }

        Registrations withOther(int delta) {
            return new Registrations(sockets, others + delta);
        }
    }

    private static boolean removed(int result) {
        if (result == ConfigResult.NOT_FOUND.value())
            return false;
        check(result);
        return true;
    }

    private static void check(int result) {
        if (result != 0) {
            int errno = Native.errno();
            throw new ZlinkConfigException(ConfigResult.fromValue(result), errno);
        }
    }

    private static MemorySegment userData(long slot) {
        if (slot < 0)
            throw new IllegalArgumentException("slot must be >= 0");
        return MemorySegment.ofAddress(slot);
    }

    private static int combine(PollEventFlags... flags) {
        int mask = 0;
        if (flags != null) {
            for (PollEventFlags flag : flags) {
                if (flag != null) {
                    mask |= flag.mask();
                }
            }
        }
        return mask;
    }
}
