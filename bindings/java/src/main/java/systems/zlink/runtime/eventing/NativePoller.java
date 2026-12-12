/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.eventing;

import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.PollSourceKind;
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.Native;
import systems.zlink.runtime.nativeapi.NativeErrno;
import systems.zlink.internal.DurationConversions;

public final class NativePoller implements Poller {
    // HOT PATH: wait() maps every ready native event into caller-owned
    // PollEvents. Keep the internal bridge monomorphic after class loading.
    private static final ContractAccess.PollEventsAccess POLL_EVENTS_ACCESS =
        ContractAccess.pollEventsAccessForRuntime();
    private final List<PollItem> items = new ArrayList<>();
    private final Map<Long, Integer> socketIndexes = new HashMap<>();
    private volatile MemorySegment handle;
    // Guards the wait buffer handoff and native close.
    private final Object closeLock = new Object();
    private Arena waitArena;
    private MemorySegment waitEvents = MemorySegment.NULL;
    private MemorySegment waitErrorOut = MemorySegment.NULL;
    // Guarded by closeLock. The magnitude counts waits through Java event
    // mapping. A negative count means close was requested during a wait.
    private int activeWaits;
    private boolean containsOnlySockets = true;

    public static Poller create() {
        return new NativePoller();
    }

    NativePoller() {
        handle = Native.pollerNew();
        if (handle == null || handle.address() == 0)
            throw ZlinkException.fromLastError(systems.zlink.contracts.errors.ErrorCategory.CONFIG);
        waitArena = Arena.ofAuto();
        waitEvents = NativePollEvents.create(waitArena, 1);
        waitErrorOut = waitArena.allocate(ValueLayout.JAVA_INT);
    }

    public void add(Socket socket, long slot, PollEventFlags... events) {
        addSocket(socket, combine(events), slot);
    }

    public void add(SocketMonitor monitor, long slot,
                    PollEventFlags... events) {
        addMonitor(monitor, combine(events), slot);
    }

    public void addFd(int fd, long slot, PollEventFlags... events) {
        ensureOpen();
        validateSlot(slot);
        PollItem item = PollItem.fd(fd, combine(events), slot);
        int rc = Native.pollerAddFd(handle, fd, item.userData(), item.events);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        items.add(item);
        containsOnlySockets = false;
    }

    public void add(ZlinkTimer timer, long slot) {
        ensureOpen();
        Objects.requireNonNull(timer, "timer");
        validateSlot(slot);
        PollItem item = PollItem.timer(InternalAccess.timerHandle(timer), slot);
        int rc = Native.pollerAddZlinkTimer(handle, InternalAccess.timerHandle(timer), item.userData());
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        items.add(item);
        containsOnlySockets = false;
    }

    public void modify(Socket socket, PollEventFlags... events) {
        ensureOpen();
        Objects.requireNonNull(socket, "socket");
        int index = findSocket(InternalAccess.socketHandle(socket));
        if (index < 0)
            throw new IllegalArgumentException("socket is not registered");
        int mask = combine(events);
        PollItem item = items.get(index);
        boolean hadCompletion = (item.events
            & PollEventFlags.POLLCOMPLETION.mask()) != 0;
        boolean hasCompletion = (mask
            & PollEventFlags.POLLCOMPLETION.mask()) != 0;
        boolean claimed = false;
        if (!hadCompletion && hasCompletion) {
            claimed = InternalAccess.completionTransferToPublic(socket, this);
        }
        int rc = Native.pollerModify(handle,
            InternalAccess.socketHandle(socket), mask);
        if (rc != 0) {
            if (claimed) {
                InternalAccess.completionReleasePublic(socket, this);
            }
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        }
        item.events = mask;
        if (hadCompletion && !hasCompletion) {
            InternalAccess.completionReleasePublic(socket, this);
        }
    }

    public void modify(SocketMonitor monitor, PollEventFlags... events) {
        ensureOpen();
        Objects.requireNonNull(monitor, "monitor");
        MemorySegment monitorHandle = InternalAccess.monitorHandle(monitor);
        int index = findSocket(monitorHandle);
        if (index < 0)
            throw new IllegalArgumentException("monitor is not registered");
        int mask = combine(events);
        int rc = Native.pollerModify(handle, monitorHandle, mask);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        items.get(index).events = mask;
    }

    public void modifyFd(int fd, PollEventFlags... events) {
        ensureOpen();
        int index = findFd(fd);
        if (index < 0)
            throw new IllegalArgumentException("fd is not registered");
        int mask = combine(events);
        int rc = Native.pollerModifyFd(handle, fd, mask);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        items.get(index).events = mask;
    }

    public boolean remove(Socket socket) {
        ensureOpen();
        Objects.requireNonNull(socket, "socket");
        int index = findSocket(InternalAccess.socketHandle(socket));
        if (index < 0)
            return false;
        int rc = Native.pollerRemove(handle, InternalAccess.socketHandle(socket));
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        removeAt(index);
        return true;
    }

    public boolean remove(SocketMonitor monitor) {
        ensureOpen();
        Objects.requireNonNull(monitor, "monitor");
        MemorySegment monitorHandle = InternalAccess.monitorHandle(monitor);
        int index = findSocket(monitorHandle);
        if (index < 0)
            return false;
        int rc = Native.pollerRemove(handle, monitorHandle);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        removeAt(index);
        return true;
    }

    public boolean remove(int fd) {
        ensureOpen();
        int index = findFd(fd);
        if (index < 0)
            return false;
        int rc = Native.pollerRemoveFd(handle, fd);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        removeAt(index);
        return true;
    }

    public boolean remove(ZlinkTimer timer) {
        ensureOpen();
        Objects.requireNonNull(timer, "timer");
        int index = findZlinkTimer(InternalAccess.timerHandle(timer));
        if (index < 0)
            return false;
        int rc = Native.pollerRemoveZlinkTimer(handle, InternalAccess.timerHandle(timer));
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        removeAt(index);
        return true;
    }

    public void clear() {
        ensureOpen();
        int rc = Native.pollerDestroy(handle);
        if (rc != 0)
            throw new ZlinkCloseException(CloseResult.fromValue(rc), Native.errno());
        handle = MemorySegment.NULL;
        releaseCompletionOwners();
        items.clear();
        socketIndexes.clear();
        containsOnlySockets = true;
        handle = Native.pollerNew();
        if (handle == null || handle.address() == 0)
            throw ZlinkException.fromLastError(systems.zlink.contracts.errors.ErrorCategory.CONFIG);
    }

    public int size() {
        ensureOpen();
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment errorOut = arena.allocate(ValueLayout.JAVA_INT);
            int size = Native.pollerSize(handle, errorOut);
            if (errorOut.get(ValueLayout.JAVA_INT, 0) != ConfigResult.OK.value())
                throw new ZlinkConfigException(
                    ConfigResult.fromValue(errorOut.get(ValueLayout.JAVA_INT, 0)), Native.errno());
            return size;
        }
    }

    public int wait(PollEvents events, Duration timeout) {
        Objects.requireNonNull(events, "events");
        MemorySegment waitHandle;
        boolean shared;
        synchronized (closeLock) {
            ensureOpen();
            if (activeWaits < 0)
                throw new ZlinkConfigException(ConfigResult.BUSY, NativeErrno.EBUSY);
            waitHandle = handle;
            shared = activeWaits++ == 0;
        }
        Arena localArena = null;
        try {
            MemorySegment nativeEvents;
            MemorySegment errorOut;
            if (shared) {
                if (!NativePollEvents.hasCapacity(waitEvents, events.capacity())) {
                    Arena grownArena = Arena.ofAuto();
                    MemorySegment grownEvents = NativePollEvents.create(grownArena,
                        Math.max(1, events.capacity()));
                    MemorySegment grownErrorOut = grownArena.allocate(ValueLayout.JAVA_INT);
                    waitArena = grownArena;
                    waitEvents = grownEvents;
                    waitErrorOut = grownErrorOut;
                }
                nativeEvents = waitEvents;
                errorOut = waitErrorOut;
            } else {
                // Core owns the concurrent wait result. Give the overlap its
                // own buffers even when Core is expected to return BUSY.
                localArena = Arena.ofConfined();
                nativeEvents = NativePollEvents.create(localArena, Math.max(1, events.capacity()));
                errorOut = localArena.allocate(ValueLayout.JAVA_INT);
            }
            int readyCount = Native.pollerWait(waitHandle, nativeEvents, events.capacity(),
                DurationConversions.toIntMillis(timeout, "timeout"), errorOut);
            for (int i = 0; i < readyCount; i++) {
                int revents = NativePollEvents.revents(nativeEvents, i);
                Integer index = socketIndexes.get(
                    NativePollEvents.socket(nativeEvents, i));
                if (index == null) {
                    continue;
                }
                PollItem item = items.get(index);
                boolean ownsCompletions = (item.events
                    & PollEventFlags.POLLCOMPLETION.mask()) != 0;
                boolean completionWake = (revents
                    & (PollEventFlags.POLLCOMPLETION.mask()
                        | PollEventFlags.POLLOUT.mask())) != 0;
                if (ownsCompletions && completionWake) {
                    int progress = InternalAccess.completionDrain(item.socket);
                    if (progress == 0) {
                        NativePollEvents.revents(nativeEvents, i,
                            revents & ~PollEventFlags.POLLCOMPLETION.mask());
                    }
                }
            }
            if (containsOnlySockets) {
                // HOT PATH: a socket-only poller cannot produce FD or timer
                // results. Keep the public result identical while avoiding
                // native fields used only by those other source kinds.
                for (int i = 0; i < readyCount; i++) {
                    POLL_EVENTS_ACCESS.markSocketEvent(events, i,
                        NativePollEvents.slot(nativeEvents, i),
                        NativePollEvents.revents(nativeEvents, i));
                }
            } else {
                for (int i = 0; i < readyCount; i++) {
                    POLL_EVENTS_ACCESS.markEvent(events, i,
                        NativePollEvents.sourceKindValue(nativeEvents, i),
                        NativePollEvents.slot(nativeEvents, i),
                        NativePollEvents.revents(nativeEvents, i),
                        NativePollEvents.fd(nativeEvents, i));
                }
            }
            POLL_EVENTS_ACCESS.markReadyCount(events, readyCount);
            return readyCount;
        } finally {
            if (localArena != null)
                localArena.close();
            synchronized (closeLock) {
                if (activeWaits > 0) {
                    activeWaits--;
                } else if (++activeWaits == 0) {
                    try {
                        destroyLocked(handle);
                    } catch (ZlinkCloseException failure) {
                        // Deferred close has already returned. Report a destroy failure
                        // as a warning and preserve this wait's result or exception.
                        System.getLogger(NativePoller.class.getName()).log(
                            System.Logger.Level.WARNING, "Deferred poller close failed",
                            failure);
                    }
                }
            }
        }
    }

    @Override
    public void close() {
        synchronized (closeLock) {
            MemorySegment current = handle;
            if (current == null || current.address() == 0 || activeWaits < 0)
                return;
            if (activeWaits > 0) {
                // Core would return BUSY during its wait. Keep the registrations
                // alive through Java event mapping and completion draining too.
                activeWaits = -activeWaits;
                return;
            }
            destroyLocked(current);
        }
    }

    private void destroyLocked(MemorySegment current) {
        int result = Native.pollerDestroy(current);
        if (result != CloseResult.OK.value())
            throw new ZlinkCloseException(CloseResult.fromValue(result), Native.errno());
        finishClosed();
    }

    private void finishClosed() {
        releaseCompletionOwners();
        handle = MemorySegment.NULL;
        items.clear();
        closeWaitArena();
    }

    private void closeWaitArena() {
        if (waitArena == null)
            return;
        waitArena = null;
        waitEvents = MemorySegment.NULL;
        waitErrorOut = MemorySegment.NULL;
    }

    private void addSocket(Socket socket, int events, long slot) {
        ensureOpen();
        Objects.requireNonNull(socket, "socket");
        validateSlot(slot);
        if (findSocket(InternalAccess.socketHandle(socket)) >= 0) {
            throw new IllegalArgumentException("socket is already registered");
        }
        PollItem item = PollItem.socket(socket,
            InternalAccess.socketHandle(socket), events, slot);
        boolean completion = (events
            & PollEventFlags.POLLCOMPLETION.mask()) != 0;
        boolean claimed = false;
        if (completion) {
            claimed = InternalAccess.completionTransferToPublic(socket, this);
        }
        int rc = Native.pollerAdd(handle,
            InternalAccess.socketHandle(socket), item.userData(), events);
        if (rc != 0) {
            if (claimed) {
                InternalAccess.completionReleasePublic(socket, this);
            }
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        }
        socketIndexes.putIfAbsent(InternalAccess.socketHandle(socket).address(), items.size());
        items.add(item);
    }

    private void addMonitor(SocketMonitor monitor, int events, long slot) {
        ensureOpen();
        Objects.requireNonNull(monitor, "monitor");
        validateSlot(slot);
        MemorySegment monitorHandle = InternalAccess.monitorHandle(monitor);
        if (findSocket(monitorHandle) >= 0) {
            throw new IllegalArgumentException("monitor is already registered");
        }
        PollItem item = PollItem.monitor(monitor, monitorHandle, events, slot);
        int rc = Native.pollerAdd(handle, monitorHandle, item.userData(), events);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), Native.errno());
        socketIndexes.put(monitorHandle.address(), items.size());
        items.add(item);
    }

    private void releaseCompletionOwners() {
        for (PollItem item : items) {
            if (item.socket != null && (item.events
                    & PollEventFlags.POLLCOMPLETION.mask()) != 0) {
                InternalAccess.completionReleasePublic(item.socket, this);
            }
        }
    }

    private void ensureOpen() {
        if (handle == null || handle.address() == 0)
            throw new IllegalStateException("poller is closed");
    }

    private static void validateSlot(long slot) {
        if (slot < 0)
            throw new IllegalArgumentException("slot must be >= 0");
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

    private int findSocket(MemorySegment socketHandle) {
        return socketIndexes.getOrDefault(socketHandle.address(), -1);
    }

    private int findFd(int fd) {
        for (int i = 0; i < items.size(); i++) {
            PollItem item = items.get(i);
            if (item.kind == PollSourceKind.FD && item.fd == fd)
                return i;
        }
        return -1;
    }

    private void removeAt(int index) {
        PollItem removed = items.remove(index);
        if (removed.socket != null && (removed.events
                & PollEventFlags.POLLCOMPLETION.mask()) != 0) {
            InternalAccess.completionReleasePublic(removed.socket, this);
        }
        if (removed.kind == PollSourceKind.SOCKET)
            socketIndexes.remove(removed.handle.address());
        refreshIndexesFrom(index);
    }

    private void refreshIndexesFrom(int start) {
        for (int i = start; i < items.size(); i++) {
            PollItem item = items.get(i);
            if (item.kind != PollSourceKind.SOCKET)
                continue;
            socketIndexes.put(item.handle.address(), i);
        }
    }

    private int findZlinkTimer(MemorySegment timerHandle) {
        for (int i = 0; i < items.size(); i++) {
            PollItem item = items.get(i);
            if (item.kind == PollSourceKind.TIMER
                && item.handle.address() == timerHandle.address()) {
                return i;
            }
        }
        return -1;
    }

    private static final class PollItem {
        private final PollSourceKind kind;
        private final MemorySegment handle;
        private final Socket socket;
        // Keep the source alive while Core holds its borrowed native handle.
        private final SocketMonitor monitor;
        private final int fd;
        private int events;
        private final long slot;
        private PollItem(PollSourceKind kind, Socket socket,
                         SocketMonitor monitor, MemorySegment handle, int fd,
                         int events, long slot) {
            this.kind = kind;
            this.socket = socket;
            this.monitor = monitor;
            this.handle = handle;
            this.fd = fd;
            this.events = events;
            this.slot = slot;
        }

        static PollItem socket(Socket socket, MemorySegment handle,
                               int events, long slot) {
            return new PollItem(PollSourceKind.SOCKET, socket, null, handle, 0,
                events, slot);
        }

        static PollItem monitor(SocketMonitor monitor, MemorySegment handle,
                                int events, long slot) {
            return new PollItem(PollSourceKind.SOCKET, null, monitor, handle, 0,
                events, slot);
        }

        static PollItem fd(int fd, int events, long slot) {
            return new PollItem(PollSourceKind.FD, null, null,
                MemorySegment.NULL, fd, events, slot);
        }

        static PollItem timer(MemorySegment handle, long slot) {
            return new PollItem(PollSourceKind.TIMER, null, null, handle, 0, 0,
                slot);
        }

        MemorySegment userData() {
            return MemorySegment.ofAddress(slot);
        }
    }
}
