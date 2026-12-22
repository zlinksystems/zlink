/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.eventing;

import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.eventing.ZlinkTimer;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.Native;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.time.Duration;
import java.util.Objects;

public final class NativeTimer implements ZlinkTimer {
    private final boolean ownsHandle;
    private volatile MemorySegment handle;
    // Core forbids concurrent start/stop/recv/destroy on the same timer handle.
    // closeLock serializes start/stop/close directly and tracks in-flight recv
    // calls via activeOps so close() waits for them before calling destroy.
    private final Object closeLock = new Object();
    private boolean closing;
    private int activeOps;

    static {
        InternalAccess.register(
                (InternalAccess.TimerAccess)
                        new InternalAccess.TimerAccess() {
                            @Override
                            public MemorySegment handle(ZlinkTimer timer) {
                                return ((NativeTimer) timer).handle();
                            }

                            @Override
                            public ZlinkTimer fromBorrowedHandle(MemorySegment handle) {
                                return NativeTimer.fromBorrowedHandle(handle);
                            }
                        });
    }

    public static ZlinkTimer create() {
        return new NativeTimer();
    }

    NativeTimer() {
        this(Native.timerNew(), true);
    }

    private NativeTimer(MemorySegment handle, boolean ownsHandle) {
        this.handle = handle;
        this.ownsHandle = ownsHandle;
        if (handle == null || handle.address() == 0) {
            throw new ZlinkConfigException(ConfigResult.INVALID_HANDLE);
        }
    }

    static ZlinkTimer fromBorrowedHandle(MemorySegment handle) {
        return new NativeTimer(handle, false);
    }

    MemorySegment handle() {
        synchronized (closeLock) {
            ensureOpenLocked();
            return handle;
        }
    }

    public void start(Duration interval, long repeatCount) {
        startNanos(toNanos(interval, "interval"), repeatCount);
    }

    void startNanos(long intervalNs, long repeatCount) {
        int rc;
        synchronized (closeLock) {
            ensureOpenLocked();
            rc = Native.timerStart(handle, intervalNs, repeatCount);
        }
        if (rc != 0) {
            throw new ZlinkConfigException(ConfigResult.INVALID_ARGUMENT);
        }
    }

    public void stop() {
        int rc;
        synchronized (closeLock) {
            ensureOpenLocked();
            rc = Native.timerStop(handle);
        }
        if (rc != 0) {
            throw new ZlinkConfigException(ConfigResult.INVALID_HANDLE);
        }
    }

    public long recv() {
        MemorySegment timerHandle;
        synchronized (closeLock) {
            ensureOpenLocked();
            activeOps++;
            timerHandle = handle;
        }
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment fireCount = arena.allocate(ValueLayout.JAVA_LONG);
            int rc = Native.timerRecv(timerHandle, fireCount);
            if (rc == 0) {
                return fireCount.get(ValueLayout.JAVA_LONG, 0);
            }
            throw new ZlinkRecvException(RecvResult.NO_DATA);
        } finally {
            synchronized (closeLock) {
                activeOps--;
                closeLock.notifyAll();
            }
        }
    }

    private static long toNanos(Duration duration, String name) {
        Objects.requireNonNull(duration, name);
        try {
            return duration.toNanos();
        } catch (ArithmeticException ex) {
            throw new IllegalArgumentException(name + " is too large", ex);
        }
    }

    @Override
    public void close() {
        boolean interrupted = false;
        try {
            synchronized (closeLock) {
                if (isNull(handle)) {
                    return;
                }
                closing = true;
                if (activeOps > 0) {
                    Native.timerStop(handle);
                    while (activeOps > 0) {
                        try {
                            closeLock.wait();
                        } catch (InterruptedException ex) {
                            interrupted = true;
                        }
                    }
                    if (isNull(handle)) {
                        return;
                    }
                }
                if (ownsHandle) {
                    int result = Native.timerDestroy(handle);
                    if (result != CloseResult.OK.value()) {
                        closing = false;
                        closeLock.notifyAll();
                        throw new ZlinkCloseException(
                                CloseResult.fromValue(result), Native.errno());
                    }
                }
                handle = MemorySegment.NULL;
                closeLock.notifyAll();
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void ensureOpenLocked() {
        if (closing || isNull(handle)) {
            throw new IllegalStateException("timer is closed");
        }
    }

    private static boolean isNull(MemorySegment segment) {
        return segment == null || segment.address() == 0;
    }
}
