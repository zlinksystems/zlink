package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.PollSourceKind;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.eventing.ZlinkTimer;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Owns the public zlink Poller used to guard one Framework socket receive.
 *
 * <p>The Framework asks this object whether the socket is readable before it calls the socket's
 * public receive method. The poller and its reusable event storage remain binding-owned, so receive
 * loops do not know binding details.
 */
final class ZLinkJavaSocketReceivePoller implements AutoCloseable {
    private static final long SOCKET_SLOT = 1L;
    private static final long WAKE_SLOT = 2L;
    private static final long MONITOR_SLOT = 3L;
    private static final Duration WAKE_INTERVAL = Duration.ofNanos(1);
    private static final long WAKE_FIRE_COUNT = 1;
    static final int READABLE = 1;
    static final int ROUTE_CHANGED = 2;
    static final int OWNER_WAKE = 4;
    static final int CONNECTION_CHANGED = 8;
    static final int MONITOR_READY = 16;

    private final Socket socket;
    private final Poller poller;
    // Null until the owner needs a wake. Written before registration.
    private volatile ZlinkTimer wakeTimer;
    private final boolean ownsCompletionQueue;
    private final boolean observesRoutes;
    private final boolean observesConnections;
    private final PollEvents events;
    // Serializes wakeTimer access between signal/prepareManagementWait and close.
    // Lock order is always this -> wakeLock; never acquire this while holding wakeLock.
    private final Object wakeLock = new Object();
    private SocketMonitor attachedMonitor;
    private boolean monitorRegistered;
    private boolean readableEnabled = true;
    private boolean sendReadyEnabled = true;
    // The last wait reported POLLOUT. The receive owner writes and reads it.
    private boolean sendReady;
    // The last wait reported MONITOR_SLOT POLLIN. The receive owner writes and reads it.
    private boolean monitorReady;
    private volatile boolean registered;
    private volatile boolean closed;
    // Last physical timer registration; null means an explicit owner notification is pending.
    // The logical deadline remains owned by the management registry.
    private volatile Long scheduledManagementDeadline = ZLinkServiceLivenessRegistry.NO_DEADLINE;

    ZLinkJavaSocketReceivePoller(Socket socket) {
        this(socket, true, false);
    }

    ZLinkJavaSocketReceivePoller(Socket socket, boolean ownsCompletionQueue) {
        this(socket, ownsCompletionQueue, false);
    }

    static ZLinkJavaSocketReceivePoller wakeable(Socket socket) {
        return new ZLinkJavaSocketReceivePoller(
                socket, true, false, false, Zlink::createPoller, Zlink::createTimer);
    }

    static ZLinkJavaSocketReceivePoller wakeableWithConnections(Socket socket) {
        return new ZLinkJavaSocketReceivePoller(
                socket, true, false, true, Zlink::createPoller, Zlink::createTimer);
    }

    /**
     * {@code observesRoutes} also waits for ROUTER {@code POLLROUTE}. That readiness stays set
     * until a routes snapshot succeeds (Core ROUTER §10.1), so only the socket's one route observer
     * may request it.
     */
    ZLinkJavaSocketReceivePoller(
            Socket socket, boolean ownsCompletionQueue, boolean observesRoutes) {
        this(
                socket,
                ownsCompletionQueue,
                observesRoutes,
                observesRoutes,
                Zlink::createPoller,
                observesRoutes ? Zlink::createTimer : () -> null);
    }

    ZLinkJavaSocketReceivePoller(
            Socket socket,
            boolean ownsCompletionQueue,
            boolean observesRoutes,
            Supplier<Poller> pollerFactory,
            Supplier<ZlinkTimer> wakeTimerFactory) {
        this(
                socket,
                ownsCompletionQueue,
                observesRoutes,
                observesRoutes,
                pollerFactory,
                wakeTimerFactory);
    }

    ZLinkJavaSocketReceivePoller(
            Socket socket,
            boolean ownsCompletionQueue,
            boolean observesRoutes,
            boolean observesConnections,
            Supplier<Poller> pollerFactory,
            Supplier<ZlinkTimer> wakeTimerFactory) {
        Objects.requireNonNull(socket, "socket");
        this.socket = socket;
        this.ownsCompletionQueue = ownsCompletionQueue;
        this.observesRoutes = observesRoutes;
        this.observesConnections = observesConnections;
        this.poller = Objects.requireNonNull(pollerFactory.get(), "poller");
        ZlinkTimer timer = null;
        boolean accepted = false;
        try {
            timer = wakeTimerFactory.get();
            events = new PollEvents(3);
            this.wakeTimer = timer;
            accepted = true;
        } finally {
            if (!accepted) {
                try {
                    if (timer != null) timer.close();
                } finally {
                    this.poller.close();
                }
            }
        }
    }

    synchronized void attachMonitor(SocketMonitor monitor) {
        Objects.requireNonNull(monitor, "monitor");
        if (closed || attachedMonitor != null) {
            return;
        }
        attachedMonitor = monitor;
        if (registered && !monitorRegistered) {
            poller.add(monitor, MONITOR_SLOT, PollEventFlags.POLLIN);
            monitorRegistered = true;
        }
    }

    /** Lets {@link #signal} end a wait. Called before the socket is registered. */
    synchronized void enableOwnerWake() {
        if (closed || registered || wakeTimer != null) {
            return;
        }
        wakeTimer = Zlink.createTimer();
    }

    boolean sendReady() {
        return sendReady;
    }

    boolean monitorReady() {
        return monitorReady;
    }

    synchronized void setReadableEnabled(boolean enabled) {
        if (closed || this.readableEnabled == enabled) {
            return;
        }
        this.readableEnabled = enabled;
        if (!registered) {
            return;
        }
        poller.modify(socket, socketEventsFor(enabled));
    }

    /** Applies to a socket that polls for send space only for its own submits. */
    synchronized void setSendReadyEnabled(boolean enabled) {
        if (closed || sendReadyEnabled == enabled) {
            return;
        }
        sendReadyEnabled = enabled;
        if (registered) {
            poller.modify(socket, socketEventsFor(readableEnabled));
        }
    }

    private PollEventFlags[] socketEventsFor(boolean includeReadable) {
        if (observesRoutes) {
            return includeReadable
                    ? new PollEventFlags[] {
                        PollEventFlags.POLLIN,
                        PollEventFlags.POLLOUT,
                        PollEventFlags.POLLCOMPLETION,
                        PollEventFlags.POLLROUTE,
                        PollEventFlags.POLLCONNECT
                    }
                    : new PollEventFlags[] {
                        PollEventFlags.POLLOUT,
                        PollEventFlags.POLLCOMPLETION,
                        PollEventFlags.POLLROUTE,
                        PollEventFlags.POLLCONNECT
                    };
        }
        if (observesConnections && ownsCompletionQueue) {
            return includeReadable
                    ? new PollEventFlags[] {
                        PollEventFlags.POLLIN,
                        PollEventFlags.POLLOUT,
                        PollEventFlags.POLLCOMPLETION,
                        PollEventFlags.POLLCONNECT
                    }
                    : new PollEventFlags[] {
                        PollEventFlags.POLLOUT,
                        PollEventFlags.POLLCOMPLETION,
                        PollEventFlags.POLLCONNECT
                    };
        }
        if (ownsCompletionQueue && !sendReadyEnabled) {
            return includeReadable
                    ? new PollEventFlags[] {PollEventFlags.POLLIN, PollEventFlags.POLLCOMPLETION}
                    : new PollEventFlags[] {PollEventFlags.POLLCOMPLETION};
        }
        if (ownsCompletionQueue) {
            return includeReadable
                    ? new PollEventFlags[] {
                        PollEventFlags.POLLIN, PollEventFlags.POLLOUT, PollEventFlags.POLLCOMPLETION
                    }
                    : new PollEventFlags[] {PollEventFlags.POLLOUT, PollEventFlags.POLLCOMPLETION};
        }
        return includeReadable
                ? new PollEventFlags[] {PollEventFlags.POLLIN}
                : new PollEventFlags[0];
    }

    void ensureRegistered() {
        if (registered) {
            return;
        }
        synchronized (this) {
            if (closed || registered) {
                return;
            }
            // Framework creates the wrapper before it applies routing options
            // and calls bind/connect. Register the fully configured socket when
            // the receive owner first needs readiness. For socket kinds that
            // support it, the binding owns async DONTWAIT retry and completion
            // draining on this public poller.
            poller.add(socket, SOCKET_SLOT, socketEventsFor(readableEnabled));
            if (wakeTimer != null) poller.add(wakeTimer, WAKE_SLOT);
            if (attachedMonitor != null && !monitorRegistered) {
                poller.add(attachedMonitor, MONITOR_SLOT, PollEventFlags.POLLIN);
                monitorRegistered = true;
            }
            registered = true;
        }
    }

    synchronized boolean waitForReadable(Duration timeout) {
        return (waitForReady(timeout) & (READABLE | MONITOR_READY)) != 0;
    }

    /** Waits once and returns the {@link #READABLE} and {@link #ROUTE_CHANGED} bits it reported. */
    synchronized int waitForReady(Duration timeout) {
        int ready = waitForOwnerReady(timeout);
        if ((ready & OWNER_WAKE) != 0) consumeOwnerWake();
        return ready & ~OWNER_WAKE;
    }

    synchronized int waitForOwnerReady(Duration timeout) {
        if (closed) {
            return 0;
        }
        ensureRegistered();
        int count = poller.wait(events, timeout);
        int ready = 0;
        sendReady = false;
        monitorReady = false;
        for (int index = 0; index < count; index++) {
            if (events.sourceKind(index) == PollSourceKind.TIMER
                    && events.slot(index) == WAKE_SLOT) {
                ready |= OWNER_WAKE;
                continue;
            }
            if (events.sourceKind(index) == PollSourceKind.SOCKET
                    && events.slot(index) == MONITOR_SLOT) {
                monitorReady = true;
                ready |= MONITOR_READY;
                continue;
            }
            if (events.sourceKind(index) != PollSourceKind.SOCKET
                    || events.slot(index) != SOCKET_SLOT) {
                continue;
            }
            if (isReadable(events, index)) {
                ready |= READABLE;
            }
            sendReady = events.hasEvent(index, PollEventFlags.POLLOUT);
            if (observesRoutes && events.hasEvent(index, PollEventFlags.POLLROUTE)) {
                ready |= ROUTE_CHANGED;
            }
            if (observesConnections && events.hasEvent(index, PollEventFlags.POLLCONNECT)) {
                ready |= CONNECTION_CHANGED;
            }
        }
        return ready;
    }

    // The port's existing state lane and close claim serialize producers with disposal.
    // Do not acquire this monitor: the receive owner holds it during native wait.
    void signal() {
        synchronized (wakeLock) {
            if (closed || wakeTimer == null) {
                return;
            }
            wakeTimer.start(WAKE_INTERVAL, WAKE_FIRE_COUNT);
            scheduledManagementDeadline = null;
        }
    }

    // The port invokes preparation and consumption on its existing state lane, alongside signal.
    void prepareManagementWait(long deadline, long now) {
        ensureRegistered();
        synchronized (wakeLock) {
            if (closed || wakeTimer == null) {
                return;
            }
            if (scheduledManagementDeadline == null || scheduledManagementDeadline == deadline) {
                return;
            }
            if (deadline == ZLinkServiceLivenessRegistry.NO_DEADLINE) wakeTimer.stop();
            else
                wakeTimer.start(
                        Duration.ofNanos(Math.max(WAKE_INTERVAL.toNanos(), deadline - now)),
                        WAKE_FIRE_COUNT);
            scheduledManagementDeadline = deadline;
        }
    }

    void consumeOwnerWake() {
        wakeTimer.recv();
        if (scheduledManagementDeadline == null)
            scheduledManagementDeadline = ZLinkServiceLivenessRegistry.NO_DEADLINE;
    }

    private static boolean isReadable(PollEvents events, int index) {
        // A socket close or exceptional receive condition is still a receive
        // wake-up. The caller performs the public recv and owns the resulting
        // peer/error handling, matching the .NET poller contract.
        return events.hasEvent(index, PollEventFlags.POLLIN)
                || events.hasEvent(index, PollEventFlags.POLLERR)
                || events.hasEvent(index, PollEventFlags.POLLPRI);
    }

    @Override
    public void close() {
        signal();
        synchronized (this) {
            if (closed) return;
            synchronized (wakeLock) {
                closed = true;
            }
            boolean completed = false;
            try {
                poller.close();
                synchronized (wakeLock) {
                    if (wakeTimer != null) wakeTimer.close();
                }
                completed = true;
            } finally {
                if (!completed) {
                    synchronized (wakeLock) {
                        closed = false;
                    }
                }
            }
        }
    }
}
