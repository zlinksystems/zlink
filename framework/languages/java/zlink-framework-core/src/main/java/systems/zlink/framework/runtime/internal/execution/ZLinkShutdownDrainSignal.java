package systems.zlink.framework.runtime.internal.execution;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Unregisterable one-shot shutdown drain signal that avoids retaining completed request callbacks
 * on host-lifetime futures.
 */
public final class ZLinkShutdownDrainSignal {
    private static final Runnable NOOP = () -> {};

    private static final class Entry {
        final Runnable listener;

        Entry(Runnable listener) {
            this.listener = listener;
        }
    }

    private final Set<Entry> listeners = ConcurrentHashMap.newKeySet();
    private volatile boolean draining;

    public boolean isDraining() {
        return draining;
    }

    public int registeredCount() {
        return listeners.size();
    }

    /**
     * Registers {@code listener} to run when drain starts, or runs it immediately if drain has
     * already started. The returned handle unregisters the listener and is safe to invoke multiple
     * times.
     */
    public Runnable register(Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        if (draining) {
            listener.run();
            return NOOP;
        }
        Entry entry = new Entry(listener);
        listeners.add(entry);
        if (draining) {
            if (listeners.remove(entry)) {
                entry.listener.run();
            }
            return NOOP;
        }
        return () -> listeners.remove(entry);
    }

    /** Marks drain started and invokes each currently registered listener at most once. */
    public void beginDrain() {
        draining = true;
        var iterator = listeners.iterator();
        while (iterator.hasNext()) {
            Entry entry = iterator.next();
            if (listeners.remove(entry)) {
                entry.listener.run();
            }
        }
    }
}
