package systems.zlink.framework.locations.contract;

import java.util.concurrent.TimeUnit;

/** Tracks open transports for one Store fixture. */
public final class StoreTestTransport {
    static final long WAIT_SECONDS = 8;

    private int registered;
    private int open;

    public synchronized void opened() {
        registered++;
        open++;
    }

    public synchronized void closed() {
        if (--open == 0) notifyAll();
    }

    public synchronized void awaitClosed() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (registered == 0 || open != 0) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw new AssertionError(
                        "The Store registered "
                                + registered
                                + " test transports, "
                                + open
                                + " still open");
            }
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
    }
}
