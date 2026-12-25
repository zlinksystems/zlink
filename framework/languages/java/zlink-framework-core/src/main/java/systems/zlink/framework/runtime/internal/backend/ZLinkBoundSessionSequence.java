package systems.zlink.framework.runtime.internal.backend;

import java.util.concurrent.atomic.AtomicLong;

/** The last Session sequence accepted for one binding (02-session-actor-binding.ko.md:256-260). */
public final class ZLinkBoundSessionSequence {
    private final AtomicLong last = new AtomicLong();

    /** Accepts only a sequence larger than every sequence accepted before. */
    public boolean accept(long sequence) {
        long current;
        do {
            current = last.get();
            if (sequence <= current) {
                return false;
            }
        } while (!last.compareAndSet(current, sequence));
        return true;
    }
}
