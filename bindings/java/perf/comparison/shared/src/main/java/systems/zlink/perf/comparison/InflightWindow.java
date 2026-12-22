package systems.zlink.perf.comparison;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Tracks logical operations at the submission and terminal boundaries within one measurement
 * window without locking.
 */
final class InflightWindow {
    private final long start;
    private final long end;
    private final AtomicInteger current = new AtomicInteger();
    private final AtomicInteger peak = new AtomicInteger();
    private final LongAdder area = new LongAdder();

    InflightWindow(long start, long end) {
        this.start = start;
        this.end = end;
    }

    void begin(long issued) {
        int depth = current.incrementAndGet();
        if (issued >= start && issued < end) {
            int observed = peak.get();
            while (depth > observed && !peak.compareAndSet(observed, depth)) {
                observed = peak.get();
            }
        }
    }

    void complete(long issued, long terminal) {
        // Each operation contributes the time it stayed in flight inside [start, end).
        long from = Math.clamp(issued, start, end);
        long to = Math.clamp(terminal, start, end);
        if (to > from) {
            area.add(to - from);
        }
        current.decrementAndGet();
    }

    int peak() {
        return peak.get();
    }

    Map<String, Object> metrics() {
        return Map.of(
                "load.inflight.max",
                Integer.toString(peak.get()),
                "load.inflight.mean",
                area.sum() / (double) (end - start));
    }
}
