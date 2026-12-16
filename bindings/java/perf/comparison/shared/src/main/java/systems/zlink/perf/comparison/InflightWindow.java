package systems.zlink.perf.comparison;

import java.util.Map;

/**
 * Tracks logical operations at the submission and terminal boundaries within one measurement
 * window.
 */
final class InflightWindow {
    private final long start;
    private final long end;
    private int current;
    private int peak;
    private double area;

    InflightWindow(long start, long end) {
        this.start = start;
        this.end = end;
    }

    void change(int delta, long now) {
        if (now >= start) {
            peak = Math.max(peak, current);
            if (now < end) peak = Math.max(peak, current + delta);
        }
        // Each transition contributes its depth change over the window remaining.
        area += delta * (double) (end - Math.clamp(now, start, end));
        current += delta;
    }

    int peak() {
        return peak;
    }

    Map<String, Object> metrics() {
        return Map.of(
                "load.inflight.max",
                Integer.toString(peak),
                "load.inflight.mean",
                area / (end - start));
    }
}
