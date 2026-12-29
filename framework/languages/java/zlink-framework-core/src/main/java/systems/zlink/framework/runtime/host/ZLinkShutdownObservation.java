package systems.zlink.framework.runtime.host;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** A single deadline snapshot and one record for each interval with application work left. */
final class ZLinkShutdownObservation implements AutoCloseable {
    private final ScheduledExecutorService timer;
    private final Consumer<List<String>> collect;
    private final Consumer<String> report;

    ZLinkShutdownObservation(
            ScheduledExecutorService timer,
            Consumer<List<String>> collect,
            Consumer<String> report) {
        this.timer = timer;
        this.collect = collect;
        this.report = report;
        observe();
    }

    private void observe() {
        var items = new ArrayList<String>();
        try {
            collect.accept(items);
            if (!items.isEmpty()) report.accept(String.join(", ", items));
        } catch (RuntimeException ignored) {
            // Owner retirement and logging failures must not affect shutdown.
        }
        synchronized (this) {
            if (!timer.isShutdown()) timer.schedule(this::observe, 30, TimeUnit.SECONDS);
        }
    }

    @Override
    public synchronized void close() {
        timer.shutdownNow();
    }
}
