package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.streams.ManualScheduledExecutor;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

class ZLinkShutdownObservationTest {
    @Test
    void hostRelocationSection14() {
        var clock = new AtomicLong();
        var timer = new ManualScheduledExecutor(clock::get);
        var records = new ArrayList<String>();
        var pending = new ArrayList<>(List.of("one", "two"));
        try (var observation =
                new ZLinkShutdownObservation(timer, items -> items.addAll(pending), records::add)) {
            assertEquals(List.of("one, two"), records);
            clock.set(TimeUnit.SECONDS.toNanos(29));
            timer.runDueCommands();
            assertEquals(1, records.size());
            pending.removeFirst();
            clock.set(TimeUnit.SECONDS.toNanos(30));
            timer.runDueCommands();
            assertEquals(List.of("one, two", "two"), records);
            pending.clear();
            clock.set(TimeUnit.SECONDS.toNanos(60));
            timer.runDueCommands();
            assertEquals(2, records.size());
        }
    }
}
