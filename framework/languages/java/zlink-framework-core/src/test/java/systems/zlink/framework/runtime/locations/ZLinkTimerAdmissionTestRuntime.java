package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Location runtimes whose clock moves by hand and whose scheduled tasks never run by themselves.
 */
public final class ZLinkTimerAdmissionTestRuntime {
    public static final Duration RENEW_INTERVAL = Duration.ofSeconds(5);
    public static final Duration RENEW_TIMEOUT = Duration.ofSeconds(3);

    /** Location runtime §5.1 rule 4 closes a host that started no renewal for this long. */
    public static final Duration STALL = stallOf(RENEW_INTERVAL, RENEW_TIMEOUT);

    private ZLinkTimerAdmissionTestRuntime() {}

    public static Duration stallOf(Duration renewInterval, Duration renewTimeout) {
        return renewInterval.plus(renewTimeout).plusNanos(1);
    }

    /** Lets {@link #STALL} pass without a renewal, which closes the host until the next one. */
    public static void stall(ZLinkLocationRuntime runtime, AtomicLong now) {
        now.addAndGet(STALL.toNanos());
        latch(runtime);
    }

    /**
     * Judges the time that has passed, as the scheduled judgment would, and returns after the
     * runtime has carried the decision out.
     */
    public static void latch(ZLinkLocationRuntime runtime) {
        runtime.isOwnerAdmissionOpen();
        runtime.stateLane.runAsync(() -> null).toCompletableFuture().join();
    }

    public static ZLinkLocationRuntime createWithManualHeartbeat(
            ZLinkRegisteredLocationStores stores,
            Duration ttl,
            Duration interval,
            Duration timeout,
            AtomicLong now) {
        return new ZLinkLocationRuntime(
                stores,
                "owner-admission-test",
                ttl,
                interval,
                timeout,
                now::get,
                new ZLinkLocationFirstHeartbeatTest.RecordingScheduler());
    }

    public static ZLinkLocationRuntime createWithClock(String owner, LongSupplier clock) {
        return new ZLinkLocationRuntime(
                ZLinkRegisteredLocationStores.fromUnified(new ZLinkInMemoryLocationRepository()),
                owner,
                Duration.ofSeconds(30),
                RENEW_INTERVAL,
                RENEW_TIMEOUT,
                clock,
                new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                new ZLinkStateLane(Runnable::run));
    }

    public static ZLinkLocationRuntime create(AtomicLong now) {
        return new ZLinkLocationRuntime(
                ZLinkRegisteredLocationStores.fromUnified(new ZLinkInMemoryLocationRepository()),
                "timer-owner",
                Duration.ofSeconds(30),
                RENEW_INTERVAL,
                RENEW_TIMEOUT,
                now::get,
                new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                new ZLinkStateLane(Runnable::run));
    }
}
