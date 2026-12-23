package systems.zlink.framework.testsupport;

import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreLifetime;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Holds every virtual-thread carrier of a child JVM and reports, as {@code KEY=value} lines, what a
 * host stop does meanwhile. The child owns the carriers, so they cannot reach another test.
 */
public final class ZLinkBlockedCarriers {
    public static final int CARRIERS = 2;

    /** Carriers stay held this long after the deadline. */
    public static final Duration HOLD = Duration.ofSeconds(3);

    private static final Duration CHILD_LIMIT = Duration.ofSeconds(90);

    /** The two threads of the host stop owner. */
    private static final List<String> STOP_THREADS =
            List.of("zlink-host-deadline", "zlink-host-stop");

    private static volatile boolean released;

    private ZLinkBlockedCarriers() {}

    /** Options of a child JVM with {@link #CARRIERS} carriers, for {@link ChildJvm}. */
    public static List<String> jvmOptions() {
        return List.of(
                "-Djdk.virtualThreadScheduler.parallelism=" + CARRIERS,
                "-Djdk.virtualThreadScheduler.maxPoolSize=" + CARRIERS);
    }

    /** The {@code KEY=value} lines of a child. */
    public static Map<String, String> reports(String log) {
        return log.lines()
                .filter(line -> line.matches("[A-Z_]+=\\S*"))
                .map(line -> line.split("=", 2))
                .collect(
                        Collectors.toMap(pair -> pair[0], pair -> pair[1], (first, last) -> first));
    }

    /** Runs a child's work and ends its JVM, also when a host thread would keep it alive. */
    public static void runAndExit(Callable<Void> work) {
        Thread.ofPlatform()
                .daemon()
                .start(
                        () -> {
                            try {
                                Thread.sleep(CHILD_LIMIT);
                            } catch (InterruptedException ignored) {
                                return;
                            }
                            Runtime.getRuntime().halt(3);
                        });
        try {
            work.call();
        } catch (Throwable failure) {
            failure.printStackTrace();
            Runtime.getRuntime().halt(1);
        }
        System.exit(0);
    }

    /**
     * Holds every carrier until {@link #release()}. A native call keeps its carrier; a sleep inside
     * {@code synchronized} releases it since JDK 24 (JEP 491).
     */
    public static void hold() throws InterruptedException {
        Runnable keep = nativeSleep();
        var occupied = new CountDownLatch(CARRIERS);
        for (int i = 0; i < CARRIERS; i++) {
            Thread.ofVirtual()
                    .name("carrier-holder-", i)
                    .start(
                            () -> {
                                occupied.countDown();
                                while (!released) keep.run();
                            });
        }
        occupied.await();
        var sentinel = new CountDownLatch(1);
        Thread.startVirtualThread(sentinel::countDown);
        if (sentinel.await(300, TimeUnit.MILLISECONDS))
            throw new AssertionError("a carrier is still free");
    }

    public static void release() {
        released = true;
    }

    /**
     * Runs {@code stop} on a platform thread, as a JVM shutdown hook does, and reports: when the
     * Stores expired and the reply wait ended, when the call returned, when the carriers were
     * released, the result, and the stop threads left behind.
     */
    public static void reportStop(
            ZLinkFrameworkRegistration registration,
            Duration deadline,
            boolean held,
            BooleanSupplier replyWaitEnded,
            Supplier<CompletionStage<ZLinkFrameworkTerminationResult>> stop)
            throws Exception {
        var storesExpired = storeExpiry(registration);
        long started = System.nanoTime();
        var result = new CompletableFuture<ZLinkFrameworkTerminationResult>();
        Thread.ofPlatform()
                .daemon()
                .name("stop-caller")
                .start(
                        () -> {
                            var stopping = stop.get();
                            report("RETURNED_MS", elapsedMillis(started));
                            stopping.whenComplete(
                                    (terminal, failure) -> {
                                        if (failure == null) result.complete(terminal);
                                        else result.completeExceptionally(failure);
                                    });
                        });
        long releaseAt = deadline.plus(HOLD).toMillis();
        boolean expiryReported = false;
        boolean replyWaitReported = false;
        while (!result.isDone() && elapsedMillis(started) < releaseAt) {
            if (!replyWaitReported && replyWaitEnded.getAsBoolean()) {
                report("REPLY_WAIT_ENDED_MS", elapsedMillis(started));
                replyWaitReported = true;
            }
            // Probing a Store call at the deadline itself could be handed off and change the
            // reason.
            if (!expiryReported
                    && elapsedMillis(started) > deadline.toMillis() + 200
                    && storesExpired.getAsBoolean()) {
                report("STORES_EXPIRED_MS", elapsedMillis(started));
                expiryReported = true;
            }
            Thread.sleep(10);
        }
        if (held) report("RELEASED_MS", elapsedMillis(started));
        release();
        var terminal = result.get(30, TimeUnit.SECONDS);
        report("RESULT", terminal.outcome() + "/" + terminal.reason());
        report("ELAPSED_MS", elapsedMillis(started));
        report("THREADS_LEFT", stopThreadsLeft());
    }

    /** Reports whether the host already handed off its Store calls. */
    public static BooleanSupplier storeExpiry(ZLinkFrameworkRegistration registration) {
        ZLinkStoreLifetime lifetime = registration.locations().lifetime(new Object());
        return () ->
                lifetime.submit(null, ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .isCompletedExceptionally();
    }

    /** Counts the stop threads still alive two seconds after the result. */
    public static long stopThreadsLeft() throws InterruptedException {
        long left = 0;
        for (int attempt = 0; attempt < 200; attempt++) {
            left =
                    Thread.getAllStackTraces().keySet().stream()
                            .filter(thread -> STOP_THREADS.contains(thread.getName()))
                            .count();
            if (left == 0) return 0;
            Thread.sleep(10);
        }
        return left;
    }

    public static void report(String key, Object value) {
        System.out.println(key + "=" + value);
        System.out.flush();
    }

    private static long elapsedMillis(long started) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    }

    private static Runnable nativeSleep() {
        var linker = Linker.nativeLinker();
        var sleep = linker.defaultLookup().find("usleep");
        // Windows has no usleep. A loop that never parks also keeps its carrier.
        if (sleep.isEmpty()) return Thread::onSpinWait;
        MethodHandle usleep =
                linker.downcallHandle(
                        sleep.get(),
                        FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
        return () -> {
            try {
                int ignored = (int) usleep.invokeExact(10_000);
            } catch (Throwable failure) {
                throw new AssertionError(failure);
            }
        };
    }
}
