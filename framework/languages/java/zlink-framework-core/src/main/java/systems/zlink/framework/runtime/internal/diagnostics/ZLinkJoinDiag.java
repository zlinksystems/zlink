package systems.zlink.framework.runtime.internal.diagnostics;

import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Temporary in-memory timeline buffer for diagnosing deferred Actor Join and reply relay paths. */
public final class ZLinkJoinDiag {
    private static final int MAX_ENTRIES = 1024;
    private static final ThreadMXBean THREAD_MX = ManagementFactory.getThreadMXBean();
    private static final AtomicLong START_NANOS = new AtomicLong(System.nanoTime());
    private static final ConcurrentLinkedDeque<String> ENTRIES = new ConcurrentLinkedDeque<>();
    private static final ConcurrentHashMap<String, String> PUMP_STATE = new ConcurrentHashMap<>();
    private static final AtomicInteger COUNT = new AtomicInteger();

    private ZLinkJoinDiag() {}

    public static void reset() {
        ENTRIES.clear();
        PUMP_STATE.clear();
        COUNT.set(0);
        START_NANOS.set(System.nanoTime());
    }

    public static long elapsedMicros() {
        return (System.nanoTime() - START_NANOS.get()) / 1_000L;
    }

    public static double elapsedMs() {
        return elapsedMicros() / 1000.0;
    }

    public static double threadCpuMs(long threadId) {
        try {
            if (!THREAD_MX.isThreadCpuTimeSupported() || !THREAD_MX.isThreadCpuTimeEnabled()) {
                return -1.0;
            }
            long nanos = THREAD_MX.getThreadCpuTime(threadId);
            return nanos < 0 ? -1.0 : nanos / 1_000_000.0;
        } catch (UnsupportedOperationException | SecurityException ignored) {
            return -1.0;
        }
    }

    public static double currentThreadCpuMs() {
        return threadCpuMs(Thread.currentThread().threadId());
    }

    public static void record(String stage, String detail) {
        long elapsedMicros = elapsedMicros();
        String threadLabel = threadLabel(Thread.currentThread());
        ENTRIES.addLast(
                String.format(
                        "%8.3fms [%s] %s %s", elapsedMicros / 1000.0, threadLabel, stage, detail));
        if (COUNT.incrementAndGet() > MAX_ENTRIES) {
            ENTRIES.pollFirst();
            COUNT.decrementAndGet();
        }
    }

    public static void recordPump(String node, String detail) {
        if (node == null || node.isEmpty()) node = "unknown";
        String threadLabel = threadLabel(Thread.currentThread());
        long tid = Thread.currentThread().threadId();
        PUMP_STATE.put(
                node + "#" + tid,
                String.format(
                        "%8.3fms [%s tid=%d cpuMs=%.2f] %s",
                        elapsedMs(), threadLabel, tid, currentThreadCpuMs(), detail));
    }

    private static String threadLabel(Thread thread) {
        String name = thread.getName();
        return name.isEmpty() ? "vt-" + thread.threadId() : name;
    }

    public static String describeError(Throwable error) {
        if (error == null) return "none";
        return error.getClass().getSimpleName() + ": " + error.getMessage();
    }

    public static void dump(PrintStream out, String header, Throwable failure) {
        out.println("=== ZLINK_JOIN_DIAG BEGIN: " + header + " ===");
        out.println(String.format("dumpAtMs=%.3f", elapsedMs()));
        if (failure != null) {
            out.println("failure=" + describeError(failure));
            StackTraceElement[] trace = failure.getStackTrace();
            int traceLimit = Math.min(trace.length, 25);
            for (int i = 0; i < traceLimit; i++) {
                out.println("    at " + trace[i]);
            }
        }
        out.println("--- ZLINK_JOIN_DIAG PUMPS ---");
        for (Map.Entry<String, String> entry : new TreeMap<>(PUMP_STATE).entrySet()) {
            out.println("pump=" + entry.getKey() + " " + entry.getValue());
        }
        out.println("--- ZLINK_JOIN_DIAG TIMELINE ---");
        for (String line : ENTRIES) {
            out.println(line);
        }
        out.println("--- ZLINK_JOIN_DIAG THREADS ---");
        for (Map.Entry<Thread, StackTraceElement[]> entry : Thread.getAllStackTraces().entrySet()) {
            StackTraceElement[] frames = entry.getValue();
            boolean relevant = false;
            for (StackTraceElement frame : frames) {
                if (frame.getClassName().startsWith("systems.zlink.")) {
                    relevant = true;
                    break;
                }
            }
            if (!relevant) continue;
            Thread t = entry.getKey();
            long tid = t.threadId();
            out.println(
                    String.format(
                            "thread=%s tid=%d state=%s cpuMs=%.2f",
                            threadLabel(t), tid, t.getState(), threadCpuMs(tid)));
            int limit = Math.min(frames.length, 20);
            for (int i = 0; i < limit; i++) {
                out.println("    at " + frames[i]);
            }
        }
        out.println("=== ZLINK_JOIN_DIAG END ===");
        out.flush();
    }
}
