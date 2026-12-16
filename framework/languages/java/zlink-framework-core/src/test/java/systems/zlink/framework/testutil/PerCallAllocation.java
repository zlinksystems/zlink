package systems.zlink.framework.testutil;

import com.sun.management.ThreadMXBean;

import java.lang.management.ManagementFactory;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Measures a call batch several times and returns the smallest allocation total. */
public final class PerCallAllocation {
    private static final int WINDOWS = 8;
    private static volatile Object sink;

    public record AllocationComparison(long baselineBytes, long measuredBytes) {}

    private PerCallAllocation() {}

    public static long minWindow(Supplier<?> action, int callsPerWindow, int warmupCalls) {
        return minWindow(action, callsPerWindow, warmupCalls, WINDOWS);
    }

    public static long minWindow(
            Supplier<?> action, int callsPerWindow, int warmupCalls, int windows) {
        Objects.requireNonNull(action, "action");
        if (callsPerWindow <= 0)
            throw new IllegalArgumentException("callsPerWindow must be positive");
        if (warmupCalls < 0) throw new IllegalArgumentException("warmupCalls must not be negative");
        if (windows <= 0) throw new IllegalArgumentException("windows must be positive");

        ThreadMXBean allocations = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        if (!allocations.isThreadAllocatedMemorySupported())
            throw new IllegalStateException("thread allocation accounting is required");
        if (!allocations.isThreadAllocatedMemoryEnabled())
            allocations.setThreadAllocatedMemoryEnabled(true);

        long threadId = Thread.currentThread().threadId();
        for (int index = 0; index < warmupCalls; index++) sink = action.get();

        long minimum = Long.MAX_VALUE;
        for (int window = 0; window < windows; window++) {
            long before = allocations.getThreadAllocatedBytes(threadId);
            for (int index = 0; index < callsPerWindow; index++) sink = action.get();
            minimum = Math.min(minimum, allocations.getThreadAllocatedBytes(threadId) - before);
        }
        return minimum;
    }

    /**
     * Measures an action that alternates between a baseline and measured operation on each call.
     * The baseline operation must run first, and {@code callsPerOperation} calls of each operation
     * are measured in every window. Returns the pair with the smallest measured-minus-baseline
     * allocation difference.
     */
    public static AllocationComparison minAlternatingWindow(
            Supplier<?> action, int callsPerOperation, int warmupCallsPerOperation) {
        return minAlternatingWindow(
                measured -> {}, action, result -> {}, callsPerOperation, warmupCallsPerOperation);
    }

    /**
     * Compares the allocation of {@code action} with preparation and completion outside its
     * measurement. Preparation receives {@code false} for the baseline and {@code true} for the
     * measured operation.
     */
    public static <T> AllocationComparison minAlternatingWindow(
            Consumer<Boolean> prepare,
            Supplier<T> action,
            Consumer<T> complete,
            int callsPerOperation,
            int warmupCallsPerOperation) {
        Objects.requireNonNull(action, "action");
        if (callsPerOperation <= 0)
            throw new IllegalArgumentException("callsPerOperation must be positive");
        if (warmupCallsPerOperation < 0)
            throw new IllegalArgumentException("warmupCallsPerOperation must not be negative");

        ThreadMXBean allocations = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        if (!allocations.isThreadAllocatedMemorySupported())
            throw new IllegalStateException("thread allocation accounting is required");
        if (!allocations.isThreadAllocatedMemoryEnabled())
            allocations.setThreadAllocatedMemoryEnabled(true);

        long threadId = Thread.currentThread().threadId();
        for (int index = 0; index < warmupCallsPerOperation; index++) {
            prepare.accept(false);
            T baseline = action.get();
            sink = baseline;
            complete.accept(baseline);
            prepare.accept(true);
            T measured = action.get();
            sink = measured;
            complete.accept(measured);
        }

        AllocationComparison minimum = null;
        long minimumDifference = Long.MAX_VALUE;
        for (int window = 0; window < WINDOWS; window++) {
            long baselineBytes = 0;
            long measuredBytes = 0;
            for (int index = 0; index < callsPerOperation; index++) {
                baselineBytes += measure(allocations, threadId, prepare, action, complete, false);
                measuredBytes += measure(allocations, threadId, prepare, action, complete, true);
            }

            long difference = measuredBytes - baselineBytes;
            if (difference < minimumDifference) {
                minimumDifference = difference;
                minimum = new AllocationComparison(baselineBytes, measuredBytes);
            }
        }
        return minimum;
    }

    private static <T> long measure(
            ThreadMXBean allocations,
            long threadId,
            Consumer<Boolean> prepare,
            Supplier<T> action,
            Consumer<T> complete,
            boolean measured) {
        prepare.accept(measured);
        long before = allocations.getThreadAllocatedBytes(threadId);
        T result = action.get();
        sink = result;
        long bytes = allocations.getThreadAllocatedBytes(threadId) - before;
        complete.accept(result);
        return bytes;
    }
}
