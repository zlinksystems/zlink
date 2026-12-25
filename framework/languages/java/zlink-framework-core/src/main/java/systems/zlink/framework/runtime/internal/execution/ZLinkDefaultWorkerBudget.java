package systems.zlink.framework.runtime.internal.execution;

/** Default worker budget calculations shared by internal runtime components. */
public final class ZLinkDefaultWorkerBudget {
    public static final int DEFAULT_CORE_IO_THREADS = 1;
    public static final int MIN_DEFAULT_TOTAL_WORKERS = 2;
    public static final int MIN_DEFAULT_SPLIT_POOL_THREADS = 2;

    private ZLinkDefaultWorkerBudget() {}

    public static int defaultTotalWorkerBudget(int availableCpus, int coreIoThreads) {
        return Math.max(MIN_DEFAULT_TOTAL_WORKERS, availableCpus - Math.max(0, coreIoThreads));
    }

    public static int defaultCompletionThreads(int availableCpus, int coreIoThreads) {
        int budget = defaultTotalWorkerBudget(availableCpus, coreIoThreads);
        return Math.max(
                MIN_DEFAULT_SPLIT_POOL_THREADS,
                Math.min(budget - MIN_DEFAULT_SPLIT_POOL_THREADS, budget / 4));
    }

    public static int defaultCompletionThreads() {
        return defaultCompletionThreads(
                Runtime.getRuntime().availableProcessors(), DEFAULT_CORE_IO_THREADS);
    }

    public static int defaultMaxThreads(int availableCpus, int coreIoThreads) {
        int budget = defaultTotalWorkerBudget(availableCpus, coreIoThreads);
        return Math.max(
                MIN_DEFAULT_SPLIT_POOL_THREADS,
                budget - defaultCompletionThreads(availableCpus, coreIoThreads));
    }

    public static int defaultMaxThreads() {
        return defaultMaxThreads(
                Runtime.getRuntime().availableProcessors(), DEFAULT_CORE_IO_THREADS);
    }
}
