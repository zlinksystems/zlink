package systems.zlink.framework.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.configuration.ZLinkWorkerOptionsRegistration;
import systems.zlink.framework.runtime.internal.execution.ZLinkDefaultWorkerBudget;

final class ZLinkWorkerPoolTest {
    @Test
    void defaultMaxThreadsRespectsS1Budget() {
        int cpus = Runtime.getRuntime().availableProcessors();
        int budget =
                ZLinkDefaultWorkerBudget.defaultTotalWorkerBudget(
                        cpus, ZLinkDefaultWorkerBudget.DEFAULT_CORE_IO_THREADS);
        int completion = ZLinkDefaultWorkerBudget.defaultCompletionThreads();
        int application = ZLinkWorkerPool.defaultMaxThreads();

        int minSplit = ZLinkDefaultWorkerBudget.MIN_DEFAULT_SPLIT_POOL_THREADS;
        int expectedCompletion = Math.max(minSplit, Math.min(budget - minSplit, budget / 4));
        int expectedApplication = Math.max(minSplit, budget - expectedCompletion);

        assertEquals(Math.max(2, cpus - ZLinkDefaultWorkerBudget.DEFAULT_CORE_IO_THREADS), budget);
        assertEquals(expectedCompletion, completion);
        assertEquals(expectedApplication, application);
        assertTrue(completion >= minSplit);
        assertTrue(application >= minSplit);
        if (budget >= minSplit * 2) {
            assertEquals(
                    budget,
                    completion + application,
                    "completion + application default workers must match S1 budget when budget >="
                            + " 4");
        }
    }

    @Test
    void s1BudgetFormulaAcrossCoreCounts() {
        int minSplit = ZLinkDefaultWorkerBudget.MIN_DEFAULT_SPLIT_POOL_THREADS;
        int[] coreCounts = {1, 2, 3, 4, 6, 8, 16};
        for (int cpus : coreCounts) {
            for (int coreIo : new int[] {0, 1, 2}) {
                int budget = ZLinkDefaultWorkerBudget.defaultTotalWorkerBudget(cpus, coreIo);
                int expectedBudget = Math.max(2, cpus - Math.max(0, coreIo));
                assertEquals(
                        expectedBudget,
                        budget,
                        "budget mismatch for cpus=" + cpus + " coreIo=" + coreIo);

                int completion = ZLinkDefaultWorkerBudget.defaultCompletionThreads(cpus, coreIo);
                int application = ZLinkDefaultWorkerBudget.defaultMaxThreads(cpus, coreIo);
                int expectedCompletion =
                        Math.max(minSplit, Math.min(expectedBudget - minSplit, expectedBudget / 4));
                int expectedApplication = Math.max(minSplit, expectedBudget - expectedCompletion);

                assertEquals(expectedCompletion, completion);
                assertEquals(expectedApplication, application);
                assertTrue(
                        completion >= minSplit,
                        "completion must be >= 2 for cpus=" + cpus + " coreIo=" + coreIo);
                assertTrue(
                        application >= minSplit,
                        "application must be >= 2 for cpus=" + cpus + " coreIo=" + coreIo);
                if (budget >= minSplit * 2) {
                    assertEquals(
                            expectedBudget,
                            completion + application,
                            "sum must match S1 budget when budget >= 4 for cpus="
                                    + cpus
                                    + " coreIo="
                                    + coreIo);
                }
            }
        }
    }

    @Test
    void explicitMaxThreadsOverridesDefault() {
        ZLinkWorkerOptionsRegistration options = new ZLinkWorkerOptionsRegistration();
        options.maxThreads(13);
        assertEquals(13, options.maxThreads());
    }
}
