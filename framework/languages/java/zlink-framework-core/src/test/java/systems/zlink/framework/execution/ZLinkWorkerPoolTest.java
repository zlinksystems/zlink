package systems.zlink.framework.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.configuration.ZLinkWorkerOptionsRegistration;

final class ZLinkWorkerPoolTest {
    @Test
    void defaultMaxThreadsRespectsS1Budget() {
        int cpus = Runtime.getRuntime().availableProcessors();
        int budget =
                ZLinkWorkerPool.defaultTotalWorkerBudget(
                        cpus, ZLinkWorkerPool.DEFAULT_CORE_IO_THREADS);
        int completion = ZLinkWorkerPool.defaultCompletionThreads();
        int application = ZLinkWorkerPool.defaultMaxThreads();

        assertEquals(Math.max(2, cpus - ZLinkWorkerPool.DEFAULT_CORE_IO_THREADS), budget);
        assertEquals(Math.max(1, Math.min(budget - 1, budget / 4)), completion);
        assertEquals(budget - completion, application);
        assertTrue(completion >= 1);
        assertTrue(application >= 1);
        assertTrue(
                completion + application <= budget,
                "completion + application default workers must not exceed S1 budget");
    }

    @Test
    void s1BudgetFormulaAcrossCoreCounts() {
        int[] coreCounts = {1, 2, 3, 4, 8, 16};
        for (int cpus : coreCounts) {
            for (int coreIo : new int[] {0, 1, 2}) {
                int budget = ZLinkWorkerPool.defaultTotalWorkerBudget(cpus, coreIo);
                int expectedBudget = Math.max(2, cpus - Math.max(0, coreIo));
                assertEquals(
                        expectedBudget,
                        budget,
                        "budget mismatch for cpus=" + cpus + " coreIo=" + coreIo);

                int completion = ZLinkWorkerPool.defaultCompletionThreads(cpus, coreIo);
                int application = ZLinkWorkerPool.defaultMaxThreads(cpus, coreIo);
                int expectedCompletion =
                        Math.max(1, Math.min(expectedBudget - 1, expectedBudget / 4));
                int expectedApplication = expectedBudget - expectedCompletion;

                assertEquals(expectedCompletion, completion);
                assertEquals(expectedApplication, application);
                assertTrue(completion >= 1, "completion must be >= 1 for cpus=" + cpus);
                assertTrue(application >= 1, "application must be >= 1 for cpus=" + cpus);
                assertTrue(
                        completion + application <= expectedBudget,
                        "sum must not exceed S1 budget for cpus=" + cpus + " coreIo=" + coreIo);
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
