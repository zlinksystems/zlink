/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkElapsedTime;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.testutil.PerCallAllocation;

import java.time.Duration;
import java.time.Instant;

/** The check runs before every turn, so it must stay a volatile read and two clock reads. */
final class ZLinkExecutionRightCostTest {
    private static final int CALLS = 2_000_000;
    private static final int WINDOWS = 10;

    @Test
    void anOpenCheckAllocatesNothing() {
        var right = openRight();
        long bytes = PerCallAllocation.minWindow(() -> right.check(0), 100_000, 200_000);
        assertEquals(0, bytes);
        assertEquals(ZLinkExecutionRight.Admission.ALLOWED, right.check(0));
    }

    /**
     * Reports the time of a turn check and of the decision inside it. Time decides nothing here.
     */
    @Test
    void reportsTheTimeOfOneCheck() {
        var right = openRight();
        // The runtime of a real host: the clocks it reads are most of the cost.
        try (var runtime =
                new ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(
                                new ZLinkProviderLocationRepository(
                                        new ZLinkInMemoryLocationStore())),
                        new ZLinkLocationOptions(),
                        true)) {
            runtime.start(RoutingId.from("node")).toCompletableFuture().join();
            var execution =
                    ZLinkLocationStoreOutageTest.objectExecution(runtime, () -> true, () -> {});
            execution.ready().toCompletableFuture().join();
            execution.check(true);
            double turn = nanosPerCall(() -> execution.check(true));
            double decision = nanosPerCall(() -> right.check(0));
            System.out.printf(
                    "check cost ns/call: ZLinkLocationRuntime.Execution.check=%.2f"
                            + " ZLinkExecutionRight.check=%.2f (min of %d windows of %d calls)%n",
                    turn, decision, WINDOWS, CALLS);
            assertTrue(decision > 0);
        }
    }

    private static double nanosPerCall(Runnable call) {
        long best = Long.MAX_VALUE;
        for (int window = 0; window < WINDOWS; window++) {
            long startedAt = System.nanoTime();
            for (int index = 0; index < CALLS; index++) call.run();
            best = Math.min(best, System.nanoTime() - startedAt);
        }
        return (double) best / CALLS;
    }

    private static ZLinkExecutionRight openRight() {
        var right =
                new ZLinkExecutionRight(
                        ZLinkElapsedTime.SYSTEM,
                        Duration.ofHours(1),
                        Duration.ofSeconds(3),
                        Duration.ofHours(2),
                        true,
                        () -> {});
        var token = new ZLinkLocationOwnerToken("owner", 1);
        right.storeIdentified(new ZLinkStoreId(1, 2));
        right.leaseClaimed(
                right.startAttempt(), token, Instant.EPOCH.plusSeconds(30), Instant.EPOCH);
        right.descriptorPublished(token);
        return right;
    }
}
