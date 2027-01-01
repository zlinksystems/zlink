package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.testsupport.ChildJvm;
import systems.zlink.framework.testsupport.ZLinkBlockedCarriers;
import systems.zlink.framework.testsupport.ZLinkHostServing;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Host relocation spec §14 (6): the deadline starts the forced stop even when no virtual thread can
 * run, and the result follows once the close stages finish. Each case is a child JVM that owns its
 * carriers; the cases run side by side, the ones that hold carriers two at a time.
 */
final class ZLinkBlockedCarrierShutdownTest {
    private static final String FORCED_AT_DEADLINE = "FORCE_STOPPED/DEADLINE_EXCEEDED";
    private static final long DEADLINE_MS = ZLinkBlockedCarrierShutdownProbe.DEADLINE.toMillis();
    private static final ExecutorService FREE = Executors.newFixedThreadPool(3);
    private static final ExecutorService BLOCKED = Executors.newFixedThreadPool(2);

    private static Future<Map<String, String>> free;
    private static Future<Map<String, String>> freeWithStore;
    private static Future<Map<String, String>> drained;
    private static Future<Map<String, String>> blocked;
    private static Future<Map<String, String>> blockedWithStore;
    private static Future<Map<String, String>> blockedWithRenewal;
    private static Future<Map<String, String>> blockedWithOperationTurn;
    private static Future<Map<String, String>> blockedDirectClose;
    private static Future<String> blockedSpring;

    @BeforeAll
    static void startCases() {
        blockedSpring =
                BLOCKED.submit(
                        () ->
                                ChildJvm.runInJvm(
                                        ZLinkSpringSigtermProbe.SIGTERM_EXIT,
                                        ZLinkSpringSigtermProbe.class,
                                        ZLinkBlockedCarriers.jvmOptions()));
        blocked = start(BLOCKED, "blocked", "request");
        blockedWithStore = start(BLOCKED, "blocked", "request", "store");
        blockedWithRenewal = start(BLOCKED, "blocked", "request", "store", "renewal");
        blockedWithOperationTurn = start(BLOCKED, "blocked", "request", "operation-turn");
        blockedDirectClose = start(BLOCKED, "blocked", "store", "direct");
        free = start(FREE, "request");
        freeWithStore = start(FREE, "request", "store");
        drained = start(FREE, "store");
    }

    @AfterAll
    static void stopCases() {
        FREE.shutdownNow();
        BLOCKED.shutdownNow();
    }

    @Test
    void deadlineForcesTheStopWhileCarriersAreFree() throws Exception {
        assertForcedAtDeadline(free.get());
    }

    @Test
    void deadlineForcesTheStopOfAStoreHostWhileCarriersAreFree() throws Exception {
        assertForcedAtDeadline(freeWithStore.get());
    }

    @Test
    void deadlineForcesTheStopWhileEveryCarrierIsHeld() throws Exception {
        assertForcedWhileHeld(blocked.get());
    }

    @Test
    void shutdownReturnsByTheDeadlineWhileALaneWaitsForACarrier() throws Exception {
        assertForcedWhileHeld(blockedWithStore.get());
    }

    @Test
    void shutdownReportsStoreHandoffWhileCarriersAreHeld() throws Exception {
        assertForcedWhileHeld(blockedWithRenewal.get(), "FORCE_STOPPED/TEARDOWN_FAILED");
    }

    @Test
    void replyWaitEndsAtTheDeadlineWhileAnOperationTurnWaitsForACarrier() throws Exception {
        assertForcedWhileHeld(blockedWithOperationTurn.get());
    }

    @Test
    void directCloseExpiresStoresWhileEveryCarrierIsHeld() throws Exception {
        var report = blockedDirectClose.get();
        assertBetween(report, "STORES_EXPIRED_MS", DEADLINE_MS, millis(report, "RELEASED_MS"));
        assertEquals(FORCED_AT_DEADLINE, report.get("RESULT"), report::toString);
        assertEquals("0", report.get("THREADS_LEFT"), report::toString);
    }

    @Test
    void finishedDrainLeavesNoStopThread() throws Exception {
        var report = drained.get();
        assertEquals("STOPPED/NONE", report.get("RESULT"), report::toString);
        assertEquals("true", report.get("REPEATED_RESULT_SAME"), report::toString);
        assertEquals("0", report.get("THREADS_LEFT"), report::toString);
    }

    @Test
    @DisabledOnOs(value = OS.WINDOWS, disabledReason = "Windows has no SIGTERM")
    void springProcessEndsAfterSigtermWhileEveryCarrierIsHeld() throws Exception {
        String log = blockedSpring.get();
        var report = ZLinkBlockedCarriers.reports(log);
        assertBetween(
                report,
                "STORES_EXPIRED_MS",
                ZLinkFrameworkRuntime.DEFAULT_TERMINATION_DEADLINE.toMillis(),
                millis(report, "RELEASED_MS"));
        assertEquals(FORCED_AT_DEADLINE, report.get("RESULT"), report::toString);
        assertTrue(
                log.contains(
                        "ZLINK_FRAMEWORK_TERMINATION outcome=FORCE_STOPPED"
                                + " reason=DEADLINE_EXCEEDED"),
                log);
    }

    @Test
    void admissionIsSealedWhenShutdownReturns() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("sealed")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(
                        ZLinkBlockedCarrierShutdownProbe.NeverCompletingHandler.class,
                        ZLinkBlockedCarrierShutdownProbe.Ping.class,
                        ZLinkBlockedCarrierShutdownProbe.Pong.class)
                .listen();
        var backend = new ZLinkClientServerDrainOrderTest.SpyBackendProvider();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.startHost(options, backend)) {
            ZLinkHostServing.await(runtime);
            assertTrue(runtime.status().acceptingWork());
            var router = backend.lastRouter.get();

            var stopping = runtime.shutdown(Duration.ofSeconds(10));

            assertFalse(runtime.status().acceptingWork());
            assertTrue(router.weightEventsBeforeClose.contains(0));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertThrows(
                                    ZLinkFrameworkException.class,
                                    () ->
                                            ZLinkCompletionBridge.await(
                                                    runtime.client()
                                                            .sendToChannel("sealed", "late")
                                                            .submit()))
                            .kind());
            var result = stopping.toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
        }
    }

    private static Future<Map<String, String>> start(ExecutorService lane, String... features) {
        return lane.submit(
                () ->
                        ZLinkBlockedCarriers.reports(
                                ChildJvm.runInJvm(
                                        ZLinkBlockedCarrierShutdownProbe.class,
                                        ZLinkBlockedCarriers.jvmOptions(),
                                        features)));
    }

    private static void assertForcedAtDeadline(Map<String, String> report) {
        assertBetween(report, "ELAPSED_MS", DEADLINE_MS, DEADLINE_MS + 5_000);
        assertForcedResult(report, FORCED_AT_DEADLINE);
    }

    /** The forced stop is observed while the carriers are held, not inferred from the result. */
    private static void assertForcedWhileHeld(Map<String, String> report) {
        assertForcedWhileHeld(report, FORCED_AT_DEADLINE);
    }

    private static void assertForcedWhileHeld(Map<String, String> report, String expected) {
        long released = millis(report, "RELEASED_MS");
        assertBetween(report, "REPLY_WAIT_ENDED_MS", DEADLINE_MS, released);
        assertBetween(report, "STORES_EXPIRED_MS", DEADLINE_MS, released);
        assertBetween(report, "RETURNED_MS", 0, DEADLINE_MS + 1_000);
        assertBetween(report, "ELAPSED_MS", released, released + 10_000);
        assertForcedResult(report, expected);
    }

    private static void assertForcedResult(Map<String, String> report, String expected) {
        assertEquals("true", report.get("HANDLER_AT_FORCE"), report::toString);
        assertEquals("STOPPED", report.get("STATE"), report::toString);
        assertEquals(expected, report.get("RESULT"), report::toString);
        assertEquals("true", report.get("REPEATED_RESULT_SAME"), report::toString);
        assertEquals("0", report.get("THREADS_LEFT"), report::toString);
    }

    private static void assertBetween(
            Map<String, String> report, String key, long from, long before) {
        long value = millis(report, key);
        assertTrue(value >= from && value < before, () -> key + " " + report);
    }

    private static long millis(Map<String, String> report, String key) {
        assertTrue(report.containsKey(key), () -> "missing " + key + " " + report);
        return Long.parseLong(report.get(key));
    }
}
