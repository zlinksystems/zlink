package systems.zlink.framework.runtime.mesh;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.util.concurrent.CompletableFuture;

/** Host relocation closes activation admission before it reads its inventory (§7). */
final class ZLinkActivationAdmissionTest {
    @Test
    void relocationRefusesNewActivationsAndWaitsForTheAdmittedOnes() {
        var admission = new ZLinkActivationAdmission(3);
        var first = admission.acquire("first");
        var second = admission.acquire("second");

        var ended = admission.beginRelocation().toCompletableFuture();
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertThrows(ZLinkFrameworkException.class, () -> admission.acquire("late"))
                        .kind());
        assertEquals(2, admission.snapshot().active());
        first.close();
        first.close();
        assertFalse(ended.isDone(), "one admitted activation still runs");
        second.close();
        assertTrue(ended.isDone());
        assertThrows(ZLinkFrameworkException.class, () -> admission.acquire("late"));
    }

    @Test
    void cancelledRelocationAdmitsAgainAndTheNextOneWaitsAnew() {
        var admission = new ZLinkActivationAdmission(2);
        assertTrue(admission.beginRelocation().toCompletableFuture().isDone());
        admission.cancelRelocation();

        var activation = admission.acquire("after");
        var ended = admission.beginRelocation().toCompletableFuture();
        assertFalse(ended.isDone());
        admission.cancelRelocation();
        var again = admission.beginRelocation().toCompletableFuture();
        activation.close();
        assertTrue(ended.isDone());
        assertTrue(again.isDone());
    }

    @Test
    void cancellingAdmittedResultStillWaitsForWorkAndReleasesPermit() {
        var admission = new ZLinkActivationAdmission(1);
        var work = new CompletableFuture<String>();
        var result = admission.admit("op", () -> work).toCompletableFuture();
        var ended = admission.beginRelocation().toCompletableFuture();
        assertFalse(ended.isDone());

        assertTrue(result.cancel(true));
        assertFalse(ended.isDone(), "the admitted work still runs");
        assertEquals(1, admission.snapshot().active());

        work.complete("done");
        assertTrue(ended.isDone());
        assertEquals(0, admission.snapshot().active());
    }

    @Test
    void cancellingAdmittedResultStillReleasesPermitOnFailure() {
        var admission = new ZLinkActivationAdmission(1);
        var work = new CompletableFuture<String>();
        var result = admission.admit("op", () -> work).toCompletableFuture();
        var ended = admission.beginRelocation().toCompletableFuture();

        assertTrue(result.cancel(true));
        assertFalse(ended.isDone());

        work.completeExceptionally(new IllegalStateException("boom"));
        assertTrue(ended.isDone());
        assertEquals(0, admission.snapshot().active());
    }
}
