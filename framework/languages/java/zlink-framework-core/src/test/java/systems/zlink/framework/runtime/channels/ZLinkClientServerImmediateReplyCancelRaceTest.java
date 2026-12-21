package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkClientServerImmediateReplyCancelRaceTest {
    @Test
    void cancelDuringDecodeWinsAndSuppressesSuccessTerminalHookAndMetric() {
        AtomicBoolean terminalRecorded = new AtomicBoolean();
        List<Throwable> observedTerminals = new CopyOnWriteArrayList<>();
        CompletableFuture<String> caller =
                ZLinkCompletionBridge.newCancellationFuture(
                        (future, failure) -> {
                            if (failure instanceof CancellationException
                                    && terminalRecorded.compareAndSet(false, true)) {
                                observedTerminals.add(failure);
                            }
                        });

        ZLinkClientServerClientRuntime.deliverImmediateReply(
                caller,
                terminalRecorded,
                null,
                null,
                ignored -> {
                    assertTrue(caller.cancel(false), "cancel must win before complete()");
                    return "late-reply";
                },
                null,
                0L,
                System::nanoTime,
                null,
                (future, error) -> observedTerminals.add(error));

        assertTrue(caller.isCancelled());
        assertEquals(1, observedTerminals.size(), "terminal must be recorded exactly once");
        assertInstanceOf(CancellationException.class, observedTerminals.getFirst());
    }

    @Test
    void alreadyCancelledCallerSkipsDecodeAndLeavesCancellationAsOnlyTerminal() {
        AtomicBoolean terminalRecorded = new AtomicBoolean();
        AtomicBoolean decoded = new AtomicBoolean();
        List<Throwable> observedTerminals = new CopyOnWriteArrayList<>();
        CompletableFuture<String> caller =
                ZLinkCompletionBridge.newCancellationFuture(
                        (future, failure) -> {
                            if (failure instanceof CancellationException
                                    && terminalRecorded.compareAndSet(false, true)) {
                                observedTerminals.add(failure);
                            }
                        });

        assertTrue(caller.cancel(false));

        ZLinkClientServerClientRuntime.deliverImmediateReply(
                caller,
                terminalRecorded,
                null,
                null,
                ignored -> {
                    decoded.set(true);
                    return "unused";
                },
                null,
                0L,
                System::nanoTime,
                null,
                (future, error) -> observedTerminals.add(error));

        assertFalse(decoded.get(), "cancelled caller must skip reply decoding");
        assertEquals(1, observedTerminals.size(), "terminal must be recorded exactly once");
        assertInstanceOf(CancellationException.class, observedTerminals.getFirst());
    }

    @Test
    void terminalHookExceptionDoesNotPreventNormalCompletion() throws Exception {
        AtomicBoolean terminalRecorded = new AtomicBoolean();
        List<Throwable> observedTerminals = new CopyOnWriteArrayList<>();
        CompletableFuture<String> caller =
                ZLinkCompletionBridge.newCancellationFuture((future, failure) -> {});

        ZLinkClientServerClientRuntime.deliverImmediateReply(
                caller,
                terminalRecorded,
                null,
                null,
                ignored -> "ok",
                null,
                0L,
                System::nanoTime,
                null,
                (future, error) -> {
                    observedTerminals.add(error);
                    throw new IllegalStateException("hook boom");
                });

        assertEquals("ok", caller.get());
        assertTrue(terminalRecorded.get());
        assertEquals(1, observedTerminals.size());
        assertNull(observedTerminals.getFirst());
    }
}
