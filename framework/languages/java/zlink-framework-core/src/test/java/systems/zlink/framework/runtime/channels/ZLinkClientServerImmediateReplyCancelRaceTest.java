package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkClientServerImmediateReplyCancelRaceTest {
    @Test
    void cancelDuringDecodeWinsAndSuppressesSuccessTerminalHookAndMetric() {
        List<Throwable> observedTerminals = new CopyOnWriteArrayList<>();
        CompletableFuture<String> caller =
                ZLinkClientServerClientRuntime.newImmediateCaller(
                        null,
                        0L,
                        System::nanoTime,
                        null,
                        (future, error) -> observedTerminals.add(error));

        ZLinkClientServerClientRuntime.deliverImmediateReply(
                caller,
                null,
                null,
                ignored -> {
                    assertTrue(caller.cancel(false), "cancel must win before complete()");
                    return "late-reply";
                },
                null);

        assertTrue(caller.isCancelled());
        assertEquals(1, observedTerminals.size(), "terminal must be recorded exactly once");
        assertInstanceOf(CancellationException.class, observedTerminals.getFirst());
    }

    @Test
    void alreadyCancelledCallerSkipsDecodeAndLeavesCancellationAsOnlyTerminal() {
        AtomicBoolean decoded = new AtomicBoolean();
        List<Throwable> observedTerminals = new CopyOnWriteArrayList<>();
        CompletableFuture<String> caller =
                ZLinkClientServerClientRuntime.newImmediateCaller(
                        null,
                        0L,
                        System::nanoTime,
                        null,
                        (future, error) -> observedTerminals.add(error));

        assertTrue(caller.cancel(false));

        ZLinkClientServerClientRuntime.deliverImmediateReply(
                caller,
                null,
                null,
                ignored -> {
                    decoded.set(true);
                    return "unused";
                },
                null);

        assertFalse(decoded.get(), "cancelled caller must skip reply decoding");
        assertEquals(1, observedTerminals.size(), "terminal must be recorded exactly once");
        assertInstanceOf(CancellationException.class, observedTerminals.getFirst());
    }

    @Test
    void terminalHookExceptionDoesNotPreventNormalCompletion() throws Exception {
        List<Throwable> observedTerminals = new CopyOnWriteArrayList<>();
        CompletableFuture<String> caller =
                ZLinkClientServerClientRuntime.newImmediateCaller(
                        null,
                        0L,
                        System::nanoTime,
                        null,
                        (future, error) -> {
                            observedTerminals.add(error);
                            throw new IllegalStateException("hook boom");
                        });

        ZLinkClientServerClientRuntime.deliverImmediateReply(
                caller, null, null, ignored -> "ok", null);

        assertEquals("ok", caller.get());
        assertEquals(1, observedTerminals.size());
        assertNull(observedTerminals.getFirst());
    }

    @Test
    void immediateReplyPreservesAmbientFlowInSynchronousContinuationAfterTerminalHook() {
        ZLinkFlowContext.State expectedFlow = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
        List<String> events = new CopyOnWriteArrayList<>();
        AtomicReference<ZLinkFlowContext.State> hookFlow = new AtomicReference<>();
        AtomicReference<ZLinkFlowContext.State> continuationFlow = new AtomicReference<>();
        CompletableFuture<String> caller =
                ZLinkClientServerClientRuntime.newImmediateCaller(
                        null,
                        0L,
                        System::nanoTime,
                        expectedFlow,
                        (future, error) -> {
                            events.add("terminalHook");
                            hookFlow.set(ZLinkFlowContext.current());
                        });
        caller.thenAccept(
                value -> {
                    events.add("continuation");
                    continuationFlow.set(ZLinkFlowContext.current());
                });

        assertNull(ZLinkFlowContext.current());
        ZLinkClientServerClientRuntime.deliverImmediateReply(
                caller, null, null, ignored -> "ok", expectedFlow);

        assertEquals(List.of("terminalHook", "continuation"), events);
        assertSame(expectedFlow, hookFlow.get());
        assertSame(expectedFlow, continuationFlow.get());
        assertNull(ZLinkFlowContext.current());
    }

    @Test
    void immediateReplySuppressesLeakedThreadFlowWhenAmbientFlowIsNull() {
        ZLinkFlowContext.State leakedFlow = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
        List<String> events = new CopyOnWriteArrayList<>();
        AtomicReference<ZLinkFlowContext.State> hookFlow = new AtomicReference<>();
        AtomicReference<ZLinkFlowContext.State> continuationFlow = new AtomicReference<>();
        CompletableFuture<String> caller =
                ZLinkClientServerClientRuntime.newImmediateCaller(
                        null,
                        0L,
                        System::nanoTime,
                        null,
                        (future, error) -> {
                            events.add("terminalHook");
                            hookFlow.set(ZLinkFlowContext.current());
                        });
        caller.thenAccept(
                value -> {
                    events.add("continuation");
                    continuationFlow.set(ZLinkFlowContext.current());
                });

        try (var ignored = ZLinkFlowContext.enter(leakedFlow)) {
            ZLinkClientServerClientRuntime.deliverImmediateReply(
                    caller, null, null, ignoredParts -> "ok", null);
            assertSame(leakedFlow, ZLinkFlowContext.current());
        }

        assertEquals(List.of("terminalHook", "continuation"), events);
        assertNull(hookFlow.get());
        assertNull(continuationFlow.get());
        assertNull(ZLinkFlowContext.current());
    }
}
