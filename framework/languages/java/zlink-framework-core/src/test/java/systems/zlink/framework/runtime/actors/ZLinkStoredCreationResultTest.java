/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistryTestAccess;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** A creation whose answer is lost within its deadline (Location runtime §7). */
final class ZLinkStoredCreationResultTest {
    private static final Duration LONG = Duration.ofSeconds(30);
    private static final Duration SHORT = Duration.ofMillis(200);

    private final ZLinkServiceOperationRegistry operations =
            new ZLinkServiceOperationRegistry(
                    new IllegalStateException("closed"),
                    () -> ZLinkObjectCreationDeadline.exceeded(null));
    private final ZLinkServiceOperationRegistry.Operation<String> caller =
            ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next());
    private final CompletableFuture<Void> answerLost = new CompletableFuture<>();
    private final CompletableFuture<Void> readStarted = new CompletableFuture<>();
    private final CompletableFuture<ZLinkCreationTerminalReadResult> store =
            new CompletableFuture<>();
    private final AtomicInteger reads = new AtomicInteger();
    private final ZLinkFrameworkException lost =
            new ZLinkFrameworkException(ZLinkFrameworkErrorKind.UNAVAILABLE, "answer lost");

    @AfterEach
    void close() {
        operations.close();
    }

    @Test
    void theStoredResultEndsTheCall() throws Exception {
        var result = create(LONG, LONG);
        answerLost.complete(null);
        store.complete(found("created"));

        assertEquals("created", result.get(10, TimeUnit.SECONDS));
        assertEquals(1, reads.get());
    }

    @Test
    void theCallKeepsItsFailureWithoutAStoredResult() {
        var result = create(LONG, LONG);
        answerLost.complete(null);
        store.complete(new ZLinkCreationTerminalMissing());

        assertSame(lost, failureOf(result));
        assertEquals(1, reads.get());
    }

    @Test
    void theRenewTimeoutEndsAReadWithoutAnAnswer() {
        var result = create(LONG, SHORT);
        answerLost.complete(null);

        assertSame(lost, failureOf(result));
        assertFalse(store.isDone());
    }

    @Test
    void theDeadlineEndsAReadWithoutAnAnswer() {
        var result = create(SHORT, LONG);
        answerLost.complete(null);

        assertDeadline(result);
        assertFalse(store.isDone());
    }

    @Test
    void nothingIsReadAfterTheDeadline() {
        var result = create(SHORT, LONG);
        assertDeadline(result);
        answerLost.complete(null);

        assertEquals(0, reads.get());
    }

    /** The answer is lost while the deadline passes, before the call's own timer ends it. */
    @Test
    void aLossAtTheDeadlineIsTheDeadline() {
        var result =
                ZLinkObjectCreationDeadline.afterLostAnswer(
                        operations,
                        caller,
                        lost,
                        System.currentTimeMillis(),
                        LONG,
                        this::read,
                        ZLinkStoredCreationResultTest::decode);

        assertDeadline(result.toCompletableFuture());
        assertEquals(0, reads.get());
    }

    /** The Store answers after the deadline, before the call's own timer ends it. */
    @Test
    void aResultReadAfterTheDeadlineIsTheDeadline() {
        long deadline = System.currentTimeMillis() + SHORT.toMillis();
        var result =
                ZLinkObjectCreationDeadline.afterLostAnswer(
                        operations,
                        caller,
                        lost,
                        deadline,
                        LONG,
                        cancellation -> {
                            while (System.currentTimeMillis() < deadline) Thread.onSpinWait();
                            return CompletableFuture.completedFuture(found("created"));
                        },
                        ZLinkStoredCreationResultTest::decode);

        assertDeadline(result.toCompletableFuture());
    }

    @ParameterizedTest
    @EnumSource(
            value = ZLinkFrameworkErrorKind.class,
            names = {"UNAVAILABLE", "DATA_LOST"})
    void onlyADamagedRecordReplacesTheFailure(ZLinkFrameworkErrorKind kind) {
        var readFailure = new ZLinkFrameworkException(kind, "read");
        var result = create(LONG, LONG);
        answerLost.complete(null);
        store.completeExceptionally(readFailure);

        assertSame(
                kind == ZLinkFrameworkErrorKind.DATA_LOST ? readFailure : lost, failureOf(result));
    }

    @Test
    void aStoredFailureIsTheResult() {
        var result = create(LONG, LONG);
        answerLost.complete(null);
        store.complete(found("fail"));

        assertEquals("stored failure", failureOf(result).getMessage());
    }

    @Test
    void aCancelledCallReadsNothing() {
        var result = create(LONG, LONG);

        assertTrue(result.cancel(false));
        assertThrows(CancellationException.class, () -> result.get(10, TimeUnit.SECONDS));
        answerLost.complete(null);

        assertEquals(0, reads.get());
    }

    @Test
    void cancellationEndsTheCallWhileItReads() throws Exception {
        var result = create(LONG, LONG);
        answerLost.complete(null);
        readStarted.get(10, TimeUnit.SECONDS);

        assertTrue(result.cancel(false));

        assertThrows(CancellationException.class, () -> result.get(10, TimeUnit.SECONDS));
        assertFalse(store.isDone());
    }

    @Test
    void anEndedOperationBeforeCompletionReadsNothing() {
        long deadline = System.currentTimeMillis() + LONG.toMillis();
        ZLinkServiceOperationRegistryTestAccess.markEndedForTest(caller);
        assertFalse(caller.isDone());

        var result =
                ZLinkObjectCreationDeadline.afterLostAnswer(
                                operations,
                                caller,
                                lost,
                                deadline,
                                LONG,
                                this::read,
                                ZLinkStoredCreationResultTest::decode)
                        .toCompletableFuture();

        assertSame(lost, failureOf(result));
        assertEquals(0, reads.get());
    }

    @Test
    void readCancellationObservesMarkEndedAndDeadlineExpiry() {
        long deadline = System.currentTimeMillis() + LONG.toMillis();
        var captured = new java.util.concurrent.atomic.AtomicReference<ZLinkStoreCancellation>();
        var result =
                ZLinkObjectCreationDeadline.afterLostAnswer(
                                operations,
                                caller,
                                lost,
                                deadline,
                                LONG,
                                cancellation -> {
                                    captured.set(cancellation);
                                    reads.incrementAndGet();
                                    return store;
                                },
                                ZLinkStoredCreationResultTest::decode)
                        .toCompletableFuture();

        var cancellation = captured.get();
        assertFalse(cancellation.isCancellationRequested());
        ZLinkServiceOperationRegistryTestAccess.markEndedForTest(caller);
        assertFalse(caller.isDone());
        assertTrue(cancellation.isCancellationRequested());
        store.complete(found("created"));
        assertSame(lost, failureOf(result));

        var expiredCaller =
                ZLinkServiceOperationRegistry.<String>prepareOperation(
                        ZLinkServiceOperationIds.next());
        long shortDeadline = System.currentTimeMillis() + SHORT.toMillis();
        var expiredCancellation =
                new java.util.concurrent.atomic.AtomicReference<ZLinkStoreCancellation>();
        var expiredResult =
                ZLinkObjectCreationDeadline.afterLostAnswer(
                                operations,
                                expiredCaller,
                                lost,
                                shortDeadline,
                                LONG,
                                cancellation2 -> {
                                    expiredCancellation.set(cancellation2);
                                    while (System.currentTimeMillis() < shortDeadline) {
                                        Thread.onSpinWait();
                                    }
                                    return CompletableFuture.completedFuture(found("created"));
                                },
                                ZLinkStoredCreationResultTest::decode)
                        .toCompletableFuture();
        assertDeadline(expiredResult);
        assertTrue(expiredCancellation.get().isCancellationRequested());
    }

    /** Submits a creation as the Actor and User Spot callers do. */
    private CompletableFuture<String> create(Duration timeout, Duration readWait) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        return operations.submit(
                caller,
                timeout,
                () ->
                        answerLost.thenCompose(
                                ignored ->
                                        ZLinkObjectCreationDeadline.afterLostAnswer(
                                                operations,
                                                caller,
                                                lost,
                                                deadline,
                                                readWait,
                                                this::read,
                                                ZLinkStoredCreationResultTest::decode)),
                ignored -> {});
    }

    private CompletionStage<ZLinkCreationTerminalReadResult> read(
            ZLinkStoreCancellation cancellation) {
        reads.incrementAndGet();
        readStarted.complete(null);
        return store;
    }

    private static CompletionStage<String> decode(byte[] envelope) {
        String value = new String(envelope, StandardCharsets.UTF_8);
        if (value.equals("fail")) throw new IllegalStateException("stored failure");
        return CompletableFuture.completedFuture(value);
    }

    private static ZLinkCreationTerminalFound found(String value) {
        return new ZLinkCreationTerminalFound(value.getBytes(StandardCharsets.UTF_8));
    }

    private static void assertDeadline(CompletableFuture<?> result) {
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, failureOf(result)).kind());
    }

    private static Throwable failureOf(CompletableFuture<?> result) {
        return assertThrows(ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS))
                .getCause();
    }
}
