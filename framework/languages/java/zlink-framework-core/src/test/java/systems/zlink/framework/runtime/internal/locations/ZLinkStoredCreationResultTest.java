/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** A creation whose answer is lost ends with the stored result (Location runtime §7). */
final class ZLinkStoredCreationResultTest {
    private static final Duration READ_WAIT = Duration.ofSeconds(5);

    private final ZLinkServiceOperationRegistry operations = new ZLinkServiceOperationRegistry();
    private final CompletableFuture<String> submitted = new CompletableFuture<>();
    private final CompletableFuture<ZLinkCreationTerminalReadResult> store =
            new CompletableFuture<>();
    private final AtomicInteger reads = new AtomicInteger();
    private final ZLinkFrameworkException deadline =
            ZLinkObjectCreationDeadline.exceeded(new IllegalStateException("deadline"));

    @AfterEach
    void close() {
        operations.close();
    }

    @Test
    void theStoredResultEndsTheCallOffTheStoreThread() throws Exception {
        var result = end(true, READ_WAIT);
        var completedOn = new CompletableFuture<Thread>();
        result.whenComplete((value, failure) -> completedOn.complete(Thread.currentThread()));
        submitted.completeExceptionally(deadline);

        var storeThread = new Thread(() -> store.complete(found("created")));
        storeThread.start();

        assertEquals("created", result.get(10, TimeUnit.SECONDS));
        assertNotSame(storeThread, completedOn.get(10, TimeUnit.SECONDS));
        assertEquals(1, reads.get());
        storeThread.join();
    }

    @Test
    void theCallKeepsItsDeadlineWithoutAStoredResult() {
        var result = end(true, READ_WAIT);
        submitted.completeExceptionally(deadline);
        store.complete(new ZLinkCreationTerminalMissing());

        assertSame(deadline, failureOf(result));
    }

    @Test
    void aStoreThatDoesNotAnswerDoesNotHoldTheCall() {
        var result = end(true, Duration.ofMillis(100));
        submitted.completeExceptionally(deadline);

        assertSame(deadline, failureOf(result));
        assertEquals(1, reads.get());
    }

    @ParameterizedTest
    @EnumSource(
            value = ZLinkFrameworkErrorKind.class,
            names = {"UNAVAILABLE", "DATA_LOST"})
    void onlyADamagedRecordReplacesTheDeadline(ZLinkFrameworkErrorKind kind) {
        var readFailure = new ZLinkFrameworkException(kind, "read");
        var result = end(true, READ_WAIT);
        submitted.completeExceptionally(deadline);
        store.completeExceptionally(readFailure);

        assertSame(
                kind == ZLinkFrameworkErrorKind.DATA_LOST ? readFailure : deadline,
                failureOf(result));
    }

    @Test
    void aStoredFailureIsTheResult() {
        var result = end(true, READ_WAIT);
        submitted.completeExceptionally(deadline);
        store.complete(found("fail"));

        assertEquals("stored failure", failureOf(result).getMessage());
    }

    @Test
    void aRequestThatWasNotSentHasNoStoredResultToRead() {
        var result = end(false, READ_WAIT);
        submitted.completeExceptionally(deadline);

        assertSame(deadline, failureOf(result));
        assertEquals(0, reads.get());
    }

    @Test
    void cancellationReachesTheSubmittedOperation() {
        var result = end(true, READ_WAIT);

        assertTrue(result.cancel(false));
        assertTrue(submitted.isCancelled());
        assertEquals(0, reads.get());
    }

    private CompletableFuture<String> end(boolean sent, Duration readWait) {
        Supplier<CompletionStage<ZLinkCreationTerminalReadResult>> read =
                () -> {
                    reads.incrementAndGet();
                    return store;
                };
        return ZLinkObjectCreationDeadline.endWithStoredResult(
                operations, submitted, () -> sent, read, this::decode, readWait);
    }

    private CompletionStage<String> decode(byte[] envelope) {
        String value = new String(envelope, StandardCharsets.UTF_8);
        if (value.equals("fail")) throw new IllegalStateException("stored failure");
        return CompletableFuture.completedFuture(value);
    }

    private static ZLinkCreationTerminalFound found(String value) {
        return new ZLinkCreationTerminalFound(value.getBytes(StandardCharsets.UTF_8));
    }

    private static Throwable failureOf(CompletableFuture<?> result) {
        return assertThrows(ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS))
                .getCause();
    }
}
