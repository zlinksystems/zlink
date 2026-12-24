package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry.Operation;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

class ZLinkSentRequestsTest {
    @Test
    void lastResultDoesNotRunShutdownOnTheThreadThatDeliversIt() throws Exception {
        var requests = new ZLinkSentRequests();
        requests.begin();
        requests.begin();
        var continued =
                requests.awaitAnswered()
                        .thenApply(ignored -> Thread.currentThread())
                        .toCompletableFuture();
        requests.end();
        assertFalse(continued.isDone(), "one request has no result yet");
        requests.end();
        assertNotSame(Thread.currentThread(), continued.get(5, TimeUnit.SECONDS));
    }

    /** An earlier result wakes the wait only after a new request left and Shutdown waits. */
    @Test
    void lateWakeOfAnEarlierResultDoesNotEndTheWaitForANewRequest() throws Exception {
        var requests = new ZLinkSentRequests();
        requests.begin();
        requests.end();
        requests.begin();
        var waiting = requests.awaitAnswered().toCompletableFuture();
        requests.wakeIfAnswered();
        assertThrows(
                TimeoutException.class,
                () -> waiting.get(200, TimeUnit.MILLISECONDS),
                "the new request has no result yet");
        requests.end();
        waiting.get(5, TimeUnit.SECONDS);
    }

    enum Terminal {
        VALUE {
            @Override
            void end(Operation<String> application) {
                application.complete("created");
            }
        },
        FAILURE {
            @Override
            void end(Operation<String> application) {
                application.completeExceptionally(new TimeoutException());
            }
        },
        CANCELLATION {
            @Override
            void end(Operation<String> application) {
                application.cancel(false);
            }
        };

        abstract void end(Operation<String> application);
    }

    /** The reply ends the request, and the application still has no result. */
    @ParameterizedTest
    @EnumSource(Terminal.class)
    void requestSentForAnApplicationOperationIsCountedUntilThatOperationEnds(Terminal terminal)
            throws Exception {
        var requests = new ZLinkSentRequests();
        Operation<String> application = operation();
        Operation<String> request = operation();
        request.sentFor(application);
        request.beginSent(requests);
        request.complete("reply");
        var waiting = requests.awaitAnswered().toCompletableFuture();
        assertFalse(waiting.isDone(), "the application has no result yet");

        // A second attempt for the same operation is the same count.
        Operation<String> retry = operation();
        retry.sentFor(application);
        retry.beginSent(requests);
        terminal.end(application);
        waiting.get(5, TimeUnit.SECONDS);
    }

    @Test
    void requestSentForAnEndedApplicationOperationIsNotCounted() {
        var requests = new ZLinkSentRequests();
        Operation<String> application = operation();
        Operation<String> request = operation();
        request.sentFor(application);
        application.cancel(false);
        request.beginSent(requests);
        assertTrue(requests.awaitAnswered().toCompletableFuture().isDone());
    }

    private static Operation<String> operation() {
        return ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next());
    }
}
