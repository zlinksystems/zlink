package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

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
}
