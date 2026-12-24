package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;

import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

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
}
