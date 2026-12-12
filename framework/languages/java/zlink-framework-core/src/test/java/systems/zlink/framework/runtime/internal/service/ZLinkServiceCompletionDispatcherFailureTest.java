package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkServiceCompletionDispatcherFailureTest {
    @Test
    void failedCompletionIsReportedAndNextRegistrationRuns() throws Exception {
        var expected = new IllegalStateException("completion failed");
        var reported = new CompletableFuture<Throwable>();
        var later = new CompletableFuture<Void>();
        Logger logger = Logger.getLogger(ZLinkServiceCompletionDispatcher.class.getName());
        Handler listener =
                new Handler() {
                    public void publish(LogRecord record) {
                        reported.complete(record.getThrown());
                    }

                    public void flush() {}

                    public void close() {}
                };
        logger.addHandler(listener);
        try {
            var dispatcher = ZLinkServiceCompletionDispatcher.INSTANCE;
            var first =
                    new ZLinkServiceCompletionDispatcher.WorkItem() {
                        void dispatch() {
                            throw expected;
                        }
                    };
            var next =
                    new ZLinkServiceCompletionDispatcher.WorkItem() {
                        void dispatch() {
                            later.complete(null);
                        }
                    };
            dispatcher.register(first);
            dispatcher.register(next);
            dispatcher.post(first);
            dispatcher.post(next);
            assertSame(expected, reported.get(2, TimeUnit.SECONDS));
            later.get(2, TimeUnit.SECONDS);
        } finally {
            logger.removeHandler(listener);
        }
    }

    @RepeatedTest(30)
    void failedCompletionDoesNotWaitForBlockedLoggerProvider() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        Logger logger = Logger.getLogger(ZLinkServiceCompletionDispatcher.class.getName());
        Handler blocker =
                new Handler() {
                    public void publish(LogRecord record) {
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) {
                                throw new AssertionError("logger release timed out");
                            }
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(failure);
                        }
                    }

                    public void flush() {}

                    public void close() {}
                };
        logger.addHandler(blocker);
        var returned = new CompletableFuture<Void>();
        var item =
                new ZLinkServiceCompletionDispatcher.WorkItem() {
                    void dispatch() {
                        throw new IllegalStateException("blocked provider probe");
                    }
                };
        var dispatcher = ZLinkServiceCompletionDispatcher.INSTANCE;
        dispatcher.register(item);
        try {
            var caller =
                    new Thread(
                            () -> {
                                item.run();
                                returned.complete(null);
                            });
            caller.start();
            returned.get(2, TimeUnit.SECONDS);
            org.junit.jupiter.api.Assertions.assertTrue(entered.await(2, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            logger.removeHandler(blocker);
        }
    }
}
