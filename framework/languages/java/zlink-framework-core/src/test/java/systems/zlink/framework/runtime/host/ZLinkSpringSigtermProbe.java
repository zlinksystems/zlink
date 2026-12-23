package systems.zlink.framework.runtime.host;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;

import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;
import systems.zlink.framework.testsupport.ZLinkBlockedCarriers;
import systems.zlink.framework.testsupport.ZLinkHostServing;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Child JVM of {@link ZLinkBlockedCarrierShutdownTest}: a Spring host with every carrier held gets
 * SIGTERM. The Framework's own shutdown hook stops it, with the deadline that hook uses.
 */
public final class ZLinkSpringSigtermProbe {
    static final int SIGTERM_EXIT = 128 + 15;

    @Configuration
    @EnableZLinkFramework
    static class EnabledFramework {}

    public static void main(String[] args) {
        ZLinkBlockedCarriers.runAndExit(
                () -> {
                    run();
                    return null;
                });
    }

    private static void run() throws Exception {
        var configured = new CompletableFuture<DefaultZLinkFrameworkOptions>();
        var context = new AnnotationConfigApplicationContext();
        context.registerBean(
                ZLinkFrameworkConfigurer.class,
                () ->
                        options -> {
                            configured.complete((DefaultZLinkFrameworkOptions) options);
                            ZLinkBlockedCarrierShutdownProbe.addHeldChannel(options);
                        });
        context.register(EnabledFramework.class);
        context.refresh();
        context.registerShutdownHook();
        var runtime = context.getBean(ZLinkFrameworkRuntime.class);
        ZLinkHostServing.await(runtime);
        ZLinkBlockedCarrierShutdownProbe.holdRequest(runtime);
        ZLinkBlockedCarriers.hold();
        var reported = new CountDownLatch(1);
        ZLinkBlockedCarriers.reportStop(
                configured.get(0, TimeUnit.SECONDS).registration(),
                ZLinkFrameworkRuntime.DEFAULT_TERMINATION_DEADLINE,
                true,
                () -> false,
                () -> {
                    var stopped = new CompletableFuture<ZLinkFrameworkTerminationResult>();
                    // A later shutdown() call shares the result of the one Spring's hooks start.
                    // It must not be the first: then it would stop the host in their place.
                    Runtime.getRuntime()
                            .addShutdownHook(
                                    new Thread(
                                            () -> {
                                                if (awaitSpringStop(runtime))
                                                    runtime.shutdown()
                                                            .thenAccept(stopped::complete);
                                                else
                                                    stopped.completeExceptionally(
                                                            new AssertionError(
                                                                    "Spring did not stop the"
                                                                            + " host"));
                                                // The JVM halts once its hooks return.
                                                awaitReport(reported);
                                            }));
                    try {
                        new ProcessBuilder(
                                        "kill",
                                        "-TERM",
                                        Long.toString(ProcessHandle.current().pid()))
                                .start()
                                .waitFor();
                    } catch (Exception failure) {
                        stopped.completeExceptionally(failure);
                    }
                    return stopped;
                });
        reported.countDown();
        // The JVM ends with the exit code of the signal.
        Thread.sleep(Long.MAX_VALUE);
    }

    /**
     * Reads a flag of the stop owner; the public status waits for a lane, which needs a carrier.
     */
    private static boolean awaitSpringStop(ZLinkFrameworkRuntime runtime) {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!runtime.hostStop.draining()) {
            if (System.nanoTime() - limit > 0) return false;
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        return true;
    }

    private static void awaitReport(CountDownLatch reported) {
        try {
            reported.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
