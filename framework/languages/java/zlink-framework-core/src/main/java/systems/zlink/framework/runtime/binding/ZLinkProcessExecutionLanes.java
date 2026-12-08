package systems.zlink.framework.runtime.binding;

import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;

import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Process-wide application lanes shared by all topologies. */
final class ZLinkProcessExecutionLanes {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkProcessExecutionLanes.class.getName());
    private static final ExecutorService APPLICATION =
            Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("zlink-jvm-application-dispatch-", 0).factory());

    private ZLinkProcessExecutionLanes() {}

    static Executor applicationLane() {
        return applicationLane(null);
    }

    static Executor applicationLane(ZLinkTelemetryOwner.Host telemetryHost) {
        return new SerialLane(APPLICATION, telemetryHost);
    }

    private static final class SerialLane implements Executor {
        private final Executor executor;
        private final ZLinkTelemetryOwner.Host telemetryHost;
        private final ConcurrentLinkedQueue<Runnable> pending = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean draining = new AtomicBoolean();

        private SerialLane(Executor executor, ZLinkTelemetryOwner.Host telemetryHost) {
            this.executor = executor;
            this.telemetryHost = telemetryHost;
        }

        @Override
        public void execute(Runnable command) {
            Runnable accepted = Objects.requireNonNull(command, "command");
            var applicationJob = ZLinkApplicationJobContext.transferToQueuedJob();
            Runnable carried =
                    () -> {
                        try (var ignored = ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                            accepted.run();
                        } finally {
                            if (applicationJob != null) {
                                applicationJob.close();
                            }
                        }
                    };
            pending.add(carried);
            try {
                schedule();
            } catch (RuntimeException rejected) {
                if (pending.remove(carried) && applicationJob != null) {
                    applicationJob.close();
                }
                throw rejected;
            }
        }

        private void schedule() {
            if (draining.compareAndSet(false, true)) {
                executor.execute(this::drain);
            }
        }

        private void drain() {
            try {
                Runnable command;
                while ((command = pending.poll()) != null) {
                    try {
                        command.run();
                    } catch (RuntimeException failure) {
                        ZLinkTelemetryOwner.log(
                                telemetryHost,
                                LOGGER,
                                Level.SEVERE,
                                () -> "application dispatch failed",
                                failure);
                    }
                }
            } finally {
                draining.set(false);
                if (!pending.isEmpty()) {
                    schedule();
                }
            }
        }
    }
}
