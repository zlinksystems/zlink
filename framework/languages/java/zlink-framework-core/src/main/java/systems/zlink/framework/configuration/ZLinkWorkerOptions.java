package systems.zlink.framework.configuration;

import java.time.Duration;

/**
 * Configuration for the single elastic bounded worker pool backing {@code
 * context.runCpuWorker(...)}.
 *
 * <p>Defaults: {@code minThreads=0}, {@code maxThreads} allocated from the S1 budget {@code max(2,
 * max(2, cpuCount - coreIoThreads) - completionThreads)} (each split pool has a floor of 2 threads,
 * so the combined default may exceed the S1 budget while enforcing that floor), {@code
 * idleTimeout=30s}. Work waits for a worker when every worker is busy.
 */
public interface ZLinkWorkerOptions {
    ZLinkWorkerOptions minThreads(int minThreads);

    ZLinkWorkerOptions maxThreads(int maxThreads);

    ZLinkWorkerOptions idleTimeout(Duration idleTimeout);
}
