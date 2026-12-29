package systems.zlink.framework.runtime.internal.execution;

/** An asynchronous worker keeps its shutdown listener until its application stage returns. */
public interface ZLinkWorkerShutdown extends Runnable {
    void awaitReturn();
}
