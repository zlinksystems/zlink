/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.sockets;

import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Shared by socket strands for the lifetime of this binding class loader. */
final class CompletionWorkers {
    private static final HandoffQueue HANDOFF = new HandoffQueue();
    private static final ThreadPoolExecutor WORKERS = new ThreadPoolExecutor(
        1, Integer.MAX_VALUE, 10, TimeUnit.SECONDS, HANDOFF,
        Thread.ofPlatform().daemon().inheritInheritableThreadLocals(false)
            .name("zlink-completion-", 0).factory(),
        (task, pool) -> HANDOFF.put(task));

    private CompletionWorkers() {
    }

    static void ensureStarted() {
        // Fail socket construction before accepting any notifications if even
        // the first worker cannot start. Keep it alive across socket closes.
        WORKERS.prestartCoreThread();
    }

    static void execute(Runnable ticket) {
        try {
            WORKERS.execute(ticket);
        } catch (OutOfMemoryError exhausted) {
            // Native thread creation failed. The prestarted worker takes from
            // this same queue, including when it is just about to park.
            HANDOFF.put(ticket);
        }
    }

    private static final class HandoffQueue extends LinkedTransferQueue<Runnable> {
        private static final long serialVersionUID = 1L;

        @Override
        public boolean offer(Runnable ticket) {
            // Let the executor add a worker when no idle worker can take this
            // strand. Only failed expansion uses the queued put path.
            return tryTransfer(ticket);
        }
    }
}
