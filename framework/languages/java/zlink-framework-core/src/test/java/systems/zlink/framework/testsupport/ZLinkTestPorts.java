/* SPDX-License-Identifier: Apache-2.0 */
package systems.zlink.framework.testsupport;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;

/** Ports for a test that must know a port before it is bound, or after it was released. */
public final class ZLinkTestPorts {
    // The core tests run in several processes. A port that one of them got from the system and
    // released can go to another, so these come from below the range the system hands out, and each
    // Gradle worker has its own part.
    private static final int FIRST = 20_000;
    private static final int PER_WORKER = 100;
    private static final int WORKERS = 100;

    private static final int BASE =
            FIRST + Integer.getInteger("org.gradle.test.worker", 0) % WORKERS * PER_WORKER;
    private static int used;

    private ZLinkTestPorts() {}

    /** Returns a port nobody listens on. It is not returned again by this process. */
    public static synchronized int unused() throws IOException {
        while (used < PER_WORKER) {
            int port = BASE + used++;
            try (ServerSocket probe = new ServerSocket()) {
                probe.bind(new InetSocketAddress(port));
                return port;
            } catch (java.net.BindException taken) {
                // Another program has it.
            }
        }
        throw new IllegalStateException("this process has used all of its test ports");
    }
}
