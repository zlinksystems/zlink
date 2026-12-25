/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

/** A RouteMesh node that carries Store times between hosts in its liveness probes. */
public interface ZLinkStoreNewsMesh {
    /** Tells {@code right} about connections and acknowledgments, and sends its news. */
    void exchangeStoreNews(ZLinkExecutionRight right);

    /** Sends a new probe on each connection the current confirmation still waits for. */
    void probeUnansweredContacts();
}
