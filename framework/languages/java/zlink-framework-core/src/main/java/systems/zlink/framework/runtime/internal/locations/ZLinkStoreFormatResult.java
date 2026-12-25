/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

/** Outcome of preparing the Location Store format before an owner lease claim. */
public enum ZLinkStoreFormatResult {
    READY,
    /** The namespace no longer holds the Store ID this host remembers. */
    STORE_CHANGED
}
