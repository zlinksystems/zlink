/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

public record ZLinkObjectOperationCompleted(byte[] terminalEnvelope)
        implements ZLinkObjectReserveResult {
    public ZLinkObjectOperationCompleted {
        if (terminalEnvelope == null) {
            throw new IllegalArgumentException("terminalEnvelope must not be null");
        }
        terminalEnvelope = terminalEnvelope.clone();
    }

    @Override
    public byte[] terminalEnvelope() {
        return terminalEnvelope.clone();
    }
}
