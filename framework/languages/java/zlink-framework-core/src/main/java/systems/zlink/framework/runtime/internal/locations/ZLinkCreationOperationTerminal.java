package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;

import java.time.Instant;
import java.util.Objects;

/** Durable terminal replayed only to the exact creation operation. */
public record ZLinkCreationOperationTerminal(
        ZLinkCreationOperationIdentity operation,
        ZLinkObjectReservation reservation,
        ZLinkCreationTerminalState state,
        byte[] terminalEnvelope,
        Instant expiresAt) {
    public static final int MAX_REPLY_ENVELOPE_SIZE =
            (int) ServiceWireValidator.BOUNDS.creationTerminalEnvelopeBytes;

    public ZLinkCreationOperationTerminal {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(reservation, "reservation");
        Objects.requireNonNull(state, "state");
        terminalEnvelope = Objects.requireNonNull(terminalEnvelope, "terminalEnvelope").clone();
        Objects.requireNonNull(expiresAt, "expiresAt");
        if (terminalEnvelope.length > MAX_REPLY_ENVELOPE_SIZE) {
            throw new IllegalArgumentException(
                    "terminalEnvelope must contain at most " + MAX_REPLY_ENVELOPE_SIZE + " bytes");
        }
    }

    @Override
    public byte[] terminalEnvelope() {
        return terminalEnvelope.clone();
    }
}
