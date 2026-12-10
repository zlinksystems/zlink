package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Durable terminal replayed only to the exact creation operation. */
public record ZLinkCreationOperationTerminal(
        ZLinkCreationOperationIdentity operation,
        ZLinkObjectReservation reservation,
        ZLinkCreationTerminalState state,
        byte[] terminalEnvelope,
        Instant expiresAt) {
    public static final Duration RETENTION = Duration.ofMinutes(5);

    public ZLinkCreationOperationTerminal {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(reservation, "reservation");
        Objects.requireNonNull(state, "state");
        terminalEnvelope = Objects.requireNonNull(terminalEnvelope, "terminalEnvelope").clone();
        Objects.requireNonNull(expiresAt, "expiresAt");
        if (terminalEnvelope.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
            throw new IllegalArgumentException("terminalEnvelope must contain at most 1 MiB");
        }
    }

    @Override
    public byte[] terminalEnvelope() {
        return terminalEnvelope.clone();
    }
}
