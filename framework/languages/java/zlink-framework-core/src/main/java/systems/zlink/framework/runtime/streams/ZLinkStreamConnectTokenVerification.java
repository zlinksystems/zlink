package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.configuration.ZLinkConnectTokenVerificationOptions;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.streams.ZLinkConnectTokenClaims;
import systems.zlink.framework.streams.ZLinkConnectTokens;
import systems.zlink.framework.streams.ZLinkSessionActor;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

final class ZLinkStreamConnectTokenVerification {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkStreamConnectTokenVerification.class.getName());

    // Spent key covers only the AEAD-authenticated nonce + sealed private block (37..1085);
    // create_timestamp, timeout, addresses, keys and padding are unauthenticated.
    private static final int SEALED_OFFSET = 13 + 8 + 8 + 8;
    private static final int SEALED_LENGTH = 24 + 1024;

    private final byte[] key;
    private final byte[] previousKey;
    private final long protocolId;
    private final String spotAddress;
    private final String nodeName;
    private final Clock clock;
    private final ZLinkMessageFlowTracer flow;
    private final ConsumptionRecord record;

    /**
     * Shares the consumption record with started nodes that verify the same Spot address, current
     * key and protocol ID. The authentication handler reserves and settles tokens in this record
     * for UDP and secure STREAM transports alike.
     */
    ZLinkStreamConnectTokenVerification(
            ZLinkConnectTokenVerificationOptions options,
            String nodeName,
            Clock clock,
            ZLinkMessageFlowTracer flow,
            List<ZLinkStreamConnectTokenVerification> started) {
        this.key = options.key();
        this.previousKey = options.previousKey();
        this.protocolId = options.protocolId().orElseThrow();
        this.spotAddress = options.spotAddress();
        this.nodeName = nodeName;
        this.clock = clock;
        this.flow = flow;
        this.record =
                started.stream()
                        .filter(
                                other ->
                                        other.protocolId == protocolId
                                                && other.spotAddress.equals(spotAddress)
                                                && MessageDigest.isEqual(other.key, key))
                        .map(other -> other.record)
                        .findFirst()
                        .orElseGet(() -> new ConsumptionRecord(clock.instant()));
    }

    private Result reserve(
            Authentication authentication,
            String hash,
            ZLinkUdpConnectTokenOpener.Opened opened,
            long clientId) {
        Instant now = clock.instant();
        var byExpiry = record.byExpiry;
        var tokens = record.tokens;
        while (!byExpiry.isEmpty() && !byExpiry.first().expiresAt().isAfter(now)) {
            Reservation expired = byExpiry.pollFirst();
            tokens.remove(expired.hash());
        }

        var claims = opened.claims();
        Instant issuedAt = claims.issuedAt();
        Instant expiresAt = opened.expiresAt();
        Duration lifetime = Duration.between(issuedAt, expiresAt);
        long allowance = Math.max(1, Math.min(5, lifetime.toSeconds()));
        if (lifetime.isNegative()
                || lifetime.compareTo(Duration.ofSeconds(61)) > 0
                || !expiresAt.isAfter(now)
                || issuedAt.isBefore(record.startedAt.minusSeconds(allowance))
                || issuedAt.isAfter(now.plusSeconds(allowance))) {
            return Result.INVALID_OR_EXPIRED;
        }
        if (claims.clientId() != clientId) return Result.WRONG_CLIENT;
        if (!spotAddress.equals(claims.spotAddress())) return Result.WRONG_SERVER;
        if (tokens.containsKey(hash)) return Result.SPENT;

        var reservation = new Reservation(hash, expiresAt);
        tokens.put(hash, reservation);
        byExpiry.add(reservation);
        authentication.reservation = reservation;
        return Result.ACCEPTED;
    }

    private void observe(Result result) {
        ZLinkRuntimeMetrics.increment(
                ZLinkRuntimeMetrics.Metric.STREAM_CONNECT_TOKEN_VALIDATIONS.metricName(),
                result.tags);
        ZLinkTelemetryOwner.log(
                flow.telemetryHost(),
                LOGGER,
                result == Result.ACCEPTED ? Level.INFO : Level.WARNING,
                () ->
                        "STREAM connect token validation result "
                                + result.label
                                + " for node "
                                + nodeName
                                + ".",
                null);
    }

    private static String digest(byte[] token, int offset, int length) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(token, offset, length);
            return HexFormat.of().formatHex(sha.digest());
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 is unavailable", failure);
        }
    }

    final class Session implements ZLinkConnectTokens {
        private final BooleanSupplier closed;
        // Written under the record monitor; awaitingBind reads them without it.
        private volatile Authentication active;
        private volatile boolean consumed;

        Session(BooleanSupplier closed) {
            this.closed = closed;
        }

        /**
         * True until the verified token binds an Actor. Unreliable messages are dropped in both
         * directions until then. A later unbind does not undo it: the token belongs to the
         * connection, and only a failed authentication takes it back.
         */
        boolean awaitingBind() {
            // finish publishes consumed before it clears active, so active is read first.
            Authentication current = active;
            return (current == null || !current.bound) && !consumed;
        }

        void begin(ZLinkStreamHeader header) {
            synchronized (record) {
                if (!closed.getAsBoolean()) {
                    active = new Authentication(header);
                }
            }
        }

        @Override
        public Optional<ZLinkConnectTokenClaims> tryVerify(byte[] token, long clientId) {
            Authentication current;
            boolean spent;
            synchronized (record) {
                current = active;
                if (current == null || closed.getAsBoolean()) return Optional.empty();
                spent = consumed || current.reservation != null;
            }
            if (spent) {
                observe(Result.SPENT);
                return Optional.empty();
            }

            ZLinkUdpConnectTokenOpener.Opened opened = null;
            String hash = null;
            if (token != null && token.length == ZLinkUdpConnectTokenOpener.TOKEN_BYTES) {
                byte[] snapshot = token.clone();
                try {
                    opened =
                            ZLinkUdpConnectTokenOpener.open(protocolId, snapshot, key, previousKey);
                    if (opened != null) hash = digest(snapshot, SEALED_OFFSET, SEALED_LENGTH);
                } finally {
                    java.util.Arrays.fill(snapshot, (byte) 0);
                }
            }
            Result result;
            synchronized (record) {
                if (active != current || closed.getAsBoolean()) return Optional.empty();
                if (current.reservation != null) {
                    result = Result.SPENT;
                } else if (opened == null) {
                    result = Result.INVALID_OR_EXPIRED;
                } else {
                    result = reserve(current, hash, opened, clientId);
                }
            }
            observe(result);
            return result == Result.ACCEPTED ? Optional.of(opened.claims()) : Optional.empty();
        }

        CompletionStage<ZLinkSessionActor> bind(Supplier<CompletionStage<ZLinkSessionActor>> bind) {
            Authentication current;
            synchronized (record) {
                current = active;
                if (closed.getAsBoolean()
                        || (!consumed && (current == null || current.reservation == null))) {
                    return authenticationFailed();
                }
                // An authenticated connection binds without a reservation of its own.
                if (consumed) current = null;
            }
            Authentication authentication = current;
            return bind.get()
                    .thenCompose(
                            actor -> {
                                if (authentication == null || recordBind(authentication)) {
                                    return CompletableFuture.completedFuture(actor);
                                }
                                // The authentication failed while the bind was running, so nothing
                                // else undoes it.
                                return actor.notifyDisconnected()
                                        .handle((ignored, failure) -> null)
                                        .thenCompose(ignored -> authenticationFailed());
                            });
        }

        /** False when the authentication that started the bind has failed. */
        private boolean recordBind(Authentication authentication) {
            synchronized (record) {
                if (active == authentication) authentication.bound = true;
                return active == authentication || !authentication.failed;
            }
        }

        private static CompletionStage<ZLinkSessionActor> authenticationFailed() {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION, "Authentication failed."));
        }

        void reject(ZLinkStreamHeader header) {
            synchronized (record) {
                if (active != null && active.header == header) active.rejected = true;
            }
        }

        /**
         * Ends the authentication. A successful one consumes its token. A failed one returns its
         * reservation: the caller undoes the binds and then calls {@link #release}, so the token
         * cannot bind on another connection while this one still holds the Actor.
         */
        Reservation finish(ZLinkStreamHeader header, boolean succeeded) {
            synchronized (record) {
                if (active == null || (header != null && active.header != header)) return null;

                Authentication completed = active;
                Reservation reservation = completed.reservation;
                if (reservation != null
                        && succeeded
                        && completed.bound
                        && !completed.rejected
                        && !closed.getAsBoolean()) {
                    consumed = true;
                    reservation = null;
                } else {
                    completed.failed = true;
                }
                active = null;
                return reservation;
            }
        }

        /** Lets the token of a failed authentication be used again. */
        void release(Reservation reservation) {
            synchronized (record) {
                if (reservation != null
                        && record.tokens.get(reservation.hash()) == reservation) {
                    record.tokens.remove(reservation.hash());
                    record.byExpiry.remove(reservation);
                }
            }
        }
    }

    record Reservation(String hash, Instant expiresAt) {}

    /**
     * One server instance's record of reserved and spent tokens. Its monitor protects both indexes
     * and the state of every session that verifies against it.
     */
    private static final class ConsumptionRecord {
        private final Instant startedAt;
        private final Map<String, Reservation> tokens = new HashMap<>();
        private final NavigableSet<Reservation> byExpiry =
                new TreeSet<>(
                        Comparator.comparing(Reservation::expiresAt)
                                .thenComparing(Reservation::hash));

        ConsumptionRecord(Instant startedAt) {
            this.startedAt = startedAt;
        }
    }

    private static final class Authentication {
        private final ZLinkStreamHeader header;
        private Reservation reservation;
        private volatile boolean bound;
        private boolean rejected;
        private boolean failed;

        Authentication(ZLinkStreamHeader header) {
            this.header = header;
        }
    }

    private enum Result {
        ACCEPTED("accepted"),
        INVALID_OR_EXPIRED("invalid_or_expired"),
        WRONG_CLIENT("wrong_client"),
        WRONG_SERVER("wrong_server"),
        SPENT("spent");

        private final String label;
        private final Map<String, String> tags;

        Result(String label) {
            this.label = label;
            this.tags = Map.of(ZLinkRuntimeMetrics.Tag.RESULT.wire(), label);
        }
    }
}
