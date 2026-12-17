package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamPayload;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamReader;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.zip.CRC32C;

/**
 * Deep module for the direct relocation payload transfer (spec 28 §4.2-§4.3).
 *
 * <p>It owns everything a caller would otherwise need to know about moving a captured payload from
 * source memory to a target: the CRC-32C manifest, the chunk split, the in-flight payload budget
 * with its Phase-1 conservative bound, and the target-side ordinal assembly with its
 * explicit-failure verification rules. Callers see four operations — {@link #manifest}, {@link
 * #chunks}, {@link Budget} and {@link Assembler}.
 */
final class ZLinkRelocationPayloadTransfer {
    /**
     * Phase-1 conservative effective-budget bound. Until the Core exposes an observation API for
     * per-pipe applied HWM and accounted charge, the effective budget is min(configured, this
     * constant) — a value safe for every pipe role floor (spec 28 §5.3 implementation note).
     */
    static final long CONSERVATIVE_BUDGET_BYTES = 4L * 1024 * 1024;

    private ZLinkRelocationPayloadTransfer() {}

    /** Builds the PREPARE manifest for one captured payload. */
    static ZLinkCanonicalRelocationProtocol.Manifest manifest(byte[] payload, int chunkLimitBytes) {
        Objects.requireNonNull(payload, "payload");
        if (chunkLimitBytes <= 0) {
            throw new IllegalArgumentException("relocation chunk limit must be positive");
        }
        int chunkCount =
                payload.length == 0 ? 0 : (payload.length + chunkLimitBytes - 1) / chunkLimitBytes;
        return new ZLinkCanonicalRelocationProtocol.Manifest(
                payload.length, chunkCount, crc32c(payload));
    }

    /** Splits the payload into ordinal-ordered chunks of the given size. */
    static List<byte[]> chunks(byte[] payload, int chunkLimitBytes) {
        Objects.requireNonNull(payload, "payload");
        List<byte[]> result = new ArrayList<>();
        for (int offset = 0; offset < payload.length; offset += chunkLimitBytes) {
            result.add(
                    Arrays.copyOfRange(
                            payload, offset, Math.min(payload.length, offset + chunkLimitBytes)));
        }
        return result;
    }

    static long crc32c(byte[] payload) {
        CRC32C checksum = new CRC32C();
        checksum.update(payload, 0, payload.length);
        return checksum.getValue();
    }

    /**
     * Phase-1 in-flight payload budget (spec 28 §5.3). Charges are counted from chunk submission to
     * its transport terminal. A full budget delays the next chunk and new unit admission; it never
     * fails a started relocation, and a payload larger than the budget still flows because one
     * chunk never exceeds the effective budget.
     */
    static final class Budget {
        private final long peerBudgetBytes;
        private final long nodeBudgetBytes;
        private final int effectiveChunkBytes;
        private final Map<RoutingId, Long> peerInFlight = new HashMap<>();
        private long nodeInFlight;
        private final ArrayDeque<Waiter> waiters = new ArrayDeque<>();

        Budget(long chunkLimitBytes, long peerBudgetBytes, long nodeBudgetBytes) {
            if (chunkLimitBytes <= 0 || peerBudgetBytes < 0 || nodeBudgetBytes < 0) {
                throw new IllegalArgumentException(
                        "relocation transfer budget configuration is invalid");
            }
            this.peerBudgetBytes = effectiveBudget(peerBudgetBytes);
            this.nodeBudgetBytes = effectiveBudget(nodeBudgetBytes);
            long chunk = chunkLimitBytes;
            if (this.peerBudgetBytes > 0) {
                chunk = Math.min(chunk, this.peerBudgetBytes);
            }
            if (this.nodeBudgetBytes > 0) {
                chunk = Math.min(chunk, this.nodeBudgetBytes);
            }
            this.effectiveChunkBytes = (int) Math.min(chunk, Integer.MAX_VALUE);
        }

        private static long effectiveBudget(long configured) {
            return configured == 0 ? 0 : Math.min(configured, CONSERVATIVE_BUDGET_BYTES);
        }

        /** The effective chunk size after all budget bounds. */
        int effectiveChunkBytes() {
            return effectiveChunkBytes;
        }

        /**
         * The effective chunk size additionally bounded by one relocation's advertised receive
         * limit (spec 15 §4.2) — {@code 0} means not advertised, so only the node-local budget
         * bound applies.
         */
        int effectiveChunkBytes(long advertisedReceiveChunkLimitBytes) {
            if (advertisedReceiveChunkLimitBytes <= 0) {
                return effectiveChunkBytes;
            }
            return (int) Math.min(effectiveChunkBytes, advertisedReceiveChunkLimitBytes);
        }

        /**
         * Waits until a new relocation unit may apply its source admission seal — the seal-side
         * wait of spec 28 §5.3. The unit keeps handling messages while it waits.
         */
        CompletionStage<Void> awaitUnitAdmission() {
            return acquire(null, 0);
        }

        /** Waits for headroom, then charges the chunk submission. */
        CompletionStage<Void> acquire(RoutingId peer, int bytes) {
            if (bytes < 0) {
                throw new IllegalArgumentException("budget charge must not be negative");
            }
            synchronized (this) {
                if (hasHeadroom(peer, bytes)) {
                    charge(peer, bytes);
                    return CompletableFuture.completedFuture(null);
                }
                Waiter waiter = new Waiter(peer, bytes);
                waiters.addLast(waiter);
                return waiter.admitted;
            }
        }

        /** Releases the charge after the chunk submission terminal. */
        void release(RoutingId peer, int bytes) {
            List<Waiter> admitted = new ArrayList<>();
            synchronized (this) {
                charge(peer, -bytes);
                var iterator = waiters.iterator();
                while (iterator.hasNext()) {
                    Waiter waiter = iterator.next();
                    if (hasHeadroom(waiter.peer, waiter.bytes)) {
                        charge(waiter.peer, waiter.bytes);
                        iterator.remove();
                        admitted.add(waiter);
                    }
                }
            }
            for (Waiter waiter : admitted) {
                waiter.admitted.complete(null);
            }
        }

        private boolean hasHeadroom(RoutingId peer, int bytes) {
            long peerCurrent = peer == null ? 0L : peerInFlight.getOrDefault(peer, 0L);
            boolean peerFits =
                    peer == null
                            || peerBudgetBytes == 0
                            || peerCurrent == 0
                            || peerCurrent + bytes <= peerBudgetBytes;
            boolean nodeFits =
                    nodeBudgetBytes == 0
                            || nodeInFlight == 0
                            || nodeInFlight + bytes <= nodeBudgetBytes;
            return peerFits && nodeFits;
        }

        private void charge(RoutingId peer, long bytes) {
            if (peer != null) {
                long next = Math.max(0L, peerInFlight.getOrDefault(peer, 0L) + bytes);
                if (next == 0) {
                    peerInFlight.remove(peer);
                } else {
                    peerInFlight.put(peer, next);
                }
            }
            nodeInFlight = Math.max(0L, nodeInFlight + bytes);
        }

        private record Waiter(RoutingId peer, int bytes, CompletableFuture<Void> admitted) {
            Waiter(RoutingId peer, int bytes) {
                this(peer, bytes, new CompletableFuture<>());
            }
        }
    }

    /**
     * Validates command 52 chunks in transport order (spec 28 §4.3). The decoder projects records
     * as they arrive and publishes them together after the final length and CRC checks. Exact wire
     * bytes stay in owned, segmented chunks.
     */
    static final class Assembler {
        private final ZLinkCanonicalRelocationProtocol.Manifest manifest;
        private final CompletableFuture<StreamPayload> assembled = new CompletableFuture<>();
        private StreamReader reader;

        Assembler(ZLinkCanonicalRelocationProtocol.Manifest manifest) {
            this.manifest = Objects.requireNonNull(manifest, "manifest");
            reader = new StreamReader(manifest.totalLength(), manifest.checksumCrc32c());
            if (manifest.chunkCount() == 0) finish();
        }

        CompletionStage<StreamPayload> assembled() {
            return assembled;
        }

        /**
         * Accepts one state chunk. Identical duplicates are idempotent. An ordinal gap or a
         * conflicting duplicate fails the assembly.
         */
        synchronized void accept(long chunkOrdinal, byte[] chunkData) {
            Objects.requireNonNull(chunkData, "chunkData");
            if (assembled.isDone()) return;
            if (chunkOrdinal < 0 || chunkOrdinal >= manifest.chunkCount()) {
                fail(
                        new IllegalStateException(
                                "relocation state chunk ordinal is outside the manifest"));
                return;
            }
            if (chunkOrdinal < reader.chunkCount()) {
                if (!reader.matchesChunk((int) chunkOrdinal, chunkData)) {
                    fail(
                            new IllegalStateException(
                                    "relocation state chunk conflicts with an already staged chunk"));
                }
                return;
            }
            if (chunkOrdinal != reader.chunkCount()) {
                fail(new IllegalStateException("relocation state chunk ordinal is out of order"));
                return;
            }
            try {
                reader.push(chunkData);
            } catch (IllegalArgumentException invalid) {
                fail(new IllegalStateException(invalid.getMessage(), invalid));
                return;
            }
            if (reader.chunkCount() == manifest.chunkCount()) finish();
        }

        /** Discards partially staged chunks before a replacement batch (spec 28 §4.4). */
        synchronized void discardPartial() {
            if (assembled.isDone()) return;
            reader = new StreamReader(manifest.totalLength(), manifest.checksumCrc32c());
        }

        private void finish() {
            try {
                StreamPayload payload = reader.finish();
                reader = null;
                assembled.complete(payload);
            } catch (IllegalArgumentException invalid) {
                fail(new IllegalStateException(invalid.getMessage(), invalid));
            }
        }

        private void fail(IllegalStateException cause) {
            if (assembled.isDone()) return;
            reader = null;
            assembled.completeExceptionally(cause);
        }
    }

    /** Startup-only transfer configuration snapshot. */
    record Options(
            long chunkLimitBytes,
            long inFlightPayloadBudgetBytes,
            long nodeInFlightPayloadBudgetBytes,
            Duration cutoverWaitTimeout,
            Duration messageFollowDuration) {
        Options {
            if (chunkLimitBytes <= 0
                    || inFlightPayloadBudgetBytes < 0
                    || nodeInFlightPayloadBudgetBytes < 0) {
                throw new IllegalArgumentException("relocation transfer options are invalid");
            }
            Objects.requireNonNull(cutoverWaitTimeout, "cutoverWaitTimeout");
            Objects.requireNonNull(messageFollowDuration, "messageFollowDuration");
            if (cutoverWaitTimeout.isZero()
                    || cutoverWaitTimeout.isNegative()
                    || messageFollowDuration.isNegative()) {
                throw new IllegalArgumentException("relocation transfer timeouts are invalid");
            }
        }

        static Options defaults() {
            var defaults = new ZLinkLocationOptions();
            return new Options(
                    defaults.relocationPayloadChunkLimitBytes(),
                    defaults.relocationInFlightPayloadBudgetBytes(),
                    defaults.relocationNodeInFlightPayloadBudgetBytes(),
                    defaults.relocationCutoverWaitTimeout(),
                    defaults.messageFollowDuration());
        }
    }
}
