package systems.zlink.framework.locations.redis;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_ENCODED_BLOB_BYTES;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.relocationReferenceBytes;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.retentionMillis;

import io.lettuce.core.ScriptOutputType;

import systems.zlink.framework.locationprovider.ZLinkBlobAlreadyStored;
import systems.zlink.framework.locationprovider.ZLinkBlobConflict;
import systems.zlink.framework.locationprovider.ZLinkBlobFound;
import systems.zlink.framework.locationprovider.ZLinkBlobMissing;
import systems.zlink.framework.locationprovider.ZLinkBlobPutResult;
import systems.zlink.framework.locationprovider.ZLinkBlobReadResult;
import systems.zlink.framework.locationprovider.ZLinkBlobReference;
import systems.zlink.framework.locationprovider.ZLinkBlobRenewMissing;
import systems.zlink.framework.locationprovider.ZLinkBlobRenewResult;
import systems.zlink.framework.locationprovider.ZLinkBlobRenewed;
import systems.zlink.framework.locationprovider.ZLinkBlobStored;
import systems.zlink.framework.locationprovider.ZLinkRelocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class ZLinkRedisRelocationStore implements ZLinkRelocationStore, AutoCloseable {

    private enum ScriptToken {
        ALREADY("already"),
        COLLISION("collision"),
        STORED("stored"),
        MISSING("missing"),
        FOUND("found"),
        RENEWED("renewed");

        private static final java.util.Map<String, ScriptToken> BY_WIRE =
                java.util.Arrays.stream(values())
                        .collect(
                                java.util.stream.Collectors.toUnmodifiableMap(
                                        token -> token.wire, token -> token));
        private final String wire;

        ScriptToken(String wire) {
            this.wire = wire;
        }

        static ScriptToken decode(Object value) {
            return BY_WIRE.get(string(value));
        }
    }

    // Use one Redis clock for expiry decisions, writes, and StoreNow.
    private static final String EXPIRY =
            """
            local time = redis.call('TIME')
            local nowMs = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
            local expiresAtMs = redis.call('PEXPIRETIME', KEYS[1])
            local live = expiresAtMs > nowMs
            """;

    private static final String PUT =
            ZLinkRedisLocationConnection.script(
                    """
                    if redis.replicate_commands then redis.replicate_commands() end
                    """
                            + EXPIRY
                            + ZLinkRedisLocationConnection.RETENTION_EXPIRY
                            + """
                            local newExpiryMs = retentionExpiry(nowMs, tonumber(ARGV[2]))
                            if not newExpiryMs then return invalidRetention(nowMs) end
                            if live then
                                if redis.call('GET', KEYS[1]) == ARGV[1] then
                                    redis.call('PEXPIREAT', KEYS[1], newExpiryMs)
                                    return {'${ALREADY}', nowMs, newExpiryMs}
                                end
                                return {'${COLLISION}', nowMs}
                            end
                            redis.call('SET', KEYS[1], ARGV[1], 'PXAT', newExpiryMs)
                            return {'${STORED}', nowMs, newExpiryMs}
                            """,
                    ScriptToken.BY_WIRE);
    private static final String READ =
            ZLinkRedisLocationConnection.script(
                    EXPIRY
                            + """
                            if not live then return {'${MISSING}', nowMs} end
                            return {'${FOUND}', nowMs, expiresAtMs, redis.call('GET', KEYS[1])}
                            """,
                    ScriptToken.BY_WIRE);
    private static final String RENEW =
            ZLinkRedisLocationConnection.script(
                    """
                    if redis.replicate_commands then redis.replicate_commands() end
                    """
                            + EXPIRY
                            + ZLinkRedisLocationConnection.RETENTION_EXPIRY
                            + """
                            local newExpiryMs = retentionExpiry(nowMs, tonumber(ARGV[1]))
                            if not newExpiryMs then return invalidRetention(nowMs) end
                            if not live then return {'${MISSING}', nowMs} end
                            redis.call('PEXPIREAT', KEYS[1], newExpiryMs)
                            return {'${RENEWED}', nowMs, newExpiryMs}
                            """,
                    ScriptToken.BY_WIRE);

    final ZLinkRedisLocationConnection<byte[], byte[]> connection;
    private final byte[] keyPrefix;

    public ZLinkRedisRelocationStore(ZLinkRedisRelocationOptions options) {
        ZLinkRedisRelocationOptions validated = Objects.requireNonNull(options, "options");
        validated.validate();
        connection = ZLinkRedisLocationConnection.forBinaryKeys(validated.redisUri());
        keyPrefix = bytes(validated.keyPrefix() + ":{zlink-relocation-v1}:blob:");
    }

    @Override
    public CompletionStage<ZLinkBlobPutResult> put(
            ZLinkBlobReference reference,
            byte[] payload,
            Duration retention,
            ZLinkStoreCancellation cancellation) {
        byte[] key = key(relocationReferenceBytes(reference));
        return connection.run(
                () -> {
                    byte[] snapshot = requirePayload(payload);
                    long retentionMs = retentionMillis(retention);
                    if (cancelled(cancellation)) {
                        return cancelledStage();
                    }
                    return connection
                            .commands()
                            .thenCompose(
                                    redis ->
                                            redis.<List<Object>>eval(
                                                    PUT,
                                                    ScriptOutputType.MULTI,
                                                    new byte[][] {key},
                                                    snapshot,
                                                    bytes(Long.toString(retentionMs))))
                            .thenApply(
                                    raw -> {
                                        var status =
                                                ScriptToken.decode(
                                                        ZLinkRedisLocationConnection
                                                                .retentionResult(raw.getFirst()));
                                        Instant storeNow = Instant.ofEpochMilli(number(raw.get(1)));
                                        if (status == ScriptToken.COLLISION) {
                                            return new ZLinkBlobConflict(storeNow);
                                        }
                                        Instant expiresAt =
                                                Instant.ofEpochMilli(number(raw.get(2)));
                                        return status == ScriptToken.ALREADY
                                                ? new ZLinkBlobAlreadyStored(expiresAt, storeNow)
                                                : new ZLinkBlobStored(expiresAt, storeNow);
                                    });
                });
    }

    @Override
    public CompletionStage<ZLinkBlobReadResult> read(
            ZLinkBlobReference reference, ZLinkStoreCancellation cancellation) {
        byte[] key = key(relocationReferenceBytes(reference));
        return connection.run(
                () -> {
                    if (cancelled(cancellation)) {
                        return cancelledStage();
                    }
                    return connection
                            .commands()
                            .thenCompose(
                                    redis ->
                                            redis.<List<Object>>eval(
                                                    READ,
                                                    ScriptOutputType.MULTI,
                                                    new byte[][] {key}))
                            .thenApply(
                                    raw -> {
                                        Instant now = Instant.ofEpochMilli(number(raw.get(1)));
                                        if (ScriptToken.decode(raw.getFirst())
                                                == ScriptToken.MISSING) {
                                            return new ZLinkBlobMissing(now);
                                        }
                                        return new ZLinkBlobFound(
                                                rawBytes(raw.get(3)),
                                                Instant.ofEpochMilli(number(raw.get(2))),
                                                now);
                                    });
                });
    }

    @Override
    public CompletionStage<ZLinkBlobRenewResult> renew(
            ZLinkBlobReference reference, Duration retention, ZLinkStoreCancellation cancellation) {
        byte[] key = key(relocationReferenceBytes(reference));
        return connection.run(
                () -> {
                    long retentionMs = retentionMillis(retention);
                    if (cancelled(cancellation)) {
                        return cancelledStage();
                    }
                    return connection
                            .commands()
                            .thenCompose(
                                    redis ->
                                            redis.<List<Object>>eval(
                                                    RENEW,
                                                    ScriptOutputType.MULTI,
                                                    new byte[][] {key},
                                                    bytes(Long.toString(retentionMs))))
                            .thenApply(
                                    raw -> {
                                        var status =
                                                ScriptToken.decode(
                                                        ZLinkRedisLocationConnection
                                                                .retentionResult(raw.getFirst()));
                                        Instant storeNow = Instant.ofEpochMilli(number(raw.get(1)));
                                        return status == ScriptToken.MISSING
                                                ? new ZLinkBlobRenewMissing(storeNow)
                                                : new ZLinkBlobRenewed(
                                                        Instant.ofEpochMilli(number(raw.get(2))),
                                                        storeNow);
                                    });
                });
    }

    @Override
    public CompletionStage<Void> delete(
            ZLinkBlobReference reference, ZLinkStoreCancellation cancellation) {
        byte[] key = key(relocationReferenceBytes(reference));
        return connection.run(
                () -> {
                    if (cancelled(cancellation)) {
                        return cancelledStage();
                    }
                    return connection
                            .commands()
                            .thenCompose(redis -> redis.del(key))
                            .thenApply(count -> null);
                });
    }

    @Override
    public void close() {
        connection.close();
    }

    private byte[] key(byte[] reference) {
        byte[] combined = Arrays.copyOf(keyPrefix, keyPrefix.length + reference.length);
        System.arraycopy(reference, 0, combined, keyPrefix.length, reference.length);
        return combined;
    }

    private static byte[] requirePayload(byte[] payload) {
        byte[] snapshot = Objects.requireNonNull(payload, "payload").clone();
        if (snapshot.length > MAX_ENCODED_BLOB_BYTES) {
            throw new IllegalArgumentException(
                    "relocation Store encoded blob exceeds 64 MiB + 23 bytes");
        }
        return snapshot;
    }

    private static boolean cancelled(ZLinkStoreCancellation cancellation) {
        return Objects.requireNonNull(cancellation, "cancellation").isCancellationRequested();
    }

    private static <T> CompletionStage<T> cancelledStage() {
        return CompletableFuture.failedFuture(
                new CancellationException("store operation was cancelled before I/O"));
    }

    private static long number(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        // Full-range u64 decimal strings (bit 63 set) are legal wire
        // values; Long.parseLong rejects them. Signed values (e.g. "-1"
        // sentinels) keep the signed parse.
        String text = string(value);
        return text.startsWith("-") ? Long.parseLong(text) : Long.parseUnsignedLong(text);
    }

    private static String string(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return value == null ? "" : value.toString();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] rawBytes(Object value) {
        if (value instanceof byte[] raw) {
            return raw;
        }
        return value == null ? new byte[0] : bytes(value.toString());
    }
}
