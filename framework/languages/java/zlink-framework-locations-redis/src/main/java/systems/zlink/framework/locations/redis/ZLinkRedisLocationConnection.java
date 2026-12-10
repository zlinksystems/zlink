package systems.zlink.framework.locations.redis;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_STORE_TIME_MILLIS;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.RedisCodec;

import systems.zlink.framework.locationprovider.internal.ZLinkStoreOperationLifetime;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Redis connection wrapper shared by the Location Store providers.
 *
 * <p>Location uses string keys and binary values. Relocation uses binary keys and values with no
 * schema check.
 */
final class ZLinkRedisLocationConnection<K, V> {
    private static final String SCHEMA_FORMAT = "location-authority-hybrid-v1";
    private static final int SCHEMA_EPOCH = 1;
    private static final String INVALID_RETENTION = "retention-out-of-range";

    static final String RETENTION_EXPIRY =
            """
            local function retentionExpiry(now, retention)
                if retention > %s - now then return nil end
                return now + retention
            end
            local function invalidRetention(now)
                return {'%s', now}
            end
            """
                    .formatted(MAX_STORE_TIME_MILLIS, INVALID_RETENTION);

    static String retentionResult(Object token) {
        String result = text(token);
        if (INVALID_RETENTION.equals(result)) {
            throw new IllegalArgumentException("Store expiry exceeds its bound.");
        }
        return result;
    }

    private enum ScriptToken {
        READY("ready"),
        INCOMPATIBLE("incompatible");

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
            return BY_WIRE.get(text(value));
        }
    }

    private static final String SCHEMA_SCRIPT =
            script(
                    """
                                    local format = redis.call(
                                        'HGET', KEYS[1], 'format')
                                    local epoch = redis.call(
                                        'HGET', KEYS[1], 'epoch')
                                    if redis.call('EXISTS', KEYS[1]) == 0 then
                                        redis.call('HSET', KEYS[1],
                                            'format', ARGV[1],
                                            'epoch', ARGV[2])
                                        return {'${READY}'}
                                    end
                                    if format == ARGV[1]
                                        and epoch == ARGV[2] then
                                        return {'${READY}'}
                                    end
                                    return {'${INCOMPATIBLE}',
                                        format or '', epoch or ''}
                                    """,
                    ScriptToken.BY_WIRE);

    static String script(String template, java.util.Map<String, ? extends Enum<?>> tokens) {
        for (var token : tokens.entrySet()) {
            template = template.replace("${" + token.getValue().name() + "}", token.getKey());
        }
        return template;
    }

    private final RedisURI redisUri;
    private final RedisClient client;
    private final RedisCodec<K, V> codec;
    private final Function<RedisAsyncCommands<K, V>, CompletionStage<List<Object>>> schemaCheck;
    CompletableFuture<StatefulRedisConnection<K, V>> connection;
    private CompletableFuture<Void> schemaReady;
    private final ZLinkStoreOperationLifetime lifetime =
            new ZLinkStoreOperationLifetime(this::release);

    private ZLinkRedisLocationConnection(
            RedisURI redisUri,
            RedisCodec<K, V> codec,
            Function<RedisAsyncCommands<K, V>, CompletionStage<List<Object>>> schemaCheck) {
        this.redisUri = redisUri;
        this.codec = codec;
        this.schemaCheck = schemaCheck;
        this.client = RedisClient.create(redisUri);
    }

    static ZLinkRedisLocationConnection<String, byte[]> forBytes(
            ZLinkRedisLocationOptions options, String schemaKey) {
        return forBytes(options.redisUri(), schemaKey);
    }

    static ZLinkRedisLocationConnection<String, byte[]> forBytes(RedisURI redisUri) {
        return new ZLinkRedisLocationConnection<>(
                redisUri, ZLinkRedisStringByteArrayCodec.INSTANCE, null);
    }

    private static ZLinkRedisLocationConnection<String, byte[]> forBytes(
            RedisURI redisUri, String schemaKey) {
        return new ZLinkRedisLocationConnection<>(
                redisUri,
                ZLinkRedisStringByteArrayCodec.INSTANCE,
                commands ->
                        commands.eval(
                                SCHEMA_SCRIPT,
                                ScriptOutputType.MULTI,
                                new String[] {schemaKey},
                                SCHEMA_FORMAT.getBytes(StandardCharsets.UTF_8),
                                Integer.toString(SCHEMA_EPOCH).getBytes(StandardCharsets.UTF_8)));
    }

    static ZLinkRedisLocationConnection<byte[], byte[]> forBinaryKeys(RedisURI redisUri) {
        return new ZLinkRedisLocationConnection<>(redisUri, ByteArrayCodec.INSTANCE, null);
    }

    CompletionStage<RedisAsyncCommands<K, V>> commands() {
        return connection()
                .thenCompose(this::verifySchema)
                .thenApply(StatefulRedisConnection::async);
    }

    <T> CompletionStage<T> run(Supplier<CompletionStage<T>> work) {
        return lifetime.run(work, failure -> failure);
    }

    void close() {
        lifetime.close();
    }

    CompletionStage<Void> closeAsync() {
        return lifetime.closeAsync();
    }

    private CompletionStage<Void> release() {
        CompletableFuture<StatefulRedisConnection<K, V>> current;
        synchronized (this) {
            current = connection;
            connection = null;
            schemaReady = null;
        }
        CompletionStage<Void> connectionClosed =
                current == null
                        ? CompletableFuture.completedFuture(null)
                        : current.handle((connected, failure) -> connected)
                                .thenCompose(
                                        connected ->
                                                connected == null
                                                        ? CompletableFuture.completedFuture(null)
                                                        : connected.closeAsync());
        return connectionClosed
                .handle((ignored, closeFailure) -> closeFailure)
                .thenCompose(
                        closeFailure ->
                                client.shutdownAsync()
                                        .handle(
                                                (ignored, failure) -> {
                                                    if (closeFailure != null
                                                            && failure != null
                                                            && failure != closeFailure)
                                                        closeFailure.addSuppressed(failure);
                                                    var cleanupFailure =
                                                            closeFailure == null
                                                                    ? failure
                                                                    : closeFailure;
                                                    if (cleanupFailure != null)
                                                        throw new CompletionException(
                                                                cleanupFailure);
                                                    return (Void) null;
                                                }));
    }

    private synchronized CompletionStage<StatefulRedisConnection<K, V>> verifySchema(
            StatefulRedisConnection<K, V> connected) {
        if (schemaCheck == null) {
            return CompletableFuture.completedFuture(connected);
        }
        if (schemaReady == null) {
            schemaReady =
                    schemaCheck
                            .apply(connected.async())
                            .thenApply(
                                    result -> {
                                        if (ScriptToken.decode(result.getFirst())
                                                != ScriptToken.READY) {
                                            throw new IllegalStateException(
                                                    "Redis location schema is incompatible: "
                                                            + result);
                                        }
                                        return (Void) null;
                                    })
                            .toCompletableFuture();
        }
        return schemaReady.thenApply(ignored -> connected);
    }

    private synchronized CompletionStage<StatefulRedisConnection<K, V>> connection() {
        if (connection != null) {
            return connection;
        }

        CompletableFuture<StatefulRedisConnection<K, V>> created =
                client.connectAsync(codec, redisUri).toCompletableFuture();
        connection = created;
        created.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        clearFailedConnection(created);
                    }
                });
        return created;
    }

    private synchronized void clearFailedConnection(
            CompletableFuture<StatefulRedisConnection<K, V>> failed) {
        if (connection == failed) {
            connection = null;
        }
    }

    private static String text(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return String.valueOf(value);
    }
}
