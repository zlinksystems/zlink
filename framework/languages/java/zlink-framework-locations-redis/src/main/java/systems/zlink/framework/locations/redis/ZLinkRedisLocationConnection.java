package systems.zlink.framework.locations.redis;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.RedisCodec;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * Redis connection wrapper shared by the Location Store providers.
 *
 * <p>Parameterized over the value type {@code V}: callers must carry 8-bit-clean opaque bytes
 * through {@code EVAL} ARGV without a base64 sub-layer (the opaque record store, the relocation
 * blob store), so they use a byte[] value codec. See {@link #forBytes}.
 */
final class ZLinkRedisLocationConnection<V> {
    private static final String SCHEMA_FORMAT = "location-authority-hybrid-v1";
    private static final int SCHEMA_EPOCH = 1;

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
    private final String schemaKey;
    private final RedisCodec<String, V> codec;
    private final Function<String, V> literal;
    CompletableFuture<StatefulRedisConnection<String, V>> connection;
    private CompletableFuture<Void> schemaReady;
    private CompletionStage<Void> closeStage;
    private boolean closed;

    private ZLinkRedisLocationConnection(
            RedisURI redisUri,
            String schemaKey,
            RedisCodec<String, V> codec,
            Function<String, V> literal) {
        this.redisUri = redisUri;
        this.schemaKey = schemaKey;
        this.codec = codec;
        this.literal = literal;
        this.client = RedisClient.create(redisUri);
    }

    static ZLinkRedisLocationConnection<byte[]> forBytes(
            ZLinkRedisLocationOptions options, String schemaKey) {
        return forBytes(options.redisUri(), schemaKey);
    }

    static ZLinkRedisLocationConnection<byte[]> forBytes(RedisURI redisUri) {
        return forBytes(redisUri, null);
    }

    static ZLinkRedisLocationConnection<byte[]> forBytes(RedisURI redisUri, String schemaKey) {
        return new ZLinkRedisLocationConnection<>(
                redisUri,
                schemaKey,
                ZLinkRedisStringByteArrayCodec.INSTANCE,
                value -> value.getBytes(StandardCharsets.UTF_8));
    }

    /** The Lettuce client this connection owns; tests attach a command listener to count its calls. */
    RedisClient client() {
        return client;
    }

    CompletionStage<RedisAsyncCommands<String, V>> commands() {
        return connection()
                .thenCompose(this::verifySchema)
                .thenApply(StatefulRedisConnection::async);
    }

    CompletionStage<Void> closeAsync() {
        CompletableFuture<StatefulRedisConnection<String, V>> current;
        CompletableFuture<Void> close;
        synchronized (this) {
            if (closeStage != null) {
                return closeStage;
            }
            closed = true;
            current = connection;
            connection = null;
            schemaReady = null;
            close = new CompletableFuture<>();
            closeStage = close;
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
        //  closeStage is installed before an already-completed connection
        //  can invoke the close chain inline and reenter closeAsync.
        connectionClosed
                .thenCompose(ignored -> client.shutdownAsync())
                .thenApply(ignored -> null)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                close.complete(null);
                            } else {
                                close.completeExceptionally(failure);
                            }
                        });
        return close;
    }

    private synchronized CompletionStage<StatefulRedisConnection<String, V>> verifySchema(
            StatefulRedisConnection<String, V> connected) {
        if (schemaKey == null) {
            return CompletableFuture.completedFuture(connected);
        }
        if (schemaReady == null) {
            schemaReady =
                    connected
                            .async()
                            .<List<Object>>eval(
                                    SCHEMA_SCRIPT,
                                    ScriptOutputType.MULTI,
                                    new String[] {schemaKey},
                                    literal.apply(SCHEMA_FORMAT),
                                    literal.apply(Integer.toString(SCHEMA_EPOCH)))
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

    private synchronized CompletionStage<StatefulRedisConnection<String, V>> connection() {
        if (closed) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Redis location connection is closed."));
        }
        if (connection != null) {
            return connection;
        }

        CompletableFuture<StatefulRedisConnection<String, V>> created =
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
            CompletableFuture<StatefulRedisConnection<String, V>> failed) {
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
