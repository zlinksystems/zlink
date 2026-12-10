package systems.zlink.framework.locations.redis;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;

import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.locations.contract.WriteResponseProxy;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

final class RedisProviderContractBackend implements AutoCloseable {
    static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(3);
    private final Keys keys = new Keys();
    final String prefix = keys.prefix;
    final WriteResponseProxy proxy;
    private final String endpoint = keys.endpoint;

    RedisProviderContractBackend() throws Exception {
        this(null);
    }

    RedisProviderContractBackend(Instant clock) throws Exception {
        var uri = RedisURI.create(endpoint);
        proxy =
                clock == null
                        ? new WriteResponseProxy(uri.getHost(), uri.getPort(), false)
                        : expiryProxy(
                                (source, target) ->
                                        RedisRelocationExpiry.forwardAtFixedClock(
                                                source, target, clock));
    }

    WriteResponseHold holdWriteResponse() {
        return proxy.holdWriteResponse(RedisCommandTimeoutException.class::isInstance);
    }

    ZLinkRedisRelocationStore relocationStore(WriteResponseProxy through) throws Exception {
        return new ZLinkRedisRelocationStore(
                new ZLinkRedisRelocationOptions()
                        .setConnectionString(proxiedEndpoint(through))
                        .setKeyPrefix(prefix)
                        .setCommandTimeout(COMMAND_TIMEOUT));
    }

    WriteResponseProxy expiryProxy(WriteResponseProxy.ForwardRequest requests) throws Exception {
        var target = RedisURI.create(endpoint);
        return new WriteResponseProxy(target.getHost(), target.getPort(), false, requests);
    }

    String proxiedEndpoint() throws Exception {
        return proxiedEndpoint(proxy);
    }

    String proxiedEndpoint(WriteResponseProxy proxy) throws Exception {
        var uri = URI.create(endpoint);
        return new URI(
                        uri.getScheme(),
                        uri.getUserInfo(),
                        "127.0.0.1",
                        proxy.port(),
                        uri.getPath(),
                        uri.getQuery(),
                        null)
                .toString();
    }

    void advanceTo(Instant time) throws InterruptedException {
        try (var client = RedisClient.create(endpoint);
                var connection = client.connect()) {
            connection.setTimeout(COMMAND_TIMEOUT);
            var commands = connection.sync();
            long started = System.nanoTime();
            long remaining =
                    Math.max(0, Duration.between(storeTime(commands.time()), time).toNanos());
            long deadline = started + remaining + COMMAND_TIMEOUT.toNanos();
            while (storeTime(commands.time()).isBefore(time)) {
                if (System.nanoTime() >= deadline)
                    throw new AssertionError(
                            "Redis Store time did not reach the requested instant");
                Thread.sleep(10);
            }
        }
    }

    private static Instant storeTime(List<String> time) {
        return Instant.ofEpochSecond(
                Long.parseLong(time.get(0)), Long.parseLong(time.get(1)) * 1_000);
    }

    @Override
    public void close() throws Exception {
        try (keys;
                proxy) {
            // Stop forwarding before deleting the fixture keys.
        }
    }

    static final class Keys implements AutoCloseable {
        final String endpoint = ZLinkTestRedis.endpoint();
        final String prefix = "spi:" + UUID.randomUUID();

        @Override
        public void close() {
            try (var client = RedisClient.create(endpoint);
                    var connection = client.connect()) {
                var commands = connection.sync();
                var filter = ScanArgs.Builder.matches(prefix + ":*");
                // Repeat a complete scan after deleting keys so hash table changes cannot skip
                // cleanup.
                boolean deleted;
                do {
                    deleted = false;
                    ScanCursor cursor = ScanCursor.INITIAL;
                    do {
                        var keys = commands.scan(cursor, filter);
                        if (!keys.getKeys().isEmpty()) {
                            commands.del(keys.getKeys().toArray(String[]::new));
                            deleted = true;
                        }
                        cursor = keys;
                    } while (!cursor.isFinished());
                } while (deleted);
            }
        }
    }
}
