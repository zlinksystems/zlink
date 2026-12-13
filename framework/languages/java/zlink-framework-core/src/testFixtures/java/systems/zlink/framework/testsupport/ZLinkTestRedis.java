package systems.zlink.framework.testsupport;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;

import org.junit.jupiter.api.Assumptions;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Supplies shared and isolated Redis endpoints for tests. */
public final class ZLinkTestRedis {
    private ZLinkTestRedis() {}

    public static String endpoint() {
        Probe result = CachedProbe.RESULT;
        if (result.failure() != null) {
            String message = "Redis is unreachable at " + result.connectionString();
            if (result.required()) {
                throw new AssertionError(
                        "ZLINK_REDIS_TEST_ENDPOINT is set but " + message, result.failure());
            }
            Assumptions.abort(message + "; ZLINK_REDIS_TEST_ENDPOINT is not set");
        }
        return result.connectionString();
    }

    public static IsolatedRedis startIsolated() throws IOException, InterruptedException {
        // As in #4542, a configured endpoint requires Redis. Isolated tests start
        // their own server and skip only when both the endpoint and executable are absent.
        Path executable;
        try {
            executable = redisServerExecutable();
        } catch (IOException missing) {
            String provided = System.getenv("ZLINK_REDIS_TEST_ENDPOINT");
            if (provided == null || provided.isBlank()) {
                Assumptions.abort(missing.getMessage() + " ZLINK_REDIS_TEST_ENDPOINT is not set");
            }
            throw missing;
        }
        int port;
        try (var reservation = new ServerSocket()) {
            reservation.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0));
            port = reservation.getLocalPort();
        }
        var redis = new IsolatedRedis(port, Files.createTempDirectory("zlink-test-redis-"));
        try {
            redis.process =
                    new ProcessBuilder(
                                    executable.toString(),
                                    "--bind",
                                    "127.0.0.1",
                                    "--port",
                                    Integer.toString(port),
                                    "--save",
                                    "",
                                    "--appendonly",
                                    "no",
                                    "--dir",
                                    redis.directory.toString())
                            .redirectErrorStream(true)
                            .redirectOutput(redis.log.toFile())
                            .start();
            redis.awaitReady();
            return redis;
        } catch (IOException | InterruptedException | RuntimeException failure) {
            try {
                redis.close();
            } catch (IOException | InterruptedException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private static Path redisServerExecutable() throws IOException {
        String name = File.separatorChar == '\\' ? "redis-server.exe" : "redis-server";
        String path = System.getenv("PATH");
        if (path != null) {
            for (String directory : path.split(Pattern.quote(File.pathSeparator))) {
                if (directory.isEmpty()) continue;
                Path candidate = Path.of(directory, name).toAbsolutePath();
                if (Files.isRegularFile(candidate) && Files.isExecutable(candidate))
                    return candidate;
            }
        }
        Path local = Path.of(System.getProperty("user.home"), ".local", "bin", name);
        if (Files.isRegularFile(local) && Files.isExecutable(local)) return local;
        throw new IOException(
                "Install " + name + " on PATH or in ~/.local/bin to run isolated Redis tests.");
    }

    public static final class IsolatedRedis implements AutoCloseable {
        private final String endpoint;
        private final Path directory;
        private final Path log;
        private Process process;

        private IsolatedRedis(int port, Path directory) {
            this.endpoint = "redis://127.0.0.1:" + port;
            this.directory = directory;
            this.log = directory.resolve("redis.log");
        }

        public String endpoint() {
            return endpoint;
        }

        private void awaitReady() throws IOException, InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            // A PING alone could reach a different server if it claimed the port first.
            while (process.isAlive() && System.nanoTime() < deadline) {
                if (Files.readString(log).contains("Ready to accept connections")) return;
                process.waitFor(20, TimeUnit.MILLISECONDS);
            }
            String reason =
                    process.isAlive()
                            ? "redis-server startup timed out"
                            : "redis-server exited with code " + process.exitValue();
            throw new IOException(
                    "Cannot start isolated Redis at "
                            + endpoint
                            + ": "
                            + reason
                            + "\n"
                            + Files.readString(log));
        }

        @Override
        public void close() throws IOException, InterruptedException {
            try {
                if (process != null && process.isAlive()) {
                    process.destroy();
                    if (!process.waitFor(2, TimeUnit.SECONDS)) process.destroyForcibly().waitFor();
                }
            } finally {
                if (process != null && process.isAlive()) process.destroyForcibly();
                Files.deleteIfExists(log);
                Files.deleteIfExists(directory);
            }
        }
    }

    private static Probe probe() {
        String provided = System.getenv("ZLINK_REDIS_TEST_ENDPOINT");
        String configured = provided == null || provided.isBlank() ? null : provided;
        String connectionString = "redis://" + (configured == null ? "127.0.0.1:6379" : configured);
        // The same probe limit as the .NET fixture; it also covers the first client start.
        Duration timeout = Duration.ofSeconds(2);
        try {
            RedisURI uri = RedisURI.create(connectionString);
            uri.setTimeout(timeout);
            try (var client = RedisClient.create(uri)) {
                client.setOptions(
                        ClientOptions.builder()
                                .autoReconnect(false)
                                .socketOptions(
                                        SocketOptions.builder().connectTimeout(timeout).build())
                                .build());
                try (var connection = client.connect()) {
                    connection.sync().ping();
                }
            }
            return new Probe(connectionString, configured != null, null);
        } catch (RuntimeException failure) {
            return new Probe(connectionString, configured != null, failure);
        }
    }

    private record Probe(String connectionString, boolean required, RuntimeException failure) {}

    private static final class CachedProbe {
        private static final Probe RESULT = probe();
    }
}
