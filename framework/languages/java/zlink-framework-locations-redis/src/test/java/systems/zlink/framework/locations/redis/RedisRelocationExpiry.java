package systems.zlink.framework.locations.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.TransactionResult;
import io.lettuce.core.api.async.RedisAsyncCommands;

import systems.zlink.framework.locationprovider.ZLinkBlobReference;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletionStage;

final class RedisRelocationExpiry {
    private static final String SEED =
            """
            local clock = redis.call('TIME')
            local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
            local expiresAt = now + 1
            redis.call('SET', KEYS[1], ARGV[1], 'PXAT', expiresAt)
            redis.call('SET', KEYS[1] .. ':clock', expiresAt, 'PXAT', expiresAt)
            return {expiresAt, redis.call('PEXPIRETIME', KEYS[1]), redis.call('PTTL', KEYS[1])}
            """;

    record Boundary<T>(Instant expiresAt, T result) {}

    @FunctionalInterface
    interface Commands<T> {
        CompletionStage<T> queue(
                ZLinkRedisRelocationStore store,
                RedisAsyncCommands<byte[], byte[]> redis,
                byte[] key);
    }

    private RedisRelocationExpiry() {}

    static <T> Boundary<T> atExpiry(
            RedisProviderContractBackend backend,
            ZLinkBlobReference reference,
            byte[] payload,
            Commands<T> commands)
            throws Exception {
        try (var proxy = backend.expiryProxy(RedisRelocationExpiry::forwardAtExpiry);
                var store = backend.relocationStore(proxy)) {
            var redis = await(store.connection.commands());
            byte[] key =
                    (backend.prefix + ":{zlink-relocation-v1}:blob:" + reference.value())
                            .getBytes(StandardCharsets.UTF_8);
            // Run the seed and observations in one EXEC so the key stays live on the server.
            CompletionStage<List<Long>> seed;
            CompletionStage<T> result;
            TransactionResult transaction;
            try {
                await(redis.multi());
                seed =
                        redis.<List<Long>>eval(
                                SEED, ScriptOutputType.MULTI, new byte[][] {key}, payload);
                result = commands.queue(store, redis, key);
                transaction = await(redis.exec());
            } catch (Exception | Error failure) {
                try {
                    await(redis.discard());
                } catch (Exception discardFailure) {
                    failure.addSuppressed(discardFailure);
                }
                throw failure;
            }
            assertFalse(transaction.wasDiscarded());
            var boundary = await(seed);
            long expiresAt = boundary.getFirst();
            assertEquals(expiresAt, boundary.get(1));
            assertTrue(boundary.get(2) > 0, "Redis PTTL must be positive at the injected boundary");
            return new Boundary<>(Instant.ofEpochMilli(expiresAt), await(result));
        }
    }

    private static void forwardAtExpiry(InputStream source, OutputStream target)
            throws IOException {
        forwardWithClock(
                source,
                target,
                """
                local boundary = tonumber(redis.call('GET', KEYS[1] .. ':clock'))
                local time = {math.floor(boundary / 1000), (boundary % 1000) * 1000}
                """);
    }

    static void forwardAtFixedClock(InputStream source, OutputStream target, Instant clock)
            throws IOException {
        forwardWithClock(
                source,
                target,
                "local time = {%s, %s}".formatted(clock.getEpochSecond(), clock.getNano() / 1000),
                ZLinkRedisOpaqueLocationStore.READ_SCRIPT,
                ZLinkRedisOpaqueLocationStore.WRITE_SCRIPT);
    }

    private static void forwardWithClock(
            InputStream source,
            OutputStream target,
            String clock,
            ZLinkRedisOpaqueLocationStore.RedisScript... cachedScripts)
            throws IOException {
        var input = new DataInputStream(new BufferedInputStream(source));
        for (String header; (header = readLine(input)) != null; ) {
            int count = Integer.parseInt(header.substring(1));
            writeLine(target, header);
            byte[] command = readArgument(input);
            String name = new String(command, StandardCharsets.US_ASCII);
            boolean isEval = name.equalsIgnoreCase("EVAL");
            int forwarded = 1;
            if (isEval || name.equalsIgnoreCase("EVALSHA")) {
                byte[] argument = readArgument(input);
                if (!isEval) {
                    String sha = new String(argument, StandardCharsets.US_ASCII);
                    for (var script : cachedScripts) {
                        if (script.sha1().equals(sha)) {
                            command = "EVAL".getBytes(StandardCharsets.US_ASCII);
                            argument = script.body();
                            isEval = true;
                            break;
                        }
                    }
                }
                writeArgument(target, command);
                writeArgument(
                        target,
                        isEval
                                ? new String(argument, StandardCharsets.UTF_8)
                                        .replace("local time = redis.call('TIME')", clock)
                                        .getBytes(StandardCharsets.UTF_8)
                                : argument);
                forwarded++;
            } else {
                writeArgument(target, command);
            }
            for (int index = forwarded; index < count; index++) {
                writeArgument(target, readArgument(input));
            }
            target.flush();
        }
    }

    private static byte[] readArgument(DataInputStream input) throws IOException {
        int length = Integer.parseInt(readLine(input).substring(1));
        byte[] argument = new byte[length];
        input.readFully(argument);
        input.readUnsignedShort(); // CRLF
        return argument;
    }

    private static void writeArgument(OutputStream target, byte[] argument) throws IOException {
        writeLine(target, "$" + argument.length);
        target.write(argument);
        writeLine(target, "");
    }

    private static String readLine(InputStream source) throws IOException {
        int first = source.read();
        if (first == -1) return null;
        var line = new StringBuilder();
        for (int character = first; character != '\r'; character = source.read()) {
            if (character == -1) throw new EOFException("Incomplete Redis request");
            line.append((char) character);
        }
        if (source.read() != '\n') throw new IOException("Invalid Redis request line");
        return line.toString();
    }

    private static void writeLine(OutputStream target, String line) throws IOException {
        target.write((line + "\r\n").getBytes(StandardCharsets.US_ASCII));
    }
}
