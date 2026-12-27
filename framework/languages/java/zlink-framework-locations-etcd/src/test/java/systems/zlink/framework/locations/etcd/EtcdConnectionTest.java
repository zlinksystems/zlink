package systems.zlink.framework.locations.etcd;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locations.etcd.ZLinkEtcdProviderTest.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import systems.zlink.framework.locationprovider.*;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

class EtcdConnectionTest {
    private static final class Proxy implements AutoCloseable {
        final ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
        final List<Socket> sockets = new CopyOnWriteArrayList<>();
        final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        final CompletableFuture<Long> accepted = new CompletableFuture<>();
        final CompletableFuture<Byte> settingsWritten = new CompletableFuture<>();
        final CompletableFuture<Long> disconnected = new CompletableFuture<>();
        final CompletableFuture<Void> drained = new CompletableFuture<>();
        final CompletableFuture<Long> ping = new CompletableFuture<>();
        final AtomicInteger pings = new AtomicInteger();
        final int port;
        volatile boolean drop;
        volatile boolean pause;
        volatile boolean partial;
        volatile boolean idle;

        Proxy(EtcdTestServer backend) throws IOException {
            port = backend.server.getPort();
            workers.submit(
                    () -> {
                        try {
                            while (!listener.isClosed()) {
                                Socket client = listener.accept();
                                client.setTcpNoDelay(true);
                                sockets.add(client);
                                boolean first = accepted.complete(System.nanoTime());
                                var server = new Socket();
                                sockets.add(server);
                                server.connect(new InetSocketAddress("localhost", port), 3000);
                                server.setTcpNoDelay(true);
                                workers.submit(() -> copy(client, server, first));
                                workers.submit(() -> copy(server, client, first));
                                while (pause && !listener.isClosed()) Thread.sleep(10);
                            }
                        } catch (IOException | InterruptedException error) {
                            if (!listener.isClosed()) disconnected.completeExceptionally(error);
                        }
                    });
        }

        ZLinkEtcdLocationStore open(EtcdTestServer backend) {
            return new ZLinkEtcdLocationStore(
                    backend.options()
                            .setEndpoints(List.of("http://127.0.0.1:" + listener.getLocalPort()))
                            .setOperationTimeout(Duration.ofSeconds(2)));
        }

        void copy(Socket from, Socket to, boolean first) {
            try {
                var input = new DataInputStream(from.getInputStream());
                var output = to.getOutputStream();
                if (first && partial && sockets.get(0) != from) {
                    Thread.sleep(5000);
                    byte[] prefix = new byte[5];
                    input.readFully(prefix);
                    output.write(prefix);
                    settingsWritten.complete(prefix[3]);
                    return;
                }
                if (first && sockets.get(0) == from) {
                    // Skip the HTTP/2 client preface and count non-ACK PING frames.
                    byte[] preface = input.readNBytes(24);
                    if (!drop) output.write(preface);
                    byte[] header = new byte[9];
                    while (true) {
                        input.readFully(header);
                        int length =
                                (header[0] & 255) << 16
                                        | (header[1] & 255) << 8
                                        | (header[2] & 255);
                        byte[] payload = input.readNBytes(length);
                        if (header[3] == 6) {
                            if (header[4] == 0) {
                                pings.incrementAndGet();
                                if (idle) ping.complete(System.nanoTime());
                            } else if (payload[0] == 42) {
                                drained.complete(null);
                                continue;
                            }
                        }
                        if (!drop) {
                            output.write(header);
                            output.write(payload);
                        }
                    }
                }
                byte[] buffer = new byte[8192];
                int size;
                while ((size = input.read(buffer)) >= 0) {
                    if (!first || !drop) output.write(buffer, 0, size);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (IOException error) {
                if (first && partial && sockets.get(0) != from)
                    settingsWritten.completeExceptionally(error);
                // A transport reset also ends forwarding.
            } finally {
                if (first && sockets.get(0) == from) disconnected.complete(System.nanoTime());
            }
        }

        void sendPing() throws IOException {
            sockets.get(0)
                    .getOutputStream()
                    .write(new byte[] {0, 0, 8, 6, 0, 0, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0});
        }

        void beginIdle() throws Exception {
            // The ACK follows any flow-control PING queued by the first response.
            sendPing();
            drained.get(2, TimeUnit.SECONDS);
            idle = true;
            drop = true;
        }

        void fillBacklog() throws IOException {
            // Linux drops new SYNs while the accept queue is full.
            for (int i = 0; i < 10; i++) {
                var filler = new Socket();
                sockets.add(filler);
                try {
                    filler.connect(listener.getLocalSocketAddress(), 500);
                } catch (SocketTimeoutException full) {
                    return;
                }
            }
            fail("TCP accept queue did not fill");
        }

        public void close() throws IOException {
            listener.close();
            workers.shutdownNow();
            for (Socket socket : sockets) socket.close();
            workers.close();
        }
    }

    private static void recover(ZLinkEtcdLocationStore store, long start, int seconds)
            throws Exception {
        long end = start + TimeUnit.SECONDS.toNanos(seconds);
        var success = new CompletableFuture<Void>();
        do {
            store.read(KEY, NEVER)
                    .whenComplete(
                            (value, error) -> {
                                if (error == null) success.complete(null);
                            });
            try {
                success.get(
                        Math.min(TimeUnit.SECONDS.toNanos(1), end - System.nanoTime()),
                        TimeUnit.NANOSECONDS);
                assertTrue(System.nanoTime() <= end);
                return;
            } catch (TimeoutException pending) {
                // Start the next read independently of previous calls.
            }
        } while (System.nanoTime() < end);
        fail("No successful read within " + seconds + " seconds");
    }

    @Test
    void idleConnectionWaitsForACallBeforePinging() throws Exception {
        try (var backend = new EtcdTestServer();
                var proxy = new Proxy(backend);
                var store = proxy.open(backend)) {
            await(store.read(KEY, NEVER));
            proxy.beginIdle();
            int before = proxy.pings.get();
            Thread.sleep(11000);
            assertEquals(before, proxy.pings.get());
            long start = System.nanoTime();
            var read = store.read(KEY, NEVER);
            long sent = proxy.ping.get(1, TimeUnit.SECONDS);
            assertTrue(sent >= start);
            assertTrue(sent - start < TimeUnit.SECONDS.toNanos(1));
            // Receiving an unrelated frame must not cancel the outstanding probe.
            proxy.sendPing();
            assertThrows(ExecutionException.class, () -> await(read));
            long closed = proxy.disconnected.get(3, TimeUnit.SECONDS);
            assertTrue(closed - sent <= TimeUnit.MILLISECONDS.toNanos(3500));
            assertEquals(before + 1, proxy.pings.get());
        }
    }

    @Test
    void overlappingReadsRecoverOnANewConnection() throws Exception {
        try (var backend = new EtcdTestServer();
                var proxy = new Proxy(backend);
                var store = proxy.open(backend)) {
            await(store.read(KEY, NEVER));
            proxy.drop = true;
            recover(store, System.nanoTime(), 16);
            assertTrue(proxy.disconnected.isDone());
        }
    }

    @Test
    void serialReadsKeepTheOriginalPingDeadline() throws Exception {
        try (var backend = new EtcdTestServer();
                var proxy = new Proxy(backend);
                var store = proxy.open(backend)) {
            await(store.read(KEY, NEVER));
            proxy.drop = true;
            long start = System.nanoTime();
            while (!proxy.disconnected.isDone()) {
                assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(14));
                try {
                    await(store.read(KEY, NEVER));
                } catch (ExecutionException failure) {
                    assertInstanceOf(IOException.class, failure.getCause());
                }
            }
            assertTrue(proxy.disconnected.get() - start <= TimeUnit.SECONDS.toNanos(14));
            recover(store, start, 16);
        }
    }

    @Test
    void acceptsTcpButNeverCompletesHttp2Setup() throws Exception {
        try (var backend = new EtcdTestServer();
                var proxy = new Proxy(backend)) {
            proxy.drop = true;
            try (var store = proxy.open(backend)) {
                store.read(KEY, NEVER);
                recover(store, proxy.accepted.get(3, TimeUnit.SECONDS), 16);
            }
        }
    }

    @Test
    void partialSettingsDoNotExtendSetupDeadline() throws Exception {
        try (var backend = new EtcdTestServer();
                var proxy = new Proxy(backend)) {
            proxy.partial = true;
            try (var store = proxy.open(backend)) {
                store.read(KEY, NEVER);
                long start = proxy.accepted.get(3, TimeUnit.SECONDS);
                assertEquals((byte) 4, proxy.settingsWritten.get(8, TimeUnit.SECONDS));
                recover(store, start, 16);
                long elapsed = proxy.disconnected.get(1, TimeUnit.SECONDS) - start;
                assertTrue(elapsed >= TimeUnit.SECONDS.toNanos(12));
                assertTrue(elapsed <= TimeUnit.MILLISECONDS.toNanos(13500));
            }
        }
    }

    // Track each SYN_SENT socket independently of the shorter RPC deadlines.
    private static void observeConnects(Proxy proxy, ZLinkEtcdLocationStore store)
            throws Exception {
        String remote = String.format(":%04X", proxy.listener.getLocalPort());
        var attempts = new HashMap<String, Long>();
        var lastSeen = new HashMap<String, Long>();
        long start = System.nanoTime();
        long nextRead = start;
        int completed = 0;
        while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(60)) {
            long now = System.nanoTime();
            if (now >= nextRead) {
                store.read(KEY, NEVER);
                nextRead = now + TimeUnit.SECONDS.toNanos(1);
            }
            var active = new HashMap<String, Long>();
            for (String table : List.of("/proc/net/tcp", "/proc/net/tcp6")) {
                if (!Files.exists(Path.of(table))) continue;
                for (String row : Files.readAllLines(Path.of(table))) {
                    if (!row.contains(remote)) continue;
                    String[] fields = row.trim().split("\\s+");
                    if (fields[2].endsWith(remote) && fields[3].equals("02")) {
                        String local = fields[1];
                        long since = attempts.getOrDefault(local, now);
                        assertTrue(now - since <= TimeUnit.MILLISECONDS.toNanos(3250));
                        active.put(local, since);
                        lastSeen.put(local, now);
                    }
                }
            }
            for (String local : attempts.keySet()) {
                if (!active.containsKey(local)) {
                    assertTrue(
                            lastSeen.get(local) - attempts.get(local)
                                    <= TimeUnit.MILLISECONDS.toNanos(3250));
                    lastSeen.remove(local);
                    completed++;
                }
            }
            attempts = active;
            Thread.sleep(50);
        }
        assertTrue(completed > 0);
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void unansweredConnectsRecoverWithinSixSeconds() throws Exception {
        try (var backend = new EtcdTestServer();
                var proxy = new Proxy(backend);
                var store = proxy.open(backend)) {
            proxy.pause = true;
            await(store.read(KEY, NEVER));
            proxy.drop = true;
            proxy.fillBacklog();
            observeConnects(proxy, store);
            assertTrue(proxy.disconnected.isDone());
            proxy.pause = false;
            recover(store, System.nanoTime(), 6);
        }
    }

    @Test
    void droppedCommitResponseDoesNotReplayTheWrite() throws Exception {
        try (var backend = new EtcdTestServer();
                var proxy = new Proxy(backend);
                var store = proxy.open(backend)) {
            await(store.read(KEY, NEVER));
            var writes = new AtomicInteger();
            backend.txnFault =
                    (request, out) -> {
                        if (applying(request)) {
                            writes.incrementAndGet();
                            proxy.drop = true;
                        }
                        backend.transact(request, out);
                    };
            long start = System.nanoTime();
            var write = store.write(put("k", new byte[] {1}, null), NEVER);
            var failure = assertThrows(ExecutionException.class, () -> await(write));
            assertInstanceOf(IOException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("write outcome may be unknown"));
            recover(store, start, 16);
            found(store, "k");
            assertEquals(1, writes.get());
        }
    }
}
