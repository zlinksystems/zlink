package MyGame.e2e;

import MyGame.*;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public final class Nodes implements AutoCloseable {
    private final Path root;
    final Path logs;
    private final Map<String, Node> nodes = new LinkedHashMap<>();
    boolean console;
    String serverId, endpoint;

    Nodes(Path root) throws Exception {
        this(root, root.resolve(".logs/run-" + UUID.randomUUID()));
    }

    Nodes(Path root, Path logs) throws Exception {
        this.root = root;
        this.logs = Files.createDirectories(logs);
    }

    com.fasterxml.jackson.databind.node.ObjectNode connection() {
        var state = Json.MAPPER.createObjectNode();
        state.put("endpoint", endpoint);
        return state;
    }

    void attach(JsonNode state) {
        endpoint = state.path("endpoint").asText();
    }

    void printReady() {
        System.out.println("Server ready: " + endpoint + " (game clients connect here)");
        System.out.println("Logs: " + logs);
    }

    private void announce(String node, String message) {
        if (console) System.out.printf("[%s] %s%n", node, message);
    }

    synchronized void start() throws Exception {
        var ready = startSingle();
        serverId = "single";
        endpoint = ready.path("streamEndpoint").asText();
        Structure.require(
                !endpoint.isBlank() && !endpoint.endsWith(":0"), "Missing streamEndpoint");
        var mesh = ready.path("meshEndpoint").asText();
        Structure.require(!mesh.isBlank() && !mesh.endsWith(":0"), "Missing meshEndpoint");
        var api = ready.path("apiEndpoint").asText();
        Structure.require(!api.isBlank() && !api.endsWith(":0"), "Missing apiEndpoint");
    }

    private JsonNode startSingle() throws Exception {
        String id = "single";
        announce(id, "Starting");
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = root.resolve("server/app/build/install/app/lib/*").toString();
        var pb =
                new ProcessBuilder(
                                javaBin,
                                "--enable-native-access=ALL-UNNAMED",
                                "-Dstdout.encoding=UTF-8",
                                "-Dstderr.encoding=UTF-8",
                                "-cp",
                                classpath,
                                "MyGame.server.Program")
                        .directory(root.toFile());
        if (!console) {
            pb.environment().put("STREAM_BIND", "ws://127.0.0.1:0");
        }
        var node = new Node(id, pb, logs);
        nodes.put(id, node);
        String line = node.waitPrefix(Control.READY, Control.HOST_DEADLINE);
        announce(id, "Ready");
        return Json.MAPPER.readTree(line.substring(Control.READY.length()));
    }

    String ping(String id) throws Exception {
        var node = Objects.requireNonNull(nodes.get(id), "Unknown node: " + id);
        node.send(Control.PING);
        String line = node.waitPrefix(Control.PONG, Control.HOST_DEADLINE);
        return line.substring(Control.PONG.length());
    }

    void drain(String id) throws Exception {
        var node = Objects.requireNonNull(nodes.get(id), "Unknown node: " + id);
        node.send(Control.DRAIN);
        node.waitExact(Control.RELOCATION_REQUESTED, Control.HOST_DEADLINE);
        node.waitExact(Control.RELOCATED, Control.HOST_DEADLINE);
        node.waitExact(Control.SAFE_TO_SHUTDOWN, Control.SAFE_DEADLINE);
        node.shutdown();
    }

    @Override
    public synchronized void close() throws Exception {
        Exception first = null;
        var list = new ArrayList<>(nodes.values());
        Collections.reverse(list);
        for (var node : list) {
            try {
                node.close();
            } catch (Exception error) {
                if (first == null) first = error;
                else first.addSuppressed(error);
            }
        }
        nodes.clear();
        if (first != null) throw first;
    }

    private static final class Node implements AutoCloseable {
        private final String id;
        private final Process process;
        private final BufferedWriter stdin;
        private final BlockingQueue<String> lines = new LinkedBlockingQueue<>();
        private final Thread outThread;
        private final Thread errThread;
        private boolean stopped;

        Node(String id, ProcessBuilder pb, Path logs) throws Exception {
            this.id = id;
            this.process = pb.start();
            this.stdin =
                    new BufferedWriter(
                            new OutputStreamWriter(
                                    process.getOutputStream(), StandardCharsets.UTF_8));
            var outFile = logs.resolve(id + ".out.log");
            var errFile = logs.resolve(id + ".err.log");
            this.outThread =
                    Thread.ofVirtual()
                            .start(
                                    () -> {
                                        try (var reader =
                                                        new BufferedReader(
                                                                new InputStreamReader(
                                                                        process.getInputStream(),
                                                                        StandardCharsets.UTF_8));
                                                var writer = Files.newBufferedWriter(outFile)) {
                                            for (String line;
                                                    (line = reader.readLine()) != null; ) {
                                                writer.write(line);
                                                writer.newLine();
                                                writer.flush();
                                                lines.offer(line);
                                            }
                                        } catch (IOException ignored) {
                                        } finally {
                                            lines.offer(Control.PROCESS_EXIT + "eof");
                                        }
                                    });
            this.errThread =
                    Thread.ofVirtual()
                            .start(
                                    () -> {
                                        try (var reader =
                                                        new BufferedReader(
                                                                new InputStreamReader(
                                                                        process.getErrorStream(),
                                                                        StandardCharsets.UTF_8));
                                                var writer = Files.newBufferedWriter(errFile)) {
                                            for (String line;
                                                    (line = reader.readLine()) != null; ) {
                                                writer.write(line);
                                                writer.newLine();
                                                writer.flush();
                                            }
                                        } catch (IOException ignored) {
                                        }
                                    });
        }

        void send(String command) throws IOException {
            stdin.write(command);
            stdin.newLine();
            stdin.flush();
        }

        String waitPrefix(String prefix, java.time.Duration timeout) throws Exception {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0)
                    throw new TimeoutException(id + " timed out waiting for " + prefix);
                String line = lines.poll(remaining, TimeUnit.NANOSECONDS);
                if (line == null)
                    throw new TimeoutException(id + " timed out waiting for " + prefix);
                if (line.startsWith(Control.PROCESS_EXIT))
                    throw new IllegalStateException(id + " exited before " + prefix);
                if (line.startsWith(prefix)) return line;
            }
        }

        void waitExact(String expected, java.time.Duration timeout) throws Exception {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0)
                    throw new TimeoutException(id + " timed out waiting for " + expected);
                String line = lines.poll(remaining, TimeUnit.NANOSECONDS);
                if (line == null)
                    throw new TimeoutException(id + " timed out waiting for " + expected);
                if (line.startsWith(Control.PROCESS_EXIT))
                    throw new IllegalStateException(id + " exited before " + expected);
                if (line.equals(expected)) return;
            }
        }

        void shutdown() throws Exception {
            if (stopped) return;
            stopped = true;
            if (process.isAlive()) {
                try {
                    send(Control.SHUTDOWN);
                    waitExact(Control.STOPPED, Control.HOST_DEADLINE);
                } catch (Exception ignored) {
                }
            }
            if (!process.waitFor(Control.PROCESS_SECONDS, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor();
                throw new IllegalStateException(id + " failed to exit cleanly");
            }
            outThread.join(5000);
            errThread.join(5000);
            Structure.require(process.exitValue() == 0, id + " exit code: " + process.exitValue());
        }

        @Override
        public void close() throws Exception {
            try {
                shutdown();
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    process.waitFor();
                }
            }
        }
    }
}
