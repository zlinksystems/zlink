package MyGame.e2e;

import MyGame.*;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public final class Nodes implements AutoCloseable {
    // One live room exhausts a match host in the update scenario.
    private static final int RUN_ROOM_CAPACITY = 1;
    private final Path root;
    private final String runId = UUID.randomUUID().toString();
    final Path logs;
    private final String project = "my-game-" + runId;
    private final Map<String, Node> nodes = new LinkedHashMap<>();
    private final Map<String, NodeSpec> specs = new HashMap<>();
    private boolean composeStarted;
    boolean console;
    String endpoint;

    private record NodeSpec(String layout, Map<String, String> env) {}

    static boolean windows() {
        return System.getProperty("os.name").startsWith("Windows");
    }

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

    private String compose(String... args) throws Exception {
        var command =
                new ArrayList<>(
                        List.of(
                                "docker",
                                "compose",
                                "-p",
                                project,
                                "-f",
                                root.resolve("docker-compose.yml").toString()));
        command.addAll(List.of(args));
        var process =
                new ProcessBuilder(command)
                        .directory(root.toFile())
                        .redirectErrorStream(true)
                        .start();
        String output =
                process.inputReader().lines().collect(java.util.stream.Collectors.joining("\n"));
        Files.writeString(
                logs.resolve("compose.log"),
                output,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
        Structure.require(process.waitFor() == 0, "Compose failed: " + output);
        return output.trim();
    }

    synchronized void start() throws Exception {
        var env = new LinkedHashMap<String, String>();
        env.put("NODE_ID", "single");
        env.put("STREAM_BIND", "ws://127.0.0.1:0");
        specs.put("single", new NodeSpec("single", env));
        var ready = startNode("single");
        endpoint = ready.path("streamEndpoint").asText();
    }

    synchronized void startMulti() throws Exception {
        announce("Location server", "Starting");
        String location = startLocation();
        announce("Location server", "Ready");
        var matchAEnv = new LinkedHashMap<String, String>();
        matchAEnv.put("NODE_ID", "matchA");
        matchAEnv.put("HOST_IP", "127.0.0.1");
        matchAEnv.put("MESH_PORT", "0");
        matchAEnv.put("ETCD_ENDPOINT", location);
        matchAEnv.put("ROOM_CAPACITY", Integer.toString(RUN_ROOM_CAPACITY));
        matchAEnv.put("BOOTSTRAP_MATCHMAKING", "true");
        specs.put("matchA", new NodeSpec("match", matchAEnv));

        var matchBEnv = new LinkedHashMap<String, String>();
        matchBEnv.put("NODE_ID", "matchB");
        matchBEnv.put("HOST_IP", "127.0.0.1");
        matchBEnv.put("MESH_PORT", "0");
        matchBEnv.put("ETCD_ENDPOINT", location);
        matchBEnv.put("ROOM_CAPACITY", Integer.toString(RUN_ROOM_CAPACITY));
        matchBEnv.put("BOOTSTRAP_MATCHMAKING", "false");
        specs.put("matchB", new NodeSpec("match", matchBEnv));

        var sessionEnv = new LinkedHashMap<String, String>();
        sessionEnv.put("NODE_ID", "session");
        sessionEnv.put("HOST_IP", "127.0.0.1");
        sessionEnv.put("MESH_PORT", "0");
        sessionEnv.put("ETCD_ENDPOINT", location);
        sessionEnv.put("STREAM_BIND", "ws://127.0.0.1:0");
        specs.put("session", new NodeSpec("session", sessionEnv));

        // Bootstrap completes before another placement candidate starts.
        startNode("matchA");
        startNode("matchB");
        var ready = startNode("session");
        endpoint = ready.path("streamEndpoint").asText();
    }

    private String startLocation() throws Exception {
        composeStarted = true;
        compose(
                "up",
                "-d",
                "--wait",
                "--wait-timeout",
                Long.toString(Control.HOST_DEADLINE.toSeconds()),
                "location");
        return "http://" + compose("port", "location", "2379");
    }

    private void stopLocation() throws Exception {
        if (composeStarted) {
            composeStarted = false;
            try {
                Files.writeString(logs.resolve("location.log"), compose("logs", "--no-color"));
            } finally {
                compose("down", "--volumes", "--remove-orphans");
                announce("Location server", "Stopped");
            }
        }
    }

    private JsonNode startNode(String id) throws Exception {
        var spec = Objects.requireNonNull(specs.get(id), "Unknown node: " + id);
        var generationLogs = Files.createDirectories(logs.resolve(id + "-" + UUID.randomUUID()));
        var node = new Node(id, spec.layout(), spec.env(), root, generationLogs);
        nodes.put(id, node);
        return Json.MAPPER.readTree(node.waitFor(Control.READY).substring(Control.READY.length()));
    }

    void drain(String id) throws Exception {
        var node = Objects.requireNonNull(nodes.get(id));
        node.command(Control.DRAIN);
        for (var stage :
                List.of(Control.RELOCATION_REQUESTED, Control.RELOCATED, Control.SAFE_TO_SHUTDOWN))
            node.waitFor(stage);
    }

    void replace(String id) throws Exception {
        nodes.remove(id).cleanup();
        var previous = Objects.requireNonNull(specs.get(id));
        var replacementEnv = new LinkedHashMap<>(previous.env());
        replacementEnv.put("BOOTSTRAP_MATCHMAKING", "false");
        specs.put(id, new NodeSpec(previous.layout(), replacementEnv));
        startNode(id);
    }

    public synchronized void close() throws Exception {
        Exception failure = null;
        for (var node : new ArrayList<>(nodes.values()).reversed())
            try {
                node.cleanup();
            } catch (Exception error) {
                if (failure == null) failure = error;
                else failure.addSuppressed(error);
            }
        nodes.clear();
        try {
            stopLocation();
        } catch (Exception error) {
            if (failure == null) failure = error;
            else failure.addSuppressed(error);
        }
        if (failure != null) throw failure;
    }

    private final class Node {
        private final String id;
        private final Path logs;
        private final Process process;
        private final BufferedWriter input;
        private final LinkedBlockingQueue<String> output = new LinkedBlockingQueue<>();

        Node(String id, String layout, Map<String, String> env, Path root, Path logs)
                throws Exception {
            this.id = id;
            this.logs = logs;
            announce(id, "Starting");
            var command =
                    new ArrayList<>(
                            List.of(
                                    Path.of(
                                                    System.getProperty("java.home"),
                                                    "bin",
                                                    windows() ? "java.exe" : "java")
                                            .toString(),
                                    "--enable-native-access=ALL-UNNAMED",
                                    "-DMyGame.flowFile=" + logs.resolve(id + ".flow.log"),
                                    "-Dstdout.encoding=UTF-8",
                                    "-Dstderr.encoding=UTF-8",
                                    "-cp",
                                    root.resolve("server/app/build/install/app/lib").toString()
                                            + "/*",
                                    "MyGame.server.Program",
                                    layout));
            if (console) {
                // The host handles Ctrl+C and shuts down nodes through their stdin.
                if (windows()) command.add(1, "-Xrs");
                else command.addAll(0, List.of("sh", "-c", "trap '' INT; exec \"$@\"", "node"));
            }
            var builder =
                    new ProcessBuilder(command)
                            .directory(root.toFile())
                            .redirectError(logs.resolve(id + "-stderr.log").toFile());
            builder.environment().putAll(env);
            process = builder.start();
            input = process.outputWriter();
            Thread.ofPlatform()
                    .daemon()
                    .name(id + "-output")
                    .start(
                            () -> {
                                try (var writer =
                                                Files.newBufferedWriter(
                                                        logs.resolve(id + "-stdout.log"));
                                        var reader = process.inputReader(StandardCharsets.UTF_8)) {
                                    for (String line; (line = reader.readLine()) != null; ) {
                                        writer.write(line);
                                        writer.newLine();
                                        writer.flush();
                                        if (line.startsWith(Control.READY)) announce(id, "Ready");
                                        if (line.startsWith(Control.READY)
                                                || line.startsWith(Control.RELOCATION_REQUESTED)
                                                || line.startsWith(Control.RELOCATED)
                                                || line.startsWith(Control.SAFE_TO_SHUTDOWN)
                                                || line.startsWith(Control.STOPPED))
                                            output.add(line);
                                        else announce(id, line);
                                    }
                                    output.add(Control.PROCESS_EXIT + process.waitFor());
                                } catch (Exception error) {
                                    output.add(Control.PROCESS_EXIT + error);
                                }
                            });
        }

        String waitFor(String prefix) throws Exception {
            long expires =
                    System.nanoTime()
                            + (prefix.equals(Control.SAFE_TO_SHUTDOWN)
                                    ? Control.SAFE_DEADLINE.toNanos()
                                    : TimeUnit.SECONDS.toNanos(Control.PROCESS_SECONDS));
            while (true) {
                var line =
                        output.poll(Math.max(0, expires - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (line == null)
                    throw new IllegalStateException(
                            id
                                    + " timed out waiting for "
                                    + prefix
                                    + "; inspect "
                                    + logs.resolve(id + "-stderr.log"));
                if (line.startsWith(Control.PROCESS_EXIT))
                    throw new IllegalStateException(
                            id
                                    + " exited before "
                                    + prefix
                                    + ": "
                                    + line
                                    + "; inspect "
                                    + logs.resolve(id + "-stderr.log"));
                if (line.startsWith(prefix)) return line;
            }
        }

        void command(String command) throws Exception {
            input.write(command);
            input.newLine();
            input.flush();
        }

        void stop() throws Exception {
            Structure.require(process.isAlive(), id + " exited unexpectedly");
            command(Control.SHUTDOWN);
            waitFor(Control.STOPPED);
            if (!process.waitFor(Control.PROCESS_SECONDS, TimeUnit.SECONDS)) {
                dumpThreads();
                throw new IllegalStateException(
                        id + " failed to exit; thread dump is in " + id + "-stdout.log");
            }
            Structure.require(
                    process.exitValue() == 0, id + " shutdown exit: " + process.exitValue());
            announce(id, "Stopped");
        }

        void cleanup() throws Exception {
            try {
                stop();
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    process.waitFor(Control.PROCESS_SECONDS, TimeUnit.SECONDS);
                }
            }
        }

        private void dumpThreads() {
            var jcmd =
                    Path.of(
                            System.getProperty("java.home"),
                            "bin",
                            windows() ? "jcmd.exe" : "jcmd");
            if (!Files.isExecutable(jcmd)) return;
            try {
                new ProcessBuilder(jcmd.toString(), Long.toString(process.pid()), "Thread.print")
                        .redirectOutput(
                                ProcessBuilder.Redirect.appendTo(
                                        logs.resolve(id + "-stdout.log").toFile()))
                        .redirectErrorStream(true)
                        .start()
                        .waitFor(Control.THREAD_DUMP_SECONDS, TimeUnit.SECONDS);
            } catch (Exception ignored) {
            }
        }
    }
}
