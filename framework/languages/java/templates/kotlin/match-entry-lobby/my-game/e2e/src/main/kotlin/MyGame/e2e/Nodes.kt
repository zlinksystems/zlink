package MyGame.e2e

import MyGame.*
import com.fasterxml.jackson.databind.JsonNode
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

// One live room exhausts a match host during the update scenario.
private const val RUN_ROOM_CAPACITY = 1

private data class NodeSpec(val layout: String, val env: Map<String, String>)

private class Node(
    val id: String,
    layout: String,
    env: Map<String, String>,
    root: Path,
    private val logs: Path,
    private val foreground: Boolean,
) {
    private val output = LinkedBlockingQueue<String>()
    private val process: Process

    init {
        val command =
            foregroundJavaPrefix(foreground) +
                listOf(
                    Path.of(
                            System.getProperty("java.home"),
                            "bin",
                            if (isWindows()) "java.exe" else "java",
                        )
                        .toString(),
                    "--enable-native-access=ALL-UNNAMED",
                    "-Dstdout.encoding=UTF-8",
                    "-Dstderr.encoding=UTF-8",
                    "-DMyGame.flowTarget=System.out",
                ) +
                foregroundJavaFlags(foreground) +
                listOf(
                    "-cp",
                    root.resolve("server/app/build/install/app/lib").toString() + "/*",
                    "MyGame.server.ProgramKt",
                    layout,
                )
        val builder =
            ProcessBuilder(command)
                .directory(root.toFile())
                .redirectError(logs.resolve("$id-stderr.log").toFile())
        builder.environment().putAll(env)
        process = builder.start()
        captureNodeOutput(id, process, logs, foreground, output)
    }

    private val input = process.outputWriter()

    fun waitFor(prefix: String): String {
        val expires =
            System.nanoTime() +
                if (prefix == Control.SAFE_TO_SHUTDOWN) Control.SAFE_DEADLINE.toNanos()
                else TimeUnit.SECONDS.toNanos(Control.PROCESS_SECONDS)
        while (true) {
            val line = output.poll(maxOf(0L, expires - System.nanoTime()), TimeUnit.NANOSECONDS)
            checkNotNull(line) {
                "$id timed out waiting for $prefix; inspect ${logs.resolve("$id-stderr.log")}"
            }
            check(!line.startsWith(Control.PROCESS_EXIT)) {
                "$id exited before $prefix: $line; inspect ${logs.resolve("$id-stderr.log")}"
            }
            if (line.startsWith(prefix)) return line
        }
    }

    fun command(value: String) {
        input.write(value)
        input.newLine()
        input.flush()
    }

    fun stop() {
        check(process.isAlive) { "$id exited unexpectedly" }
        command(Control.SHUTDOWN)
        waitFor(Control.STOPPED)
        if (!process.waitFor(Control.PROCESS_SECONDS, TimeUnit.SECONDS)) {
            dumpThreads()
            error("$id failed to exit; thread dump is in $id-stdout.log")
        }
        check(process.exitValue() == 0) { "$id shutdown exit: ${process.exitValue()}" }
        if (foreground) println("[$id] Stopped")
    }

    fun cleanup() {
        try {
            stop()
        } finally {
            if (process.isAlive) {
                process.destroyForcibly()
                process.waitFor(Control.PROCESS_SECONDS, TimeUnit.SECONDS)
            }
        }
    }

    private fun dumpThreads() {
        val jcmd =
            Path.of(System.getProperty("java.home"), "bin", if (isWindows()) "jcmd.exe" else "jcmd")
        if (!Files.isExecutable(jcmd)) return
        try {
            ProcessBuilder(jcmd.toString(), process.pid().toString(), "Thread.print")
                .redirectOutput(
                    ProcessBuilder.Redirect.appendTo(logs.resolve("$id-stdout.log").toFile())
                )
                .redirectErrorStream(true)
                .start()
                .waitFor(Control.THREAD_DUMP_SECONDS, TimeUnit.SECONDS)
        } catch (_: Exception) {}
    }
}

fun isWindows() = System.getProperty("os.name").startsWith("Windows")

class Nodes(
    private val root: Path,
    private val foreground: Boolean = false,
    logDirectory: Path? = null,
) : AutoCloseable {
    private val runId = UUID.randomUUID().toString()
    val logs: Path =
        (logDirectory ?: root.resolve(".logs/run-$runId")).also { Files.createDirectories(it) }
    private val project = "my-game-$runId"
    private val nodes = linkedMapOf<String, Node>()
    private val specs = mutableMapOf<String, NodeSpec>()
    private var composeStarted = false
    var endpoint: String = ""
        private set

    fun target() = ScenarioTarget(ServerEndpoints(mapOf("Session" to endpoint)), this)

    private fun compose(vararg args: String): String {
        val process =
            ProcessBuilder(
                    listOf(
                        "docker",
                        "compose",
                        "-p",
                        project,
                        "-f",
                        root.resolve("docker-compose.yml").toString(),
                    ) + args
                )
                .directory(root.toFile())
                .redirectErrorStream(true)
                .start()
        val output = process.inputReader().readText()
        Files.writeString(
            logs.resolve("compose.log"),
            output,
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND,
        )
        check(process.waitFor() == 0) { "Compose failed: $output" }
        return output.trim()
    }

    private fun startLocation(): String {
        if (foreground) println("[Location server] Starting")
        composeStarted = true
        compose(
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            Control.HOST_DEADLINE.toSeconds().toString(),
            "location",
        )
        if (foreground) println("[Location server] Ready")
        return "http://" + compose("port", "location", "2379")
    }

    private fun stopLocation() {
        if (composeStarted) {
            composeStarted = false
            try {
                Files.writeString(logs.resolve("location.log"), compose("logs", "--no-color"))
            } finally {
                compose("down", "--volumes", "--remove-orphans")
                if (foreground) println("[Location server] Stopped")
            }
        }
    }

    fun start() {
        specs["single"] =
            NodeSpec("single", mapOf("NODE_ID" to "single", "STREAM_BIND" to "ws://127.0.0.1:0"))
        val ready = startNode("single")
        endpoint = ready["streamEndpoint"].asText()
    }

    fun startMulti() {
        val locationEndpoint = startLocation()
        specs["matchA"] =
            NodeSpec(
                "match",
                mapOf(
                    "NODE_ID" to "matchA",
                    "HOST_IP" to "127.0.0.1",
                    "MESH_PORT" to "0",
                    "ETCD_ENDPOINT" to locationEndpoint,
                    "ROOM_CAPACITY" to RUN_ROOM_CAPACITY.toString(),
                    "BOOTSTRAP_MATCHMAKING" to "true",
                ),
            )
        specs["matchB"] =
            NodeSpec(
                "match",
                mapOf(
                    "NODE_ID" to "matchB",
                    "HOST_IP" to "127.0.0.1",
                    "MESH_PORT" to "0",
                    "ETCD_ENDPOINT" to locationEndpoint,
                    "ROOM_CAPACITY" to RUN_ROOM_CAPACITY.toString(),
                    "BOOTSTRAP_MATCHMAKING" to "false",
                ),
            )
        specs["session"] =
            NodeSpec(
                "session",
                mapOf(
                    "NODE_ID" to "session",
                    "HOST_IP" to "127.0.0.1",
                    "MESH_PORT" to "0",
                    "ETCD_ENDPOINT" to locationEndpoint,
                    "STREAM_BIND" to "ws://127.0.0.1:0",
                ),
            )
        // Bootstrap completes before another placement candidate starts.
        startNode("matchA")
        startNode("matchB")
        val ready = startNode("session")
        endpoint = ready["streamEndpoint"].asText()
    }

    private fun startNode(id: String): JsonNode {
        if (foreground) println("[$id] Starting")
        val spec = requireNotNull(specs[id]) { "Unknown node: $id" }
        val generationLogs =
            logs.resolve("$id-${UUID.randomUUID()}").also { Files.createDirectories(it) }
        val node = Node(id, spec.layout, spec.env, root, generationLogs, foreground)
        nodes[id] = node
        return Json.mapper.readTree(node.waitFor(Control.READY).removePrefix(Control.READY))
    }

    fun drain(id: String) {
        val node = requireNotNull(nodes[id])
        node.command(Control.DRAIN)
        for (stage in
            listOf(Control.RELOCATION_REQUESTED, Control.RELOCATED, Control.SAFE_TO_SHUTDOWN)) node
            .waitFor(stage)
    }

    fun replace(id: String) {
        requireNotNull(nodes.remove(id)).cleanup()
        val previous = requireNotNull(specs[id])
        specs[id] = previous.copy(env = previous.env + ("BOOTSTRAP_MATCHMAKING" to "false"))
        startNode(id)
    }

    @Synchronized
    override fun close() {
        var failure: Throwable? = null
        val startedNodes = nodes.values.toList().asReversed()
        nodes.clear()
        for (node in startedNodes) {
            try {
                node.cleanup()
            } catch (error: Exception) {
                if (failure == null) failure = error else failure.addSuppressed(error)
            }
        }
        try {
            stopLocation()
        } catch (error: Exception) {
            if (failure == null) failure = error else failure.addSuppressed(error)
        }
        failure?.let { throw it }
    }
}
