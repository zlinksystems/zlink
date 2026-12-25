package MyGame.e2e

import MyGame.*
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

private const val DOCKER_CLEANUP_SECONDS = 120L

// The namespace that the Location server image serves by default.
private const val LOCATION_NAMESPACE = "zlink"

private class Node(
    val id: String,
    module: String,
    config: Path,
    root: Path,
    logs: Path,
    foreground: Boolean,
) {
    private val output = LinkedBlockingQueue<String>()
    private val process =
        DockerRuntime.process(
                (if (foreground && !isWindows())
                    listOf("sh", "-c", "trap '' INT; exec \"$@\"", "node")
                else emptyList()) +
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
                    ) +
                    (if (foreground && isWindows()) listOf("-Xrs") else emptyList()) +
                    listOf(
                        "-cp",
                        (root.resolve("server/$module/build/install/$module/lib").toString() +
                            "/*"),
                        "MyGame.$module.ProgramKt",
                        config.toString(),
                    ),
                config,
            )
            .directory(root.toFile())
            .redirectError(logs.resolve("$id-stderr.log").toFile())
            .start()
    private val input = process.outputWriter()

    init {
        thread(name = "$id-output", isDaemon = true) {
            logs.resolve("$id-stdout.log").toFile().bufferedWriter().use { writer ->
                process.inputReader(Charsets.UTF_8).useLines { lines ->
                    lines.forEach {
                        writer.appendLine(it)
                        writer.flush()
                        output.add(it)
                    }
                }
            }
            output.add(Control.PROCESS_EXIT + process.waitFor())
        }
    }

    fun waitFor(prefix: String): String {
        val expires =
            System.nanoTime() +
                (if (prefix == Control.SAFE_TO_SHUTDOWN) Control.SAFE_DEADLINE.toNanos()
                else TimeUnit.SECONDS.toNanos(Control.PROCESS_SECONDS))
        while (true) {
            val line =
                output.poll((expires - System.nanoTime()).coerceAtLeast(0), TimeUnit.NANOSECONDS)
                    ?: error("$id timed out waiting for $prefix; inspect node stderr")
            if (line.startsWith(Control.PROCESS_EXIT)) error("$id exited before $prefix: $line")
            if (line.startsWith(prefix)) return line
        }
    }

    fun command(command: String) {
        input.write(command + "\n")
        input.flush()
    }

    fun stop() {
        check(process.isAlive) { "$id exited unexpectedly: ${process.exitValue()}" }
        command(Control.SHUTDOWN)
        val stopped = waitFor(Control.STOPPED)
        if (DockerRuntime.enabled) {
            check(stopped == Control.STOPPED) { "$id shutdown failed: $stopped" }
            if (!process.waitFor(DOCKER_CLEANUP_SECONDS, TimeUnit.SECONDS)) {
                System.err.println("infra cleanup delay: $id ${DOCKER_CLEANUP_SECONDS}s")
                process.destroyForcibly().waitFor()
                return
            }
        } else if (!process.waitFor(Control.PROCESS_SECONDS, TimeUnit.SECONDS)) {
            DockerRuntime.threadDump(process)
            error("$id failed to exit; thread dump is in $id-stdout.log")
        }
        check(process.exitValue() == 0) { "$id shutdown exit: ${process.exitValue()}" }
    }

    fun cleanup() {
        withCleanup(
            cleanup = {
                if (process.isAlive) {
                    process.destroyForcibly()
                    process.waitFor()
                }
            }
        ) {
            stop()
        }
    }
}

fun isWindows() = System.getProperty("os.name").startsWith("Windows")

class Nodes(
    private val root: Path,
    private val tableCapacity: Int,
    private val foreground: Boolean = false,
) : AutoCloseable {
    private val runId = UUID.randomUUID().toString()
    val logs: Path = root.resolve(".logs/run-$runId").also { Files.createDirectories(it) }
    private val project = "my-game-$runId"
    private val nodes = mutableMapOf<String, Node>()
    private val configs = mutableMapOf<String, Path>()
    private var composeStarted = false
    private var location: DockerRuntime.LocationServer? = null
    var endpoint: String = ""
        private set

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
            java.nio.file.StandardOpenOption.CREATE,
            java.nio.file.StandardOpenOption.APPEND,
        )
        check(process.waitFor() == 0) { "Compose failed: $output" }
        return output.trim()
    }

    private fun startLocation(): String {
        if (!DockerRuntime.enabled) return "http://" + compose("port", "location", "2379")
        return DockerRuntime.startLocation().also { location = it }.endpoint
    }

    private fun stopInfrastructure() {
        val server = location
        location = null
        server?.stop(logs.resolve("location.log"))
        if (composeStarted) {
            composeStarted = false
            compose("down", "--volumes", "--remove-orphans")
        }
    }

    fun start() {
        if (!DockerRuntime.enabled) {
            composeStarted = true
            compose(
                "up",
                "-d",
                "--wait",
                "--wait-timeout",
                Control.HOST_DEADLINE.toSeconds().toString(),
            )
        }
        val locationEndpoint = startLocation()
        val redis = if (DockerRuntime.enabled) "redis:6379" else compose("port", "redis", "6379")
        for (id in listOf(Names.API, "tableA", "tableB", Names.MATCHMAKER, "session")) {
            val config =
                NodeConfig(
                    id,
                    locationEndpoint,
                    LOCATION_NAMESPACE,
                    "tcp://127.0.0.1:0",
                    if (id == "session") "ws://127.0.0.1:0" else null,
                    tableCapacity,
                    apiEndpoint = if (id == Names.API) "tcp://127.0.0.1:0" else null,
                    redisEndpoint = if (id == Names.API) redis else null,
                    keyPrefix = if (id == Names.API) "my-game:$runId:" else null,
                )
            val path = logs.resolve("$id.json")
            Json.mapper.writeValue(path.toFile(), config)
            configs[id] = path
            val ready = startNode(id)
            if (id == "session") endpoint = ready["streamEndpoint"].asText()
        }
    }

    private fun startNode(id: String): com.fasterxml.jackson.databind.JsonNode {
        val generationLogs =
            logs.resolve("$id-${UUID.randomUUID()}").also { Files.createDirectories(it) }
        val node =
            Node(
                id,
                when (id) {
                    "session",
                    Names.MATCHMAKER,
                    Names.API -> id
                    else -> "table"
                },
                requireNotNull(configs[id]),
                root,
                generationLogs,
                foreground,
            )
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
        stop(id)
        startNode(id)
    }

    fun stop(id: String) {
        requireNotNull(nodes.remove(id)).cleanup()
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
            stopInfrastructure()
        } catch (error: Exception) {
            if (failure == null) failure = error else failure.addSuppressed(error)
        }
        failure?.let { throw it }
    }
}
