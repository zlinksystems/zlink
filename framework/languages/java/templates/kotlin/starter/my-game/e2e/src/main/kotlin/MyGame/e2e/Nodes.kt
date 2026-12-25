package MyGame.e2e

import MyGame.*
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

private const val SESSION_CONFIG = "server/config/session.json"

private const val DOCKER_CLEANUP_SECONDS = 120L

private class Node(
    val id: String,
    config: Path,
    root: Path,
    logs: Path,
    private val foreground: Boolean,
) {
    private val output = LinkedBlockingQueue<String>()
    private val process =
        DockerRuntime.process(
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
                        "-DMyGame.flowPrefix=FLOW ",
                    ) +
                    foregroundJavaFlags(foreground) +
                    listOf(
                        "-cp",
                        (root.resolve("server/$id/build/install/$id/lib").toString() + "/*"),
                        "MyGame.$id.ProgramKt",
                        config.toString(),
                    ),
                config,
            )
            .directory(root.toFile())
            .redirectError(logs.resolve("$id-stderr.log").toFile())
            .start()
    private val input = process.outputWriter()

    private val stdout = captureNodeOutput(id, process, logs, foreground, output)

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
        if (foreground) println("[$id] Stopping")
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
        stdout.join()
        check(process.exitValue() == 0) { "$id shutdown exit: ${process.exitValue()}" }
        if (foreground) println("[$id] Stopped")
    }

    fun cleanup() {
        withCleanup(
            cleanup = {
                if (process.isAlive) {
                    process.destroyForcibly()
                    process.waitFor()
                }
                stdout.join()
            }
        ) {
            stop()
        }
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
    private var composeStarted = false
    private var location: DockerRuntime.LocationServer? = null
    private var session: Node? = null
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
            java.nio.file.StandardOpenOption.CREATE,
            java.nio.file.StandardOpenOption.APPEND,
        )
        check(process.waitFor() == 0) { "Compose failed: $output" }
        return output.trim()
    }

    private fun startLocation(): String {
        if (DockerRuntime.enabled) {
            return DockerRuntime.startLocation().also { location = it }.endpoint
        }
        if (foreground) println("[Location server] Starting")
        composeStarted = true
        compose(
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            Control.HOST_DEADLINE.toSeconds().toString(),
        )
        if (foreground) println("[Location server] Ready")
        return "http://" + compose("port", "location", "2379")
    }

    private fun stopLocation() {
        val server = location
        location = null
        server?.stop(logs.resolve("location.log"))
        if (composeStarted) {
            composeStarted = false
            compose("down", "--volumes", "--remove-orphans")
            if (foreground) println("[Location server] Stopped")
        }
    }

    fun start() {
        val locationEndpoint = startLocation()
        val declared =
            Json.mapper.readValue(root.resolve(SESSION_CONFIG).toFile(), NodeConfig::class.java)
        check(declared.id == Names.SESSION) { "Session configuration Id differs from the node" }
        val config = declared.copy(locationEndpoint = locationEndpoint)
        val path = logs.resolve("${config.id}.json")
        Json.mapper.writeValue(path.toFile(), config)
        if (foreground) println("[${config.id}] Starting")
        val generationLogs =
            logs.resolve("${config.id}-${UUID.randomUUID()}").also { Files.createDirectories(it) }
        val started = Node(config.id, path, root, generationLogs, foreground)
        session = started
        val ready = Json.mapper.readTree(started.waitFor(Control.READY).removePrefix(Control.READY))
        endpoint = ready["streamEndpoint"].asText()
    }

    fun drain() {
        val node = requireNotNull(session)
        node.command(Control.DRAIN)
        for (stage in
            listOf(Control.RELOCATION_REQUESTED, Control.RELOCATED, Control.SAFE_TO_SHUTDOWN)) node
            .waitFor(stage)
    }

    @Synchronized
    override fun close() {
        var failure: Throwable? = null
        try {
            val node = session
            session = null
            node?.cleanup()
        } catch (error: Exception) {
            failure = error
        }
        try {
            stopLocation()
        } catch (error: Exception) {
            if (failure == null) failure = error else failure.addSuppressed(error)
        }
        failure?.let { throw it }
    }
}
