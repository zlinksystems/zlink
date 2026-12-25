package MyGame.e2e

import MyGame.*
import com.fasterxml.jackson.databind.JsonNode
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

class Nodes(
    private val root: Path,
    private val foreground: Boolean = false,
    logDirectory: Path? = null,
) : AutoCloseable {
    private val runId = UUID.randomUUID().toString()
    val logs: Path = Files.createDirectories(logDirectory ?: root.resolve(".logs/run-$runId"))
    private val project = "my-game-$runId"
    private val nodes = linkedMapOf<String, Node>()
    private val configs = mutableMapOf<String, Path>()
    private val modules = mutableMapOf<String, String>()
    private var composeStarted = false
    private val locations = linkedMapOf<String, DockerRuntime.LocationServer>()
    val endpoints = mutableMapOf<String, String>()
    lateinit var accountsEndpoint: String

    fun target() = ScenarioTarget(ServerEndpoints(endpoints.toMap(), accountsEndpoint), this)

    private fun compose(vararg args: String): String {
        val command =
            listOf(
                "docker",
                "compose",
                "-p",
                project,
                "-f",
                root.resolve("docker-compose.yml").toString(),
            ) + args
        val process =
            ProcessBuilder(command).directory(root.toFile()).redirectErrorStream(true).start()
        val output = process.inputReader().use { it.readText() }
        Files.writeString(
            logs.resolve("compose.log"),
            output,
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND,
        )
        check(process.waitFor() == 0) { "Compose failed: $output" }
        return output.trim()
    }

    private fun startLocations(): Map<String, String> {
        if (DockerRuntime.enabled) {
            for (world in listOf(Names.WORLD_A, Names.WORLD_B)) locations[world] =
                DockerRuntime.startLocation()
            return locations.mapValues { it.value.endpoint }
        }
        return mapOf(
            Names.WORLD_A to "http://" + compose("port", "locationA", "2379"),
            Names.WORLD_B to "http://" + compose("port", "locationB", "2379"),
        )
    }

    private fun stopInfrastructure() {
        val startedLocations = locations.entries.toList()
        locations.clear()
        for ((world, server) in startedLocations) server.stop(logs.resolve("location-$world.log"))
        if (composeStarted) {
            composeStarted = false
            compose("down", "--volumes", "--remove-orphans")
            if (foreground) println("[Infrastructure] Stopped")
        }
    }

    fun start() {
        if (!DockerRuntime.enabled) {
            if (foreground) println("[Infrastructure] Starting")
            composeStarted = true
            compose(
                "up",
                "-d",
                "--wait",
                "--wait-timeout",
                Control.HOST_DEADLINE.toSeconds().toString(),
            )
            if (foreground) println("[Infrastructure] Ready")
        }
        val locationEndpoints = startLocations()
        val redis =
            mapOf(
                Names.WORLD_A to
                    if (DockerRuntime.enabled) "dbA:6379" else compose("port", "dbA", "6379"),
                Names.WORLD_B to
                    if (DockerRuntime.enabled) "dbB:6379" else compose("port", "dbB", "6379"),
            )
        val structure = Json.mapper.readTree(root.resolve("zlink.structure.json").toFile())
        val declarations =
            structure.path("nodes").toList().sortedBy {
                when (it.path("role").asText()) {
                    Roles.CHANNEL -> 0
                    Roles.SESSION -> 1
                    else -> 2
                }
            }
        for (declaration in declarations) {
            val role = declaration.path("role").asText()
            if (role !in Roles.APPLICATION) continue
            val declared =
                Json.mapper.readValue(
                    root.resolve(declaration.path("config").asText()).toFile(),
                    NodeConfig::class.java,
                )
            val id = declared.id
            modules[id] = role
            val worlds =
                if (role == Roles.ACCOUNTS)
                    listOf(
                        WorldInfo(Names.WORLD_A, "World A", endpoints.getValue(Names.WORLD_A)),
                        WorldInfo(Names.WORLD_B, "World B", endpoints.getValue(Names.WORLD_B)),
                    )
                else emptyList()
            val config =
                declared.copy(
                    locationEndpoint =
                        if (role == Roles.ACCOUNTS) null else locationEndpoints[declared.worldId],
                    redisEndpoint = if (role == Roles.CHANNEL) redis[declared.worldId] else null,
                    keyPrefix =
                        if (role == Roles.CHANNEL) "my-game:$runId:${declared.worldId}:" else null,
                    meshEndpoint = "tcp://127.0.0.1:0",
                    streamEndpoint = if (role == Roles.SESSION) "ws://127.0.0.1:0" else null,
                    worlds = worlds,
                )
            val path = logs.resolve("$id.json")
            Json.mapper.writeValue(path.toFile(), config)
            configs[id] = path
            val ready = startNode(id)
            if (role == Roles.SESSION)
                endpoints[requireNotNull(config.worldId)] = ready.path("streamEndpoint").asText()
            if (role == Roles.ACCOUNTS) accountsEndpoint = ready.path("httpEndpoint").asText()
        }
    }

    private fun startNode(id: String): JsonNode {
        if (foreground) println("[$id] Starting")
        val generationLogs = Files.createDirectories(logs.resolve("$id-${UUID.randomUUID()}"))
        val node =
            Node(id, modules.getValue(id), configs.getValue(id), root, generationLogs, foreground)
        nodes[id] = node
        return Json.mapper.readTree(node.waitFor(Control.READY).removePrefix(Control.READY))
    }

    fun drain(id: String) {
        val node = nodes.getValue(id)
        node.command(Control.DRAIN)
        listOf(Control.RELOCATION_REQUESTED, Control.RELOCATED, Control.SAFE_TO_SHUTDOWN).forEach {
            node.waitFor(it)
        }
    }

    fun createUpdateZone(id: String) {
        val node = nodes.getValue(id)
        node.command(Control.CREATE_UPDATE_ZONE)
        node.waitFor(Control.UPDATE_ZONE_CREATED)
    }

    fun replace(id: String) {
        nodes.getValue(id).stop()
        startNode(id)
    }

    @Synchronized
    override fun close() {
        var failure: Exception? = null
        fun cleanup(action: () -> Unit) {
            try {
                action()
            } catch (error: Exception) {
                if (failure == null) failure = error else failure!!.addSuppressed(error)
            }
        }
        val startedNodes = nodes.values.toList().asReversed()
        nodes.clear()
        startedNodes.forEach { node -> cleanup { node.cleanup() } }
        cleanup { stopInfrastructure() }
        failure?.let { throw it }
    }
}

private const val DOCKER_CLEANUP_SECONDS = 120L

private class Node(
    private val id: String,
    module: String,
    config: Path,
    root: Path,
    logs: Path,
    private val foreground: Boolean,
) {
    private val windows = isWindows()
    private val output = LinkedBlockingQueue<String>()
    private val process =
        DockerRuntime.process(
                foregroundJavaPrefix(foreground) +
                    listOf(
                        Path.of(
                                System.getProperty("java.home"),
                                "bin",
                                if (windows) "java.exe" else "java",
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
                        root.resolve("server/$module/build/install/$module/lib").toString() + "/*",
                        "MyGame.$module.ProgramKt",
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
                if (prefix == Control.SAFE_TO_SHUTDOWN) Control.SAFE_DEADLINE.toNanos()
                else TimeUnit.SECONDS.toNanos(Control.PROCESS_SECONDS)
        while (true) {
            val line =
                output.poll((expires - System.nanoTime()).coerceAtLeast(0), TimeUnit.NANOSECONDS)
                    ?: error("$id timed out waiting for $prefix; inspect node stderr")
            check(!line.startsWith(Control.PROCESS_EXIT)) { "$id exited before $prefix: $line" }
            if (line.startsWith(prefix)) return line
        }
    }

    fun command(command: String) {
        input.write(command)
        input.newLine()
        input.flush()
    }

    fun stop() {
        check(process.isAlive) { "$id exited unexpectedly" }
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
