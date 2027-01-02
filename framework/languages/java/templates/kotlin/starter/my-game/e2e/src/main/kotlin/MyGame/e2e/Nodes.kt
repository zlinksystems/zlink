package MyGame.e2e

import MyGame.*
import com.fasterxml.jackson.databind.JsonNode
import java.io.BufferedReader
import java.io.BufferedWriter
import java.io.InputStreamReader
import java.io.OutputStreamWriter
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

fun isWindows() = System.getProperty("os.name").startsWith("Windows")

private class ManagedNode(val id: String, pb: ProcessBuilder, logs: Path) : AutoCloseable {
    private val process = pb.start()
    private val stdin =
        BufferedWriter(OutputStreamWriter(process.outputStream, StandardCharsets.UTF_8))
    private val lines = LinkedBlockingQueue<String>()
    private var stopped = false

    private val outThread =
        Thread.ofVirtual().start {
            try {
                BufferedReader(InputStreamReader(process.inputStream, StandardCharsets.UTF_8))
                    .use { reader ->
                        Files.newBufferedWriter(logs.resolve("$id.out.log")).use { writer ->
                            while (true) {
                                val line = reader.readLine() ?: break
                                writer.write(line)
                                writer.newLine()
                                writer.flush()
                                lines.offer(line)
                            }
                        }
                    }
            } catch (_: Exception) {} finally {
                lines.offer(Control.PROCESS_EXIT + "eof")
            }
        }

    private val errThread =
        Thread.ofVirtual().start {
            try {
                BufferedReader(InputStreamReader(process.errorStream, StandardCharsets.UTF_8))
                    .use { reader ->
                        Files.newBufferedWriter(logs.resolve("$id.err.log")).use { writer ->
                            while (true) {
                                val line = reader.readLine() ?: break
                                writer.write(line)
                                writer.newLine()
                                writer.flush()
                            }
                        }
                    }
            } catch (_: Exception) {}
        }

    fun send(command: String) {
        stdin.write(command)
        stdin.newLine()
        stdin.flush()
    }

    fun waitPrefix(prefix: String, timeout: Duration): String {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (true) {
            val remaining = deadline - System.nanoTime()
            if (remaining <= 0) throw TimeoutException("$id timed out waiting for $prefix")
            val line =
                lines.poll(remaining, TimeUnit.NANOSECONDS)
                    ?: throw TimeoutException("$id timed out waiting for $prefix")
            if (line.startsWith(Control.PROCESS_EXIT))
                throw IllegalStateException("$id exited before $prefix")
            if (line.startsWith(prefix)) return line
        }
    }

    fun waitExact(expected: String, timeout: Duration) {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (true) {
            val remaining = deadline - System.nanoTime()
            if (remaining <= 0) throw TimeoutException("$id timed out waiting for $expected")
            val line =
                lines.poll(remaining, TimeUnit.NANOSECONDS)
                    ?: throw TimeoutException("$id timed out waiting for $expected")
            if (line.startsWith(Control.PROCESS_EXIT))
                throw IllegalStateException("$id exited before $expected")
            if (line == expected) return
        }
    }

    fun shutdown() {
        if (stopped) return
        stopped = true
        if (process.isAlive) {
            try {
                send(Control.SHUTDOWN)
                waitExact(Control.STOPPED, Control.HOST_DEADLINE)
            } catch (_: Exception) {}
        }
        if (!process.waitFor(Control.PROCESS_SECONDS, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor()
            error("$id failed to exit cleanly")
        }
        outThread.join(5000)
        errThread.join(5000)
        check(process.exitValue() == 0) { "$id exit code: ${process.exitValue()}" }
    }

    override fun close() {
        try {
            shutdown()
        } finally {
            if (process.isAlive) {
                process.destroyForcibly()
                process.waitFor()
            }
        }
    }
}

class Nodes(
    private val root: Path,
    private val foreground: Boolean = false,
    logDirectory: Path? = null,
) : AutoCloseable {
    val logs: Path =
        Files.createDirectories(logDirectory ?: root.resolve(".logs/run-${UUID.randomUUID()}"))
    private val nodes = linkedMapOf<String, ManagedNode>()
    private var endpoint: String = ""

    fun start() {
        val id = "single"
        if (foreground) println("[$id] Starting")
        val javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString()
        val classpath = root.resolve("server/app/build/install/app/lib/*").toString()
        val pb =
            ProcessBuilder(
                    javaBin,
                    "--enable-native-access=ALL-UNNAMED",
                    "-Dstdout.encoding=UTF-8",
                    "-Dstderr.encoding=UTF-8",
                    "-cp",
                    classpath,
                    "MyGame.server.ProgramKt",
                )
                .directory(root.toFile())
        if (!foreground) {
            pb.environment()["STREAM_BIND"] = "ws://127.0.0.1:0"
        }
        val node = ManagedNode(id, pb, logs)
        nodes[id] = node
        val line = node.waitPrefix(Control.READY, Control.HOST_DEADLINE)
        if (foreground) println("[$id] Ready")
        val ready: JsonNode = Json.mapper.readTree(line.removePrefix(Control.READY))
        endpoint = ready.path("streamEndpoint").asText()
        check(endpoint.isNotBlank() && !endpoint.endsWith(":0")) { "Missing streamEndpoint" }
        val mesh = ready.path("meshEndpoint").asText()
        check(mesh.isNotBlank() && !mesh.endsWith(":0")) { "Missing meshEndpoint" }
        val api = ready.path("apiEndpoint").asText()
        check(api.isNotBlank() && !api.endsWith(":0")) { "Missing apiEndpoint" }
    }

    fun publishedEndpoints() = ServerEndpoints(streams = mapOf("single" to endpoint))

    fun target() = ScenarioTarget(publishedEndpoints(), deployment = this)

    fun ping(): String {
        val node = requireNotNull(nodes["single"]) { "Server is not running" }
        node.send(Control.PING)
        return node.waitPrefix(Control.PONG, Control.HOST_DEADLINE).removePrefix(Control.PONG)
    }

    fun drain() {
        val node = requireNotNull(nodes["single"]) { "Server is not running" }
        node.send(Control.DRAIN)
        node.waitExact(Control.RELOCATION_REQUESTED, Control.HOST_DEADLINE)
        node.waitExact(Control.RELOCATED, Control.HOST_DEADLINE)
        node.waitExact(Control.SAFE_TO_SHUTDOWN, Control.SAFE_DEADLINE)
        node.shutdown()
    }

    override fun close() {
        var first: Exception? = null
        for (node in nodes.values.reversed()) {
            try {
                node.close()
            } catch (error: Exception) {
                if (first == null) first = error else first.addSuppressed(error)
            }
        }
        nodes.clear()
        if (first != null) throw first
    }
}
