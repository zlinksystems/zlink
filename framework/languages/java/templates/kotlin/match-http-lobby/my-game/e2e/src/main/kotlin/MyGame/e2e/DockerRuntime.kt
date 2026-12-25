package MyGame.e2e

import MyGame.Control
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit

internal object DockerRuntime {
    private const val PROJECT_ENV = "MY_GAME_DOCKER_PROJECT"
    private const val IMAGE_ENV = "MY_GAME_NODE_IMAGE"
    private const val LOCATION_IMAGE_ENV = "MY_GAME_LOCATION_IMAGE"
    private const val RUNNER_ENV = "MY_GAME_RUNNER_CONTAINER"
    private const val LABEL = "my-game.e2e"
    private const val CONFIG = "/template/node.json"
    private const val LOCATION_READY_SECONDS = 60L
    private const val LOCATION_POLL_MILLIS = 200L
    val enabled = System.getenv(PROJECT_ENV) != null

    private fun execute(vararg arguments: String): String {
        val process = ProcessBuilder(listOf("docker") + arguments).redirectErrorStream(true).start()
        val output = process.inputReader().use { it.readText() }
        check(process.waitFor() == 0) { "Docker ${arguments.first()} failed: $output" }
        return output.trim()
    }

    class LocationServer(private val container: String, val endpoint: String) {
        fun stop(log: Path) {
            try {
                Files.writeString(log, execute("logs", container))
            } finally {
                execute("rm", "-f", container)
            }
        }
    }

    // A server serves one namespace, so every deployment gets a new container with an empty store.
    fun startLocation(): LocationServer {
        val project = requireNotNull(System.getenv(PROJECT_ENV))
        // The alias is the host name: the container name can be too long for a DNS label.
        val alias = "location-${UUID.randomUUID().toString().take(8)}"
        val container = "$project-$alias"
        execute(
            "run",
            "-d",
            "--name",
            container,
            "--label",
            "$LABEL=$project",
            "--network",
            "${project}_default",
            "--network-alias",
            alias,
            requireNotNull(System.getenv(LOCATION_IMAGE_ENV)),
        )
        val expires = System.nanoTime() + TimeUnit.SECONDS.toNanos(LOCATION_READY_SECONDS)
        while (true) {
            // The image defines this health check; it passes once the server answers a read.
            val state =
                execute("inspect", "-f", "{{.State.Status}} {{.State.Health.Status}}", container)
            if (state == "running healthy") break
            check(state.startsWith("running ") && System.nanoTime() < expires) {
                "Location server is not ready ($state): ${execute("logs", container)}"
            }
            Thread.sleep(LOCATION_POLL_MILLIS)
        }
        return LocationServer(container, "http://$alias:2379")
    }

    // SIGQUIT makes HotSpot print a thread dump to stdout; failures here must not hide the real
    // error.
    fun threadDump(process: Process) {
        try {
            if (enabled) {
                // The container name is the last argument of `docker start -a -i <container>`.
                val container = process.info().arguments().get().last()
                execute("kill", "--signal=QUIT", container)
            } else if (!isWindows()) {
                ProcessBuilder("kill", "-3", process.pid().toString())
                    .start()
                    .waitFor(Control.THREAD_DUMP_SECONDS, TimeUnit.SECONDS)
            } else {
                return
            }
        } catch (_: Exception) {
            return
        }
        Thread.sleep(TimeUnit.SECONDS.toMillis(Control.THREAD_DUMP_SECONDS))
    }

    fun process(command: List<String>, config: Path): ProcessBuilder {
        if (!enabled) return ProcessBuilder(command)
        val project = requireNotNull(System.getenv(PROJECT_ENV))
        val container = "$project-node-${UUID.randomUUID()}"
        execute(
            "create",
            "--rm",
            "-i",
            "--name",
            container,
            "--label",
            "$LABEL=$project",
            "--network",
            "container:${requireNotNull(System.getenv(RUNNER_ENV))}",
            requireNotNull(System.getenv(IMAGE_ENV)),
            *command.drop(1).dropLast(1).toTypedArray(),
            CONFIG,
        )
        // Copy through the Docker API; host and runner paths can differ on Windows.
        execute("cp", config.toString(), "$container:$CONFIG")
        return ProcessBuilder("docker", "start", "-a", "-i", container)
    }
}
