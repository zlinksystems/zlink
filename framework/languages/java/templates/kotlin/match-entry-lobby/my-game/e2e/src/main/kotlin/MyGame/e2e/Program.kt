package MyGame.e2e

import MyGame.*
import java.nio.file.Path
import kotlin.system.exitProcess
import kotlinx.coroutines.runBlocking

fun main(args: Array<String>) = runBlocking {
    var attach = false
    var multi = false
    var checkStructureOnly = false
    var scenarioArg: String? = null
    var i = 0
    while (i < args.size) {
        when (args[i]) {
            "--attach" -> attach = true
            "--multi" -> multi = true
            "--check-structure" -> checkStructureOnly = true
            "--scenario" -> {
                require(i + 1 < args.size) { "Use --scenario a,b" }
                scenarioArg = args[++i]
            }
            else -> throw IllegalArgumentException("Unknown argument: ${args[i]}")
        }
        i++
    }
    val root = Path.of("").toAbsolutePath().normalize()
    checkStructure(root)
    if (checkStructureOnly) return@runBlocking

    val requested =
        if (scenarioArg == null) Names.SCENARIOS else scenarioArg.split(',').map { it.trim() }
    require(requested.distinct() == requested && requested.all { it in Names.SCENARIOS }) {
        "Invalid scenarios: $requested"
    }
    val server =
        if (attach)
            checkNotNull(runningServer(root)) { "The running server stopped before attachment" }
        else null
    val isolated = mapOf("update" to "replaces a play node")
    if (server != null) {
        println("Using the running server: ${server.streams.values.joinToString()}")
    }
    val selected =
        (Names.SCENARIOS.filter { it in requested }).filter { id ->
            val reason = if (server != null || !multi) isolated[id] else null
            if (reason != null) {
                val hint = if (server != null) "isolated --multi required" else "run with --multi"
                println("Skipping $id: $reason ($hint)")
            }
            reason == null
        }
    val results = ScenarioResults(root, selected)

    try {
        for (id in selected) {
            results.run(id) {
                if (server != null) {
                    val target = ScenarioTarget(server)
                    scenario(id, target)
                } else {
                    val nodes = Nodes(root, logDirectory = results.logs.resolve(id))
                    val shutdown =
                        Thread(
                            {
                                try {
                                    nodes.close()
                                } catch (failure: Exception) {
                                    failure.printStackTrace(System.err)
                                }
                            },
                            "e2e-shutdown",
                        )
                    Runtime.getRuntime().addShutdownHook(shutdown)
                    try {
                        nodes.use {
                            println("Logs: ${nodes.logs}")
                            if (multi) nodes.startMulti() else nodes.start()
                            val target = nodes.target()
                            scenario(id, target)
                        }
                    } finally {
                        try {
                            Runtime.getRuntime().removeShutdownHook(shutdown)
                        } catch (_: IllegalStateException) {}
                    }
                }
            }
        }
    } catch (failure: Exception) {
        results.abort(failure)
    }
    exitProcess(if (results.finish()) 0 else 1)
}
