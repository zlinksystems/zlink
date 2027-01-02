package MyGame

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Flow
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import org.springframework.boot.WebApplicationType
import org.springframework.boot.builder.SpringApplicationBuilder
import systems.zlink.framework.configuration.ZLinkFrameworkOptions
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
import systems.zlink.framework.kotlin.*
import systems.zlink.framework.locationprovider.ZLinkLocationStore
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore
import systems.zlink.framework.monitoring.*
import systems.zlink.framework.runtime.host.*
import systems.zlink.framework.spots.*

object Json {
    val mapper = jacksonObjectMapper().findAndRegisterModules()
}

data class ListenerRef(val kind: ZLinkListenerKind, val name: String)

class StartupSummary(val layout: String, val nodeId: String) : AutoCloseable {
    var storeKind: String = "unknown"
        private set

    var bootstrapMatchmaking: Boolean = false

    private var store: ZLinkLocationStore? = null
    private val _roles = mutableListOf<String>()
    private val _listeners = mutableListOf<ListenerRef>()

    val roles: List<String>
        get() = _roles

    val listeners: List<ListenerRef>
        get() = _listeners

    fun useStore(options: ZLinkFrameworkOptions, store: ZLinkLocationStore) {
        this.store = store
        this.storeKind = if (store is ZLinkInMemoryLocationStore) "in-memory" else "etcd"
        options.addLocationStore(store)
    }

    fun addRole(
        role: String,
        listenerKind: ZLinkListenerKind? = null,
        listenerName: String? = null,
    ) {
        _roles.add(role)
        if (listenerKind != null && listenerName != null) {
            _listeners.add(ListenerRef(listenerKind, listenerName))
        }
    }

    override fun close() {
        (store as? AutoCloseable)?.close()
    }
}

fun configure(options: ZLinkFrameworkOptions) {
    options.useCoroutineHandlers(Dispatchers.Default)
    options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL)
    options.configureLocations().setMessageFollowDuration(Control.MESSAGE_FOLLOW)
}

private fun <T> observe(
    publisher: Flow.Publisher<T>,
    ready: CompletableFuture<Void>,
    action: (T) -> Unit,
): Flow.Subscription {
    val subscribed = CompletableFuture<Flow.Subscription>()
    publisher.subscribe(
        object : Flow.Subscriber<T> {
            override fun onSubscribe(subscription: Flow.Subscription) {
                subscribed.complete(subscription)
                subscription.request(Long.MAX_VALUE)
            }

            override fun onNext(item: T) = action(item)

            override fun onError(error: Throwable) {
                ready.completeExceptionally(error)
                error.printStackTrace(System.err)
            }

            override fun onComplete() {
                ready.completeExceptionally(
                    IllegalStateException("Runtime observation ended before Serving")
                )
            }
        }
    )
    return subscribed.join()
}

fun runNode(application: Class<*>, args: Array<String>) = runBlocking {
    require(args.size <= 1) { "Usage: my-game [single|session|match]" }
    val layout = args.firstOrNull() ?: "single"
    val nodeId = System.getenv("NODE_ID")?.takeIf { it.isNotBlank() } ?: layout
    val startup = StartupSummary(layout, nodeId)
    startup.use {
        val app =
            SpringApplicationBuilder(application)
                .web(WebApplicationType.NONE)
                .properties(
                    "spring.main.banner-mode=off",
                    "logging.pattern.console=%msg%n",
                    "logging.file.name=",
                )
                .initializers({ ctx ->
                    ctx.beanFactory.registerSingleton("startupSummary", startup)
                })
                .run()
        try {
            val runtime = app.getBean(ZLinkFrameworkRuntime::class.java)
            val ready = CompletableFuture<Void>()
            val safe = CompletableFuture<Void>()
            val statusSubscription =
                observe(runtime.observe(), ready) { observed ->
                    val status = observed.status()
                    if (runtime.messageFlowMode() != ZLinkMessageFlowLogMode.OFF) {
                        System.err.println(
                            "RUNTIME state=${status.state()} ready=${status.isReady} " +
                                "safeToShutdown=${status.safeToShutdown()} " +
                                "relocation=${status.relocationResult()} " +
                                "termination=${status.terminationResult()}"
                        )
                    }
                    if (observed.loss().discardedTerminalCount() != 0L)
                        ready.completeExceptionally(
                            IllegalStateException("Startup observation lost")
                        )
                    else if (status.state() == ZLinkFrameworkRuntimeState.SERVING)
                        ready.complete(null)
                    else if (status.state() != ZLinkFrameworkRuntimeState.PREPARING)
                        ready.completeExceptionally(
                            IllegalStateException("Runtime startup failed: ${status.state()}")
                        )
                    if (
                        status.state() == ZLinkFrameworkRuntimeState.RELOCATED &&
                            status.safeToShutdown()
                    )
                        safe.complete(null)
                }
            try {
                ready.get(Control.HOST_DEADLINE.toSeconds(), TimeUnit.SECONDS)
                if (startup.bootstrapMatchmaking) {
                    val spots = app.getBean(ZLinkSpotManager::class.java)
                    val result =
                        spots
                            .kotlin()
                            .getOrCreate(Names.MATCHMAKING_ID, Names.MATCHMAKING)
                            .inMesh(Names.MESH)
                            .await()
                    check(result.state() != ZLinkSpotCreateState.REJECTED) {
                        "Matchmaking bootstrap failed: $result"
                    }
                }
                val endpoints = linkedMapOf<String, Any?>("id" to startup.nodeId)
                val listenerEntries = mutableListOf<String>()
                for (ref in startup.listeners) {
                    val endpoint = runtime.listenerStatus(ref.kind, ref.name).endpoint()
                    listenerEntries.add("${ref.name}=$endpoint")
                    when (ref.kind) {
                        ZLinkListenerKind.ROUTE_MESH -> endpoints["meshEndpoint"] = endpoint
                        ZLinkListenerKind.STREAM -> endpoints["streamEndpoint"] = endpoint
                        else -> {}
                    }
                }
                System.err.println(
                    "Started layout=${startup.layout} store=${startup.storeKind} " +
                        "roles=${startup.roles.joinToString(",")} " +
                        "listeners=${listenerEntries.joinToString(",")}"
                )
                println(Control.READY + Json.mapper.writeValueAsString(endpoints))
                System.`in`.bufferedReader().useLines { commands ->
                    for (command in commands) {
                        when (command) {
                            Control.DRAIN -> {
                                println(Control.RELOCATION_REQUESTED)
                                val result = runBlocking {
                                    runtime
                                        .relocate(
                                            ZLinkFrameworkRelocationOptions(
                                                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                                null,
                                                Control.HOST_DEADLINE,
                                            )
                                        )
                                        .await()
                                }
                                check(
                                    result.outcome() == ZLinkFrameworkRelocationOutcome.RELOCATED
                                ) {
                                    result.toString()
                                }
                                println(Control.RELOCATED)
                                safe.get(Control.SAFE_DEADLINE.toSeconds(), TimeUnit.SECONDS)
                                println(Control.SAFE_TO_SHUTDOWN)
                            }
                            Control.SHUTDOWN -> {
                                runtime.shutdown().toCompletableFuture().join()
                                check(
                                    runtime.status().state() == ZLinkFrameworkRuntimeState.STOPPED
                                ) {
                                    runtime.status().toString()
                                }
                                println(Control.STOPPED)
                                break
                            }
                            else -> error("Unknown control command: $command")
                        }
                    }
                }
            } finally {
                statusSubscription.cancel()
            }
        } finally {
            app.close()
        }
    }
}
