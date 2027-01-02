package MyGame.server

import MyGame.*
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.context.annotation.Bean
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore
import systems.zlink.framework.spring.EnableZLinkFramework
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer

// Run: app                       (single server, no Docker)
//      app session|room|api      (multi-server with etcd)
@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
class Program {
    @Bean
    fun framework(startup: StartupSummary) = ZLinkFrameworkConfigurer { options ->
        configure(options)
        when (val layout = startup.layout) {
            "single" -> {
                startup.useStore(options, ZLinkInMemoryLocationStore())
                Parts.rooms(options, startup, host = "127.0.0.1", port = 0)
                Parts.api(options, startup, host = "127.0.0.1", port = 0)
                Parts.apiCalls(options, startup)
                Parts.players(options, startup, bind = envOr("STREAM_BIND", "ws://0.0.0.0:7000"))
            }
            "session" -> {
                startup.useStore(options, sharedStore())
                Parts.roomCalls(options, startup, host = env("HOST_IP"), port = 7102)
                Parts.apiCalls(options, startup)
                Parts.players(options, startup, bind = envOr("STREAM_BIND", "ws://0.0.0.0:7000"))
            }
            "room" -> {
                startup.useStore(options, sharedStore())
                Parts.rooms(options, startup, host = env("HOST_IP"), port = 7101)
                Parts.apiCalls(options, startup)
            }
            "api" -> {
                startup.useStore(options, sharedStore())
                Parts.api(options, startup, host = env("HOST_IP"), port = 7201)
            }
            else ->
                throw IllegalArgumentException(
                    "Unknown layout: $layout. Expected: single, session, room, api."
                )
        }
    }

    private fun sharedStore(): ZLinkEtcdLocationStore =
        // STREAM_BIND and ETCD_ENDPOINT have defaults here and may be overridden by tests.
        ZLinkEtcdLocationStore(
            ZLinkEtcdLocationOptions()
                .setEndpoints(listOf(envOr("ETCD_ENDPOINT", "http://127.0.0.1:2379")))
                .setNamespace("zlink")
        )

    private fun env(name: String): String =
        System.getenv(name)?.takeIf { it.isNotBlank() }
            ?: throw IllegalStateException("$name is required.")

    private fun envOr(name: String, fallback: String): String =
        System.getenv(name)?.takeIf { it.isNotBlank() } ?: fallback
}

fun main(args: Array<String>) = runNode(Program::class.java, args)
