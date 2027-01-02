package MyGame.server

import MyGame.*
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.context.annotation.Bean
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore
import systems.zlink.framework.spring.EnableZLinkFramework
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer

// Run: app                  (single server, no Docker)
//      app session|match    (multi-server with etcd)
@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
class Program {
    @Bean
    fun framework(startup: StartupSummary) = ZLinkFrameworkConfigurer { options ->
        configure(options)
        when (val layout = startup.layout) {
            "single" -> {
                startup.useStore(options, ZLinkInMemoryLocationStore())
                Parts.match(
                    options,
                    startup,
                    host = "127.0.0.1",
                    port = 0,
                    roomCapacity = envIntOr("ROOM_CAPACITY", Int.MAX_VALUE),
                )
                Parts.players(options, startup, bind = envOr("STREAM_BIND", "ws://0.0.0.0:7000"))
                startup.bootstrapMatchmaking = true
            }
            "session" -> {
                startup.useStore(options, sharedStore())
                Parts.matchCalls(
                    options,
                    startup,
                    host = env("HOST_IP"),
                    port = envIntOr("MESH_PORT", 7102),
                )
                Parts.players(options, startup, bind = envOr("STREAM_BIND", "ws://0.0.0.0:7000"))
            }
            "match" -> {
                startup.useStore(options, sharedStore())
                Parts.match(
                    options,
                    startup,
                    host = env("HOST_IP"),
                    port = envIntOr("MESH_PORT", 7101),
                    roomCapacity = envIntOr("ROOM_CAPACITY", Int.MAX_VALUE),
                )
                startup.bootstrapMatchmaking =
                    !System.getenv("BOOTSTRAP_MATCHMAKING").equals("false", ignoreCase = true)
            }
            else ->
                throw IllegalArgumentException(
                    "Unknown layout: $layout. Expected: single, session, match."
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

    private fun envIntOr(name: String, fallback: Int): Int =
        System.getenv(name)?.takeIf { it.isNotBlank() }?.toInt() ?: fallback
}

fun main(args: Array<String>) = runNode(Program::class.java, args)
