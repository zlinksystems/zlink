package MyGame.instance

import MyGame.*
import MyGame.admission.*
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.context.annotation.Bean
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode
import systems.zlink.framework.kotlin.*
import systems.zlink.framework.locations.etcd.*
import systems.zlink.framework.spring.*

@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
class Program {
    @Bean
    fun framework(config: NodeConfig, locations: ZLinkEtcdLocationStore) =
        ZLinkFrameworkConfigurer { options ->
            require(config.dungeonCapacity > 0) { "Dungeon capacity must be positive" }
            configure(options, locations)
            options.addHandlersFromPackageOf<Program>()
            options.addHandlersFromPackageOf<EnterWorld>()
            options
                .addRouteMesh(Names.MESH)
                .listen(config.meshEndpoint)
                .setRoutingIdPrefix(config.id)
                .objects()
                .server()
                .addEntrySpot<Entry>()
                .addSpotFactory<Dungeon>(Names.DUNGEON) {
                    stableTypeLimit(config.dungeonCapacity)
                    executionMode(ZLinkUserSpotExecutionMode.SPOT_WIDE)
                    preserveStateWith<Dungeon, DungeonTransfer>()
                }
                .addActorFactory<Player, PlayerFactory>(Names.PLAYER) {
                    preserveStateWith<Player, PlayerTransfer>()
                }
        }
}

fun main(args: Array<String>) = runNode(Program::class.java, args)
