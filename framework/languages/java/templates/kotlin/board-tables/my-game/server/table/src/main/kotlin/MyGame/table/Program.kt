package MyGame.table

import MyGame.*
import kotlin.system.exitProcess
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.context.annotation.Bean
import systems.zlink.framework.kotlin.*
import systems.zlink.framework.locations.etcd.*
import systems.zlink.framework.spring.*

@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
class Program {
    @Bean
    fun framework(config: NodeConfig, locations: ZLinkEtcdLocationStore) =
        ZLinkFrameworkConfigurer { options ->
            configure(options, locations)
            options.addHandlersFromPackageOf<Program>()
            options.addClientServerChannel(Names.PLAYER_DATA).client()
            options
                .addRouteMesh(Names.MESH)
                .listen(config.meshEndpoint)
                .setRoutingIdPrefix(config.id)
                .objects()
                .server()
                .addEntrySpot<Entry>()
                .addSpotFactory<Table>(Names.TABLE) {
                    if (config.tableCapacity > 0) stableTypeLimit(config.tableCapacity)
                    preserveStateWith<Table, TableTransfer>()
                }
                .addInstanceSpotFactory<RoomProvisioner>(Names.ROOM_PROVISIONER) {
                    recreateOnRelocation()
                }
                .addActorFactory<Player, PlayerFactory>(Names.PLAYER) {
                    preserveStateWith<Player, PlayerTransfer>()
                }
        }
}

fun main(args: Array<String>) {
    if (args.contentEquals(arrayOf("--check-domain"))) {
        val passed = runDomainChecks()
        println("Domain checks: $passed/7 passed")
        if (passed != 7) exitProcess(1)
        verifyJsonContract()
        println("JSON contract: passed")
        return
    }
    runNode(Program::class.java, args)
}
