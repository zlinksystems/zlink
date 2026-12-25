package MyGame.matchmaker

import MyGame.*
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
            options
                .addRouteMesh(Names.MESH)
                .listen(config.meshEndpoint)
                .setRoutingIdPrefix(config.id)
                .objects()
                .server()
                .addInstanceSpotFactory<Pool>(Names.POOL) {
                    stableTypeLimit(1)
                    disableRelocation()
                }
        }
}

fun main(args: Array<String>) = runNode(Program::class.java, args)
