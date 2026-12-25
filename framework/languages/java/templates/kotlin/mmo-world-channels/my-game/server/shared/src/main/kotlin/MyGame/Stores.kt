package MyGame

import java.io.File
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import systems.zlink.framework.locations.etcd.*

@Configuration(proxyBeanMethods = false)
class Stores {
    @Bean
    fun config(): NodeConfig =
        Json.mapper.readValue(File(System.getProperty("MyGame.config")), NodeConfig::class.java)

    @Bean(destroyMethod = "close")
    fun locations(config: NodeConfig) =
        ZLinkEtcdLocationStore(
            ZLinkEtcdLocationOptions()
                .setEndpoints(listOf(requireNotNull(config.locationEndpoint)))
                .setNamespace(requireNotNull(config.locationNamespace))
        )
}
