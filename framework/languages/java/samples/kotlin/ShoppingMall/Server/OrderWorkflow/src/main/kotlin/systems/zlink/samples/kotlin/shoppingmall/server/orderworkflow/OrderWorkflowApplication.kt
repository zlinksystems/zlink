package systems.zlink.samples.kotlin.shoppingmall.server.orderworkflow

import java.net.URI
import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import org.springframework.boot.WebApplicationType
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.context.annotation.Bean
import org.springframework.core.env.StandardEnvironment
import systems.zlink.contracts.core.RoutingId
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
import systems.zlink.framework.kotlin.*
import systems.zlink.framework.kotlin.configureDispatch
import systems.zlink.framework.kotlin.useCoroutineHandlers
import systems.zlink.framework.spring.EnableZLinkFramework
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer
import systems.zlink.samples.kotlin.shoppingmall.server.configuration.CommerceStore
import systems.zlink.samples.kotlin.shoppingmall.server.configuration.SampleLocationStore
import systems.zlink.samples.kotlin.shoppingmall.server.configuration.SampleNames
import systems.zlink.samples.kotlin.shoppingmall.server.configuration.SampleTopology

@EnableZLinkFramework
@EnableConfigurationProperties(SampleTopology::class)
@SpringBootApplication(
    proxyBeanMethods = false,
    scanBasePackageClasses = [OrderWorkflowApplication::class],
)
class OrderWorkflowApplication {
    @Bean fun commerceStore(topology: SampleTopology): CommerceStore = CommerceStore(topology)

    @Bean
    fun orderWorkflowFramework(topology: SampleTopology): ZLinkFrameworkConfigurer {
        val role = topology.role()
        val channelEndpoint = URI.create(role.channelEndpoint)
        return ZLinkFrameworkConfigurer { configurer ->
            configurer.configureLocations()
            configurer.addLocationStore(SampleLocationStore.create(topology))
            configurer.useCoroutineHandlers(Dispatchers.Default)
            configurer.configureDispatch { messageFlow(ZLinkMessageFlowLogMode.NORMAL) }
            // #895: configuration package scanning has no Kotlin form in the spec.
            configurer.addHandlersFromPackageOf<OrderWorkflowApplication>()
            // --8<-- [start:doc-sm-workflow-register]
            configurer
                .addRouteMesh(SampleNames.OrderWorkflowMesh)
                .setRoutingId(RoutingId.from(role.instanceId))
                .listen(role.channelEndpoint)
                .objects()
                .server()
                .addInstanceSpotFactory<OrderWorkflowSpot>(SampleNames.OrderWorkflowSpotType) {
                    recreateOnRelocation()
                }
            // --8<-- [end:doc-sm-workflow-register]
        }
    }

    companion object {
        fun run(configPath: String): ConfigurableApplicationContext {
            val environment =
                StandardEnvironment().apply {
                    propertySources.remove(
                        StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME
                    )
                    propertySources.remove(
                        StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME
                    )
                }
            val builder =
                SpringApplicationBuilder(OrderWorkflowApplication::class.java)
                    .environment(environment)
                    .web(WebApplicationType.NONE)
                    .properties(
                        "spring.config.location=${Path.of(configPath).toAbsolutePath().toUri()}"
                    )
            builder.application().setKeepAlive(true)
            val context = builder.run()
            return context
        }
    }
}
