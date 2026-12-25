package systems.zlink.samples.kotlin.supportchat.server.configuration

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties("sample")
data class SampleTopology(
    val locationEndpoint: String?,
    val locationNamespace: String?,
    val logDirectory: String?,
    val apiChannelEndpoint: String?,
    val apiSpotRouterEndpoint: String?,
    val apiHttpEndpoint: String?,
    val supportChannelEndpoint: String?,
    val sessionRouterEndpoint: String?,
    val supportSpotRouterEndpoint: String?,
    val streamEndpoint: String?,
) {
    fun location(): SampleLocation =
        SampleLocation(
            endpoint = required(locationEndpoint, "locationEndpoint"),
            namespace = required(locationNamespace, "locationNamespace"),
        )

    fun logDirectory(): String = required(logDirectory, "logDirectory")

    fun api(): ApiTopology =
        ApiTopology(
            channelEndpoint = required(apiChannelEndpoint, "apiChannelEndpoint"),
            routerEndpoint = required(apiSpotRouterEndpoint, "apiSpotRouterEndpoint"),
            httpEndpoint = required(apiHttpEndpoint, "apiHttpEndpoint"),
        )

    fun session(): SampleSessionNode =
        SampleSessionNode(
            routerEndpoint = required(sessionRouterEndpoint, "sessionRouterEndpoint"),
            streamEndpoint = required(streamEndpoint, "streamEndpoint"),
        )

    fun support(): SupportTopology =
        SupportTopology(
            channelEndpoint = required(supportChannelEndpoint, "supportChannelEndpoint"),
            routerEndpoint = required(supportSpotRouterEndpoint, "supportSpotRouterEndpoint"),
        )

    companion object {
        fun configPath(args: Array<String>): String {
            require(args.size == 2 && args[0] == "--config" && args[1].isNotBlank()) {
                "Usage: <role executable> --config <path>"
            }
            return args[1]
        }

        private fun required(value: String?, name: String): String =
            requireNotNull(value?.takeIf { it.isNotBlank() }) { "sample.$name is required" }
    }
}

data class SampleLocation(val endpoint: String, val namespace: String)

data class ApiTopology(
    val channelEndpoint: String,
    val routerEndpoint: String,
    val httpEndpoint: String,
)

data class SupportTopology(val channelEndpoint: String, val routerEndpoint: String)

data class SampleSessionNode(val routerEndpoint: String, val streamEndpoint: String)
