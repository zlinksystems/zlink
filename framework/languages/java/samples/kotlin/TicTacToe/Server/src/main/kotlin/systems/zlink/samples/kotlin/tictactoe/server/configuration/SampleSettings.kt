package systems.zlink.samples.kotlin.tictactoe.server.configuration

import java.net.URI
import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties("sample")
data class SampleSettings(
    val nodeId: String,
    val apiBindUrl: String,
    val apiPublicUrl: String,
    val apiChannelEndpoint: String,
    val apiChannelEndpoints: List<String>,
    val playEndpoint: String,
    val playEndpoints: List<String>,
    val routeEndpoint: String,
    val spotEndpoint: String,
    val spotEndpoints: List<String>,
    val spotPubSubEndpoint: String,
    val spotPubSubEndpoints: List<String>,
    val locationEndpoint: String,
    val locationNamespace: String,
    val peerSpotEndpoint: String,
    val peerSpotPubSubEndpoint: String,
    val logDirectory: String,
) {
    init {
        require(nodeId.isNotBlank()) { "sample.nodeId is required" }
        require(apiBindUrl.isNotBlank()) { "sample.apiBindUrl is required" }
        require(apiPublicUrl.isNotBlank()) { "sample.apiPublicUrl is required" }
        require(apiChannelEndpoint.isNotBlank()) { "sample.apiChannelEndpoint is required" }
        require(apiChannelEndpoints.size == 2 && apiChannelEndpoints.all { it.isNotBlank() }) {
            "sample.apiChannelEndpoints must contain Api A and Api B endpoints"
        }
        require(playEndpoint.isNotBlank()) { "sample.playEndpoint is required" }
        require(spotEndpoint.isNotBlank()) { "sample.spotEndpoint is required" }
        require(spotPubSubEndpoint.isNotBlank()) { "sample.spotPubSubEndpoint is required" }
        require(locationEndpoint.isNotBlank()) { "sample.locationEndpoint is required" }
        require(locationNamespace.isNotBlank()) { "sample.locationNamespace is required" }
        require(logDirectory.isNotBlank()) { "sample.logDirectory is required" }
    }

    val apiHttpPort: Int
        get() = URI.create(apiBindUrl).port

    val playIndex: Int
        get() = playEndpoints.indexOf(playEndpoint).takeIf { it >= 0 } ?: 0

    companion object {
        fun configPath(args: Array<String>): String {
            require(args.size == 2 && args[0] == "--config" && args[1].isNotBlank()) {
                "Usage: <role executable> --config <path>"
            }
            return args[1]
        }
    }
}
