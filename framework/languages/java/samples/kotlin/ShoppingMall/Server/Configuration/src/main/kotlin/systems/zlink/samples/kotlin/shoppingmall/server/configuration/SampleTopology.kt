package systems.zlink.samples.kotlin.shoppingmall.server.configuration

import org.springframework.boot.context.properties.ConfigurationProperties
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore
import systems.zlink.samples.kotlin.shoppingmall.shared.contracts.OrderState
import systems.zlink.samples.kotlin.shoppingmall.shared.contracts.OrderStatuses

@ConfigurationProperties("sample")
data class SampleTopology(
    val instanceId: String? = null,
    val httpEndpoint: String? = null,
    val logDirectory: String? = null,
    val channelEndpoint: String? = null,
    val locationEndpoint: String? = null,
    val locationNamespace: String? = null,
    val storeDirectory: String? = null,
) {
    fun role(): Role =
        Role(
            required(instanceId, "instanceId"),
            required(httpEndpoint, "httpEndpoint"),
            required(logDirectory, "logDirectory"),
            required(channelEndpoint, "channelEndpoint"),
            required(storeDirectory, "storeDirectory"),
        )

    fun location(): Location =
        Location(
            required(locationEndpoint, "locationEndpoint"),
            required(locationNamespace, "locationNamespace"),
        )

    fun requiredStoreDirectory(): String = required(storeDirectory, "storeDirectory")

    fun failedPlaceholder(orderId: String): OrderState =
        OrderState(
            orderId,
            OrderStatuses.Failed,
            null,
            null,
            null,
            "order does not exist",
            null,
            null,
            System.currentTimeMillis(),
        )

    data class Role(
        val instanceId: String,
        val httpEndpoint: String,
        val logDirectory: String,
        val channelEndpoint: String,
        val storeDirectory: String,
    )

    data class Location(val endpoint: String, val namespace: String)

    companion object {
        fun configPath(args: Array<String>): String {
            require(args.size == 2 && args[0] == "--config" && args[1].isNotBlank()) {
                "Usage: <role executable> --config <path>"
            }
            return args[1]
        }

        private fun required(value: String?, name: String): String {
            require(!value.isNullOrBlank()) { "sample.$name is required" }
            return value
        }
    }
}

object SampleLocationStore {
    fun create(topology: SampleTopology): ZLinkEtcdLocationStore {
        val location = topology.location()
        return ZLinkEtcdLocationStore(
            ZLinkEtcdLocationOptions()
                .setEndpoints(listOf(location.endpoint))
                .setNamespace(location.namespace)
        )
    }
}
