package systems.zlink.samples.kotlin.gamequest.server.configuration

import com.fasterxml.jackson.databind.JavaType
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.sync.RedisCommands
import java.time.Duration
import org.springframework.boot.context.properties.ConfigurationProperties
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore
import systems.zlink.samples.kotlin.gamequest.shared.contracts.GameplayMsg
import systems.zlink.samples.kotlin.gamequest.shared.contracts.GetGameplaySnapshotRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.ItemCountSnapshot
import systems.zlink.samples.kotlin.gamequest.shared.contracts.KillCountSnapshot
import systems.zlink.samples.kotlin.gamequest.shared.contracts.QuestProgress
import systems.zlink.samples.kotlin.gamequest.shared.contracts.StoredQuestEvent

object SampleNames {
    const val StreamNode = "gamequest-stream"
    const val PlayerQuestMesh = "gamequest.player-quests"
    const val PlayerQuestSpotType = "gamequest.player-quest"
    const val PlayerSessionActorType = "gamequest.player-session"
    const val CompletedMarker = "gamequest=completed"
    const val ServerEvidenceMarker = "gamequest-server-evidence=completed"
}

object SampleTimings {
    val RequestTimeout: Duration = Duration.ofSeconds(20)
    val ConnectTimeout: Duration = Duration.ofSeconds(5)
    const val RunnerWaitAttempts = 300
    const val RunnerWaitMillis = 100L
}

@ConfigurationProperties("sample")
data class SampleTopology(
    val instanceName: String? = null,
    val logDirectory: String? = null,
    val streamEndpoint: String? = null,
    val channelEndpoint: String? = null,
    val httpEndpoint: String? = null,
    val locationEndpoint: String? = null,
    val locationNamespace: String? = null,
    val redisEndpoint: String? = null,
    val redisKeyPrefix: String? = null,
) {
    fun gameApi(): GameApi =
        GameApi(
            required(instanceName, "instanceName"),
            required(logDirectory, "logDirectory"),
            required(streamEndpoint, "streamEndpoint"),
            required(httpEndpoint, "httpEndpoint"),
        )

    fun questMission(): QuestMission =
        QuestMission(
            required(instanceName, "instanceName"),
            required(logDirectory, "logDirectory"),
            required(channelEndpoint, "channelEndpoint"),
            required(httpEndpoint, "httpEndpoint"),
        )

    fun location(): Location =
        Location(
            required(locationEndpoint, "locationEndpoint"),
            required(locationNamespace, "locationNamespace"),
        )

    fun redis(): Redis =
        Redis(
            required(redisEndpoint, "redisEndpoint"),
            required(redisKeyPrefix, "redisKeyPrefix"),
        )

    data class GameApi(
        val instanceName: String,
        val logDirectory: String,
        val streamEndpoint: String,
        val httpEndpoint: String,
    )

    data class QuestMission(
        val instanceName: String,
        val logDirectory: String,
        val channelEndpoint: String,
        val httpEndpoint: String,
    )

    data class Location(val endpoint: String, val namespace: String)

    data class Redis(val endpoint: String, val keyPrefix: String)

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

class RedisSampleStore(topology: SampleTopology) : AutoCloseable {
    private val settings = topology.redis()
    private val json = jacksonObjectMapper()
    private val client: RedisClient = RedisClient.create(redisUri(settings.endpoint))
    private val connection: StatefulRedisConnection<String, String> = client.connect()
    private val redis: RedisCommands<String, String> = connection.sync()

    fun bind(playerId: String, apiName: String) {
        redis.sadd(key("binding-history"), "$playerId:$apiName")
        redis.sadd(key("active-bindings"), playerId)
    }

    fun unbind(playerId: String) {
        redis.srem(key("active-bindings"), playerId)
    }

    fun bindingHistory(): List<String> = redis.smembers(key("binding-history")).sorted()

    fun activeBindings(): List<String> = redis.smembers(key("active-bindings")).sorted()

    fun writeProjection(playerId: String, projection: List<QuestProgress>) {
        redis.set(key("projection:$playerId"), json.writeValueAsString(projection))
    }

    fun readProjection(playerId: String): List<QuestProgress> {
        val value = redis.get(key("projection:$playerId"))
        if (value.isNullOrBlank()) return emptyList()
        val type: JavaType =
            json.typeFactory.constructCollectionType(List::class.java, QuestProgress::class.java)
        return json.readValue(value, type)
    }

    fun appendQuestEvents(events: List<StoredQuestEvent>) {
        if (events.isNotEmpty())
            redis.rpush(key("quest-events"), *events.map(json::writeValueAsString).toTypedArray())
    }

    fun readQuestEvents(): List<StoredQuestEvent> =
        redis.lrange(key("quest-events"), 0, -1).map { json.readValue<StoredQuestEvent>(it) }

    fun recordRehydrated(playerId: String): Long =
        redis.hincrby(key("owner-rehydrates"), playerId, 1)

    fun rehydrates(): Map<String, String> = redis.hgetall(key("owner-rehydrates"))

    override fun close() {
        connection.close()
        client.shutdown()
    }

    private fun key(name: String): String = "${settings.keyPrefix}gamequest:$name"

    private fun redisUri(endpoint: String): String =
        if (endpoint.startsWith("redis://")) endpoint else "redis://$endpoint"
}

class GameplayStateStore(topology: SampleTopology) : AutoCloseable {
    private val settings = topology.redis()
    private val client = RedisClient.create(redisUri(settings.endpoint))
    private val connection = client.connect()
    private val redis = connection.sync()

    fun record(event: GameplayMsg) {
        if (redis.sadd(key("recorded-events:${event.playerId}"), event.eventId) == 0L) return
        val payload = event.decodePayload()
        when (event.type) {
            "kill" -> increment(key("kills:${event.playerId}"), payload.value, payload.count)
            "collect" -> increment(key("items:${event.playerId}"), payload.value, payload.count)
            "mission" -> redis.sadd(key("missions:${event.playerId}"), payload.value)
            "feature" -> redis.sadd(key("features:${event.playerId}"), payload.value)
            "area" -> redis.sadd(key("areas:${event.playerId}"), payload.value)
        }
    }

    fun incrementKill(playerId: String, monsterId: String, count: Int) =
        increment(key("kills:$playerId"), monsterId, count)

    fun snapshot(playerId: String): GetGameplaySnapshotRes {
        val kills =
            redis.hgetall(key("kills:$playerId")).map {
                KillCountSnapshot(it.key, null, it.value.toInt())
            }
        val items =
            redis.hgetall(key("items:$playerId")).map {
                ItemCountSnapshot(it.key, it.value.toInt())
            }
        val missions = redis.smembers(key("missions:$playerId")).sorted()
        val features = redis.smembers(key("features:$playerId")).sorted()
        val areas = redis.smembers(key("areas:$playerId")).sorted()
        return GetGameplaySnapshotRes(
            playerId,
            kills,
            items,
            missions,
            features,
            areas,
            kills.sumOf { it.count.toLong() } +
                items.sumOf { it.count.toLong() } +
                missions.size +
                features.size +
                areas.size,
        )
    }

    override fun close() {
        connection.close()
        client.shutdown()
    }

    private fun increment(key: String, field: String, count: Int) {
        redis.hincrby(key, field, count.toLong())
    }

    private fun key(name: String) = "${settings.keyPrefix}gamequest:gameplay:$name"

    private fun redisUri(endpoint: String) =
        if (endpoint.startsWith("redis://")) endpoint else "redis://$endpoint"
}
